# DocFlow

An asynchronous document conversion service written in Go.

A client sends a request like "convert this document to PDF" over gRPC and
immediately gets a job ID back. The job is stored in PostgreSQL, and an event
about it is delivered to Kafka for background processing. The client polls the
job status by ID.

The project focuses on the problems that appear in real backend systems:
reliable event publishing, idempotent APIs, concurrent updates and testable
architecture.

## Tech stack

- **Go** 1.27
- **gRPC** + **Protocol Buffers** (code generation with [buf](https://buf.build))
- **PostgreSQL** with [pgx](https://github.com/jackc/pgx)
- **Kafka** with [kafka-go](https://github.com/segmentio/kafka-go)
- **Docker**, Docker Compose
- **Testcontainers** for integration tests

## Architecture

```mermaid
flowchart LR
    Client -- gRPC --> API

    subgraph API[API service]
        Handler[gRPC handler] --> Service[Conversion service]
        Relay[Outbox relay]
    end

    Service -- "one transaction:<br/>job + outbox event" --> DB[(PostgreSQL)]
    Relay -- "FOR UPDATE SKIP LOCKED" --> DB
    Relay -- publish --> Kafka[(Kafka)]
    Kafka -. "consume (in progress)" .-> Worker
```

### Layers

```
transport/grpc  →  service  →  domain
                      ↓
              storage/postgres
```

- **domain**: the `Conversion` entity, validation and the status state machine.
  No external dependencies.
- **service**: use cases (create a conversion, get a conversion). It declares
  the interfaces it needs (`Repository`), so it does not depend on PostgreSQL.
- **storage/postgres**: SQL implementation of the repository and of the outbox.
- **transport/grpc**: maps protobuf messages to domain types and domain errors
  to gRPC status codes.
- **messaging**: Kafka publisher and the outbox relay.

### Job lifecycle

```
pending ──Start()──► processing ──Complete()──► completed
                         │
                         └──────Fail()───────► failed
```

Every status change goes through a single `transition` method, so an invalid
change (for example, failing an already completed job) is rejected with
`ErrInvalidTransition`.

## Design decisions

### Transactional outbox

Writing a job to the database and then publishing an event to Kafka is a
**dual write**: if Kafka is unavailable after the database commit, the job
stays in `pending` forever. To avoid this, the job and its event are written
to PostgreSQL **in one transaction** (the `outbox` table). A separate relay
reads unpublished events, sends them to Kafka and marks them as published.

The relay selects events with `FOR UPDATE SKIP LOCKED`, so several API
instances can run relays in parallel without sending the same event twice.
If the relay crashes after publishing but before marking events as published,
they are sent again: delivery is **at-least-once**, and consumers must be
idempotent.

### Idempotent API

`CreateConversion` requires an `idempotency_key`. The key has a `UNIQUE`
constraint, and the insert uses `ON CONFLICT DO NOTHING`:

- a retried request with the same key and the same input returns the existing
  job and does **not** create a second event;
- the same key with different input returns `ALREADY_EXISTS`.

### Optimistic concurrency

Status updates use `UPDATE ... WHERE id = $1 AND status = $expected`. If two
workers pick up the same job, only the first update succeeds; the second one
affects zero rows and gets `ErrInvalidTransition`.

### Error mapping

Domain errors are mapped to gRPC codes in one place:

| Domain error             | gRPC code          |
|--------------------------|--------------------|
| `ErrInvalidInput`        | `INVALID_ARGUMENT` |
| `ErrNotFound`            | `NOT_FOUND`        |
| `ErrIdempotencyConflict` | `ALREADY_EXISTS`   |
| anything else            | `INTERNAL`         |

Internal error details are never returned to the client.

## API

Defined in [`proto/docflow/v1/docflow.proto`](proto/docflow/v1/docflow.proto).

| Method             | Description                                   |
|--------------------|-----------------------------------------------|
| `CreateConversion` | Registers a conversion job                    |
| `GetConversion`    | Returns the current state of a job            |

Supported target formats: `pdf`, `docx`, `jpeg`, `txt`, `png`.
The source URL must be an absolute `http` or `https` URL.

## Getting started

### Requirements

- Go 1.27+
- Docker

### Run

Start Kafka:

```bash
docker compose up -d
```

Start PostgreSQL:

```bash
docker run -d --name docflow-postgres -e POSTGRES_USER=docflow -e POSTGRES_PASSWORD=docflow -e POSTGRES_DB=docflow -p 5432:5432 postgres:16-alpine
```

Start the API (the schema is applied automatically on startup):

```bash
export DATABASE_URL="postgres://docflow:docflow@localhost:5432/docflow?sslmode=disable"
go run ./cmd/api
```

| Variable       | Default          | Description                  |
|----------------|------------------|------------------------------|
| `DATABASE_URL` | —                | PostgreSQL connection string |
| `KAFKA_BROKER` | `localhost:9092` | Kafka broker address         |
| `GRPC_ADDR`    | `:50051`         | gRPC listen address          |

### Try it

With the example client:

```bash
go run ./cmd/client
```

Or with [grpcurl](https://github.com/fullstorydev/grpcurl) (gRPC reflection is
enabled):

```bash
grpcurl -plaintext -d @ localhost:50051 docflow.v1.ConversionService/CreateConversion < request.json
```

```bash
grpcurl -plaintext -d '{"id": "<conversion id>"}' localhost:50051 docflow.v1.ConversionService/GetConversion
```

## Tests

Unit tests (domain and service, no external dependencies):

```bash
go test ./...
```

Integration tests for the PostgreSQL repository run against a real database
started by Testcontainers, so Docker must be running:

```bash
go test -tags=integration ./internal/storage/postgres/
```

## Project structure

```
cmd/
  api/          gRPC server and outbox relay
  client/       example gRPC client
gen/            generated protobuf and gRPC code
internal/
  domain/       entity, validation, state machine, errors, events
  service/      use cases and the interfaces they depend on
  storage/
    postgres/   repository, outbox, schema
  messaging/
    kafka/      Kafka publisher
    outbox/     outbox relay
  transport/
    grpc/       gRPC handlers and error mapping
proto/          protobuf contract
```

## Roadmap

- [ ] Kafka consumer (worker) that processes jobs: `pending → processing → completed/failed`
- [ ] Wait for the outbox relay to stop before closing resources on shutdown
- [ ] PostgreSQL, API and worker in Docker Compose
- [ ] CI pipeline: lint, unit and integration tests, Docker build
- [ ] Recover jobs stuck in `processing` after a worker crash
