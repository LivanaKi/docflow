# DocFlow

An asynchronous document conversion service written in Go.

A client sends a request like "convert this document to PDF" over gRPC and
immediately gets a job ID back. The job is stored in PostgreSQL, an event about
it is delivered to Kafka, and a worker processes the job in the background:
`pending → processing → completed` (or `failed`). The client polls the job
status by ID.

The project focuses on the problems that appear in real backend systems:
reliable event publishing, idempotent APIs and consumers, concurrent updates,
graceful shutdown and testable architecture.

> The conversion itself is simulated (`converter.Fake` waits 2 seconds and
> returns a result URL). Everything around it — storage, messaging, retries,
> concurrency — is real.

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

    subgraph Workers[Worker service × N]
        Consumer[Kafka consumer] --> Processor
    end

    Kafka -- "consumer group" --> Consumer
    Processor -- "UPDATE ... WHERE status = expected" --> DB
```

Two processes share one database:

- **api** accepts gRPC requests, stores jobs and runs the outbox relay;
- **worker** consumes events from Kafka and processes jobs. Several workers
  form one consumer group, and Kafka splits the topic's partitions between them.

### Layers

```
transport/grpc  →  service  →  domain
messaging/kafka ↗     ↓
              storage/postgres
```

- **domain**: the `Conversion` entity, validation and the status state machine.
  No external dependencies.
- **service**: use cases. `Conversions` creates and reads jobs, `Processor`
  processes them. Each declares the small interface it needs (`Repository`,
  `ProcessorRepository`, `Converter`), so the service layer does not depend on
  PostgreSQL or Kafka.
- **storage/postgres**: SQL implementation of the repositories and the outbox.
- **transport/grpc**: maps protobuf messages to domain types and domain errors
  to gRPC status codes.
- **messaging**: Kafka publisher and consumer, the outbox relay.
- **converter**: document converters (a fake one for now).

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
to PostgreSQL **in one transaction** (the `outbox` table). The relay reads
unpublished events, sends them to Kafka and marks them as published.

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

### Idempotent consumer

The worker commits a Kafka offset only **after** the job is processed, so a
crash never loses an event, but the same event can arrive twice. `Processor`
makes duplicates harmless in two steps:

1. a job that is no longer `pending` is skipped without touching the database;
2. the `pending → processing` update is conditional
   (`UPDATE ... WHERE status = 'pending'`), so if two workers race for the same
   job, only one wins and the other skips it.

`Process` returns `nil` for outcomes that a retry cannot change (duplicate,
unknown job, failed conversion — the job is marked `failed`). It returns an
error only for transient problems such as an unavailable database; the
consumer then retries with exponential backoff before skipping the message.

### Optimistic concurrency

Status updates use `UPDATE ... WHERE id = $1 AND status = $expected`. If
another process changed the status first, the update affects zero rows and
returns `ErrInvalidTransition`.

### Graceful shutdown

Both services stop on `SIGINT` and `SIGTERM`. In the API, the gRPC server, the
outbox relay and a shutdown watcher run in one `errgroup`: on a signal (or if
any of them fails) the server stops gracefully and the relay finishes its
batch, and only then are the database pool and the Kafka writer closed. A
worker that is stopped in the middle of a job does not commit its offset, so
the event is processed again later.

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

### Run everything with Docker Compose

Requires Docker. This starts PostgreSQL, Kafka, the API and two workers:

```bash
docker compose up --build
```

Then create a conversion with the example client (requires Go 1.27+):

```bash
go run ./cmd/client
```

After a few seconds the job is `completed`:

```bash
docker compose exec postgres psql -U docflow -d docflow -c "SELECT id, status, result_url FROM conversions;"
```

Stop with `Ctrl+C`: the services shut down gracefully.

### Try it with grpcurl

gRPC reflection is enabled, so [grpcurl](https://github.com/fullstorydev/grpcurl)
works without proto files:

```bash
grpcurl -plaintext -d @ localhost:50051 docflow.v1.ConversionService/CreateConversion < request.json
```

```bash
grpcurl -plaintext -d '{"id": "<conversion id>"}' localhost:50051 docflow.v1.ConversionService/GetConversion
```

`request.json` uses a fixed `idempotency_key`, so repeating the request returns
the same job instead of creating a new one.

### Run the services locally

For development you can run Go processes on the host and only the
infrastructure in Docker:

```bash
docker compose up -d postgres kafka
```

```bash
export DATABASE_URL="postgres://docflow:docflow@localhost:5432/docflow?sslmode=disable"
go run ./cmd/api
```

In another terminal, with the same `DATABASE_URL`:

```bash
go run ./cmd/worker
```

| Variable       | Default          | Used by     | Description                  |
|----------------|------------------|-------------|------------------------------|
| `DATABASE_URL` | —                | api, worker | PostgreSQL connection string |
| `KAFKA_BROKER` | `localhost:9092` | api, worker | Kafka broker address         |
| `GRPC_ADDR`    | `:50051`         | api         | gRPC listen address          |

## Tests

Unit tests (domain and services, no external dependencies):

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
  worker/       Kafka consumer that processes jobs
  client/       example gRPC client
gen/            generated protobuf and gRPC code
internal/
  domain/       entity, validation, state machine, errors, events
  service/      use cases (Conversions, Processor) and their interfaces
  storage/
    postgres/   repository, outbox, schema
  messaging/
    kafka/      Kafka publisher and consumer
    outbox/     outbox relay
  transport/
    grpc/       gRPC handlers and error mapping
  converter/    document converters (fake)
proto/          protobuf contract
Dockerfile      multi-stage build for api and worker
```

## Roadmap

- [x] Kafka consumer (worker) that processes jobs: `pending → processing → completed/failed`
- [x] Wait for the outbox relay to stop before closing resources on shutdown
- [x] PostgreSQL, Kafka, API and workers in Docker Compose
- [ ] REST API next to gRPC
- [ ] Observability: structured logs with request IDs, Prometheus metrics, tracing
- [ ] CI pipeline: lint, unit and integration tests, Docker build
- [ ] Recover jobs stuck in `pending` or `processing` (for example, after a worker
      crash or when an event expired from Kafka retention)
- [ ] Dead letter queue for messages that keep failing
