# Build stage: full Go toolchain
FROM golang:1.27-alpine AS build
WORKDIR /src

# Залежності окремим шаром: перезавантажуються лише при зміні go.mod / go.sum
COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG SERVICE=api
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

# Runtime stage: only the static binary
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]