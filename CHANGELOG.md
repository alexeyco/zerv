# Changelog

## [0.1.1] - 2026-12-26

- Updated `github.com/nats-io/nats.go` to `v1.56.0`.
- Updated `google.golang.org/grpc` to `v1.86.0`.
- Updated `golang.org/x/sys` to `v0.51.0`.

## [0.1.0] - 2026-12-26

- Added typed registration and grouped registration for gRPC services.
- Added optional health checks, per-service readiness, and reflection.
- Added companion HTTP endpoints and graceful shutdown with a timeout per phase.
- Added repeatable `GRPC` and `HTTP` endpoints with isolated configuration.
- Added ordered unary and stream chains with `Interceptor` and
  `StreamInterceptor`.
- Added HTTP routes and endpoint-wide middleware.
- Added shared readiness across gRPC endpoints with `Probe`.
- Added named workers with optional startup and cleanup hooks.
- Added HTTP readiness checks and support for running workers without listeners.
- Added JetStream workers with automatic acknowledgments and delayed redelivery.
