# Changelog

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
