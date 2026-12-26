# Glossary

Terms used in the [behavior specification](spec/index.md).

- **Acknowledgment** — a broker confirmation that a delivery has been processed.
- **Aggregate health** — the health status reported for the empty service name.
- **Application service** — a gRPC service registered by the caller.
- **Companion endpoint** — an HTTP handler served on a separate TCP address.
- **Drain** — stop accepting new RPCs and let active RPCs finish.
- **Interceptor** — a function that wraps the next interceptor or RPC handler.
- **Middleware** — a function that wraps an HTTP handler.
- **Readiness** — the status advertised to health clients.
- **Shutdown phase** — the time allotted to workers and gRPC together or to all
  companion endpoints.
- **Worker** — a named, long-running task that cooperates with cancellation.
