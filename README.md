# gRPC services in Go

![zerv banner](assets/banner.svg)

[![Quality gates](https://github.com/alexeyco/zerv/actions/workflows/quality-gates.yml/badge.svg)](https://github.com/alexeyco/zerv/actions/workflows/quality-gates.yml)&nbsp;[![Coverage Status](https://coveralls.io/repos/github/alexeyco/zerv/badge.svg?branch=master)](https://coveralls.io/github/alexeyco/zerv?branch=master)&nbsp;[![Go Reference](https://pkg.go.dev/badge/github.com/alexeyco/zerv.svg)](https://pkg.go.dev/github.com/alexeyco/zerv)&nbsp;[![License](https://img.shields.io/github/license/alexeyco/zerv)](LICENSE)

Run gRPC services, HTTP endpoints, and JetStream workers under one context.
Cancel the context to finish active work while HTTP stays available.

## Installation

Go 1.27 or later.

```sh
go get github.com/alexeyco/zerv
```

## Quick start

Serve a greeter on localhost until Ctrl+C.

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
defer stop()

return zerv.NewServer().
    GRPC("127.0.0.1:50051", zerv.Service(pb.RegisterGreeterServer)(greeter)).
    Run(ctx)
```

`Service` infers the service interface from the generated registration function.
The compiler checks your implementation.

## Separate endpoints

Put the public API on one address and keep the catalog and metrics local.

```go
probe := zerv.NewProbe()

return zerv.NewServer().
    GRPC(":50051",
        zerv.Service(pb.RegisterGreeterServer)(greeter),
        zerv.Interceptor(auth),
        zerv.Interceptor(metrics),
    ).
    GRPC("127.0.0.1:50052",
        zerv.Service(pb.RegisterCatalogServer)(catalog),
        zerv.Reflection(),
    ).
    HTTP("127.0.0.1:9090",
        zerv.Handler("GET /metrics", metricsHandler),
        zerv.Handler("GET /status", statusHandler),
        zerv.Middleware(logRequests),
    ).
    Probe(probe).
    ShutdownTimeout(5*time.Second).
    Run(ctx)
```

Repeat `GRPC` or `HTTP` for each address. Either protocol can run on its own.
Use `host:port` throughout. `:9090` listens on all available interfaces and
`127.0.0.1:9090` limits access to the local IPv4 loopback.

Each gRPC address has its own interceptor chain. Here `auth` wraps `metrics` and
the greeter. Use `StreamInterceptor` for streaming RPCs and `GRPCOptions` for
native options such as TLS credentials. Reflection is off by default. Only the
catalog endpoint exposes it here.

HTTP patterns follow `http.ServeMux` rules. `Middleware` wraps every route on
its address, with the first middleware outermost.

## JetStream workers

Bind an existing pull consumer to a handler. The consumer must use
`jetstream.AckExplicitPolicy`.

```go
consumer, err := js.Consumer(ctx, "MAIL", "email")
if err != nil {
    return err
}

deliver := func(ctx context.Context, msg zerv.Message) error {
    return sender.Send(ctx, msg.Data())
}

return zerv.NewServer().
    JetStream("email", consumer, deliver).
    Run(ctx)
```

The handler reads `Data`, `Subject`, `Headers`, and `Metadata` from
`zerv.Message`. Its return value controls acknowledgment. On `nil`, the worker
sends `DoubleAck` and waits for the broker's confirmation. On error, it requests
redelivery after one second. Set the delay with `zerv.RetryDelay` and the
delivery limit with the consumer's `MaxDeliver`. A subscription, receive, or
acknowledgment failure stops the server and identifies the worker.

On cancellation, the worker stops pulling and lets the active handler finish
within the shutdown budget. It closes the subscription when it exits. The caller
owns the connection and durable consumer.

### Metrics and readiness

```go
probe := zerv.NewProbe()

return zerv.NewServer().
    JetStream("email", consumer, deliver, zerv.RetryDelay(5*time.Second)).
    HTTP("127.0.0.1:9090",
        zerv.Handler("GET /metrics", metrics.Handler()),
        zerv.Handler("GET /readyz", probe.Handler()),
    ).
    Probe(probe).
    ShutdownTimeout(30*time.Second).
    Run(ctx)
```

The worker processes messages sequentially. The default buffer holds one
message, even when `zerv.PullOptions` sets a heartbeat or expiry. Pass an
explicit count or byte limit to change the buffer.

The probe reports ready after startup. To reflect broker connectivity, call
`probe.SetReady(connected)` from your connection callbacks.

## Background tasks

For a custom loop, pass a function of type `func(context.Context) error`.
Workers can run alone or alongside any endpoint.

```go
return zerv.NewServer().
    Worker("cleanup", cleanup.Run).
    Run(ctx)
```

Attach optional setup and cleanup with `zerv.Start` and `zerv.Stop`. Each
`Start` runs in declaration order after listeners open. Workers run concurrently
once setup succeeds. If setup fails, zerv calls earlier `Stop` hooks in reverse
order and closes the listeners.

On cancellation, stop taking new work and finish the current task. `Stop` runs
after the worker returns. A worker that ignores cancellation can outlive `Run`
after a timeout.

An early exit stops the whole server. `Run` returns the worker name and the
original error, or wraps `ErrWorkerStopped` if the worker returned `nil`.

## Keepalive

Pass `grpc.KeepaliveParams` through `zerv.GRPCOptions` on the endpoint that
needs it. The examples use `google.golang.org/grpc/keepalive`.

### Rotate connections

If a load balancer assigns one backend per TCP connection, a long-lived gRPC
channel can stay on the same backend after scaling up. Rotating connections
gives the balancer another chance to pick a backend.

```go
return zerv.NewServer().
    GRPC(":50051",
        zerv.Service(pb.RegisterGreeterServer)(greeter),
        zerv.GRPCOptions(grpc.KeepaliveParams(keepalive.ServerParameters{
            MaxConnectionAge:      15 * time.Minute,
            MaxConnectionAgeGrace: 30 * time.Second,
        })),
    ).
    Run(ctx)
```

gRPC adds ±10% jitter to the age, then sends `GOAWAY` so new RPCs use another
connection. Active RPCs get 30 seconds to finish. A stream still running at the
end of that window is interrupted. For long-lived streams, allow a longer grace
period or leave it unset. Both limits default to infinity. If your balancer
already distributes individual RPCs, start with those defaults.

### Detect an unresponsive peer

```go
return zerv.NewServer().
    GRPC(":50051",
        zerv.Service(pb.RegisterGreeterServer)(greeter),
        zerv.GRPCOptions(grpc.KeepaliveParams(keepalive.ServerParameters{
            Time:    2 * time.Minute,
            Timeout: 20 * time.Second,
        })),
    ).
    Run(ctx)
```

After two minutes without incoming traffic, the server sends a PING. It closes
the connection if it receives no traffic for another 20 seconds. Responsive
connections can stay open indefinitely. The defaults are 2 hours and 20 seconds.

## Control readiness

Health checks are opt-in. Attach one probe to share readiness across all gRPC
addresses and the optional HTTP handler. Set the catalog's initial state before
startup.

```go
probe := zerv.NewProbe()
name := pb.Catalog_ServiceDesc.ServiceName
if err := probe.SetServiceReady(name, false); err != nil {
    return err
}
```

Call `probe.SetServiceReady(name, connected)` when the database connection
changes. The probe accepts concurrent updates. Startup validates initial service
names. Later updates reject unknown names immediately.

The empty health target reports `SERVING` when every service is ready.
`probe.SetReady(false)` marks the whole server unavailable.
`probe.SetReady(true)` restores individual states. Readiness affects health
responses only. `probe.Handler()` returns HTTP 200 when ready and 503 otherwise.

## Listeners and shutdown

Already have a listener? Pass it to `GRPCListener`. `Run` takes ownership.

```go
return zerv.NewServer().
    GRPCListener(listener, zerv.Service(pb.RegisterGreeterServer)(greeter)).
    Run(ctx)
```

`Run` opens all listeners before accepting requests. If any bind fails, it
closes the listeners it acquired. Each server accepts one start attempt.

On cancellation or an early exit, zerv marks health targets `NOT_SERVING` and
drains workers and gRPC endpoints in parallel. It then stops HTTP endpoints in
parallel. Each phase gets 10 seconds by default. A clean shutdown returns `nil`.
On timeout, zerv closes remaining connections, including incomplete gRPC
handshakes. Use `errors.Is(err, zerv.ErrShutdownTimeout)` to detect a forced
stop.

## Examples

The [Go examples](example_test.go) cover a minimal server, an in-memory RPC, a
worker lifecycle, and a readiness transition. Run the examples with expected
output.

```sh
go test -run '^Example' -v ./...
```

## Development

Run `make check` with Go 1.27 or later, golangci-lint v2, Node.js, and
Prettier 3. The JetStream integration test runs when `nats-server` is on `PATH`.
See the [behavior specification](docs/spec/index.md) and
[contributor guide](CONTRIBUTING.md) for details.

## License

[MIT](LICENSE)
