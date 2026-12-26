# Lifecycle

## Purpose

Run workers, gRPC and companion endpoints under one context.

## Global Constraints

- Each server accepts one start attempt.
- Each shutdown phase defaults to 10 seconds.

## Requirements

### Preserve TCP keepalive settings

On Linux, the server SHALL preserve the gRPC keepalive timeout on TCP sockets.

#### Set the timeout

- **WHEN** a gRPC endpoint uses a keepalive timeout of 7 seconds
- **THEN** the accepted socket has a TCP user timeout of 7000 milliseconds

#### Use the default timeout

- **WHEN** a gRPC endpoint uses the default keepalive settings
- **THEN** the accepted socket has a TCP user timeout of 20000 milliseconds

### Require a TCP address

Each TCP endpoint SHALL accept a host and port separated by a colon. An empty
host selects all available interfaces.

#### Omit the colon

- **WHEN** a caller supplies a bare port number as the address
- **THEN** startup fails

### Bind all addresses

The server SHALL open every listener before serving and close acquired listeners
if any bind fails.

#### Encounter a busy address

- **WHEN** a companion endpoint cannot bind its address
- **THEN** startup returns the bind error
- **AND** all previously opened addresses are available for reuse

### Drain workers and gRPC first

On cancellation the server SHALL drain workers and gRPC endpoints in parallel
before shutting down companion endpoints in parallel. Health subscriptions SHALL
end during shutdown.

#### Finish an active call

- **WHEN** cancellation occurs during an RPC
- **THEN** companion endpoints remain reachable while the RPC finishes
- **AND** successful shutdown returns no error

### Bound shutdown

The server SHALL force a stop and report a timeout when a shutdown phase exceeds
its limit.

#### Hold a stream open

- **WHEN** an application stream outlasts the gRPC shutdown phase
- **THEN** the server closes the connection and returns a timeout error

#### Stall a handshake

- **WHEN** a TCP client connects and withholds the HTTP/2 preface past the gRPC
  shutdown deadline
- **THEN** the server closes the connection and proceeds with HTTP shutdown
- **AND** the timeout error is returned without waiting for the handshake
  deadline
