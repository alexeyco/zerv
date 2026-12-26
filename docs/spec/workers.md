# Workers

## Purpose

Run background tasks with optional network endpoints.

## Global Constraints

- Worker names are unique within a server.
- Workers cooperate with cancellation.
- Custom workers own their message settlement and retry policies.

## Requirements

### Run without listeners

The server SHALL support workers without a gRPC or HTTP endpoint.

#### Run a single worker

- **WHEN** a server has one worker and no listeners
- **THEN** the worker runs until cancellation or failure

### Start in order

The server SHALL run setup callbacks in declaration order before starting the
workers. If setup fails, it SHALL release earlier workers in reverse order.

#### Fail a subscription

- **WHEN** the third setup callback fails
- **THEN** the second and first cleanup callbacks run in that order
- **AND** the server closes acquired listeners and returns the setup error

### Propagate a worker exit

The server SHALL initiate shutdown if a worker returns before cancellation.

#### Lose a worker

- **WHEN** a worker returns an error
- **THEN** the server cancels its peers and returns the error with the worker
  name

#### Exit without an error

- **WHEN** a worker returns successfully before cancellation
- **THEN** the server reports an unexpected exit with the worker name

### Finish outstanding work

The server SHALL cancel workers and wait for them during the first shutdown
phase. Cleanup SHALL run after the corresponding worker returns.

#### Finish a delivery

- **WHEN** a worker finishes its current delivery within the shutdown phase
- **THEN** HTTP remains available while the worker finishes
- **AND** successful shutdown returns no error

#### Report a concurrent failure

- **WHEN** a worker returns both cancellation and a cleanup failure
- **THEN** the server returns both causes with the worker name

#### Exceed the deadline

- **WHEN** a worker is still running at the deadline
- **THEN** the server reports a timeout with the worker name
- **AND** cleanup waits for the worker to return
