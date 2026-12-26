# Readiness

## Purpose

Report readiness for individual services and the server as a whole.

## Global Constraints

- Readiness affects health responses only.
- Each application service starts ready unless the caller overrides its state.
- The caller supplies dependency status, including broker connectivity.

## Requirements

### Attach a probe

The server SHALL use the probe's initial states when it starts and reject a
probe already attached to another server.

#### Set an initial state

- **WHEN** a caller marks a service unavailable before attaching the probe
- **THEN** the first health check for that service reports `NOT_SERVING`

#### Reuse a probe

- **WHEN** a second server starts with the same probe
- **THEN** startup fails before opening a listener

#### Retry after a bind failure

- **WHEN** a listener fails to open after the probe has been validated
- **THEN** the caller can attach the probe to a new server

### Expose HTTP readiness

The HTTP readiness handler SHALL report aggregate health even without a gRPC
endpoint.

#### Check a worker

- **WHEN** a worker is running and the probe is ready
- **THEN** the handler returns HTTP 200
- **AND** before startup, during shutdown, or while unavailable it returns HTTP
  503

### Share readiness

The probe SHALL report aggregate health across all gRPC addresses on the server.

#### Lose a remote dependency

- **WHEN** a service on a second address becomes unavailable
- **THEN** the aggregate health target on the first address reports
  `NOT_SERVING`

### Report aggregate health

The server SHALL report aggregate health as `SERVING` only when all application
services and the server are ready.

#### Lose a dependency

- **WHEN** one of two services becomes unavailable
- **THEN** its status and aggregate health become `NOT_SERVING`
- **AND** the other service remains `SERVING`

### Preserve service states

The server SHALL retain individual states across changes to server readiness.

#### Restore readiness

- **WHEN** the server becomes unavailable and then ready again
- **THEN** each service reports its own readiness

### Reject unknown targets

The server SHALL reject updates for unknown service names.

#### Misspell a name before startup

- **WHEN** a probe has an initial state for an unknown service name
- **THEN** startup fails before opening a listener

#### Misspell a name after startup

- **WHEN** a readiness update names an unknown service
- **THEN** the update returns an error
- **AND** a health check for that name returns `NOT_FOUND`
