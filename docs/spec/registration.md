# Registration

## Purpose

Assemble application services before opening listeners.

## Global Constraints

- Each endpoint applies its options in declaration order.
- Registration callbacks run synchronously at startup before any sockets open.
- Service names are fully qualified.

## Requirements

### Isolate gRPC endpoints

Each gRPC address SHALL expose only its own application services and use its own
interceptor chains.

#### Split services across addresses

- **WHEN** two gRPC addresses expose different services
- **THEN** a call to a service on the other address returns `UNIMPLEMENTED`
- **AND** an interceptor on one address runs only for that address

### Register a group

The server SHALL expose each application service registered by a callback.

#### Share a listener

- **WHEN** a callback registers two services
- **THEN** both service names are available on the same listener

### Reject duplicates

The server SHALL reject duplicate service names on the same gRPC address.
Separate addresses SHALL allow independent registrations of the same name.

#### Register one service twice

- **WHEN** two registrations on the same address have the same service name
- **THEN** startup fails before opening a listener

#### Reuse a service name

- **WHEN** two addresses register the same service name
- **THEN** each address serves its own implementation

### Chain interceptors

The server SHALL chain unary and stream interceptors independently in the order
supplied. Each interceptor wraps the next one.

#### Extend a chain

- **WHEN** a caller supplies two interceptors and then adds a third
- **THEN** a matching RPC enters them in order and returns through them in
  reverse
- **AND** the other RPC kind uses its own chain

### Select optional APIs

The server SHALL expose health and reflection independently on request.

#### Use defaults

- **WHEN** neither API is enabled
- **THEN** both return `UNIMPLEMENTED`

#### Enable one API

- **WHEN** health alone is enabled
- **THEN** health requests succeed and reflection returns `UNIMPLEMENTED`

- **WHEN** reflection alone is enabled
- **THEN** reflection requests succeed and health returns `UNIMPLEMENTED`
