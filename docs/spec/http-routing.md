# HTTP routing

## Purpose

Serve multiple routes and apply middleware per HTTP address.

## Global Constraints

- Each address has its own route table.
- Patterns follow the standard Go HTTP routing rules.

## Requirements

### Isolate routes

The server SHALL match requests against the routes on the requested address.

#### Request a route on another address

- **WHEN** a route exists only on the first address
- **THEN** a request for that route on the second address returns HTTP 404

### Wrap the endpoint

Middleware SHALL wrap every route on the same address in declaration order.

#### Register routes around middleware

- **WHEN** a caller declares two middleware functions between two routes
- **THEN** requests to either route enter the first middleware before the second
- **AND** requests to another address skip both

### Reject conflicting patterns

The server SHALL return a configuration error for conflicting route patterns.

#### Register the same pattern twice

- **WHEN** two handlers use the same pattern on one address
- **THEN** startup fails before opening a listener
