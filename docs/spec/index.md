# Behavior specification

The [glossary](../glossary.md) defines the terms used in these contracts.

## Capabilities

- [Registration](registration.md) — service registration and optional APIs.
- [HTTP routing](http-routing.md) — routes and middleware per address.
- [Workers](workers.md) — background tasks, startup, and shutdown.
- [JetStream](jetstream.md) — pull subscriptions and message acknowledgments.
- [Readiness](readiness.md) — health targets and status changes.
- [Lifecycle](lifecycle.md) — startup, listener ownership, and shutdown.

## Out of Scope

- Application RPC behavior and dependency monitoring.
- Signal handling and process exit codes.
- Application authentication policies.
