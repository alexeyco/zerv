# Agent guide

Keep user-facing usage in [README.md](README.md), contribution guidance in
[CONTRIBUTING.md](CONTRIBUTING.md), and observable behavior in
[docs/spec/](docs/spec/index.md).

## Working in this repository

- Inspect the working tree before editing and preserve existing changes.
- Write code, comments, and documentation in English. Use external Go test
  packages. Keep examples in `example_test.go` and check their output when they
  can run without external services.
- Keep health and reflection independent and opt-in. Test their availability
  through gRPC clients. Exercise listener ownership and shutdown with real
  connections.
- Treat exported APIs as compatibility contracts. Update the relevant
  specification and tests with each behavior change. Use the
  [glossary](docs/glossary.md) for specification terms.

## Checks

Run `make check` before reporting a change as verified. It runs tests, the race
detector, build, lint, formatting, and specification checks. The integration
tests bind ephemeral loopback ports. Use `make help` to list targets.

## Git boundaries

Stage, commit, push, tag, or open a pull request only on explicit request.
Report the checks that ran and their results.
