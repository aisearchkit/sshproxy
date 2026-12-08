# sshproxy 0.0.16 — SSH channel lifecycle correctness and end-to-end fault injection

sshproxy 0.0.16 fixes a lost-wakeup condition in pending SSH Channel I/O after Session invalidation, adds realistic TCP/russh/HTTP CONNECT fault-injection coverage, and consolidates standalone tests under a dedicated test tree.

## SSH channel lifecycle correctness

- Keep independent persistent Session-invalidation waiters for reads and writes. Pending I/O is now reliably woken when the owning SSH Session becomes invalid, instead of relying on a temporary notification future that could be dropped while pending.
- Preserve the existing channel half-close behavior, EOF versus CLOSE diagnostics, and read/write error classification.

## End-to-end fault-injection coverage

- Add real TCP FIN/RST tests covering bidirectional byte counts and half-close semantics.
- Exercise a real local russh client/server and verify Channel EOF, Channel Close, and Session invalidation while a channel read is pending.
- Exercise the complete HTTP CONNECT → russh Channel → mock TCP target path with immediate FIN after ClientHello, delayed FIN, RST, and TLS-record response scenarios.

## Test organization

- Move standalone subsystem tests into `src/tests/`, with dedicated HTTP and SSH Connector test subdirectories. Production modules retain only small inline tests that need private implementation access.

## Validation and operational qualification

- 170/170 application tests pass in debug and release profiles. Clippy with warnings denied, formatting, and diff checks pass.
- Fault-injection scenarios were repeatedly exercised against real local TCP and russh transports.
- This release is not a production-readiness sign-off. See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md) for outstanding environment-specific validation, soak, monitoring, and deployment rehearsal requirements.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.15...v0.0.16
