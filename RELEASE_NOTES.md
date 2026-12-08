# sshproxy 0.0.17 — SSH private-network health monitoring and directional tunnel diagnostics

sshproxy 0.0.17 adds optional SSH-side private-network reachability monitoring and makes tunnel I/O failures more precise about where an error was observed. It preserves existing proxy forwarding, half-close, reconnect and shutdown behavior.

## SSH and private-network health monitoring

- Add an optional TCP probe through the SSH server to a stable private-network endpoint, independent of SSH keepalives.
- Report SSH-down, unknown/transient, private-path reachable/unavailable, SSH-server rejection and local probe-error states. Configure probe interval, timeout and consecutive-failure threshold.
- Export probe status and success/failure counters through Prometheus. Health probes use the normal channel-open lifecycle and pending-open protections without polluting business channel-open metrics or triggering SSH reconnects.
- Annotate business destination `ConnectFailed` errors with independent probe context while documenting the limits of the generic RFC 4254 failure reason.

## Directional tunnel diagnostics

- Attribute `ConnectionReset` to the observed client-side or SSH-channel read/write operation rather than generically blaming the destination or an intermediate network device.
- When one direction has already sent EOF, explicitly report that the later I/O failure occurred after that half-close.
- Preserve the existing bidirectional copy, byte accounting, TCP half-close and reset-handling behavior.

## Validation

- 182/182 application tests pass.
- Clippy with warnings denied, formatting and diff checks pass.
- Real russh/TCP health-probe integration tests cover private-target reachability, path failure while the SSH Session remains up, and SSH forwarding-policy rejection.
- Regression tests cover all four reset direction/operation combinations and the upstream-EOF-then-client-reset diagnostic.
- This release is not a production-readiness sign-off. See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md) for outstanding environment-specific validation, soak, monitoring and deployment rehearsal requirements.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.16...v0.0.17
