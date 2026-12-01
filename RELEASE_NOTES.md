# sshproxy 0.0.6 — clearer tunnel half-close diagnostics

This release makes successful tunnel shutdown logs easier to interpret without changing tunnel behavior.

### Diagnostics

- Report which direction half-closed first on successful tunnel completion, rather than presenting the normal EOF observation as a potentially alarming `first EOF`.
- Use `upstream half-closed first` for the upstream-first completion case.
- Retain the first-EOF direction in I/O-error records, explicitly phrased as `first EOF observed from`, so failure diagnostics keep their context.

This is a logging-only change. It does not alter TCP half-close propagation, full-duplex copying, SSH channel handling, flow control, Session scheduling, or reconnect behavior. It does not claim Production Ready; see [PRODUCTION_READINESS.md](https://github.com/aisearchkit/sshproxy/blob/v0.0.6/PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.5...v0.0.6
