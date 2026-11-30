## sshproxy 0.0.3 — Request tracing and connection diagnostics

This release makes individual proxy requests traceable across protocol handling, SSH channel establishment, and tunnel teardown, so slow or failed connections can be diagnosed from correlated logs rather than timestamps alone.

### Highlights

- Assign a process-wide `trace=<id>` to each HTTP forward, HTTP CONNECT, and SOCKS5 request. The same ID follows the request into SSH channel-open work and tunnel completion/error logs.
- Log slow SSH channel opens (500 ms or longer) at info level, with separate connector-admission, russh round-trip, connector-total, and end-to-end request timings. Fast successful opens remain debug-level to avoid normal log noise.
- Make late channel-open confirmations/rejections after caller timeout visible and explicitly report orphan-channel cleanup.
- Record SOCKS5 negotiation and HTTP CONNECT client-upgrade wait durations, alongside tunnel lifetime, bidirectional byte counts, first EOF direction, and I/O errors.
- Document a trace-based incident investigation workflow and explain which timing boundaries require packet capture on the SSH server to narrow further.

### Validation

The merged change passed GitHub CI, including formatting, Clippy, unit tests, dependency audit, graceful-shutdown and systemd checks, Prometheus/Alertmanager smoke tests, and real OpenSSH/TLS/network-fault/low-FD/reconnect/1024-and-2048-tunnel integration tests.

These checks improve observability but do not replace a production-equivalent 6–24 hour soak, production throughput/latency SLO acceptance, or verification of the deployment's real alert receiver. This release does not claim Production Ready. See [PRODUCTION_READINESS.md](https://github.com/aisearchkit/sshproxy/blob/v0.0.3/PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.2...v0.0.3
