## sshproxy 0.0.2 — Reliability and operations hardening

This release strengthens tunnel lifecycle handling, fault recovery, observability and operational validation.

### Highlights

- Graceful SIGTERM shutdown: stop accepting new connections, drain established HTTP CONNECT and SOCKS5 tunnels, and enforce a 30-second hard-exit deadline.
- Stronger SSH recovery and channel-open accounting, including bounded outstanding requests, late-response handling and latency/in-flight metrics.
- Expanded real OpenSSH and TLS fault-injection coverage: daemon restarts, active tunnel loss, Jump Host outage/recovery, `tc netem`, TLS `close_notify`, TCP FIN/RST, and 1024/2048-tunnel load.
- Low-file-descriptor exhaustion/recovery tests and real systemd service validation.
- Prometheus rule validation and an end-to-end Alertmanager webhook delivery smoke test.
- New SOCKS5 soak harness reporting throughput, RTT, CPU, RSS and FD usage.
- Updated development/agent guidance, issue and PR templates, deployment instructions and production-readiness acceptance documentation.

### Build artifacts

Prebuilt archives are provided for Linux (x86_64 and aarch64, GNU and musl), macOS (Intel and Apple Silicon), and Windows (x86_64). Each archive has a matching `.sha256` checksum file.

### Production readiness

The automated and local integration checks are not a substitute for a production-equivalent 6–24 hour soak, production throughput/latency SLO acceptance, or validation of the deployment's real alert receiver. This release does not claim Production Ready. See [PRODUCTION_READINESS.md](https://github.com/aisearchkit/sshproxy/blob/v0.0.2/PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.1...v0.0.2
