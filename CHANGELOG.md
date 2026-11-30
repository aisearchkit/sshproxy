## [Unreleased]

### Added
- Add low-`RLIMIT_NOFILE` exhaustion/recovery tests, real HTTP CONNECT and SOCKS5 SIGTERM drain plus 30-second hard-exit tests, systemd runtime smoke tests, Prometheus rule validation and Alertmanager webhook delivery tests, and a configurable sustained SOCKS5 soak/report harness.
- Stop HTTP, SOCKS5 and metrics listeners immediately on shutdown while existing tunnels drain; return success for handled SIGTERM so systemd records intentional stops as clean.
- Instrument SSH channel-open submission/round-trip time, per-destination in-flight count, outstanding gauge, timeouts, late responses, outcomes and Prometheus latency histogram buckets.
- Add real TLS-over-SOCKS5/SSH integration coverage for exact 1 KiB/64 KiB/1 MiB payloads, 24 concurrent TLS tunnels, bidirectional close_notify, TCP FIN without close_notify and TCP RST.
- Inject loopback delay/jitter/packet loss with `tc netem`; exercise active tunnels through three repeated SSH daemon restart cycles and a separate active Jump Host outage/recovery.
- Raise the bounded outstanding SSH channel-open limit from 1024 to 4096 after real 2048-tunnel load exposed the previous cap; the higher cap remains finite.
- Real OpenSSH fault injection for 32 active tunnels during abrupt sshd loss, automatic reconnect, and 1024/2048 simultaneous tunnel load with peak FD/RSS sampling.
- A disposable OpenSSH integration harness in CI covering public-key authentication, pinned host keys, direct SOCKS5 forwarding, repeated sshd restart/reconnect with FD checks, active Jump Host loss/recovery, TLS fault cases under `tc netem`, two-hop jump-host forwarding, target and jump-host key-mismatch rejection, and unauthorized client-key rejection. CI installs `iproute2`; the harness reports an explicit skip if the runner lacks network-administration capability.
- Production readiness acceptance matrix covering security, fault recovery, capacity, real OpenSSH integration, operations, and release verification.
- Dependency audit now rejects all known vulnerabilities and unreviewed RustSec warnings while checking the wasm32-only `chrono` exception against every native release target. Added overflow/boundary tests for the aggregate tunnel-buffer memory guard, a cross-protocol shared-connection-limit/permit-release regression test, process-level SIGINT/SIGTERM drain smoke tests, liveness/readiness endpoints, Prometheus alert rules, a hardened systemd unit, deployment/rollback guidance, a concurrent SOCKS5 load-test harness, systemd deployment and Prometheus alert examples, and Dependabot update checks.

# Changelog

## Unreleased

## 0.0.2 — reliability and operations hardening (2026-11-30)

### Added
- Add low-`RLIMIT_NOFILE` exhaustion/recovery tests, real HTTP CONNECT and SOCKS5 SIGTERM drain plus 30-second hard-exit tests, systemd runtime smoke tests, Prometheus rule validation and Alertmanager webhook delivery tests, and a configurable sustained SOCKS5 soak/report harness.
- Instrument SSH channel-open submission/round-trip time, per-destination in-flight count, outstanding gauge, timeouts, late responses, outcomes and Prometheus latency histogram buckets.
- Add real TLS-over-SOCKS5/SSH integration coverage for exact 1 KiB/64 KiB/1 MiB payloads, 24 concurrent TLS tunnels, bidirectional close_notify, TCP FIN without close_notify and TCP RST.
- Inject loopback delay/jitter/packet loss with `tc netem`; exercise active tunnels through repeated SSH daemon restart cycles and Jump Host outage/recovery.
- Add real OpenSSH coverage for abrupt sshd loss, automatic reconnect, 1024/2048 simultaneous tunnels, low-FD recovery, and systemd/Prometheus operational checks.

### Reliability

- Recovery probes for temporarily blocked destinations now release their in-flight slot when a client request is cancelled. Probe ownership tokens prevent stale completions from clearing a newer poison record.
- SSH recovery waits now subscribe safely to generation notifications and only retry on a replacement session, preventing missed wakeups and repeated channel-open attempts against a dead session.
- Preserve per-destination timed-out SSH channel-open state until every outstanding open has completed, preventing a late response from unblocking unrelated timed-out requests.
- Stop accepting new HTTP, SOCKS5 and metrics connections as soon as shutdown begins; retain established tunnels during graceful drain and enforce the 30-second hard process-exit deadline.
- Return a successful exit status for handled SIGTERM so systemd records intentional service stops correctly.
- Added full-duplex backpressure regression coverage across 1-byte through 32 KiB copy buffers, with large payloads and half-close in both directions.
- Added live SOCKS5 and HTTP CONNECT regression coverage for upstream connection failures, early client disconnect, bidirectional transfer, and clean half-close handling.

### Diagnostics and operations

- Add contributor/agent guidance, protocol testing and issue-triage skills, and structured GitHub issue/PR templates; remove the obsolete Copilot-specific instructions file.
- Validate all seven production Prometheus alert rules with `promtool`; exercise Prometheus-to-Alertmanager delivery to a local webhook.
- Validate the hardened systemd service under a real systemd manager, including health/readiness/metrics and clean SIGTERM stop.
- Add a sustained SOCKS5 soak tool reporting throughput, RTT, CPU, RSS, FD usage and machine-readable JSON results.

**Validation note:** automated and local integration tests do not replace a production-equivalent 6–24 hour soak, production SLO acceptance, or verification of the deployment's real alert receiver. See `PRODUCTION_READINESS.md`; this release does not claim Production Ready.

## 0.0.1 — initial public release

### Breaking changes

- The Cargo package and executable are now named `sshproxy` (previously `jumpssh`). Update service units, scripts, monitoring labels and installation commands.
- `ssh.server_public_key_file` is now required. When using `ssh.jump`, `ssh.jump.server_public_key_file` is also required. Unpinned SSH host keys are rejected.
- Proxy and metrics listeners must bind to loopback unless `proxy.allow_unauthenticated_remote: true` is explicitly configured. That option does not add authentication; use it only behind a restrictive firewall/private network.
- Unknown configuration keys and invalid/empty SSH algorithm lists are rejected instead of silently ignored.
- Keepalive and reconnect backoff values are validated; disabled keepalives and unsafe backoff bounds are rejected.

### Reliability and performance

- Added a shared connection semaphore (default 1024), a 512 MiB aggregate tunnel-buffer budget and a hard cap on outstanding SSH channel-open requests.
- Added bounded task lifetimes, accept-error backoff, coordinated SIGINT/SIGTERM shutdown and a 30-second graceful-drain deadline.
- CONNECT/SOCKS5 forwarding now preserves and records half-close direction, byte counts in both directions and partial byte counts on I/O failure.
- SSH channel close handshakes are time-bounded; close errors are no longer silently discarded.
- HTTP header parsing has explicit size/read-time limits, `Connection`-nominated hop-by-hop headers are stripped, and the absolute request-target authority controls `Host`.
- SSH host-key pins are mandatory for both target and jump hosts.

### Diagnostics and dependencies

- Tunnel diagnostics distinguish typed SSH-session invalidation from peer/network resets, unexpected EOF, broken pipe and short upstream-first closes that can explain TLS `UNEXPECTED_EOF` reports.
- Upgraded `russh` to 0.65.4, fixing the audited agent-server issue and moving RSA to a patched stable release.
- Replaced local-time logging with unambiguous UTC timestamps.
- Added dependency auditing to CI/release checks. The only ignored advisory is the unmaintained `chrono` crate retained as a wasm32-only transitive dependency of `russh-util`; it is not in the native Linux/macOS/Windows build graph.

### Migration

1. Rename invocations and service binaries from `jumpssh` to `sshproxy`.
2. Add verified SSH host-key files for the target and any jump host.
3. Keep proxy/metrics listeners on `127.0.0.1`/`::1`, or explicitly opt into unauthenticated remote binding only when protected by network controls.
4. Review the new minimal config generated by `sshproxy init`; advanced options remain in `CONFIGURATION.md`.
