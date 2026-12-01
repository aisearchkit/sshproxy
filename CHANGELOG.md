# Changelog

All notable changes to this project are documented in this file.

## [0.0.8] — protocol-scoped timeout configuration (2026-12-01)

### Configuration
- Remove the shared `proxy.request_timeout` setting and all fallback behavior. Scope HTTP timeouts under `proxy.http` (`upstream_handshake_timeout`, `request_body_timeout`, `response_header_timeout`) and SOCKS5 negotiation under `proxy.socks5.negotiation_timeout`; retain `proxy.connect_timeout` solely for SSH channel opening.
- Set independent defaults: HTTP upstream handshake 10s, request-body forwarding 60s, response-header wait 10s, SOCKS5 negotiation 10s, and SSH channel open 10s. Existing configurations using `proxy.request_timeout` must be updated.

### Tests
- Verify per-protocol timeout parsing and rejection of the removed shared timeout key.

## [0.0.7] — separate HTTP upload and response deadlines (2026-12-01)

### HTTP proxy
- Separate request-body forwarding and upstream response-header wait deadlines; preserve `request_timeout` as the backwards-compatible fallback.
- Track request-body completion through the upstream transport flush without buffering the request body; keep response bodies streamed.
- Report upload/body-forwarding timeouts separately from upstream response-header timeouts. No automatic retry is performed when a response timeout leaves a non-idempotent request outcome unknown.

### Tests
- Verify independent timeout configuration and that a delayed upstream response is allowed its own deadline after the request body has been flushed.

## [0.0.6] — clearer tunnel half-close diagnostics (2026-12-01)

### Diagnostics
- Clarify successful tunnel completion logs by reporting the first half-close direction instead of the potentially alarming phrase `first EOF`; retain explicit EOF context on I/O-error records.

## [Unreleased]

### HTTP proxy
- Separate HTTP request-body forwarding and upstream response-header wait deadlines; preserve `request_timeout` as the backwards-compatible fallback, and identify which phase timed out.
- Track request-body completion through the upstream writer flush without buffering the body; keep response bodies streamed as before.

### Tests
- Verify that a slow upload followed by a delayed upstream response succeeds when each phase is within its own timeout, even when combined elapsed time exceeds the response timeout.
- Verify independent HTTP request-body and response timeout configuration parsing.

### Diagnostics
- Add `--log-file` for persistent, daily-rotated UTC log files while preserving stderr/UI output; file writes use a background worker and retain `RUST_LOG` filtering.
- Accept `--noui` as an alias for `--no-ui`.

### Reliability
- Balance channel-open in-flight metrics on detached-task panic/cancellation with an RAII guard; classify task termination separately from SSH session loss and avoid waiting for a replacement generation when no session failure was established.

### Tests
- Cover channel-open metric guard normal completion and abnormal-drop accounting.

### Diagnostics
- Add request-correlated russh 0.65.4 Session diagnostics for channel-open sender-capacity wait, ordinary-queue residence time, pending-data gate state, queued channel count/bytes, ordinary/priority/inbound-channel queue depths, peer-window exhaustion, and bounded channel-data queue waits. The patch preserves the existing scheduling and flow-control behavior.

### Tests
- Add real-OpenSSH channel-open scheduling regression coverage while one or multiple channels carry sustained bidirectional traffic, including a non-reading destination that forces TCP backpressure. Report P50/P95/P99/max open latency and compare against an idle baseline.

## [0.0.5] — SSH channel close correctness and tunnel diagnostics (2026-12-01)

### Reliability
- Treat an SSH `CHANNEL_CLOSE` received without a preceding `CHANNEL_EOF` as terminal read-side EOF; prevent channel readers from remaining pending and self-waking after the peer has closed the channel.

### Diagnostics
- Record the direction and exact I/O operation (read, write, flush, or shutdown) when an established tunnel fails, so client-side and upstream-side copy failures can be distinguished without changing forwarding behavior.

### Tests
- Add a focused russh `ChannelRx` regression test for standalone `CHANNEL_CLOSE`, retaining explicit `CHANNEL_EOF` coverage.
- Verify directional read/write/flush/shutdown error attribution while preserving partial byte counts, half-close behavior, and full-duplex backpressure.

## [0.0.4] — persistent diagnostic logging (2026-12-01)

### Reliability
- Update process-memory metrics for the `sysinfo 0.40` fallible system initialization API, restoring CI and keeping metrics collection best-effort when initialization fails.

### Diagnostics
- Add `--log-file <FILE>` to persist the existing formatted logs while retaining stderr/UI output and `RUST_LOG` filtering.
- Rotate log files daily in UTC and append to the current day's file across process restarts.
- Use a bounded, lossy background logging worker so file I/O does not block proxy tasks; report dropped-line counts at shutdown and drain the worker on graceful shutdown.
- Accept `--noui` as an alias for `--no-ui`.

### Validation
- Add tests for daily log-file creation/flush, invalid log paths, and CLI argument compatibility.

This release adds diagnostics only; it does not change SSH Session scheduling, channel flow control, or tunnel behavior. It does not claim Production Ready; see [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).

## [0.0.3] — request tracing and connection diagnostics (2026-11-30)

### Diagnostics
- Add process-wide per-request trace IDs across SOCKS5, HTTP forward/CONNECT, SSH channel-open, late-response cleanup, and tunnel termination logs.
- Report slow (>=500 ms) SSH channel opens at info level with separate russh round-trip, connector, and end-to-end request timings; retain fast-success detail at debug level.
- Record HTTP CONNECT client-upgrade wait and SOCKS5 negotiation timing to distinguish proxy protocol delays from SSH channel-open delays.
- Document trace-based incident analysis and the limits of interpreting SSH channel-open latency.

## [0.0.2] — reliability and operations hardening (2026-11-30)

### Added
- Add low-`RLIMIT_NOFILE` exhaustion and recovery coverage, including recovery after `EMFILE` without a process crash or accept-loop busy spin.
- Add graceful shutdown coverage for active HTTP CONNECT and SOCKS5 tunnels, including the 30-second hard-exit deadline.
- Add real systemd runtime checks for service startup, health/readiness, metrics, journald output and clean SIGTERM handling.
- Validate production Prometheus rules with `promtool` and exercise Prometheus-to-Alertmanager webhook delivery.
- Add a configurable SOCKS5 soak harness reporting throughput, RTT, CPU, RSS, file descriptors and machine-readable JSON results.
- Add end-to-end TLS-over-SOCKS5/SSH tests for payload integrity, concurrent tunnels, bidirectional `close_notify`, TCP FIN without `close_notify`, and TCP RST.
- Add network fault injection with `tc netem`, repeated SSH daemon restarts, Jump Host outage/recovery, and two-hop forwarding and host-key rejection coverage.
- Add SSH channel-open latency, in-flight, timeout, late-response and outcome metrics.
- Raise the bounded outstanding SSH channel-open limit to 4096 after 2048-tunnel load testing exposed the previous limit; the limit remains finite.
- Add contributor and agent development guidance, protocol testing skills, issue/PR templates, and production-readiness acceptance documentation.

### Reliability
- Release per-destination in-flight slots when cancelled recovery probes finish; use ownership tokens to prevent stale completions from clearing newer poison records.
- Subscribe safely to SSH generation notifications and retry only after a replacement session is available.
- Preserve timed-out SSH channel-open state until every outstanding open completes, preventing late responses from unblocking unrelated requests.
- Stop accepting new HTTP, SOCKS5 and metrics connections when shutdown begins; allow established tunnels to drain before enforcing the 30-second process-exit deadline.
- Return a successful exit status for handled SIGTERM so systemd records intentional service stops correctly.
- Add full-duplex backpressure and half-close regression coverage across copy-buffer sizes from 1 byte through 32 KiB.
- Cover upstream connection failures, early client disconnects, bidirectional transfer and half-close behavior for HTTP CONNECT and SOCKS5.

### Diagnostics and operations
- Distinguish SSH-session invalidation from peer/network resets, unexpected EOF, broken pipe and short upstream-first closes that can explain TLS `UNEXPECTED_EOF` reports.
- Validate all seven production Prometheus alert rules and exercise delivery to a local Alertmanager webhook.
- Validate the hardened systemd service under a real systemd manager, including health, readiness, metrics and clean SIGTERM stop.
- Add deployment, rollback, monitoring and production-readiness guidance.

**Validation note:** automated and local integration tests do not replace a production-equivalent 6–24 hour soak, production SLO acceptance, or verification of the deployment's real alert receiver. See `PRODUCTION_READINESS.md`; this release does not claim Production Ready.

## [0.0.1] — initial public release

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
