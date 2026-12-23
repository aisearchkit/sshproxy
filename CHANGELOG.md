# Changelog

## [0.0.25] — Improved long-running soak diagnostics (2026-12-23)

- Extend SOCKS5 soak failure reports with per-worker index, failure phase, elapsed time, last successful round trip, completed round trips, and directional byte counters.
- Make intermittent soak failures actionable without changing proxy runtime behavior or traffic handling.

## [0.0.24] — Multiplexed SSH rekey stability and throughput validation (2026-12-22)

- Fix russh rekey buffering for multiplexed sessions: account for per-channel receive windows while enforcing a hard 512 MiB pending-packet ceiling.
- Add actionable diagnostics when the session pending-packet budget is exceeded.
- Add a real SSH-backed 1/10/100 MiB bidirectional SOCKS5 throughput benchmark with payload verification and process CPU/RSS/FD sampling.
- Add a 45-second OpenSSH rekey/backpressure integration soak with 32 concurrent channels.

## Unreleased

- Improve long-running SOCKS5 soak diagnostics with per-worker failure phase, elapsed time, last successful round trip, and transfer counters.

All notable changes to this project are documented in this file.

## [0.0.23] — Reliable interactive diagnostics and release hardening (2026-12-21)

### Debugging and packet capture

- Keep the `D` shortcut scoped to temporary DEBUG logging when `RUST_LOG` is unset; an explicit environment filter remains authoritative and is explained in the dashboard instead of implying that DEBUG was enabled.
- Buffer PCAP writes to reduce per-packet disk I/O on proxy runtime tasks, and flush plus sync the file when capture stops. Report finalization failures rather than claiming a failed sync was saved.
- Remove a partially created capture file if writing its PCAP global header fails, and distinguish size-limit stops from write failures in the dashboard.
- Allocate a stable synthetic source IP/port pair per trace ID, avoiding the previous 20,000-port modulo collision that could merge unrelated TCP streams in long captures.
- Add regression tests for distinct TCP flow identities and valid IPv4/TCP checksums.

### Validation

- `cargo fmt --all -- --check`
- `cargo test --all-targets --all-features --locked`
- `cargo clippy --all-targets --all-features --locked -- -D warnings`
- Locked optimized release build and native runtime smoke

## [0.0.22] — Compact dashboard events and aligned columns (2026-12-13)

### Terminal dashboard

- Align dashboard metric columns with fixed-width fields so changing counter values do not shift adjacent columns.
- Compact recent connection events to show clock time, protocol, destination and SSH channel setup duration without repeating the full date, logger severity and module path.
- Preserve full-detail records in `--log-file`; only the on-screen event presentation is shortened.

### Validation

- Formatting, all-target/all-feature tests, Clippy with warnings denied, locked release build and native runtime smoke.

## [0.0.20] — Case-insensitive size units (2026-12-11)

### Configuration compatibility

- Accept lowercase and uppercase binary size suffixes (`k`/`K`, `m`/`M`, `g`/`G`) consistently for SSH channel windows, packet sizes and proxy buffers. Existing uppercase configurations remain unchanged; values such as `window_size: 128k` now parse as expected.
- Add regression coverage for lowercase suffixes, plain byte counts, invalid suffixes and overflow.

## [0.0.19] — SSH channel cleanup, bounded capacity and backpressure safety (2026-12-11)

### Capacity and resource admission

- Include the SSH channel receive window and per-channel/task state in the conservative per-tunnel memory admission estimate, with the shared Jump Host channel window accounted for once.
- Reduce the default SSH channel window to 128 KiB so the default 1024-tunnel configuration fits the 512 MiB admission budget; oversized custom configurations are rejected or admit fewer connections.
- On Linux, cap accepted proxy connections using the soft `RLIMIT_NOFILE` with a 32-descriptor reserve, and recover capacity after clients release descriptors.
- Reject SSH `max_packet_size` values above the russh transport limit rather than allowing invalid values to reach the runtime.

### SSH channel and Session lifecycle

- Track asynchronous SSH channel-close work, bound individual close operations, expose in-flight/completed/error/timeout metrics, and wait for tracked close work before disconnecting SSH during shutdown.
- Drain bytes already queued by russh before surfacing Session invalidation, preserving data accepted before the invalidation boundary.
- Add real russh regression coverage for queued-data/invalidation ordering and strengthen shutdown assertions for channel-close completion.

### Backpressure, dependency audit and validation

- Extend the SOCKS5 soak harness with deliberate non-reading-client backpressure/recovery cycles and an optional sampled RSS ceiling.
- Update `p521` to 0.14.1 and keep the dependency audit scoped to the remaining wasm32-only `chrono` maintenance notice, which is absent from native release target graphs.
- Add isolated release-mode baselines for global byte counters, destination-tracker mutex operations and russh channel-adapter construction. No speculative hot-path redesign was made without repeatable before/after evidence.
- Increase application coverage to 194 passing tests; all-feature Clippy, formatting, dependency audit, release build, checksum tooling and deployment transaction tests pass.
- Real OpenSSH integration passed, including 1024/2048 concurrent tunnels, low-FD admission/recovery, direct and Jump Host recovery, TLS FIN/RST, and channel-open responsiveness under bulk traffic and forced backpressure.
- Real OpenSSH shutdown passed with 16 active tunnels and 48 deliberate 1 MiB backpressure/recovery cycles; channel-close and Session accounting completed before SSH disconnect.
- The short backpressure smoke is not a substitute for a production-equivalent 6/24-hour soak. Production acceptance remains open pending representative deployment measurements and operator sign-off.

## [0.0.18] — SSH open retry recovery and tunnel close timelines (2026-12-10)

### Repository structure and maintainability

- Split the strict configuration implementation into focused duration/size parsing, proxy schema/default resolution, SSH schema/tuning and path-expansion modules while preserving the `crate::config` facade and existing YAML behavior.
- Group tunnel regression tests by copy semantics, half-close behavior, real TCP FIN/RST lifecycle and standalone benchmark purpose.
- Add maintained architecture/ownership and test-strategy documents with request lifecycle, module boundaries, test layers and evidence rules; update development and production-readiness references.

### Browser retry recovery

- When a channel-open attempt times out locally but remains unanswered by the SSH server, later requests to the same destination now wait for that pending attempt to receive an answer or be released with its Session instead of failing immediately with `Suspended`.
- After the earlier attempt is no longer pending, the waiting request submits its own channel-open. It does not enqueue overlapping requests while the server may still be processing the unanswered open.
- Bound the wait by the existing channel-open timeout and overall setup deadline; a permanently unanswered open still times out rather than holding requests indefinitely.
- Add regression tests for late answers, Session teardown release and deadline expiry.
- Refresh the lockfile to current compatible, non-yanked releases of `ecdsa`, `serde`, `serde_core`, `serde_derive` and `pin-project-lite`, keeping the dependency audit strict.

### Tunnel close timelines

- Record elapsed times for client/upstream EOF observation and propagation, plus the first tunnel I/O error.
- Include the timeline in connection-close, short/no-reply and tunnel I/O diagnostics to distinguish a peer EOF from a later reset or other I/O failure.
- Extend real TCP FIN/RST tests to verify EOF ordering, post-EOF reset classification and upstream cleanup.

### Validation

- 187 application tests passed; 1 test ignored.
- Clippy with warnings denied, formatting, all-target/all-feature tests and vendored russh channel lifecycle regressions passed.
- Release checksum tooling tests passed (4/4); transactional deployment/rollback tests passed (11/11); local Markdown links, workflow action pins and Python/Bash harness syntax checks passed.
- Real OpenSSH integration passed, including security/log redaction, injected post-confirmation panic recovery, late channel-open cleanup, FD exhaustion/recovery, TLS FIN/RST, channel-open-under-load, and 1024/2048 concurrent tunnels with zero failures.
- Real OpenSSH shutdown/soak, SIGINT/SIGTERM drain, systemd lifecycle and Prometheus/Alertmanager webhook delivery tests passed.
- Native Linux release binary smoke passed. The browser retry behavior still requires runtime verification through the user's actual browser, SSH server and aTrustVPN path; this release does not claim to resolve unrelated remote destination refusals or upstream EOFs.

## [0.0.17] — SSH private-network health monitoring and directional tunnel diagnostics (2026-12-08)

- Add an optional SSH-side TCP probe to a stable private-network service, independent of SSH keepalive. Track SSH down, private-path reachable/unavailable, unknown, SSH-server rejection and local probe-error states with configurable interval, timeout and consecutive-failure threshold.
- Export probe state and success/failure counters through Prometheus metrics. Health probes share the normal channel-open lifecycle but do not pollute business channel-open latency/outcome metrics; a probe failure never triggers SSH reconnection.
- Annotate destination `ConnectFailed` errors with independent probe context, while preserving the RFC 4254 limitation that the server's generic failure code cannot prove whether the target refused the connection or destination-side routing/DNS failed.
- Keep probe channel opens under the existing pending-open accounting, timeout, cancellation and late-channel cleanup path. A pending business request to the same probe endpoint is treated as inconclusive rather than a failed health probe.
- Attribute tunnel I/O reset diagnostics to the observed client/SSH-channel read or write operation, and explain when an error follows an already-observed half-close. Preserve the existing bidirectional copy and TCP half-close behavior.

## [0.0.16] — SSH channel invalidation and end-to-end fault injection (2026-12-08)

### SSH channel lifecycle correctness

- Keep persistent, independent Session-invalidation waiters for ChannelConn reads and writes. This prevents a temporary `watch::Receiver::changed()` future from being dropped while pending and losing the wakeup needed to interrupt blocked channel I/O after Session invalidation.
- Preserve independent read/write wakers and existing half-close, EOF/Close attribution, and error classification semantics.

### End-to-end fault-injection coverage

- Add real TCP FIN/RST tests, including half-close behavior, byte preservation, and reset classification.
- Add a real local russh client/server test harness for SSH Channel EOF, Channel Close, and pending-read interruption on Session invalidation.
- Exercise HTTP CONNECT through a real russh Channel to a controllable TCP target, covering immediate FIN after ClientHello, delayed FIN, target RST, and TLS-record response passthrough.

### Test organization

- Consolidate standalone tests under `src/tests/`, grouped by subsystem, instead of creating test-only directories alongside production modules.
- Keep small tests that require direct access to module-private implementation details inline.

### Validation

- 170/170 application tests pass in debug and release profiles.
- Clippy with warnings denied, formatting, and diff checks pass.
- End-to-end FIN/RST/TLS-record scenarios passed repeated fault-injection runs.

## [0.0.15] — lifecycle and diagnostics refactoring (2026-12-06)

### Logging improvements

- Describe normal tunnel half-closes as the client or upstream finishing its send direction, rather than foregrounding the low-level EOF event.
- Emit successful tunnel-completion summaries at TRACE, so RUST_LOG=debug focuses on actionable diagnostics instead of routine connection endings.
- Keep no-reply closures, suspicious short upstream responses, resets, and other tunnel I/O failures distinguishable and visible at their existing diagnostic levels; do not change tunnel or half-close behavior.

### Runtime and metrics

- Reuse the process metrics collector between Prometheus scrapes and refresh only the current process RSS.
- Clone the poisoned-destination metrics callback under its registration lock, then invoke it after releasing the lock to avoid calling connector code while holding an internal metrics lock.
- Share the shutdown drain sequence between signal-driven shutdown and unexpected listener exit while retaining the existing 30-second hard deadline and exit policies.

### Proxy listener lifecycle

- Extract the common HTTP/SOCKS5 TCP accept loop, connection-limit admission, task supervision, accept-error backoff, and graceful listener drain into `proxy_listener.rs`.
- Keep HTTP CONNECT/Forward and SOCKS5 protocol handling separate; preserve HTTP upgrade task tracking and permit ownership.
- Add regression tests for shared listener shutdown draining and aggregate connection-limit admission.

### Connection reporting

- Encapsulate the repeated per-destination failure/backoff state operations in an independent tracker without merging failure classes or changing their rate limits.
- Make the short-upstream-response warning heuristic explicit and test its byte/time boundaries.

### Validation

- Add regression coverage for reentrant poisoned-destination metrics callbacks and the shared proxy listener lifecycle.
- Preserve existing protocol, SSH admission, Session lifecycle, tunnel half-close, and 30-second shutdown behavior.

## [0.0.14] — local timestamps and quieter connection diagnostics (2026-12-06)

### Logging improvements

- Format non-systemd log timestamps in the machine local timezone, including the UTC offset; fall back to explicit UTC if the platform cannot determine its local offset.
- Suppress normal per-connection success/lifecycle records at the default `RUST_LOG=info`. Warnings, errors, recovery events, and slow SSH channel opens remain visible. Use `RUST_LOG=trace` for full connection lifecycle diagnostics.
- HTTP Forward response-body completion is trace-level; response-body read failures remain warnings.

### HTTP Forward response diagnostics
- Log the upstream response status when headers arrive, then record upstream response-body stream completion, cumulative data bytes and elapsed time; report body read errors and response streams dropped before reaching end-of-stream. Keep the upstream task cancellation behavior unchanged and do not log request/response headers or payloads.

## [0.0.13] — SSH shutdown correctness and channel close diagnostics (2026-12-05)

### SSH Session shutdown and tunnel draining
- Close SSH tunnel admission atomically before listener shutdown; wait for in-flight Session/channel-open setup operations, then reject later tunnel attempts without disturbing established streams.
- Stop the reconnect loop on shutdown, send an explicit SSH `DISCONNECT` to the target Session and optional Jump Host after proxy tunnels drain, and wait for bounded russh disconnect callbacks.
- Keep admission closure, proxy drain, and SSH disconnect inside the existing 30-second process shutdown deadline; retain forced process exit as the hard fallback.
- Document the Session lifecycle and add concurrency coverage for admission closure, pre-accepted SOCKS5 request rejection, target/Jump Host disconnect callbacks, reconnect-backoff cancellation, and the unchanged 30-second hard deadline in real-OpenSSH tests.

### SSH tunnel close diagnostics
- Preserve whether the SSH peer ended a channel read side with `CHANNEL_EOF` or `CHANNEL_CLOSE` as sideband metadata, without changing `AsyncRead`, queued-data draining, half-close propagation or channel flow control.
- Report the first EOF direction and the observed SSH channel message separately; keep the distinction between an SSH channel control message and the actual TCP hop that initiated closure. Apply the same attribution to successful tunnel completion and I/O-error logs for HTTP CONNECT and SOCKS5.

### Development workflow
- Make module splitting responsibility-driven rather than using source-file line counts as a trigger.

## [0.0.12] — deployment safety, lifecycle recovery and platform validation (2026-12-03)

### Upgrade, rollback and native platform validation
- Add a Linux/systemd transactional deployment helper with adjacent SHA-256 verification, safe archive extraction, binary/config snapshots, atomic executable replacement, liveness/readiness checks, automatic rollback and explicit snapshot rollback.
- Add isolated deployment transaction tests covering successful upgrade, manual rollback, checksum tampering and automatic restoration after health-check failure.
- Add a real-systemd live rehearsal harness using a temporary pinned-host-key OpenSSH server and echo target; verify real binary replacement, HTTP CONNECT/SOCKS5 echo, explicit rollback, and automatic rollback after injected E2E/startup failures.
- Add native runtime smoke coverage for malformed config rejection, HTTP/SOCKS5/metrics listener startup, SOCKS5 greeting, health/readiness/metrics endpoints and graceful shutdown.
- Run native runtime smoke on Linux GNU x86_64/ARM64, macOS Intel/ARM64 and Windows x86_64; keep Linux musl targets explicitly build-only.
- Correct the macOS Intel native-target detection and assign its release build to an Intel runner; build Linux ARM64 GNU natively rather than through cross.
- Handle Windows Ctrl+Break as a graceful shutdown signal so the isolated native smoke process group can exit without signaling its parent.

### Release artifact verification
- Verify every generated archive against its SHA-256 sidecar before upload and provide a portable post-download verifier.
- Add native `--version`/`--help` smoke tests when the release runner architecture matches the target; cross-architecture jobs remain compile-only.

### Credential and request-data log redaction
- Add a real OpenSSH HTTP-forwarding regression that sends canary Proxy-Authorization, Authorization, Cookie and query values; verify the expected end-to-end headers reach the upstream while none of the canaries appear in sshproxy logs.
- Verify malformed private-key parser diagnostics do not echo private-key file contents, complementing the rejected-authentication log check.

### CI supply-chain hardening
- Pin every third-party GitHub Action to a reviewed immutable 40-character commit SHA, disable persisted checkout credentials, and add a CI guard against mutable action references.

### SSH credential and config file permissions
- Reject Unix SSH private-key files for both target and separately configured jump-host identities when group/other permissions are present; owner-only `0400` and `0600` modes remain accepted.
- Warn when a manually maintained config file is readable by group/other users, and make `sshproxy init` atomically install generated configs with owner-only `0600` permissions using a unique `create_new` staging file.
- Add unit and real-process OpenSSH regression coverage for insecure private-key permissions and generated config file modes.

### Listener exposure safety regression coverage
- Add process-level OpenSSH integration checks proving unauthenticated remote HTTP, SOCKS5 and metrics listeners exit with the safety error unless `allow_unauthenticated_remote` is explicitly enabled; verify the opt-in path starts and emits its firewall warning.

### SSH channel-open panic recovery
- Do not return a failed channel-open result to the connector until the panic supervisor has completed its fail-closed disconnect request. This prevents the caller from racing into another open on the same SSH Session generation while teardown is still being initiated; panic failures now follow the normal replacement-Session retry path.
- Add a fault-injection regression proving the panic completion signal is published only after the fail-closed action finishes.
- Add a test-only, one-shot panic injection after a real SSH channel-open confirmation; the OpenSSH integration test verifies Session #1 is torn down and the same client request succeeds after reconnecting on Session #2.

### SSH channel-open scheduling regression coverage
- Extend the real OpenSSH bulk-transfer/backpressure test to correlate russh queue-admission wait, Session dispatch wait, and SSH CHANNEL_OPEN request/confirmation latency by diagnostic ID, reporting P50/P95/P99 independently.

### SSH channel-open lifecycle
- Supervise detached channel-open tasks. If one panics, disconnect only the owning SSH Session generation so russh tears down any possibly orphaned remote channel and pending confirmation; normal completion and cancellation do not disconnect the session.
- Use unwind semantics in release builds so Tokio can contain a task panic and run the fail-closed supervisor instead of aborting the whole proxy process.
- Add fault-injection tests proving panic invokes fail-closed handling exactly once, while normal completion and task cancellation do not.
- Scope pending `direct-tcpip` open state to both the SSH Session generation and an individual open-attempt ID. A timed-out or late open on a dead generation no longer suspends the same destination on its replacement Session; timeout and answer transitions are tracked per attempt so a stale guard cannot poison a replacement or resurrect an already-answered request after a race. The aggregate pending-open capacity remains globally bounded.
- Add regression coverage for same-destination opens across old and replacement Session generations.
- Add an HTTP forwarding regression proving an early upstream rejection is returned while the client is still uploading a request body, and that the upstream request driver is released without forwarding the remaining body.
- Extract the SSH client configuration and reconnect/disconnect recovery decisions into focused lifecycle helpers without changing retry timing or policy.

## [0.0.11] — quieter HTTP keep-alive timeout diagnostics (2026-12-02)

### HTTP connection diagnostics
- Log Hyper client-header read timeouts at debug level as normal idle-keep-alive or incomplete-header connection cleanup, rather than reporting them as HTTP connection errors. This does not change the configured timeout or connection-close behavior.

### Validation
- 136/136 application tests in debug and release; 198/198 vendored russh tests.
- Clippy with warnings denied, formatting, dependency audit, debug/release builds, signal-shutdown tests, and the complete OpenSSH integration suite passed.
- No configuration keys, defaults, timeout values, or proxy forwarding behavior changed.

## [0.0.10] — HTTP request-body completion and timeout correctness (2026-12-02)

### HTTP forward reliability
- Detect completion of fixed-length request bodies from their declared byte count instead of relying solely on Hyper polling the body stream for a final `None`; still require the corresponding upstream transport flush before starting the response-header deadline.
- Preserve cancellation of a backpressured upstream request when `request_send_timeout` expires, and verify upstream-driver cleanup and client keep-alive behavior after response timeouts.
- Add a regression where the complete request body is flushed, `request_send_timeout` expires earlier, and the upstream response arrives later within `response_header_timeout`.

### Validation
- 136/136 application tests in debug and release; 198/198 vendored russh tests.
- Clippy with warnings denied, formatting, dependency audit, debug/release builds, signal-shutdown tests, and the complete OpenSSH integration suite passed.
- This is a focused reliability patch; it does not change configuration keys or default timeout values.

## [0.0.9] — SSH lifecycle and proxy architecture hardening (2026-12-02)

### Reliability and lifecycle
- Separate SSH Session readiness, SSH channel-open, and total tunnel-setup deadlines; enforce each at its actual lifecycle boundary.
- Cancel channel-open operations that have not entered russh's Session queue when the caller times out or disconnects. Continue tracking already-enqueued requests and close late successful channels.
- Protect the channel ownership handoff against cancellation after a successful oneshot send, preventing confirmed SSH channels from being orphaned.
- Bound DNS resolver work independently of Tokio's blocking pool so stalled system resolution cannot exhaust runtime workers or delay shutdown.
- Gracefully close idle HTTP and metrics keep-alive connections while allowing established tunnels to drain; restore terminal state on forced shutdown.
- Resolve proxy and SSH tuning defaults once at configuration startup, including channel window and packet sizes.

### HTTP and SOCKS5 timeout semantics
- Remove the ineffective HTTP upstream-handshake timeout: Hyper's HTTP/1 handshake is local setup, not a network exchange.
- Rename `proxy.http.request_body_timeout` to `proxy.http.request_send_timeout`; it bounds sending request headers and body through the upstream flush.
- Start `proxy.http.response_header_timeout` only after the complete request has been sent and flushed, including empty-body requests.
- Add the explicit `proxy.http.client_header_timeout` setting and separate SSH `session_ready_timeout`, `channel_open_timeout`, and `tunnel_setup_timeout` settings.
- Correct SOCKS5 error mapping for SSH Session-readiness failures and improve attribution of total SSH setup deadline failures.

### Architecture and regression coverage
- Split CLI/logging, configuration resolution, metrics server, HTTP forwarding/body lifecycle, SSH Session/channel/pending-open lifecycle, and UI rendering into focused modules.
- Add a real OpenSSH delayed-connect regression proving that a timed-out channel-open which later succeeds is closed without reconnecting or damaging the healthy SSH Session.
- Extend integration coverage for shutdown, low-FD recovery, TLS/FIN/RST, network impairment, backpressure, Jump Host recovery, and 1024/2048 concurrent tunnels.

### Configuration migration
- Configurations using `proxy.http.upstream_handshake_timeout` or `proxy.http.request_body_timeout` must be updated: remove the former and rename the latter to `proxy.http.request_send_timeout`.
- Replace `proxy.connect_timeout` with `proxy.session_ready_timeout`, `proxy.channel_open_timeout`, and `proxy.tunnel_setup_timeout` as appropriate. Unknown legacy keys are rejected.

### Validation and readiness
- Main application tests: 134/134 in debug and release; vendored russh tests: 198/198.
- Clippy, debug/release builds, rustdoc, dependency audit, and the complete OpenSSH integration regression suite passed locally.
- CI for the merged release source passed. Cross-platform release artifacts are built and attached by the tag-triggered Release workflow.
- This release is **not Production Ready**: a production-equivalent 6–24 hour soak, numeric throughput/latency/error SLO acceptance, and environment-specific operational sign-off remain outstanding. See `PRODUCTION_READINESS.md`.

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
### SSH scheduling diagnostics
- Add request-correlated russh 0.65.4 Session diagnostics for channel-open sender-capacity wait,
  ordinary-queue residence time, pending-data gate state, queued channel count/bytes,
  ordinary/priority/inbound-channel queue depths, peer-window exhaustion, and bounded
  channel-data queue waits. The patch preserves existing scheduling and flow control.
- Add real-OpenSSH channel-open scheduling regression coverage under sustained bidirectional
  traffic and TCP backpressure, reporting P50/P95/P99/max latency against an idle baseline.

### Reliability
- Balance channel-open in-flight metrics on detached-task panic/cancellation with an RAII guard;
  classify task termination separately from SSH session loss and avoid waiting for a replacement
  generation when no session failure was established.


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
