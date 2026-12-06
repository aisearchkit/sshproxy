# Development guide

## Requirements

- Use the toolchain pinned in `rust-toolchain.toml`.
- Install the `rustfmt` and `clippy` components.
- `cargo-audit` is required for the dependency audit.
- The project is a single Rust binary crate; no generated source is required for normal development.

## Quick start

```sh
cargo build --locked
cargo run --locked -- --help
```

For the interactive setup flow, run `cargo run --locked -- init`. For normal operation, pass a configuration file with `-c/--config`; see [CONFIGURATION.md](CONFIGURATION.md).

## Validation before a PR

Run all of the following from the repository root:

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-targets --all-features --locked
cargo test --manifest-path vendor/russh/Cargo.toml --lib --locked --no-default-features --features ring
cargo test --release --all-targets --all-features --locked
scripts/check-dependency-audit.sh
cargo build --locked
python3 scripts/test-release-checksums.py
python3 scripts/test-deploy-systemd.py
scripts/check-workflow-action-pins.sh
scripts/test-signal-shutdown.sh
scripts/test-openssh-integration.sh  # Linux with openssh-server installed; includes 1024/2048 concurrent real SSH tunnels
git diff --check
```

For release/deployment-sensitive changes, also run:

```sh
cargo build --release --locked
python3 scripts/native_runtime_smoke.py ./target/release/sshproxy
```

The native runtime smoke is portable across Linux, macOS and Windows when invoked with the
native binary; it requires Python 3 and `ssh-keygen`. GitHub Actions runs it on native Linux
x86_64/ARM64, macOS Intel/ARM64 and Windows x86_64 (including Ctrl+Break shutdown). `scripts/deploy-systemd.sh` provides transactional
upgrade/rollback for Linux systemd hosts; its failure paths are tested with isolated command
shims by `scripts/test-deploy-systemd.py`. Run `sudo scripts/test-deploy-systemd-live.sh` only on a disposable Linux VM; it performs a real systemd transaction rehearsal with a temporary pinned-host-key sshd and echo target. This does not validate production credentials or replace a deployment rehearsal on the target distribution.

The dependency audit script parses the full RustSec report, fails on all vulnerabilities and unreviewed warnings, and allows only two exact reviewed informational notices: the wasm32-only unmaintained `chrono` notice and the lockfile-pinned yanked `pin-project-lite` 0.2.17 release; it also asserts that `chrono` is absent from every native release-target dependency graph. CI runs formatting, Clippy, the locked test suite, the dependency audit, and a debug build. Release workflow builds the supported platform matrix when a version tag is pushed. CI also provisions OpenSSH and runs disposable local-daemon integration tests for direct authentication, pinned host keys, SOCKS5 forwarding, restart/reconnect, two-hop jump forwarding, target/jump host-key mismatch, and invalid client keys. It first runs `scripts/test-channel-open-under-load.py` against the same real SSH session: an idle baseline, one sustained bidirectional bulk channel, multiple simultaneous bulk channels, and a deliberately non-reading destination that forces TCP backpressure on an established channel before new channel-open probes are issued. It records open latency P50/P95/P99/max, success/failure counts, verified payload volume and regression against idle; the integration harness enforces bounded latency ceilings. It then holds 1024 and 2048 concurrent real SSH tunnels for five seconds, samples peak RSS/FDs, and kills sshd while 32 tunnels are active to verify transport invalidation and reconnect. Process-level tests cover SIGINT/SIGTERM, server-initiated closure of idle HTTP keep-alive and metrics connections, real HTTP CONNECT and SOCKS5 tunnel drain, the hard 30-second forced-exit boundary, and low-`RLIMIT_NOFILE` accept recovery. The OpenSSH integration suite also delays a server-side direct-tcpip TCP connect beyond the caller deadline, then verifies a late channel confirmation is closed without killing the SSH Session. CI also validates and runs a real systemd service smoke (when PID 1 is systemd), parses Prometheus rules with `promtool`, and sends a firing alert through Prometheus/Alertmanager to a local webhook. `scripts/soak-socks5.py` provides a sustained bidirectional soak/report for production-equivalent hosts; only a short harness smoke runs in CI, not a production SLO soak. See [production readiness](PRODUCTION_READINESS.md) for the full acceptance matrix and [deployment operations](deploy/OPERATIONS.md) for systemd, monitoring, rollback and load-test procedures.

### russh Session scheduling diagnostics

The project pins `russh 0.65.4` with a small source patch under `vendor/russh` (see its `OBSERVABILITY.md`). The patch does not change queue selection, SSH channel flow control, message ordering, or packet scheduling. For each proxy-originated `direct-tcpip` open, local queue admission is cancellable until a russh Session-queue permit is reserved; after enqueue the detached task remains to collect a late server response and close an orphan channel. A local-only diagnostic ID (`trace-<id>-open-<id>`) is carried through the ordinary russh Handle queue and logged at enqueue and Session dispatch. With `RUST_LOG=debug`, inspect:

- `russh_channel_open_enqueue`: time waiting for ordinary-queue capacity, queue occupancy before/after enqueue, and queue capacity.
- `russh_channel_open_dispatch`: time resident in the ordinary queue, ordinary/priority/inbound-channel queue depths, and `has_any_pending_data` plus pending channel/byte counts at dispatch.
- `russh_session_flow_gate` / `russh_session_pending_data_cleared`: transitions of the exact `has_any_pending_data` gate, pending payload bytes, queue depths, and how long the gate stayed active.
- `russh_channel_window_credit_blocked` / `russh_channel_window_credit_wait`: entry into peer-window exhaustion and completion of waits of at least 1 ms. This distinguishes channel-level window backpressure from the Session's `pending_data` gate.
- `russh_channel_data_queue_wait`: a channel writer waiting for capacity in the bounded inbound channel-data queue (waits of at least 1 ms).

The ordinary Handle queue and inbound channel-data queue are distinct. Channel writes enter `inbound_channel_receiver`; after Session dispatch, bytes that cannot fit the peer's SSH window accumulate in per-channel `pending_data`. The Session gate suppresses consumption of both ordinary and inbound-channel queues while any such pending payload exists, while network reads remain active for `WINDOW_ADJUST`. Correlate all records by `diagnostic_id`, Session ID, and timestamp. The diagnostic identifier is not transmitted over SSH and is not a metric label. Do not enable debug logging indefinitely on a busy production proxy; use it for bounded investigations.

## SSH Session shutdown and tunnel-drain contract

The SSH connector and proxy listeners have separate but ordered shutdown responsibilities:

1. **Running / reconnecting:** the connector publishes one live Session generation. A dead generation is invalidated before reconnecting; existing channels observe that generation's invalidation and are never silently moved to a replacement Session.
2. **Admission closed:** shutdown first flips the connector's tunnel-admission gate. `connect()` takes a read guard for its complete Session-readiness/channel-open/recovery operation and checks the closed flag after acquiring it. Shutdown waits for the exclusive gate, so every operation admitted before the close has completed and every later caller is rejected. This closes the check-versus-channel-open race without affecting established streams. If shutdown wins after a channel-open was already enqueued, cancellation follows the existing late-response cleanup path; the SSH protocol has no per-open cancellation message.
3. **Draining:** HTTP and SOCKS5 listeners stop accepting work and their already-established connection/tunnel tasks are allowed to finish. No new SSH channel-open request can begin after the admission barrier has completed. An open already enqueued in russh cannot be cancelled on the SSH wire; its supervised background task still consumes the late result and closes any channel confirmation rather than handing it to a proxy tunnel. The final Session disconnect also terminates any such outstanding remote work.
4. **SSH disconnect:** only after proxy tasks have drained does the connector stop its reconnect loop, send SSH `DISCONNECT` (`ByApplication`) to the active target Session and, when configured, the Jump Host Session, then wait for the russh disconnect callback with a bounded timeout.
5. **Hard deadline:** the process-wide 30-second shutdown deadline covers admission closure, listener/tunnel draining, and SSH disconnect. If it expires, the process retains the existing hard-exit behavior; per-session callback waits never extend that deadline.

The lifecycle can be summarized as:

```text
Running <-> Reconnecting
    |            |
    +---- shutdown requested ----+
                                 v
                         AdmissionClosed
                                 |
                         InFlightSetupDrain
                                 |
                         ProxyTunnelDrain
                                 |
                          SshDisconnect
                                 |
                              Stopped

Any state -- 30s process deadline --> ForcedExit
```

The lifecycle is intentionally not implemented as a large generic state machine: the admission gate owns the `Running -> Draining` boundary, the connector-loop shutdown signal owns `Reconnecting/Alive -> Stopped`, and the process owns the final deadline. Existing generation invalidation remains immediate on unexpected Session loss. `Stopping` is distinct from ordinary peer/network loss for channel subscribers. Do not reconnect after an intentional shutdown.

Regression coverage must include: close racing with an admitted channel-open; cancellation of in-flight setup and rejection of requests accepted before SIGTERM but not yet issued as a tunnel; rejection of entries queued after closure; shutdown while the connector is in reconnect backoff; shutdown with an active Session; target and Jump Host disconnect; existing HTTP CONNECT/SOCKS5 tunnels continuing during drain; and the unchanged 30-second forced-exit boundary.

## Architecture map

| Area | Responsibility |
|---|---|
| `src/main.rs`, `src/cli.rs`, `src/logging.rs` | Process lifecycle, CLI schema, log routing and file rotation |
| `src/config.rs` | YAML schema, validation, normalized runtime defaults, durations/sizes, environment expansion |
| `src/connector.rs` | SSH-independent `Connector` contract, phase-specific `ConnectTimeouts`, typed errors |
| `src/ssh_connector.rs`, `src/ssh_connector/admission.rs`, `src/ssh_connector/tests/` | SSH connector orchestration, shutdown-safe tunnel admission; configuration, channel, pending-open and lifecycle tests |
| `src/ssh_connector/session.rs`, `session/lifecycle.rs` | SSH Session generation, authentication, jump-host setup, disconnect handling and reconnect lifecycle |
| `src/ssh_connector/channel.rs` | One direct-tcpip open, channel metrics, cancellation boundary, late-channel cleanup and panic supervision |
| `src/ssh_connector/channel/connection.rs` | `ChannelConn` AsyncRead/AsyncWrite, session invalidation and bounded channel close |
| `src/ssh_connector/pending.rs` | Globally bounded pending opens scoped by SSH Session generation and per-attempt lifecycle, destination poison/cooldown and recovery probes |
| `src/proxy_listener.rs` | Shared HTTP/SOCKS5 TCP accept lifecycle, aggregate connection admission, task supervision, accept backoff and listener drain |
| `src/proxy_http.rs`, `src/proxy_http/tests/` | HTTP request dispatch, CONNECT upgrade, protocol-specific connection lifecycle, and tests grouped by lifecycle, request-send/response deadlines, streaming and CONNECT |
| `src/proxy_http/forward.rs`, `body_progress.rs` | Plain HTTP upstream forwarding, request flush tracking and upstream-task cancellation ownership |
| `src/proxy_socks5.rs` | SOCKS5 negotiation, CONNECT, reply mapping, tunnel and protocol-specific connection lifecycle |
| `src/tunnel.rs`, `src/tunnel/tests.rs` | Full-duplex copying, backpressure, half-close and directional-copy regression tests |
| `src/async_close.rs` | Bounded close handshake and optional peer EOF diagnostic metadata |
| `src/connect_log.rs`, `src/metrics.rs`, `src/metrics/server.rs` | Connection reporting, independently rate-limited failure classes, metric state and the metrics HTTP endpoint |
| `src/trace.rs` | Process-wide request IDs and async task-local correlation context |
| `src/ui.rs`, `src/ui/render.rs` | Terminal lifecycle/log integration and pure status-bar rendering |

The `Connector` trait is the seam between the protocol adapters and SSH. Tests should use deterministic fake connectors rather than requiring a live SSH server.

### Source-file organization

Keep Rust files cohesive around one responsibility. Split a module when a clear responsibility, ownership, lifecycle or protocol boundary emerges and the split improves cohesion or makes the implementation easier to understand. Move substantial test suites into sibling test modules when that gives production code and tests a clearer organization. Do not split merely to meet a line-count target, and do not create one-file-per-function modules. Keep tightly coupled code together, preserve straightforward call paths, and update this architecture map when a meaningful boundary changes.

On Unix, startup rejects SSH private-key files with any group/other permission bits before parsing or connecting; owner-readable `0400` and owner read/write `0600` are accepted. The setup wizard stages generated config in a unique `create_new` file with mode `0600`, syncs it, then renames it into place. Existing config files that are group/other-readable remain usable but produce a warning because they disclose SSH endpoint/account metadata. Windows relies on restrictive filesystem ACLs.

Third-party GitHub Actions in `.github/workflows/` must be pinned to full immutable commit SHAs, with the human-readable release/tag retained in an inline comment. `scripts/check-workflow-action-pins.sh` enforces this in CI. Checkout steps must set `persist-credentials: false` unless a documented workflow operation genuinely needs Git credentials.

Release archive SHA-256 sidecars are verified before upload by `scripts/verify_release_checksums.py`. After downloading a release, verify every archive with `python3 scripts/verify_release_checksums.py <download-directory>`; CI unit tests cover matching, modified, missing and orphaned sidecars. Native release jobs run the full startup/listener/health/protocol/graceful-stop smoke when the runner architecture matches the target; Linux musl cross-builds remain compile-only.

Never log HTTP request/response headers, bodies, raw paths or query strings. In particular, `Proxy-Authorization` is hop-by-hop and must be stripped before forwarding; end-to-end `Authorization` and `Cookie` values may be forwarded but must not enter diagnostics. Do not include private-key file contents in parser/authentication errors. The OpenSSH integration suite uses canary values to guard these invariants.

## Protocol regression requirements

For changes affecting HTTP CONNECT or SOCKS5, cover as applicable:

- Real listener/client protocol negotiation, not only helper return values.
- Upstream connector failures and exact HTTP status / SOCKS5 reply mapping.
- Client disconnect before or immediately after tunnel establishment.
- Upstream disconnect and I/O errors.
- Simultaneous client-to-upstream and upstream-to-client payloads.
- Half-close in each direction, including delivery of buffered bytes before EOF.
- Backpressure with payloads larger than the internal copy buffer.
- Timeouts and cancellation without leaked tasks, permits, or active-connection metrics.

Use bounded `tokio::time::timeout` around tests that could hang. Use small duplex capacities to force backpressure. Assert complete payload equality and EOF propagation, not merely that a task returned `Ok(())`. Keep protocol tests independent of DNS and external services by using loopback TCP listeners and in-memory duplex streams.

## Configuration and compatibility

- Keep duration and byte-size parsing consistent with existing deserializers in `src/config.rs`.
- Preserve strict YAML validation (`deny_unknown_fields`) and explicit environment expansion rules.
- Update `CONFIGURATION.md` and relevant tests whenever a config field or default changes.
- Treat HTTP status codes and SOCKS5 reply codes as public behavior. Update both protocol mappings when `ConnectError` semantics change.

## Logging and security

- Do not log credentials, private key contents, tokens, full authorization headers, or sensitive request payloads.
- Prefer bounded and rate-limited logs for repeated failures.
- Sanitize examples in docs and issues; do not add internal hostnames, private IPs, or production identifiers.
- Avoid retrying a tunnel after payload forwarding has begun: the operation may be non-idempotent and replay can corrupt application semantics.

## Issue and PR lifecycle

### Filing an issue

Use the GitHub issue templates. Include:

- Project version/commit, OS, architecture, and Rust toolchain when relevant.
- Protocol and operation (`HTTP`, `CONNECT`, `SOCKS5`, SSH session, configuration, release/build).
- Expected and observed behavior, exact sanitized error text, and minimal reproduction.
- Relevant sanitized configuration with all secrets and internal identifiers removed.
- Whether the issue is deterministic, intermittent, or load-dependent.

Do not attach tokens, SSH private keys, passwords, customer data, or unredacted production logs. Report suspected security vulnerabilities privately through GitHub's security advisory mechanism rather than a public issue.

### Preparing a PR

- Link the issue (`Fixes #123` where appropriate).
- Explain root cause, implementation, externally visible behavior, and compatibility impact.
- Add tests reproducing the original failure and covering cancellation/error paths.
- Update changelog/docs if user-visible behavior changes.
- Include exact local validation commands and results.
- Keep one logical change per PR; do not mix formatting-only churn with behavior changes.
- Do not merge while required checks are pending or failing.

## Commit conventions

Use concise conventional subjects, for example:

- `fix: propagate HTTP CONNECT client disconnects`
- `test: cover SOCKS5 half-close behavior`
- `docs: define issue and development workflow`

Keep commits reviewable and avoid committing build output, local configuration, credentials, or generated artifacts.


### Real OpenSSH integration tests

On Linux, install `openssh-server` and `iproute2`, ensure `/run/sshd` exists, provide passwordless
`sudo` (the harness creates and removes a disposable test account and runs sshd as root), and
build the debug binary, then run `scripts/test-openssh-integration.sh`. The harness uses only
loopback listeners and temporary credentials; it does not contact external hosts. It verifies
real TLS application payloads and TLS close_notify over SOCKS5 -> SSH -> TCP, distinguishes
abrupt TCP FIN/RST, shapes loopback traffic with `tc netem` when `CAP_NET_ADMIN` is available,
repeats three active-tunnel sshd restart cycles with FD checks, and kills/restarts the Jump Host
while 16 end-to-end tunnels are active. It also retains direct authentication, host-key pin,
1024/2048 tunnel load, two-hop forwarding, mismatch and invalid-key coverage. The TLS script is
`scripts/test-tls-tunnel.py`; active-tunnel loss is driven by `scripts/test-active-tunnel-drop.py`.
The OpenSSH channel-open-under-load phase reports client-visible CONNECT latency and separately
correlates russh local queue-admission wait, Session dispatch wait, and SSH open/confirmation
round-trip P50/P95/P99 using the per-open diagnostic ID. The same process-level integration
suite verifies remote HTTP, SOCKS5 and metrics binds are rejected without the explicit
`allow_unauthenticated_remote` opt-in, and that opt-in produces an exposure warning. CI builds the integration binary
with the non-default `test-fault-injection` feature; setting
`SSH_PROXY_TEST_PANIC_AFTER_CHANNEL_OPEN=1` injects one panic after a real successful
channel confirmation. Do not enable this feature in production builds.

Detached SSH channel-open tasks are supervised. A task panic is treated as an uncertain
protocol state: the supervisor requests disconnect on the owning SSH Session so russh
can tear down pending channel confirmations and any remote channel that may already have
been created. The caller does not proceed into another open until that fail-closed request
has completed; it then waits for a replacement Session generation through the ordinary
reconnect path. A normal caller timeout does not abort an already-enqueued open task, and
ordinary task completion or cancellation does not trigger a Session disconnect. Release
builds must retain Rust unwind semantics for Tokio task-level panic isolation to work; do
not change the release panic strategy to `abort` without replacing this containment guarantee.

SSH channel-open diagnostics correlate each request by a process-wide `trace=<id>` shared
with its HTTP/SOCKS5 lifecycle and a separate SSH channel-open sequence number. Logs distinguish
connector admission, russh API submission, eventual server response, and late responses after
the caller timed out. Opens taking at least 500 ms and all non-confirmation outcomes are logged
at info level with russh round-trip, connector, and request elapsed times; fast successful opens
remain debug-level. The Prometheus endpoint exports `sshproxy_ssh_channel_open_*` metrics:
in-flight, started, confirmed, rejected, transport errors, proxy timeouts, late responses, and
a round-trip duration histogram. The duration starts immediately before submitting the request
to russh; it is not a packet-capture timestamp for the SSH wire write. See
[deployment operations](deploy/OPERATIONS.md#following-one-connection-through-the-logs) for
the incident-analysis workflow.
