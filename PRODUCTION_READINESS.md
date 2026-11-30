# Production readiness

This document is the acceptance record for production deployment. A checkbox is only
marked complete when the corresponding evidence exists (automated test, command output,
CI run, or an explicitly recorded operator exercise). Documentation and a green build
alone are not evidence that a runtime property has been validated.

## Status vocabulary

- **Verified** — the acceptance criterion passed and reproducible evidence is recorded.
- **Partial** — some relevant coverage exists, but the complete criterion is not proven.
- **Blocked** — validation needs an external environment, credentials, or operator action.
- **Open** — not yet implemented or tested.

Last reviewed: 2026-11-30. Reviewed revision: `d357b2ce36478971ec5f8ec8052a6ad1e0543557`.

## P0 — Security

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| SSH host-key pinning for target and jump host | Verified | Startup requires both public-key pin files; `ClientHandler::check_server_key` compares presented key material with the configured pin. Keep mismatch and missing-pin regression tests. |
| Safe listener defaults | Partial | Loopback is the documented default and non-loopback proxy/metrics binds require explicit `allow_unauthenticated_remote: true`. Add process-level tests proving startup rejects remote binds without opt-in and document firewall requirements. |
| Secret handling and log redaction | Partial | Current log call sites do not intentionally print private-key contents or credentials. Review all error/debug paths and add automated redaction tests before release. |
| Dependency vulnerability audit | Verified (with scoped exception) | `cargo audit --json` reports no known vulnerabilities. `RUSTSEC-2026-0543` is an **unmaintained** notice for `chrono`, not a known vulnerability; its only lockfile path is `russh-util -> chrono` under `cfg(target_arch = "wasm32")`. `scripts/check-dependency-audit.sh` parses the full report, allows only that exact notice, and checks all seven native release target graphs for absence of chrono. Re-evaluate whenever russh-util changes; this is not a vulnerability waiver. |
| Supply-chain action pinning | Partial | Dependabot weekly update checks now cover Cargo and GitHub Actions. Pin third-party GitHub Actions to reviewed immutable commit SHAs and retain readable version comments. |
| Configuration and filesystem permissions | Open | Verify config/private-key file permission guidance and behavior on Unix; never copy keys into release packages or logs. |

## P0 — Failure recovery and lifecycle

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Destination failure isolation | Verified | HTTP/SOCKS5 status mapping tests; destination refusal/timeout must not invalidate a healthy SSH session. |
| SSH session generation handoff and cancellation safety | Verified | Regression tests cover lost-wakeup and stale-generation/probe cancellation races. |
| Client disconnect, duplex transfer and half-close | Verified | HTTP CONNECT and SOCKS5 loopback E2E tests; full-duplex payload and EOF assertions under bounded backpressure. |
| SSH transport loss during active tunnels | Partial | Unit-level session invalidation coverage exists. Add deterministic integration fault injection for an SSH server that drops/restarts the transport while multiple tunnels are active. |
| SIGINT/SIGTERM and graceful drain | Partial | Main process has a 30-second drain deadline. Add process-level tests for signal delivery, exit status, listener closure, active connection drain and forced deadline behavior. |
| Reconnect storm / repeated server restart | Open | Test repeated SSH daemon stop/start and verify bounded backoff, no task/FD leak, and eventual recovery. |

## P0 — Capacity and resource bounds

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Shared connection limit | Verified | HTTP and SOCKS5 share one semaphore; default is 1024 and config is bounded to 65536. A cross-listener loopback test fills a four-slot pool, proves excess sockets queue, confirms a disconnected client releases a permit for a queued connection, and verifies all permits return after cleanup. The 1024+ load profile remains open below. |
| Overflow-safe startup buffer budget guard | Verified | Startup rejects multiplication overflow and any `max_connections × buffer_size × 2` budget above 512 MiB; unit tests cover default, exact boundary and overflow. |
| Measured runtime memory at load | Open | Measure actual RSS under 1024 and 2048 active tunnels; include runtime overhead, SSH channel buffers and task stacks. |
| High-concurrency throughput | Open | Run the reproducible load profile below on a dedicated host; record throughput, p50/p95/p99 latency, errors, CPU, RSS and open FDs. |
| File descriptor exhaustion and recovery | Open | Run with a deliberately low `ulimit -n`, verify controlled accept failures and recovery without a busy loop or process crash. |

### Capacity test profile

Run against a dedicated OpenSSH test server and a deterministic echo/upstream service; do not
run an uncontrolled load against production systems.

1. Baseline: 1, 32, 256, 1024 concurrent tunnels; repeat at 2048 if host limits allow.
2. Workload: bidirectional streams, 1 MiB and 64 MiB transfers, plus short-lived CONNECTs.
3. Faults: drop SSH transport at peak load, restart sshd, interrupt 10% of clients, then restore.
4. Capture: offered/accepted/failed connections, throughput, p50/p95/p99 setup latency, CPU,
   peak RSS, `/proc/<pid>/fd` count, reconnect count and time-to-recovery.
5. Initial acceptance targets (adjust only with recorded hardware/SLO rationale): no panic or
   unbounded growth; no leaked active-connection gauges/FDs after clients close; all accepted
   streams either complete or fail within configured timeouts; after SSH recovery new tunnels
   succeed within 2 minutes; process RSS remains below the documented host budget.

## P1 — Real OpenSSH integration

| Scenario | Status | Acceptance evidence / next action |
|---|---|---|
| Normal public-key authentication and pinned host key | Blocked | Run against disposable OpenSSH daemon with generated test keys. |
| Jump host / ProxyJump equivalent | Blocked | Use two disposable sshd instances; verify both host-key pins and end-to-end forwarding. |
| Authentication failure | Blocked | Wrong user/key must never establish a session; logs must not expose key material. |
| Host-key mismatch (target and jump) | Partial | Handler compares exact pinned key; add live sshd integration test for both hops. |
| Network delay, packet loss and abrupt reset | Blocked | Use `tc netem` or an isolated network namespace; verify keepalive and backoff recovery. |

## P1 — Operations and observability

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Prometheus metrics | Partial | `/metrics` exports uptime, RSS, SSH session/reconnect, connection, byte and failure metrics. Add alert rules and verify Prometheus parses them. |
| Liveness/readiness endpoints | Open | Define semantics separately: liveness means process/event loop is alive; readiness means listeners are serving and SSH state is acceptable for the intended deployment. Do not equate temporary SSH reconnect with process death. |
| systemd unit and hardening | Open | Add service example with dedicated unprivileged user, `NoNewPrivileges`, filesystem restrictions, restart policy, environment file guidance and graceful SIGTERM. Validate with `systemd-analyze verify` on systemd host. |
| Log operations | Partial | `--log-format systemd` exists. Document journald retention, rate limits, and secret-safe diagnostics. |
| Upgrade and rollback | Open | Document config backup, binary replacement, restart verification, version pinning and rollback to previous artifact. Exercise on a disposable VM. |

## P1 — Release and platform verification

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Cross-platform release builds | Partial | Release workflow builds Linux GNU/musl, macOS Intel/ARM and Windows targets. A successful cross-build is not a native runtime test. |
| Native smoke tests | Open | Run `--version`, `--help`, config validation, loopback listener startup, proxy E2E smoke and graceful shutdown on each supported OS. |
| Artifact integrity | Partial | Release workflow emits SHA-256 sidecars. Add a verification script and verify downloaded artifacts against published checksums. |
| Release rollback | Open | Test selecting and redeploying the previous known-good release; record exact release/tag and checksum. |

## Required local checks

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features --locked -- -D warnings
cargo test --all-targets --all-features --locked
cargo test --release --all-targets --all-features --locked
scripts/check-dependency-audit.sh
cargo build --release --locked
git diff --check
```

The audit script accepts only the single unmaintained, wasm32-only transitive dependency notice.
It fails on all known vulnerabilities, other advisory warnings, or if chrono appears in any
native release target graph. Re-check the dependency path whenever `russh` / `russh-util`
is upgraded.

## Production sign-off

Do not label a release **Production Ready** until every P0 row is Verified, all P1 Blocked
items have been exercised in a representative deployment environment, artifact checksums
are verified, and an operator has approved the capacity/SLO results. Record the release tag,
commit SHA, test environment, load profile, observed metrics and rollback result here.
