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

Last reviewed: 2026-11-30. Reviewed revision: `8613a15ef5ef14572aca2cb5abd4d37532caed91`.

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
| SSH transport loss during active tunnels | Partial | Unit-level session invalidation coverage exists. The new OpenSSH CI harness verifies reconnect after a daemon restart with no active tunnel; deterministic transport loss with multiple active tunnels remains open. |
| SIGINT/SIGTERM and graceful drain | Partial | CI process smoke test launches the real binary, holds an accepted HTTP client open across SIGINT/SIGTERM, closes it, and verifies drain plus exit codes 130/143. Forced 30-second deadline behavior and active tunnel drain still need dedicated coverage. |
| Reconnect storm / repeated server restart | Partial | The new OpenSSH CI harness stops and restarts a daemon once and verifies a replacement session plus a successful tunnel. Repeated restart storms and task/FD leak measurements remain open. |

## P0 — Capacity and resource bounds

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Shared connection limit | Verified | HTTP and SOCKS5 share one semaphore; default is 1024 and config is bounded to 65536. A cross-listener loopback test fills a four-slot pool, proves excess sockets queue, confirms a disconnected client releases a permit for a queued connection, and verifies all permits return after cleanup. The 1024+ load profile remains open below. |
| Overflow-safe startup buffer budget guard | Verified | Startup rejects multiplication overflow and any `max_connections × buffer_size × 2` budget above 512 MiB; unit tests cover default, exact boundary and overflow. |
| Measured runtime memory at load | Open | Measure actual RSS under 1024 and 2048 active tunnels; include runtime overhead, SSH channel buffers and task stacks. |
| High-concurrency throughput | Partial | Added `scripts/stress-socks5.py` to exercise concurrent SOCKS5 CONNECT/echo tunnels and report latency, throughput, RSS, CPU and FD counts. Execute 1024/2048 connection profiles against a dedicated OpenSSH/echo environment and record results. |
| File descriptor exhaustion and recovery | Open | Run with a deliberately low `ulimit -n`, verify controlled accept failures and recovery without a busy loop or process crash. |

### Capacity test profile

Run against a dedicated OpenSSH test server and a deterministic echo/upstream service; do not
run an uncontrolled load against production systems. The current development box has no
`sshd`, Docker or Podman runtime, so only the harness itself has been exercised against a
local mock SOCKS5 echo server; the real SSH load profile remains unverified.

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
| Normal public-key authentication and pinned host key | Verified | `scripts/test-openssh-integration.sh` passed against disposable local OpenSSH daemons with generated keys; the real SSH session carried an end-to-end SOCKS5 echo tunnel. CI now repeats this test. |
| Jump host / ProxyJump equivalent | Verified | Two independent local sshd instances passed end-to-end forwarding through the jump host, with separate target and jump host-key pins. CI now repeats this test. |
| Authentication failure | Verified | An unauthorized generated client key was rejected; no session was established and private-key material was absent from sshproxy logs. CI now repeats this test. |
| Host-key mismatch (target and jump) | Verified | Live target and jump-host host-key mismatches were independently rejected by the OpenSSH integration harness. CI now repeats both cases. |
| Network delay, packet loss and abrupt reset | Blocked | Use `tc netem` or an isolated network namespace; verify keepalive and backoff recovery. |

## P1 — Operations and observability

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Prometheus metrics and alerts | Partial | `/metrics` exports uptime, RSS, SSH session/reconnect, connection, byte and failure metrics; added rules for target down, SSH outage/reconnect, tunnel failures, memory and poisoned destinations. `promtool` is not installed in the current environment; validate rules and alert delivery in a representative Prometheus stack. |
| Liveness/readiness endpoints | Verified (metrics listener) | `GET /healthz` is process-service liveness and remains 200 during SSH reconnect; `GET /readyz` returns 503 until the SSH session is established. Endpoints are only available when the optional metrics listener is enabled. Loopback-only deployment is documented. |
| systemd unit and hardening | Partial | Added an unprivileged, hardened unit with filesystem/kernel restrictions, resource limits, restart policy and a 35-second stop timeout. Validate with `systemd-analyze verify` and exercise under an actual systemd host. |
| Log operations | Partial | `--log-format systemd` exists. Document journald retention, rate limits, and secret-safe diagnostics. |
| Upgrade and rollback | Partial | Documented version pinning, checksum verification, atomic replacement, config backup, smoke checks and binary/config rollback. Exercise on a disposable VM. |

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

## Evidence from this hardening iteration

- Debug and Release test suites: **101 passed, 0 failed** (including the public-key comment-insensitive host-key pin regression).
- Clippy with `-D warnings`, rustfmt check, dependency audit script, and release build: passed.
- Process-level SIGINT/SIGTERM smoke: active HTTP client drained; exit codes 130 and 143 verified.
- Real OpenSSH integration: direct public-key authentication and SOCKS5 echo, one sshd restart/reconnect, two-hop jump-host forwarding, target and jump-host host-key mismatch rejection, and unauthorized client-key rejection all passed.
- Cross-protocol shared semaphore: verified at a four-connection test cap, including queued acceptance and permit recovery. This does not substitute for a 1024/2048 load run.
- SOCKS5 load harness self-test: 32/32 connections and exact echo payloads passed against a local mock SOCKS5 server; not an SSH proxy performance result.
- systemd unit syntax: `systemd-analyze verify` passed with `ExecStart` pointed at the locally built binary. The actual `/usr/local/bin/sshproxy` installation and runtime under systemd were not exercised.
- Prometheus rule parsing and alert delivery: not verified; `promtool` is unavailable in this environment.
- Real OpenSSH integration harness passed locally for direct authentication/tunneling, one daemon restart/reconnect, two-hop jump forwarding, target and jump-host key mismatch rejection, and unauthorized client-key rejection. CI now repeats these scenarios. Network delay/loss/reset, repeated restart storms, and active-tunnel transport loss remain open.

## Production sign-off

Do not label a release **Production Ready** until every P0 row is Verified, all P1 Blocked
items have been exercised in a representative deployment environment, artifact checksums
are verified, and an operator has approved the capacity/SLO results. Record the release tag,
commit SHA, test environment, load profile, observed metrics and rollback result here.
