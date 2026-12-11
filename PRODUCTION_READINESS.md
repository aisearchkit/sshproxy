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

Last reviewed: 2026-12-11. Historical evidence below is retained as dated records. The latest published tag is `v0.0.18`; the `v0.0.19` candidate is based on the latest `main` including dependency updates and has passed local application, russh, native runtime and real OpenSSH validation. Remote CI/release workflow results are pending tag publication. This remains a maintainer/development validation record, not production sign-off. Production endpoint/credential validation, a representative 6/24-hour soak, a separately provisioned disposable-VM rollback rehearsal and real notification routing remain pending.

## P0 — Security

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| SSH host-key pinning for target and jump host | Verified | Startup requires both public-key pin files; `ClientHandler::check_server_key` compares presented key material with the configured pin. Keep mismatch and missing-pin regression tests. |
| Safe listener defaults | Verified (CI PR #29) | Loopback is the documented default and non-loopback HTTP, SOCKS5 and metrics binds require explicit `allow_unauthenticated_remote: true`. The OpenSSH integration harness launches the real process with each listener independently bound to `0.0.0.0:0`, verifies exit code 3 and the safety diagnostic, and proves rejection occurs before SSH session startup. CI run for PR #29 passed. Remote opt-in remains an operator firewall responsibility. |
| Secret handling and log redaction | Verified (CI PR #33) | Reviewed application log sites: proxy diagnostics include request method, destination and trace only, never request/response headers, body, path or query; SSH diagnostics include key fingerprints (public material), endpoint metadata and typed errors, not private-key contents. OpenSSH fault injection checks canary Proxy-Authorization, Authorization, Cookie and query values are absent from logs while end-to-end headers still reach the upstream, malformed private-key diagnostics do not echo key bytes, and failed public-key authentication does not log private-key material. Re-run these canaries whenever new logging paths are added. |
| Dependency vulnerability audit | Verified after hardening (local) | `p521` is updated to 0.14.1; `cargo audit --json` reports no known vulnerabilities. `RUSTSEC-2026-0543` is an **unmaintained** notice for `chrono`, not a known vulnerability; its only lockfile path is `russh-util -> chrono` under `cfg(target_arch = "wasm32")`. The previous `p521 0.14.0` vulnerability/yanked warning was resolved by updating to 0.14.1. The only remaining notice is the wasm32-only `chrono 0.4.45` unmaintained warning; `scripts/check-dependency-audit.sh` allows that exact notice and checks all seven native release target graphs for absence of chrono. |
| Supply-chain action pinning | Verified (CI PR #32) | All third-party GitHub Actions are pinned to reviewed full commit SHAs with readable tag/branch comments; checkout credential persistence is disabled. `scripts/check-workflow-action-pins.sh` enforces immutable refs in CI. Dependabot weekly update checks continue to monitor Cargo and GitHub Actions. |
| Configuration and filesystem permissions | Verified (CI PR #30/#31; Unix) | Unix startup rejects target and separately configured jump-host SSH private-key files with group/other permissions before SSH startup and accepts owner-only 0400/0600. The init wizard atomically writes generated config with mode 0600; manually maintained group/other-readable config files emit a chmod 600 warning. Unit tests and the real OpenSSH process harness cover target and separately configured jump-host identities. Windows requires restrictive NTFS ACLs and is not covered by the Unix mode-bit checks. |

## P0 — Failure recovery and lifecycle

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Destination failure isolation | Verified | HTTP/SOCKS5 status mapping tests; destination refusal/timeout must not invalidate a healthy SSH session. |
| SSH session generation handoff and cancellation safety | Verified | Regression tests cover lost-wakeup, stale-generation/per-attempt timeout races, and stale probe cancellation. A test-only one-shot panic injected after a real SSH channel-open confirmation proves the supervisor requests disconnect on Session #1 and the same client request recovers on Session #2; caller retry waits until the fail-closed disconnect request completes. |
| Tunnel admission closure and SSH disconnect ordering | Verified (local; CI pending) | The admission gate closes before listener shutdown, cancels in-flight setup, rejects already-accepted requests that have not issued CONNECT, and waits for admitted setup to leave before tunnel drain. A race review found and fixed the subscribe-after-check lost-notification window; the regression test verifies shutdown notification remains observable. After tunnel drain, target and Jump Host receive explicit SSH `DISCONNECT` and their callbacks are awaited with bounded waits. Real OpenSSH tests verify both callbacks and reconnect-backoff cancellation. |
| Client disconnect, duplex transfer and half-close | Verified | HTTP CONNECT and SOCKS5 loopback E2E tests; full-duplex payload and EOF assertions under bounded backpressure. |
| SSH transport loss during active tunnels | Verified (local; CI pending) | The real OpenSSH harness holds 32 active SOCKS5 tunnels, kills the sshd processes, verifies every tunnel observes EOF/reset, restarts sshd, and verifies a replacement session carries a new tunnel. |
| SIGINT/SIGTERM and graceful drain | Verified (local; CI pending) | Process tests verify Ctrl+C exits 130 and handled SIGTERM exits 0 for systemd semantics. Real OpenSSH tests hold simultaneous HTTP CONNECT and SOCKS5 tunnels across SIGTERM, prove both listeners stop accepting immediately, transfer additional bytes through both tunnels during drain, reject a SOCKS5 CONNECT request on a TCP connection accepted before SIGTERM, then close the established tunnels and verify clean exit. With a Jump Host configured, both target and Jump Host disconnect callbacks complete. Shutdown during reconnect backoff exits without another attempt. A separate run leaves both tunnels open and verifies the hard 30-second deadline terminates the process after 30,044 ms and closes both clients. The unexpected-listener-exit cleanup path now uses the same 30-second hard deadline, although that fault path has not yet been process-level injected. A real systemd service start/health/readiness/metrics/SIGTERM-stop smoke also passed on the development Box; this does not validate the production unit, endpoint or credentials. |
| Reconnect storm / repeated server restart | Verified (local; CI pending) | After the initial 32-active-tunnel outage, three additional restart cycles each interrupted eight active tunnels, recovered a new SSH generation and re-established a tunnel. Proxy FD count returned to 11 after every cycle (baseline 11); CI execution is pending. |

## P0 — Capacity and resource bounds

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Shared connection limit | Verified | HTTP and SOCKS5 share one semaphore; default is 1024 and config is bounded to 65536. A cross-listener loopback test fills a four-slot pool, proves excess sockets queue, confirms a disconnected client releases a permit for a queued connection, and verifies all permits return after cleanup. Real SSH load validates 1024/2048 concurrently. |
| Outstanding SSH channel-open bound | Verified | Global in-flight open cap raised from 1024 to 4096 after the 2048-channel test exposed capacity rejections; 2048/2048 simultaneous real SSH tunnels then passed. The cap remains finite to protect against a non-responsive sshd.
| Overflow-safe startup buffer budget guard | Verified | Startup rejects overflow and any aggregate estimate above 512 MiB, including both copy buffers, each SSH receive window, per-channel/task state and the shared Jump Host window; unit tests cover defaults, 2048 default-profile capacity, over-budget and overflow. |
| Measured runtime memory at load | Verified (loopback baseline) | Latest five-second real OpenSSH holds sampled sshproxy peak RSS at 46.7 MiB for 1024 tunnels and 118.5 MiB for 2048. Repeat on production-equivalent hardware and account for OS/SSH server memory before setting host budgets. |
| High-concurrency throughput | Verified (functional loopback baseline; CI pending) | Latest real OpenSSH run held 1024/1024 and 2048/2048 established tunnels for five seconds with zero failures and exact echo verification. At 4 KiB payloads, measured throughput was 1.21/2.22 MiB/s and setup-plus-echo p95 latency was 1.52/2.15 s (the five-second hold is excluded). These are runner/loopback baselines, not production SLOs. |
| File descriptor capacity and recovery | Verified (local; CI pending) | With `RLIMIT_NOFILE=64`, startup reserves 32 descriptors and caps active proxy connections at 32. The harness opens 96 idle clients, verifies no EMFILE loop occurs, releases the idle clients, then establishes a fresh SOCKS5 tunnel and verifies exact echo payload recovery. |
| Long-duration soak and production throughput SLO | Blocked (production environment required) | Added `scripts/soak-socks5.py` for sustained bidirectional tunnels with RTT sampling, throughput, CPU, RSS and FD reporting plus JSON output; the harness also supports a non-reading-client backpressure phase and an RSS ceiling. Its 10-second/16-tunnel smoke passed locally; this is harness validation only. Run a multi-hour soak on production-equivalent hosts and set/verify explicit throughput, p95/p99 latency, error-rate, CPU, memory and recovery SLOs before sign-off. |

### Capacity test profile

Run against a dedicated OpenSSH test server and a deterministic echo/upstream service; do not
run an uncontrolled load against production systems. The CI integration harness provisions disposable local OpenSSH daemons and an asynchronous loopback echo server. The current local results are functional loopback baselines only; they do not represent production network latency, hardware throughput, or a sustained soak test.

1. Functional baseline: 1024 and 2048 concurrent established tunnels, five-second hold, 4 KiB exact echo payloads; run `scripts/test-openssh-integration.sh`.
2. Production characterization: run `scripts/soak-socks5.py` for at least 6 hours (preferably 24 hours) on production-equivalent hosts, with the intended connection count, 64 KiB and 1 MiB payload profiles, and the real SSH network path. Include a dedicated backpressure run, e.g. `--payload-bytes 1048576 --backpressure-hold-seconds 5 --backpressure-interval-seconds 60 --rss-limit-mib <approved-budget>`. Capture its JSON report. Agree numeric throughput, p95/p99 RTT, error-rate, CPU and RSS SLOs before the run; this repository intentionally does not invent production thresholds.
3. Faults: drop SSH transport at peak load, restart sshd, interrupt 10% of clients, then restore.
4. Capture: offered/accepted/failed connections, throughput, p50/p95/p99 setup latency, CPU,
   sampled peak RSS/FDs, reconnect count and time-to-recovery.
5. Initial acceptance targets (adjust only with recorded hardware/SLO rationale): no panic or
   unbounded growth; no leaked active-connection gauges/FDs after clients close; all accepted
   streams either complete or fail within configured timeouts; after SSH recovery new tunnels
   succeed within 2 minutes; process RSS remains below the documented host budget.

## P1 — Real OpenSSH integration

| Scenario | Status | Acceptance evidence / next action |
|---|---|---|
| Normal public-key authentication and pinned host key | Verified (local; CI pending) | `scripts/test-openssh-integration.sh` passed against disposable local OpenSSH daemons with generated keys; the real SSH session carried an end-to-end SOCKS5 echo tunnel. |
| Jump host / ProxyJump equivalent | Verified (local; CI pending) | Two independent local sshd instances passed end-to-end forwarding through the jump host, with separate target and jump host-key pins. |
| Authentication failure | Verified (local; CI pending) | An unauthorized generated client key was rejected; no session was established and private-key material was absent from sshproxy logs. |
| Host-key mismatch (target and jump) | Verified (local; CI pending) | Live target and jump-host host-key mismatches were independently rejected by the OpenSSH integration harness. |
| Network delay, packet loss and abrupt reset | Verified | CI run [46341258082](https://github.com/aisearchkit/sshproxy/actions/runs/46341258082) actually applied `tc netem` with 40 ms delay, 10 ms jitter and 0.5% loopback loss. Separate target-side TCP FIN-without-close_notify and TCP RST cases were observed as TLS truncation/transport errors. |
| TLS application-data integrity and shutdown | Verified | CI run [46341258082](https://github.com/aisearchkit/sshproxy/actions/runs/46341258082) preserved exact 1 KiB, 64 KiB and 1 MiB TLS payloads, 24 concurrent TLS sessions, and bidirectional clean close_notify; abrupt FIN/RST were not misclassified as clean TLS shutdown. |
| Active tunnels during Jump Host loss | Verified | CI run [46341258082](https://github.com/aisearchkit/sshproxy/actions/runs/46341258082) killed the jump host with 16 end-to-end tunnels active; all observed EOF/reset, the jump host restarted, a new SSH generation was established and a new end-to-end tunnel succeeded. |

## P1 — Operations and observability

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Prometheus metrics and alerts | Partial | All seven production alert rules pass `promtool check rules`. A real local Prometheus 2.45 + Alertmanager 0.26 pipeline evaluated the production `SSHProxySSHSessionUnavailable` expression and delivered the firing alert to an HTTP webhook; the smoke test accelerates only the pending duration to zero. The production 2-minute pending duration and the operator's real PagerDuty/Slack/email receiver, credentials, routing and acknowledgement still need an environment-specific delivery exercise. |
| Liveness/readiness endpoints | Verified (metrics listener) | `GET /healthz` is process-service liveness and remains 200 during SSH reconnect; `GET /readyz` returns 503 until the SSH session is established. Endpoints are only available when the optional metrics listener is enabled. Loopback-only deployment is documented. |
| systemd unit and hardening | Verified (isolated systemd host; CI run #28) | `systemd-analyze verify` passed and the unit was installed and exercised under the Box host's real systemd manager as a dedicated unprivileged user. Start, `/healthz`, `/readyz` (503 while SSH is down), `/metrics`, `LimitNOFILE=65536`, `TimeoutStopSec=35s`, journald shutdown log and clean SIGTERM stop all passed in CI run [46999369543](https://github.com/aisearchkit/sshproxy/actions/runs/46999369543). Repeat on the target production distribution/host before deployment. |
| Log operations | Partial | `--log-format systemd` exists. Document journald retention, rate limits, and secret-safe diagnostics. |
| Upgrade and rollback | Partial (automated; VM exercise pending) | `scripts/deploy-systemd.sh upgrade` verifies the service `ExecStart`, adjacent archive checksum and embedded version, rejects unsafe tar members, snapshots binary/config, atomically replaces the binary, restarts systemd, and requires liveness/readiness checks and optionally runs an operator-supplied HTTP CONNECT/SOCKS5 E2E smoke command. Failed verification restores the snapshot automatically. `rollback --backup-dir` restores a selected snapshot and retains a pre-rollback safety copy. `scripts/test-deploy-systemd.py` exercises success, manual rollback, wrong ExecStart, checksum/sidecar errors, unsafe archive links, snapshot tampering, failed restart/health/E2E-smoke auto-rollback and bounded smoke timeouts with isolated command shims. Rehearse on a disposable Linux VM with the actual systemd unit, filesystem permissions and SSH path before production use. |

## P1 — Release and platform verification

| Item | Status | Acceptance evidence / next action |
|---|---|---|
| Cross-platform release builds | Partial | Release workflow builds Linux GNU/musl, macOS Intel/ARM and Windows targets. A successful cross-build is not a native runtime test; native runtime coverage includes Linux GNU x86_64/ARM64, macOS Intel/ARM and Windows x86_64; Linux musl remains compile-only. |
| Native smoke tests | Verified (CI PR #35; five native targets) | `scripts/native_runtime_smoke.py` validates version/help, malformed-config rejection, real HTTP/SOCKS5/metrics listener startup, HTTP CONNECT unavailable-upstream status mapping, SOCKS5 greeting, `/healthz`, expected `/readyz`=503 without SSH, metrics exposition and graceful shutdown (SIGTERM on Unix; Ctrl+Break on Windows). PR/release workflow runs it on native Linux GNU x86_64/ARM64, macOS Intel/ARM64 and Windows x86_64. Linux musl targets remain compile-only. This smoke does not prove real SSH forwarding on each OS; full OpenSSH E2E remains Linux CI coverage. |
| Artifact integrity | Verified (CI PR #34; v0.0.11 assets) | Release packaging verifies each archive against its SHA-256 sidecar before upload. `scripts/verify_release_checksums.py <download-directory>` verifies downloaded `.tar.gz` and `.zip` assets and fails on missing/orphaned sidecars or mismatched digests; CI tests cover tampering and missing files. All 7 v0.0.11 archives and 7 sidecars were downloaded and verified. |
| Release rollback | Partial (real systemd host rehearsal; disposable VM pending) | Linux/systemd can restore a prior binary/config snapshot with `scripts/deploy-systemd.sh rollback`; each snapshot carries binary/config SHA-256 values and the helper saves a pre-rollback safety snapshot. `scripts/test-deploy-systemd-live.sh` exercises a real systemd unit, actual SSH host-key pinning, HTTP CONNECT/SOCKS5 echo, explicit rollback, and injected E2E/startup auto-rollback. It passed on the development Box's Ubuntu 24.04 systemd host. A separately provisioned disposable VM and a real previous-release redeployment remain required. |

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

The audit script accepts only the exact reviewed informational notice for unmaintained, wasm32-only `chrono` 0.4.45. The vulnerable/yanked `p521` 0.14.0 was updated to 0.14.1; the yanked `pin-project-lite` notice is no longer present in the current audit output.
It fails on all known vulnerabilities, any other advisory warning, or if chrono appears in any
native release target graph. Re-check the dependency path whenever `russh` / `russh-util`
is upgraded.

## Evidence from this hardening iteration

- Debug test suite: **103 passed, 0 failed**; Release test suite: **103 passed, 0 failed** (including channel-open late-response metrics and pending-open concurrency regressions).
- Clippy with `-D warnings`, rustfmt check, dependency audit script, and release build: passed.
- Process-level signal smoke: SIGINT exits 130; handled SIGTERM exits 0 so systemd records an intentional stop as successful.
- Real OpenSSH shutdown/soak harness smoke: 16/16 tunnels sustained 10 seconds with zero failures (55.52 MiB/s bidirectional loopback throughput, sampled RTT p50/p95/p99 2.21/3.43/4.58 ms, process FD 12 -> 12, sampled peak FD 28, peak RSS 18.4 MiB). This validates the harness only, not a production SLO.
- Real OpenSSH SIGTERM drain: one active HTTP CONNECT and one active SOCKS5 tunnel both transferred additional payload after SIGTERM; listeners stopped accepting new connections immediately; graceful exit completed without hitting the deadline.
- Real OpenSSH SIGTERM hard boundary: with one active HTTP CONNECT and one active SOCKS5 tunnel intentionally held open, the process logged the forced-abort path and exited after 30,034 ms; both clients observed closure. The timeout branch uses immediate process exit after logging because a wedged detached SSH/Tokio task can otherwise keep runtime teardown alive beyond the configured deadline.
- Real OpenSSH integration: direct public-key authentication and SOCKS5 echo, one sshd restart/reconnect, two-hop jump-host forwarding, target and jump-host host-key mismatch rejection, and unauthorized client-key rejection all passed.
- Active-tunnel transport fault injection: 32 established tunnels all observed EOF/reset after sshd was killed; the replacement session reconnected and accepted a new tunnel.
- Real SSH concurrency: 1024/1024 and 2048/2048 simultaneous SOCKS5 tunnels held for five seconds; exact echo checks passed. Peak FDs: 1035/2061 (13/13 after drain); sampled peak RSS: 42.5/110.3 MiB; 4 KiB echo throughput: 1.26/2.23 MiB/s; setup-plus-echo p95: 1.34/2.06 s.
- Cross-protocol shared semaphore: verified at a four-connection test cap, including queued acceptance and permit recovery. Real OpenSSH 1024/2048 tests separately validate high-concurrency channel behavior.
- SOCKS5 load harness self-test: 32/32 connections and exact echo payloads passed against a local mock SOCKS5 server; not an SSH proxy performance result.
- systemd runtime: actual systemd manager smoke passed with a temporary installation, dedicated service account, hardened unit, `/healthz`=200, `/readyz`=503 while SSH is unavailable, metrics scrape, configured resource limits and clean SIGTERM stop.
- Prometheus: all seven production rules passed `promtool check rules`; Prometheus and Alertmanager processes were started with isolated configs and a real webhook received `SSHProxySSHSessionUnavailable`. The alert's pending duration was accelerated only in the delivery smoke; production notification destinations still require operator validation.
- Expanded local OpenSSH fault-injection run passed: `tc netem` delay 40 ms +/-10 ms and 0.5% loss; TLS 1 KiB/64 KiB/1 MiB exact payloads; bidirectional TLS close_notify; TCP FIN without close_notify; TCP RST; 24 concurrent TLS sessions; 32 active tunnels during direct sshd loss; three further active-tunnel restart cycles; and 16 active tunnels during Jump Host loss/recovery. Every repeated direct restart returned sshproxy FD count to baseline 11.
- Latest expanded local OpenSSH run passed 1024/1024 and 2048/2048 simultaneous SSH tunnels. Sampled peak RSS was 42.7/111.3 MiB; peak FDs were 1035/2059 and end FDs returned to 11/11. 4 KiB echo throughput was 1.25/2.45 MiB/s; setup-plus-echo p95 was 1.39/1.44 s (five-second hold excluded). These are local loopback baselines, not production SLOs.
- SSH channel-open observability now includes request-correlated debug logs and Prometheus in-flight, started, confirmed, rejected, error, timeout, late-response and duration histogram metrics. The duration starts at russh API submission, not a wire-level packet timestamp.
- CI run [46999369543](https://github.com/aisearchkit/sshproxy/actions/runs/46999369543) passed all jobs, including systemd lifecycle, OpenSSH panic fault injection, 1024/2048 concurrency and the expanded channel-open-under-load diagnostics. The additional process-level remote-listener rejection checks are covered by the current follow-up PR and will be marked CI-verified after its workflow passes.
- Latest local OpenSSH channel-open scheduling run correlated 125 requests: russh local queue-admission wait P50/P95/P99 0.006/0.010/0.021 ms; Session dispatch wait 0.130/1.082/1.760 ms; SSH open/confirmation 1/13/14 ms. During four bulk channels, client-visible channel-open P95 was 15.4 ms; under forced peer-window backpressure, 30/30 probes succeeded with P95 3.9 ms. These loopback measurements do not establish production SLOs.
- Native runtime smoke passed on all five GitHub-hosted native targets: Linux GNU x86_64/ARM64, macOS Intel/ARM64 and Windows x86_64. Each ran version/help, malformed-config rejection, real listener startup, HTTP CONNECT unavailable-upstream mapping, SOCKS5 greeting, health/readiness/metrics and graceful process shutdown (Windows Ctrl+Break).
- Transactional deployment tests passed 11/11 using isolated `systemctl`/`curl` shims: successful upgrade and explicit binary/config rollback, systemd ExecStart mismatch, checksum/sidecar mismatch, unsafe archive links, snapshot tampering, failed restart/readiness/E2E smoke and bounded smoke timeout.
- Live systemd rehearsal passed on the development Box (Ubuntu 24.04.5): the helper replaced an ELF binary with a wrapper that executed the actual release binary; HTTP CONNECT and SOCKS5 each completed bidirectional echo over a locally hosted OpenSSH server with pinned host key. Explicit rollback restored the original ELF hash. Injected post-upgrade E2E failure and candidate startup failure each triggered automatic rollback; the restored service returned ready and passed SSH tunnel smoke. All temporary service units, users, binaries, configs, snapshots and daemons were cleaned up. This Box is not a separately provisioned disposable VM, so the dedicated disposable-VM rehearsal remains outstanding.
- The 6/24-hour production-equivalent soak and numeric throughput/latency/error SLO remain blocked on a representative host and operator-approved targets. Real production notification routing is also not yet exercised; do not sign off Production Ready.

### Current local evidence — 2026-12-05 (v0.0.13 release candidate)

- Application debug suite: **153 passed, 0 failed**; application release suite: **153 passed, 0 failed**.
- Vendored russh library suite: **199 passed, 0 failed**. This includes the regression that `CHANNEL_CLOSE` cannot overwrite an earlier `CHANNEL_EOF` diagnostic.
- `cargo fmt --all -- --check`, Clippy with `-D warnings`, dependency audit, locked debug/release builds, release checksum tests (4/4), deployment transaction tests (11/11), workflow action pin check, signal shutdown tests, Python syntax checks and `git diff --check`: passed.
- Real OpenSSH integration suite: passed, including 1024/1024 and 2048/2048 concurrent tunnels, low-FD recovery, direct SSH and Jump Host restart/recovery, channel-open panic supervision, late channel confirmation cleanup, TLS payload/close-notify, FIN/RST and forced channel-open backpressure. The full integration harness 10-second/16-tunnel soak smoke measured 51.61 MiB/s bidirectional, RTT p50/p95/p99 2.30/4.11/7.04 ms; the final shutdown-harness smoke measured 45.13 MiB/s and 2.68/4.68/8.77 ms, respectively. Both had zero failures, peak RSS about 19.6–19.7 MiB, peak FDs 28 and final FDs 12. These are loopback harness results only.
- Real OpenSSH shutdown suite: active HTTP CONNECT and SOCKS5 tunnels continued transferring during SIGTERM; the pre-accepted SOCKS5 request was rejected; target and Jump Host disconnect callbacks completed; the hard deadline exited after 30,044 ms; reconnect/backoff cancellation passed.
- Native runtime smoke passed on the release binary (`sshproxy 0.0.13`). Real systemd smoke passed on this Box with `LimitNOFILE=65536`, `TimeoutStopSec=35s`, health/readiness/metrics checks and clean SIGTERM stop. These checks used the development Box and a deliberately unavailable SSH endpoint for the systemd-only smoke.
- No production endpoint, production credentials, production Jump Host, production distribution/unit, operator alert receiver, or production-equivalent 6/24-hour load profile was exercised in this iteration. Those remain operator/environment acceptance items; do not mark Production Ready.

### Current release-candidate evidence — 2026-12-10 (v0.0.18, not tagged)

- Application suite: **187 passed, 0 failed, 1 ignored** (the ignored test is a standalone release-mode tunnel timeline overhead benchmark).
- `cargo fmt --all -- --check`, `cargo check --all-targets --all-features --locked`, Clippy with `-D warnings`, all-target/all-feature locked tests, dependency audit, locked release build, native runtime smoke, release checksum tests (4/4), deployment transaction tests (11/11), workflow action pin check, Markdown local-link check, and Python/Bash syntax checks passed.
- Focused vendored russh regressions passed: four channel RX/EOF lifecycle tests and the channel-open queue-reservation cancellation regression.
- Real OpenSSH integration passed: direct and Jump Host authentication, host-key rejection, credential/log redaction, post-confirmation panic supervision, late channel-open cleanup, low-FD recovery, TLS FIN/RST, channel-open load probes and 1024/2048 concurrent tunnels. Both concurrency runs completed with zero failures; sampled throughput was 1.32/2.02 MiB/s and p95 setup/echo latency was 998/2687 ms. These are local loopback harness numbers, not production SLOs.
- Channel-open-under-load probes completed 30/30 in each phase. Multi-bulk-channel p95 was 21.1 ms; forced TCP/window backpressure probe p95 was 2.8 ms. The test confirmed the same SSH Session remained active throughout.
- The 10-second 16-tunnel loopback shutdown soak completed 44,099 round trips with zero failures at 34.44 MiB/s; sampled RTT p50/p95/p99 was 3.57/5.95/8.69 ms. Active HTTP CONNECT/SOCKS5 tunnels drained on SIGTERM; target and Jump Host disconnect callbacks completed; the hard deadline and reconnect cancellation tests passed.
- Real systemd start/health/readiness/metrics/SIGTERM stop passed; Prometheus rules parsed and Alertmanager delivered the firing alert to the local webhook.
- GitHub CI passed for the organization follow-up at [48457468623](https://github.com/aisearchkit/sshproxy/actions/runs/48457468623). Native runtime smoke passed on Linux x86_64/ARM64, macOS Intel/Apple Silicon and Windows x86_64 at [48457468555](https://github.com/aisearchkit/sshproxy/actions/runs/48457468555).
- The optimized release binary built and its native runtime smoke passed. A full `cargo test --release` test-binary link was attempted in the constrained Box but was killed by the environment's memory limit; this command is not part of CI. The normal all-feature test suite and optimized release build both passed.
- The browser retry fix still needs verification against the maintainer's actual browser + SSH server + aTrustVPN path. No production destination/credentials, representative multi-hour profile, operator-approved numeric SLO or separately provisioned disposable VM was exercised. Do not label this release Production Ready.

## Production sign-off

Do not label a release **Production Ready** until every P0 row is Verified, all P1 Blocked
items have been exercised in a representative deployment environment, artifact checksums
are verified, and an operator has approved the capacity/SLO results. Record the release tag,
commit SHA, test environment, load profile, observed metrics and rollback result here.


### Release candidate evidence — 2026-12-11 (v0.0.19, pending tag and remote CI)

- Updated the locked `p521` dependency from 0.14.0 to 0.14.1. `cargo audit` reports no vulnerabilities; the only remaining warning is the existing wasm32-only `chrono` 0.4.45 unmaintained notice, which the exact-scope audit script accepts after confirming chrono is absent from native release graphs.
- Replaced the copy-buffer-only 512 MiB check with a conservative capacity estimate that includes two application copy buffers, the per-tunnel SSH receive window, 32 KiB per-channel/task-state allowance, and the single shared Jump Host channel window (`max(4 × SSH window, 8 MiB)`). Default SSH channel window is now 128 KiB so 1024 default tunnels fit the configured budget; the 2048-tunnel integration profile explicitly uses 128 KiB; larger custom windows reduce accepted capacity or fail startup. This is an admission estimate, not a hard RSS guarantee: kernel socket buffers, allocator fragmentation, crypto/session state and remote-side memory are not fully represented.
- Linux startup reads `/proc/self/limits` and caps active proxy connections to the soft `RLIMIT_NOFILE` minus a 32-FD reserve. Other platforms retain OS-level EMFILE handling; they do not claim a computed capacity.
- `max_packet_size` is now rejected above 65535, matching the russh client transport constraint and preventing the previous runtime error-level warning for values above 65535.
- Added tracked, bounded SSH channel-close cleanup for `ChannelConn` drop paths, close in-flight/completed/error/timeout Prometheus counters, and a connector shutdown barrier that waits up to four seconds for tracked closes before disconnecting SSH. The real OpenSSH process-level shutdown test now asserts close work is complete and error/timeout counters are zero before exit.
- Changed `ChannelConn::poll_read` to drain bytes already queued by russh before surfacing session invalidation. Added a real russh client/server regression test for queued data followed by invalidation. The pending-read interruption test remains in place.
- Extended `scripts/soak-socks5.py` with a deliberate non-reading-client backpressure phase and an optional sampled peak-RSS ceiling. The harness can be used for 6/24-hour acceptance runs, but no such long-duration run has been performed in this Box session. A representative SSH endpoint, target, host memory budget and operator-approved SLO are still required.
- Final local verification: `cargo test --all-targets --all-features --locked` passed **194 tests, 0 failed, 4 ignored**; `cargo clippy --all-targets --all-features --locked -- -D warnings`, `cargo fmt --all -- --check`, dependency audit, Python/Bash syntax checks and `git diff --check` passed.
- Full local OpenSSH integration passed: 1024/1024 and 2048/2048 tunnels, 1.30/2.03 MiB/s throughput, 1.05/2.66 s p95 setup-plus-echo latency, peak RSS 49.4/120.9 MiB, peak FDs 1035/2059, final FDs 11. The low-FD test verified `RLIMIT_NOFILE=64` caps accepted proxy connections at 32 after the 32-FD reserve and recovers after clients close. Channel-open-under-load passed all 30 probes in each phase; P95 was 5.2 ms with one bulk channel, 21.2 ms with four bulk channels, and 6.1 ms during forced peer-window backpressure.
- Process-level OpenSSH shutdown passed with 16 active tunnels, 276 bidirectional round trips including 48 deliberate 1 MiB backpressure/recovery cycles, and zero failures; throughput 54.58 MiB/s, RTT P50/P95/P99 473.68/875.19/875.19 ms, sampled peak RSS 24.5 MiB and peak FDs 29. On SIGTERM the process exited after 30,051 ms with HTTP/SOCKS5, channel-close and session accounting complete; no forced process exit was needed.
- Release-mode isolated microbenchmarks measured global byte-counter updates at 3.7 ns/update (16 million updates across 8 threads), `ConnectReporter` destination-tracker mutex operations at 204.7 ns/update (2 million updates across 8 threads), and real-russh `ChannelConn` adapter construction at 5.01 µs/channel (24 pre-opened channels). These are Box-host baselines, not portable performance guarantees. No optimization was applied because no before/after change has yet demonstrated a repeatable gain; rerun on production-class hardware before choosing sharded atomics, lock redesign or channel allocation changes.
- `cargo check --all-targets --all-features --locked`, all-feature Clippy with `-D warnings`, dependency audit, Python/Bash syntax checks and `git diff --check` passed. Latest revalidation after these changes: `cargo test --all-targets --all-features --locked` passed (194 passed, 4 ignored); all-feature Clippy, formatting, dependency audit, OpenSSH integration (including 1024/2048 tunnels and RLIMIT_NOFILE=64), and process-level OpenSSH shutdown all passed. The 10-second backpressure smoke passed, but no 6/24-hour soak has been run; production acceptance therefore remains open.
