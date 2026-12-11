# sshproxy 0.0.19 — SSH channel cleanup, bounded capacity and backpressure safety

sshproxy 0.0.19 strengthens resource admission and shutdown correctness for high-concurrency SSH tunnels. It accounts for SSH receive-window memory, respects the Linux file-descriptor limit, tracks channel cleanup before disconnect, and preserves bytes already queued when a Session is invalidated.

## Capacity and resource admission

- Include per-tunnel SSH channel receive-window memory and channel/task state in the admission estimate, and account for the shared Jump Host channel window once.
- Set the default SSH channel window to 128 KiB so 1024 default-sized tunnels fit the 512 MiB admission budget. Custom windows reduce admitted capacity or fail validation when the configured budget cannot accommodate them.
- Cap accepted connections using Linux soft `RLIMIT_NOFILE` minus a 32-FD reserve; verify recovery when descriptors are released.
- Reject `max_packet_size` values above the russh transport limit.

## SSH lifecycle correctness

- Track asynchronous channel-close work and bound cleanup time. Export close in-flight, completed, error and timeout metrics, and wait for tracked closes before SSH disconnect during shutdown.
- Drain already-queued russh channel bytes before returning Session invalidation to the reader.
- Add real russh coverage for queued data followed by invalidation, and assert that process shutdown completes channel cleanup before disconnect.

## Backpressure and dependency audit

- Add deliberate non-reading-client backpressure/recovery phases and optional sampled RSS limits to the SOCKS5 soak harness.
- Update `p521` to 0.14.1. The dependency audit passes; the remaining `chrono` notice is limited to wasm32 and absent from native release target graphs.
- Add isolated release-mode performance baselines for global byte counters, destination tracking lock operations and real russh channel-adapter construction. No hot-path redesign was applied without a repeatable before/after gain.

## Validation

- All-target/all-feature application suite: **194 passed, 0 failed, 4 ignored**.
- Formatting, all-feature Clippy with warnings denied, dependency audit, locked build, release checksum tests, deployment transaction tests, Python/Bash syntax checks and `git diff --check` passed.
- Real OpenSSH integration passed: 1024/1024 and 2048/2048 tunnels, low-FD admission/recovery, direct and Jump Host recovery, TLS FIN/RST and 30/30 channel-open probes in each bulk/backpressure phase. Peak sampled RSS was 47.2 MiB and 116.6 MiB for the 1024- and 2048-tunnel profiles; these are local harness observations, not production capacity guarantees.
- Real OpenSSH shutdown passed with 16 active tunnels, 276 bidirectional round trips, 48 deliberate 1 MiB backpressure/recovery cycles and zero failures. Throughput was 54.58 MiB/s, sampled peak RSS 24.5 MiB, and tracked channel-close and Session accounting completed before SSH disconnect.
- The short backpressure smoke does not replace a production-equivalent 6/24-hour soak. Production acceptance remains open; no production endpoint, credentials or operator-approved SLO were exercised.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.18...v0.0.19
