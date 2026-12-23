# sshproxy 0.0.25 — Improved long-running soak diagnostics

This release improves the diagnostic value of sustained SOCKS5 soak tests. When a worker fails, the report now identifies which worker failed, the phase in which it failed, how long it ran, when it last completed a successful round trip, and how many round trips and bytes it transferred in each direction.

## Soak test diagnostics

- Record the worker index and failure phase for each failed tunnel.
- Record failure elapsed time and the last successful round-trip time.
- Include completed round trips and per-direction transfer counters.
- Preserve the existing soak workload and runtime behavior; this change improves reporting rather than changing proxy data paths.

## Validation

- GitHub CI: all checks passed (run 51220590735).
- Native platform smoke: Windows x86_64, macOS x86_64/ARM64, Linux x86_64/ARM64 passed (run 51220590768).
- Real OpenSSH 32-tunnel backpressure diagnostic regression: 30-second run, 32/32 tunnels established, zero failures, 1,748 round trips, 64 backpressure events, and file descriptors returned to baseline.

The separate 6-hour soak was intentionally stopped before completion and is not represented as a passed test. Production-equivalent long-duration SLO acceptance remains open.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.24...v0.0.25
