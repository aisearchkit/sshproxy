# sshproxy 0.0.23 — Reliable interactive diagnostics

This release hardens the terminal debugging and packet-capture workflow.

## Dashboard diagnostics

- `D` toggles temporary DEBUG logging when `RUST_LOG` is not explicitly configured. Explicit environment filters remain authoritative.
- `P` starts/stops full bidirectional payload capture for HTTP Forward, HTTP CONNECT and SOCKS5 tunnels.
- PCAP records use stable, per-trace synthetic TCP endpoints to keep unrelated requests separate in Wireshark, with valid IPv4/TCP checksums.
- Buffered capture writes are flushed and synced when stopped; size-limit and write-error states are distinguished, and finalization failures are reported.
- Capture files remain in the system temporary directory and are limited to 256 MiB.

## Validation

- `cargo fmt --all -- --check`
- `cargo test --all-targets --all-features --locked`
- `cargo clippy --all-targets --all-features --locked -- -D warnings`
- Locked optimized release build and native runtime smoke

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.22...v0.0.23
