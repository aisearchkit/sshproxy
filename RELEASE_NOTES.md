# sshproxy 0.0.24 — Multiplexed SSH rekey stability

This release fixes a session-level buffering limit that could incorrectly treat a single channel receive window as the entire SSH session budget. Multiplexed sessions now scale the pending-packet budget with channel count while retaining a hard 512 MiB ceiling.

## SSH reliability and diagnostics

- Prevent valid concurrent channel traffic from triggering premature rekey pending-buffer-limit disconnects.
- Apply the corrected budget consistently to russh client and server sessions.
- Log pending bytes, configured limit, channel count, and per-channel receive window when the budget is exceeded.
- Document the buffering model and its operational boundary.

## Performance and regression coverage

- Add an SSH-backed 1/10/100 MiB bidirectional SOCKS5 throughput benchmark with payload verification and CPU/RSS/FD sampling.
- Add a real OpenSSH 32-channel rekey/backpressure integration soak.

## Validation

- `cargo fmt --all -- --check`
- `cargo test --locked`
- `cargo clippy --locked --all-targets -- -D warnings`
- Vendored russh tests and Clippy
- GitHub CI and Native Smoke
- Real OpenSSH 32-channel rekey/backpressure soak

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.23...v0.0.24
