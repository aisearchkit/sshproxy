# sshproxy 0.0.21 — Full-screen terminal dashboard

sshproxy 0.0.21 replaces the scrolling terminal log view with a live dashboard. It presents runtime state as a stable screen rather than continuously appending text.

## Dashboard

- Full-screen, in-place display of SSH session state, reconnects, uptime, HTTP/SOCKS5 listener state, active/total/failed connection counts, throughput, byte totals, SSH channel lifecycle counters and process memory.
- Bounded recent-event panel; logs are captured and rendered in place instead of scrolling the terminal. `--log-file` continues to preserve detailed logs, and `--no-ui` remains available for headless/systemd use.
- Successful HTTP CONNECT, HTTP forward and SOCKS5 connections are surfaced with destination host/port and SSH channel setup duration.
- The terminal alternate screen and cursor are restored on shutdown and panic.

## Validation

- `cargo test --all-targets --all-features`: 195 passed, 0 failed, 4 ignored.
- Clippy with all targets/features and warnings denied: passed.
- Locked optimized release build: passed.
- Native runtime smoke, release checksum tooling tests and systemd deployment tests: passed.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.20...v0.0.21
