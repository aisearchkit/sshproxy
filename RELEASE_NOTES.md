# sshproxy 0.0.22 — Aligned dashboard and compact events

This release polishes the full-screen terminal dashboard.

## Dashboard

- Align connection, traffic and SSH channel metric columns with fixed-width fields.
- Render recent connection events as concise, readable rows with clock time, protocol, destination and SSH channel setup duration.
- Keep detailed timestamped logs unchanged in `--log-file`; only the dashboard presentation is compacted.

## Validation

- `cargo fmt --all -- --check`
- `cargo test --all-targets --all-features --locked`
- `cargo clippy --all-targets --all-features --locked -- -D warnings`
- Locked optimized release build and native runtime smoke

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.21...v0.0.22
