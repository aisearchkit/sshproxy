# Copilot instructions for sshproxy

## Build, test, and lint

This repository is a single Rust binary crate. The standard commands are:

- `cargo build`
- `cargo test`
- `cargo check`
- `cargo fmt`
- `cargo clippy --all-targets --all-features -- -D warnings`
- `make test`, `make clippy`, `make release`, `make debug`

For a single test, run the name filter directly:

- `cargo test parse_config_duration`
- `cargo test window_size_parses_and_enforces_bounds`
- `cargo test config::config_duration_tests::parse_config_duration`

The project also exposes an interactive setup flow via `sshproxy init`; the normal runtime path is `sshproxy -c my.conf`.

## High-level architecture

The code is organized around a single abstraction layer and two protocol adapters:

- `main.rs` parses CLI args, loads the YAML config, binds the HTTP/SOCKS5 listeners, sets up logging, and starts the SSH-backed connector.
- `config.rs` defines the YAML schema (`proxy:`, `ssh:`, `metrics:`) and custom deserializers for human-friendly values like `10s`, `1m`, `8K`, and `2M`. It also expands `~` and environment variables in config paths.
- `ssh_connector.rs` is the core runtime: it owns the long-lived SSH session, performs reconnect/backoff, tracks per-destination poisoning for dangerous destinations, and distinguishes between "the SSH session died" vs "this one destination failed to connect".
- `connector.rs` defines the `Connector` trait and `ConnectError` enum. This is the key separation point: proxy implementations stay ignorant of SSH details and work against a generic tunneled connection abstraction.
- `proxy_http.rs` handles both `CONNECT host:port` and plain absolute-form HTTP requests by opening a tunnelled connection and relaying traffic. It maps transport errors to HTTP status codes.
- `proxy_socks5.rs` implements the SOCKS5 TCP CONNECT flow and mirrors the same tunnel semantics.
- `connect_log.rs` and `metrics.rs` handle structured logging and counters for reconnects, failed destinations, and connection health.

The practical rule that shapes the codebase: destination failures are not treated as SSH session failures unless the SSH layer itself is unhealthy. A failed or slow upstream destination should only affect that destination, not reconnect the whole SSH session.

## Key conventions

- Configuration uses YAML and custom `serde-saphyr` deserializers rather than plain `Duration`/`usize` fields. Keep new config fields consistent with the `deserialize_duration`, `deserialize_duration_opt`, `deserialize_proxy_timeout`, and `deserialize_*_size` helpers in `config.rs`.
- Duration and byte values use the project’s human-readable syntax: `10s`, `1m`, `2h`, `8K`, `2M`, etc. Do not add raw numeric YAML values in a way that bypasses these helpers.
- `~` and `$VAR`/`${VAR}` path expansion is expected in config values for SSH identity and public key files. If you add config-path fields, they should normally use the `deserialize_expanded_path*` wrappers.
- The project distinguishes between `NoSession`, `OpenTimeout`, `Rejected`, `Blocked`, and `SessionLost` in `ConnectError` and intentionally makes the text of those errors reflect whether the SSH session is the problem. This is a core behavioral contract.
- When in doubt about destination failure semantics, prefer the logic in `ssh_connector.rs` and `connector.rs` over ad hoc reconnect heuristics.
- Unit tests are colocated with the module they cover (`#[cfg(test)]` inside files), and the codebase includes regression tests for config parsing and SSH algorithm handling.
- `main.rs` does not use a `run` subcommand for the usual case; interactive setup is triggered by a special `init` first argument, and the rest of the binary expects `-c/--config`.

## Notes for edits

- Prefer surgical changes in the affected module rather than introducing new layers unless the architecture clearly requires it.
- If you change config semantics, update the corresponding YAML parser code and regression tests in the same file.
- If you adjust reconnect behavior or connection-error classification, preserve the distinction between destination outages and actual SSH session loss.
