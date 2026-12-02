# sshproxy 0.0.11 — quieter HTTP keep-alive timeout diagnostics

sshproxy 0.0.11 improves the severity and wording of HTTP client-header timeout logs. An idle keep-alive connection or incomplete client header that reaches the configured `client_header_timeout` is normal connection cleanup, not an upstream/proxy failure, and is now logged at debug level.

## HTTP diagnostics

- Identify Hyper client-header read timeouts separately from genuine HTTP connection failures.
- Keep the existing connection close behavior and configured `client_header_timeout` unchanged.
- Preserve error-level logging for non-timeout HTTP connection failures.

## Compatibility

No configuration keys, defaults, or timeout values change in this release. Existing v0.0.10 configurations remain valid without migration. HTTP forwarding, SSH Session scheduling, SOCKS5 behavior, and tunnel half-close semantics are unchanged.

## Validation

- 136/136 application tests in debug and release.
- 198/198 vendored russh tests.
- Clippy with warnings denied, formatting, dependency audit, debug/release builds, and signal-shutdown tests.
- Real OpenSSH integration covering TLS payload integrity, FIN/RST, network impairment, backpressure, reconnect, and 1024/2048 concurrent tunnels.

## Production readiness

**This release is not declared Production Ready.** The loopback concurrency tests and short soak smoke validate functionality and the test harness; they do not establish production throughput SLOs or long-duration stability. A 6–24 hour soak on production-equivalent hardware, agreed throughput/latency/error targets, and environment-specific operational sign-off remain required. See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.10...v0.0.11
