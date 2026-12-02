# sshproxy 0.0.9 — SSH lifecycle and proxy architecture hardening

sshproxy 0.0.9 focuses on correctness at timeout, cancellation, and shutdown boundaries. It also reorganizes the proxy and SSH implementation into smaller modules without changing the core HTTP/SOCKS5 forwarding model.

## Important configuration migration

This release changes several configuration keys. Unknown legacy keys are rejected; there are no silent aliases or fallback behaviors.

| Previous key | New behavior |
|---|---|
| `proxy.http.upstream_handshake_timeout` | Remove it. Hyper's HTTP/1 client handshake only constructs local objects and does not perform upstream network I/O. |
| `proxy.http.request_body_timeout` | Rename to `proxy.http.request_send_timeout`; it covers request headers, body streaming, and upstream flush. |
| `proxy.connect_timeout` | Split into `proxy.session_ready_timeout`, `proxy.channel_open_timeout`, and `proxy.tunnel_setup_timeout`. |

`proxy.http.client_header_timeout` is now explicitly configurable. `proxy.http.response_header_timeout` starts only after the request has been completely sent and flushed, including an empty-body request. See [CONFIGURATION.md](CONFIGURATION.md) for defaults and examples.

Example:

```yaml
proxy:
  http:
    listen: 127.0.0.1:2080
    client_header_timeout: 30s
    request_send_timeout: 60s
    response_header_timeout: 10s
  socks5:
    listen: 127.0.0.1:3080
    negotiation_timeout: 10s
  session_ready_timeout: 10s
  channel_open_timeout: 10s
  tunnel_setup_timeout: 30s
```

## Reliability changes

- Make SSH Session readiness, channel-open, and total tunnel setup separate, correctly enforced deadlines.
- Cancel channel-open requests before local russh queue admission when the caller times out or disconnects.
- Track requests already submitted to SSH until the server responds; close late successful channels.
- Guard the oneshot channel handoff so cancellation immediately after result delivery cannot orphan a confirmed SSH channel.
- Bound DNS resolver work so stalled libc resolution cannot exhaust Tokio's blocking pool or delay runtime shutdown.
- Gracefully close idle HTTP and metrics keep-alive connections while allowing established tunnels to drain.
- Correct SOCKS5 error mapping for SSH Session-readiness failures and improve timeout diagnostics.

## Architecture and validation

The refactor separates CLI/logging, config resolution, metrics serving, HTTP forwarding/body lifecycle, SSH Session/channel/pending-open lifecycle, and pure UI rendering.

Validation on the release source:

- 134/134 application tests in debug and release.
- 198/198 vendored russh tests.
- Clippy with warnings denied, debug/release builds, rustdoc with warnings denied, dependency audit, shell/Python syntax checks.
- Real OpenSSH integration covering delayed channel-open cleanup, TLS payload integrity, FIN/RST, network impairment, backpressure, low-FD recovery, SSH/Jump Host reconnect, and 1024/2048 concurrent tunnels.
- GitHub Actions CI passed for the merged source. The tag-triggered Release workflow builds Linux GNU/musl, macOS Intel/ARM, and Windows artifacts and publishes SHA-256 sidecars.

## Production readiness

**This release is not declared Production Ready.** The loopback concurrency tests and short soak smoke validate functionality and the test harness; they do not establish production throughput SLOs or long-duration stability. A 6–24 hour soak on production-equivalent hardware, agreed throughput/latency/error targets, and environment-specific operational sign-off remain required. See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.8...v0.0.9
