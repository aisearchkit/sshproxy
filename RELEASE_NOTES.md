# sshproxy 0.0.7 — separate HTTP upload and response deadlines

This release separates the HTTP forward-proxy request-body forwarding deadline from the time spent waiting for upstream response headers.

### HTTP proxy

- Add `proxy.http_request_body_timeout` to bound streaming the request body from the client through the upstream transport.
- Add `proxy.http_response_timeout` to bound waiting for upstream response headers after the request body has been consumed and the upstream writer has flushed.
- Keep `proxy.request_timeout` as the backwards-compatible fallback for both new settings. Existing configurations retain their previous 10-second default behavior.
- Track body completion without buffering uploads; response bodies remain streamed.
- Distinguish request-body forwarding timeouts from upstream response-header timeouts in logs. No automatic retry is performed when a timeout may leave a non-idempotent upstream operation's outcome unknown.

Example: retain a 10-second upload deadline while allowing the upstream application 30 seconds to begin responding:

```yaml
proxy:
  request_timeout: 10s
  http_request_body_timeout: 10s
  http_response_timeout: 30s
```

### Validation

- 114 sshproxy tests pass in debug and release profiles.
- Vendored russh regression suite passes (196 tests).
- Clippy, formatting, dependency audit, debug/release builds, signal shutdown, systemd lifecycle, Prometheus/Alertmanager delivery, and real-OpenSSH integration/load/fault-injection tests pass.

This release does not claim Production Ready; see [PRODUCTION_READINESS.md](https://github.com/aisearchkit/sshproxy/blob/v0.0.7/PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.6...v0.0.7
