# sshproxy 0.0.8 — protocol-scoped timeout configuration

This release removes the shared `proxy.request_timeout` setting and gives each protocol stage an independent timeout. **This is a configuration-breaking change:** configurations using `proxy.request_timeout`, `proxy.http_request_body_timeout`, or `proxy.http_response_timeout` must be migrated to the new nested structure. Unknown legacy keys are rejected; no compatibility aliases or fallback behavior remain.

### Configuration migration

```yaml
proxy:
  http:
    listen: 127.0.0.1:2080
    upstream_handshake_timeout: 10s
    request_body_timeout: 60s
    response_header_timeout: 10s
  socks5:
    listen: 127.0.0.1:3080
    negotiation_timeout: 10s
  connect_timeout: 10s
```

Defaults are independent: HTTP upstream handshake 10s, HTTP request-body forwarding 60s, HTTP response-header wait 10s, SOCKS5 negotiation 10s, and SSH channel opening 10s. `proxy.connect_timeout` applies only to SSH channel opening. There is no shared request timeout or implicit fallback.

### HTTP proxy behavior

- `proxy.http.request_body_timeout` bounds streaming the client request body to the upstream transport. Completion requires Hyper to consume the final body frame and the upstream writer flush to succeed; the upload is not buffered in memory.
- `proxy.http.response_header_timeout` starts only after request-body completion and upstream flush, and bounds waiting for upstream response headers. It does not limit response-body streaming.
- `proxy.http.upstream_handshake_timeout` independently bounds the HTTP/1 upstream handshake over the SSH tunnel.
- Logs identify the exact timed-out stage. No automatic retry is performed when a timeout may leave a non-idempotent upstream operation's outcome unknown.

### SOCKS5 and SSH

- `proxy.socks5.negotiation_timeout` independently bounds SOCKS5 greeting, command parsing, and success/failure reply operations.
- `proxy.connect_timeout` bounds SSH channel opening only; it is not reused for HTTP handshake, HTTP body/response, or SOCKS5 negotiation.

### Validation

See the v0.0.8 CI and release workflow results for the exact test matrix and platform build artifacts. This release does not claim Production Ready; see [PRODUCTION_READINESS.md](https://github.com/aisearchkit/sshproxy/blob/v0.0.8/PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.7...v0.0.8
