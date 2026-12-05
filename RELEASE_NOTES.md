# sshproxy 0.0.14 — local timestamps and quieter connection diagnostics

sshproxy 0.0.14 makes normal operation logs substantially quieter, preserves full connection lifecycle visibility on demand, and adds explicit HTTP Forward response-body diagnostics.

## Logging improvements

- Format ordinary log timestamps in the machine's configured local timezone and include the UTC offset; fall back to an explicit UTC timestamp if the local offset cannot be determined.
- Suppress normal successful HTTP CONNECT, SOCKS5, HTTP Forward, and tunnel-completion lifecycle records at the default `RUST_LOG=info`. Warnings, errors, recovery events, and slow SSH channel opens remain visible.
- Use `RUST_LOG=trace` to inspect the complete per-connection lifecycle, including successful protocol negotiation, tunnel establishment, HTTP response progress, and normal tunnel closure.

## HTTP Forward response diagnostics

- Log the upstream response status when response headers arrive.
- Track response-body data bytes and elapsed time, and report when the upstream response body stream completes.
- Keep response-body read failures at warning level and log a debug diagnostic when a downstream response body is dropped before end-of-stream.
- Preserve upstream task cancellation ownership and avoid logging request/response headers, body contents, URL paths, or query strings.
- Add regression coverage for empty upstream responses and truncated response bodies.

## Validation and operational qualification

- This release retains the SSH shutdown/admission and channel EOF/close hardening from v0.0.13.
- See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md) for the current acceptance matrix. This release is not a production-readiness sign-off; production endpoint/credential validation, a representative multi-hour soak, production alert delivery, and a disposable-VM upgrade/rollback rehearsal remain separate acceptance requirements.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.13...v0.0.14
