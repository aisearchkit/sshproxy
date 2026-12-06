# sshproxy 0.0.15 — listener lifecycle and diagnostics refactoring

sshproxy 0.0.15 consolidates shared proxy lifecycle code, reduces metrics scrape overhead, clarifies normal tunnel completion logs, and makes connection failure tracking easier to maintain without changing proxy protocol behavior.

## Logging improvements

- Describe normal tunnel half-closes as the client or upstream finishing its send direction instead of foregrounding the low-level EOF event.
- Move successful tunnel-completion summaries from DEBUG to TRACE, keeping `RUST_LOG=debug` focused on actionable diagnostics.
- Preserve no-reply, suspicious short-response, reset, and tunnel I/O failure diagnostics.

## Runtime and metrics

- Reuse the process metrics collector between scrapes and refresh only the current process RSS.
- Invoke the poisoned-destination count callback outside the metrics registration lock.
- Share the process drain sequence between signal-driven shutdown and unexpected listener exit, retaining the 30-second hard deadline.

## Proxy listener lifecycle

- Share TCP accept, aggregate connection admission, task supervision, accept-error backoff, and graceful drain between HTTP and SOCKS5.
- Keep protocol-specific handling, HTTP CONNECT upgrade ownership, and SOCKS5 negotiation separate.
- Add tests for connection admission and shutdown draining.

## Connection reporting

- Encapsulate per-destination failure tracking while keeping open failures, no-reply closes, and established-tunnel I/O errors isolated.
- Make the short upstream response warning heuristic explicit and cover its boundaries.

## Validation and operational qualification

- The release keeps the existing SSH Session/channel lifecycle and protocol behavior unchanged.
- See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md) for the acceptance matrix. This release is not a production-readiness sign-off; production endpoint/credential validation, a representative multi-hour soak, production alert delivery, and a disposable-VM upgrade/rollback rehearsal remain separate acceptance requirements.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.14...v0.0.15
