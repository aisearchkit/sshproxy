# sshproxy 0.0.13 — SSH shutdown correctness and channel close diagnostics

sshproxy 0.0.13 hardens the SSH Session shutdown boundary, makes tunnel draining deterministic, and improves attribution of SSH channel EOF/close events.

## SSH Session shutdown and tunnel draining

- Close SSH tunnel admission atomically before listener shutdown; cancel in-flight Session/channel-open setup and reject later tunnel attempts without disturbing established streams.
- Fix the admission shutdown notification race by subscribing before checking the closed state, ensuring shutdown cannot be missed while an admitted setup holds the read-side gate.
- Stop reconnect attempts on shutdown, send explicit SSH `DISCONNECT` to the target Session and optional Jump Host after proxy tunnels drain, and wait for bounded disconnect callbacks.
- Apply the existing 30-second hard shutdown deadline to both handled signals and unexpected listener-task exits. Remaining listeners retain their graceful drain path after an unexpected listener failure.
- Add real OpenSSH coverage for pre-accepted SOCKS5 request rejection, active HTTP CONNECT/SOCKS5 drain, target/Jump Host disconnect callbacks, reconnect-backoff cancellation, and the 30-second forced-exit boundary.

## SSH channel close diagnostics

- Preserve the distinction between SSH `CHANNEL_EOF` and `CHANNEL_CLOSE` as sideband metadata without changing AsyncRead semantics, queued-data draining, half-close propagation, or channel flow control.
- Preserve the first observed SSH close message so a later `CHANNEL_CLOSE` cannot overwrite an earlier `CHANNEL_EOF` diagnostic.
- Attribute the first EOF direction and SSH channel message separately from the TCP hop that initiated closure, for successful tunnel completion and I/O-error logs across HTTP CONNECT and SOCKS5.

## Validation and operational qualification

- Application tests: 153/153 in debug and release; vendored russh tests: 199/199.
- Clippy with warnings denied, formatting, dependency audit, debug/release builds, real OpenSSH integration and shutdown suites, systemd service smoke, native runtime smoke, and deployment/checksum tooling tests passed locally.
- Local OpenSSH soak smoke completed with 16/16 tunnels and zero failures. These loopback results are not production SLO evidence.

**This release is not declared Production Ready.** Production SSH/Jump Host credentials and endpoints, target-host systemd validation, a production-equivalent 6–24 hour soak, numeric SLO acceptance, production alert delivery, and a separately provisioned disposable-VM upgrade/rollback rehearsal remain outstanding. See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.12...v0.0.13
