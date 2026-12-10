# Full refactoring plan

This document tracks the architecture refactor from the v0.0.8 baseline. The goal is
correct, explicit lifecycle and timeout semantics before source-file reorganization.
Behavioral invariants in `AGENTS.md` remain mandatory throughout.

## Confirmed defects in v0.0.8

1. `proxy.http.upstream_handshake_timeout` wraps Hyper's local
   `client::conn::http1::handshake` constructor. In the pinned Hyper implementation,
   this constructs `SendRequest` and `Connection`; it performs no upstream I/O. The
   setting therefore does not bound a network handshake as documented.
2. `proxy.connect_timeout` was described as an SSH channel-open timeout, but
   `ssh_connector::connect_inner` started its deadline before `wait_for_generation`.
   It therefore also bounded waiting for an SSH Session and replacement Session.
3. HTTP and metrics listeners stop accepting on shutdown but wait for every accepted
   Hyper connection task without initiating graceful shutdown of idle keep-alive
   connections. The signal smoke test closes its idle client after sending SIGTERM,
   masking this behavior. Active CONNECT/SOCKS5 tunnels must still be allowed to drain.
4. The hard `process::exit` shutdown path skipped `UiGuard::drop`, potentially leaving
   the terminal cursor/scroll region altered when the 30-second drain deadline expired.
   The hard-exit path now restores the terminal explicitly before exiting.
5. HTTP's `request_body_timeout` started around `send_request` and covered the outbound
   request write path, including request headers as well as body frames. It is now named
   `request_send_timeout`; empty-body requests also wait for the header write to flush.

## Refactoring principles

- Define each timeout by the exact operation it bounds; never wrap a local constructor
  and describe it as a network deadline.
- Keep an explicit total establishment bound so reconnect retries cannot become
  unbounded when stage deadlines are separated.
- Preserve independent HTTP response-body streaming and full-duplex tunnel semantics.
- Make listener shutdown stop admission, close idle protocol connections, and drain
  already-established tunnels without dropping their payloads prematurely.
- Keep resource ownership visible: one owner for each connection permit, metric guard,
  task group, and SSH channel-open slot.
- Preserve `Connector` as the protocol/SSH boundary and retain typed error mapping.
- Split large modules only after behavior and ownership boundaries are made explicit.

## Current architecture and organization status — 2026-12-10

The implementation refactor is in the consolidation phase. The following structural
work is now present in the source tree:

- [x] SSH session, channel, pending-open, health and admission responsibilities have
  dedicated child modules under `src/ssh_connector/`.
- [x] HTTP forwarding/body progress, metrics HTTP serving and pure UI rendering have
  dedicated submodules.
- [x] Configuration is split into `config/duration.rs`, `config/proxy.rs`,
  `config/ssh.rs` and `config/paths.rs`, behind the `crate::config` facade. Runtime
  defaults remain resolved once before listeners start.
- [x] Protocol tests are grouped under `src/tests/`; tunnel tests are split by copy
  semantics, half-close behavior, real TCP lifecycle and benchmark purpose.
- [x] Architecture and test strategy are documented separately in
  `docs/ARCHITECTURE.md` and `docs/TESTING.md`.
- [x] Existing typed timeout/error mapping, bounded pending-open ownership, late
  channel cleanup, graceful drain and full-duplex half-close contracts are retained.

### Modules intentionally kept cohesive

`ssh_connector.rs` remains the coordination facade for Session selection and channel
setup. `connect_log.rs` keeps per-destination failure streak policy with outcome
formatting because they share one reporting state machine. `tunnel.rs` keeps directional
copy and close-timeline recording together because the timeline describes the same I/O
lifecycle. These are not pending line-count refactors. Revisit only when a separately
owned lifecycle or independent contract appears.

### Remaining engineering work

The directory/test/documentation organization is now explicit, but this is not a claim
that every possible code-quality or production-acceptance task is complete. Continue to
use the coverage matrix and module ownership map when making changes. Production-only
acceptance (representative endpoint/credentials, approved SLOs, multi-hour soak, dedicated
disposable-VM rollback rehearsal and real notification routing) remains tracked in
`PRODUCTION_READINESS.md`; loopback and development-Box evidence must not be promoted to
production sign-off.

## Release acceptance

No release is considered Production Ready until all applicable CI checks pass and the
production-only soak/SLO requirements in `PRODUCTION_READINESS.md` are verified in a
representative environment. A release can be published for the maintainer's own use while
those explicitly labelled production-only items remain open, but it must not be described
as production-certified.
