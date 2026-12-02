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

## Current progress

- [x] Timeout contract: remove the no-op HTTP handshake timer, correct empty-body flush
  tracking, rename request-send timing, and separate SSH readiness/open/total deadlines.
- [x] Listener shutdown: HTTP and metrics connections observe shutdown and invoke Hyper
  graceful shutdown; process tests keep the idle client open until the server exits.
- [x] Module boundaries: SSH session/channel/pending-open code, HTTP body/forwarding,
  metrics endpoint, CLI, log routing and pure UI rendering have dedicated modules; test
  modules are separated from production source.
- [x] HTTP forwarding ownership: validate/rewrite requests before opening SSH channels and
  tie the upstream connection-driver lifetime to the streamed response body.
- [x] SSH open cancellation: before local queue admission, timeout/disconnect cancels the
  russh reservation and releases the slot; after enqueue, the destination stays suspended
  until the detached task receives the late server answer or the Session dies.
- [x] Runtime configuration: resolve proxy and SSH tuning defaults once before runtime
  startup; listeners and the SSH connector consume complete, non-optional settings,
  including SSH channel window and packet sizes.
- [x] Bound DNS resolver work that can outlive a timed-out SSH connect attempt: dedicated
  resolver threads retain their permits until libc lookup exits and cannot hold Tokio's
  blocking pool or delay runtime shutdown.
- [x] Enforce the total SSH setup deadline before returning a ready generation or
  starting channel-open queue admission, including the fast path when a replacement races expiry.
- [x] Make channel-open admission cancellation-safe: if a caller times out or disconnects
  before russh reserves local Session-queue capacity, no SSH request is enqueued; after
  enqueue, retain the bounded task to collect and close any late server response. Protect
  the oneshot handoff too: if send succeeds but the receiver is dropped before claiming a
  confirmed `russh::Channel`, its pending-result guard schedules channel close. A real
  OpenSSH regression now delays the server-side TCP connect beyond the caller deadline,
  then verifies the late confirmation is closed and the SSH Session stays healthy.
- [x] Review cancellation/ownership for listener tasks, HTTP upstream drivers, tunnel
  permits/guards, SSH open slots, poison probes, late channel results and channel close
  futures; add a regression for a successful oneshot send followed by receiver drop.
- [x] Review remaining large modules: split pure UI rendering into `ui/render.rs`; retain
  `connect_log` (shared per-destination streak policy) and `config` (one strict YAML schema
  with a single runtime-resolution boundary) as cohesive modules rather than splitting by
  line count alone.
- [x] Re-run the complete real-OpenSSH (including delayed late channel-open response),
  systemd, Prometheus, signal/shutdown, TLS/netem, low-FD, restart/reconnect, 1024/2048
  concurrency and short soak regression matrix.

## Remaining acceptance work

1. Keep production-equivalent soak/SLO evidence separate; the local 10-second soak smoke and
   loopback load tests do not establish production readiness.

No release is considered complete until all applicable checks pass and the remaining
production-only soak/SLO requirements are clearly recorded rather than inferred from
loopback tests.
