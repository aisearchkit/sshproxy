# Architecture and ownership

This document describes the current implementation, not an aspirational design. The
Rust module tree is the source of truth; update this map whenever ownership or a module
boundary changes.

## Runtime topology

```mermaid
flowchart TD
  Client[HTTP / CONNECT / SOCKS5 client] --> Listener[proxy_listener\naccept, admission, task supervision]
  Listener --> HTTP[proxy_http\nHTTP forward + CONNECT]
  Listener --> SOCKS[proxy_socks5\nSOCKS5 negotiation]
  HTTP --> Contract[connector::Connector\ntyped errors + timeouts]
  SOCKS --> Contract
  Contract --> SSH[ssh_connector\nconnection orchestration]
  SSH --> Session[session\nSSH generation + reconnect]
  SSH --> Channel[channel\nchannel-open + ChannelConn]
  SSH --> Pending[pending\nopen-slot ownership + recovery]
  Channel --> Tunnel[tunnel\nfull-duplex copy + half-close]
  Tunnel --> Reporter[connect_log\nper-request outcome + close timeline]
  Reporter --> Metrics[metrics\nprocess and protocol counters]
```

## Source layout

```text
src/
  main.rs                 process lifecycle and shutdown
  config/                 YAML schema, parsing, validation and defaults
  connector.rs            protocol-independent connector contract
  proxy_listener.rs       shared accept/admission/task supervision
  proxy_http.rs           HTTP forward and CONNECT adapter
  proxy_http/             body progress and upstream forwarding
  proxy_socks5.rs         SOCKS5 adapter
  ssh_connector.rs        SSH connection orchestration facade
  ssh_connector/          admission, channel, health, pending and Session modules
  tunnel.rs               full-duplex stream copy and close timeline
  connect_log.rs          connection outcomes and failure suppression
  metrics.rs              metrics state and snapshots
  metrics/server.rs       metrics HTTP endpoint
  ui.rs                   terminal lifecycle
  ui/render.rs            pure terminal rendering
  tests/                  protocol, lifecycle and process regression suites
  tests/tunnel/           copy, half-close, TCP lifecycle and benchmark suites
```

## Module ownership

| Module | Owns | Must not own |
|---|---|---|
| `main.rs` | Process startup, signal handling, top-level shutdown deadline, task joining | Protocol parsing or SSH channel internals |
| `config/` | Strict YAML schema, parsing/validation, path expansion, one-time default resolution | Live listener/session state |
| `connector.rs` | SSH-independent connector contract, typed connection errors, phase timeout model | russh types or HTTP status codes |
| `proxy_listener.rs` | TCP accept loops, shared admission limit, listener/task shutdown | HTTP/SOCKS protocol semantics |
| `proxy_http.rs` + `proxy_http/` | HTTP request validation, forwarding, CONNECT upgrade and response-body driver ownership | SSH Session lifecycle |
| `proxy_socks5.rs` | SOCKS5 negotiation, address parsing and reply mapping | HTTP behavior or SSH Session lifecycle |
| `ssh_connector.rs` + `ssh_connector/` | Session generation selection, channel-open coordination, pending-open safety, health and admission | HTTP/SOCKS request parsing |
| `tunnel.rs` | Byte-preserving full-duplex copy, directional half-close, transfer stats and close timeline | Retry/replay or application-protocol inspection |
| `connect_log.rs` | Request-correlated outcome reporting and per-destination failure suppression | Network retry policy or metrics server transport |
| `metrics.rs` + `metrics/server.rs` | Metric state/snapshots and HTTP exposition endpoint | Connection ownership or protocol decisions |
| `trace.rs` | Request IDs and async task-local correlation | Persistent connection state |
| `ui.rs` + `ui/render.rs` | Terminal lifecycle and pure rendering | Proxy/SSH state ownership |

## Request and resource lifecycle

1. `proxy_listener` accepts a TCP connection and acquires the shared connection permit.
2. The HTTP or SOCKS5 adapter validates the protocol request and creates a trace ID.
3. The adapter calls the SSH-independent `Connector` contract with phase-specific and total deadlines.
4. `ssh_connector` selects a live Session generation and reserves a bounded destination-scoped channel-open slot.
5. Once russh has accepted an open request into its Session queue, the pending slot remains owned until the server answers or that Session generation is torn down. A caller timeout does not make an unanswered remote request disappear.
6. A confirmed channel is wrapped by `ChannelConn`; `tunnel` owns byte transfer and propagates EOF independently in both directions.
7. Completion/error reporting records the request outcome and close timeline. RAII guards release permits, active metrics and channel resources on normal completion, error, cancellation and shutdown.

## Critical invariants

- Destination rejection is not SSH transport loss; one unreachable target must not reconnect a healthy Session.
- Never overlap a second channel-open to a destination while an earlier open remains unanswered in the same Session generation.
- Cancellation before russh queue admission must cancel the reservation; cancellation after enqueue must retain supervision until a late response can be closed or the Session is invalidated.
- Never replay tunnel payload bytes after forwarding starts.
- Preserve bidirectional transfer and independent half-close; EOF in one direction is not a full connection close.
- Do not hold synchronous mutex guards across `.await`.
- Every task, permit, metric guard and pending-open slot has an explicit owner and bounded shutdown path.
- Request IDs correlate logs, but request headers, bodies, URL paths/query strings and credentials must never be logged.

## Deliberate cohesion decisions

`ssh_connector.rs` remains the orchestration facade: Session selection, pending-open state and channel setup form one coordination boundary, while concrete Session, channel, health, admission and pending-slot implementations live in child modules. `connect_log.rs` keeps per-destination failure streak policy with outcome formatting because they share one reporting state machine. `tunnel.rs` keeps copy and close-timeline state together because the timeline describes the same directional I/O lifecycle. Do not split these solely to reduce line count; split only when a separately owned lifecycle or independently testable contract emerges.
