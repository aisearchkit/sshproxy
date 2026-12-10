# Test strategy and coverage map

The test suite is layered by the boundary it proves. A passing unit suite is not a
substitute for real TCP, OpenSSH, process-shutdown or performance evidence.

## Test layers

| Layer | Location / command | Proves | Does not prove |
|---|---|---|---|
| Unit and deterministic async | `src/tests/` and module-local tests; `cargo test --all-targets --all-features --locked` | Parsing, typed error mapping, state transitions, cancellation and bounded waits | Real SSH wire behavior or OS process integration |
| Vendored SSH regressions | `vendor/russh`; focused commands in `DEVELOPMENT.md` | Queue-reservation cancellation and channel EOF/close ordering in the pinned SSH implementation | Full proxy behavior |
| Real protocol / loopback | `scripts/test-openssh-integration.sh` | Real SSH authentication, HTTP/SOCKS5, channel lifecycle, FIN/RST, TLS byte transparency, reconnect and load fault injection | Production network routing or external destination policy |
| Process and shutdown | `scripts/test-signal-shutdown.sh`, `scripts/test-openssh-shutdown.sh`, `scripts/test-systemd.sh` | Signal handling, listener drain, active tunnel preservation, forced deadline and systemd lifecycle | A production service manager configuration unless tested there |
| Deployment transactions | `python3 scripts/test-deploy-systemd.py` | Upgrade, checksum, readiness failure and rollback behavior using isolated shims | A real disposable production VM |
| Native platform smoke | `python3 scripts/native_runtime_smoke.py <binary>` | Native binary startup, listener/protocol/health behavior and graceful stop | Cross-architecture runtime execution on a different host |
| Performance / soak | `scripts/test-channel-open-under-load.py`, `scripts/soak-socks5.py`, `scripts/stress-socks5.py` | Controlled loopback throughput, latency, resource and concurrency trends | Production SLOs without a representative host and traffic profile |

## Behavior coverage matrix

| Area | Deterministic tests | Real integration / fault injection |
|---|---|---|
| Configuration and security | `src/tests/config.rs`; path/key permission tests | startup with real temporary key/config files |
| HTTP forward | `src/tests/proxy_http/{request_send,response_lifecycle,forward_streaming}.rs` | real listener and upstream streaming in OpenSSH harness |
| HTTP CONNECT | `src/tests/proxy_http/{connect,lifecycle,e2e}.rs` | bidirectional TCP tunnel, client/upstream disconnect, TLS payload transparency |
| SOCKS5 | `src/tests/proxy_socks5.rs` | real SOCKS5 negotiation and tunnel through OpenSSH |
| SSH Session lifecycle | `src/tests/ssh_connector/{configuration,lifecycle,health}.rs` | SSH/Jump Host restart, reconnect, auth and transport loss |
| Channel-open and pending state | `src/tests/ssh_connector/pending.rs`; vendored russh cancellation regression | delayed confirmation, cancellation, panic supervision, late channel cleanup and destination concurrency |
| Tunnel copy and close | `src/tests/tunnel.rs` | real TCP FIN/RST ordering, half-close, backpressure and cleanup |
| Process shutdown | `src/tests/main.rs` | signal-driven listener drain, active tunnels and forced deadline |
| Metrics and diagnostics | `src/tests/{metrics,connect_log}.rs` | metrics endpoint and Prometheus alert delivery |

## Required assertions for lifecycle changes

For any change to connection setup, tunnel I/O, cancellation or shutdown, cover as
applicable:

- Success, explicit remote rejection, transport loss, timeout and cancellation.
- Caller disconnect before queue admission and after remote enqueue.
- Late remote response and Session-generation teardown.
- Same-destination concurrency and unrelated-destination progress.
- Permit, task, active-connection metric and channel-slot cleanup.
- HTTP status / SOCKS5 reply mapping for every changed `ConnectError` semantic.
- Full payload equality, both transfer directions, buffered data before EOF, and both half-close orders.
- FIN and RST classification without masking an earlier EOF event.
- Bounded test timeouts; no sleeps where a Notify/barrier can make ordering deterministic.

## Performance evidence rules

- Run Standard/Reactor or before/after comparisons in separate processes when process
  scheduling, RSS or CPU can contaminate the result.
- Record the exact commit, compiler/toolchain, OS/kernel, CPU, concurrency, payload,
  duration and warm-up for every benchmark.
- Report throughput, p50/p95/p99 latency, errors, RSS, heap and goroutine/task counts
  where applicable; do not use a single aggregate throughput number as acceptance.
- Keep loopback results labelled as loopback. Do not infer production network or VPN
  behavior from a local SSH server.
- Do not gate ordinary shared CI on noisy microbenchmark thresholds. Use stable
  dedicated runners or repeated independent runs for regression thresholds.
