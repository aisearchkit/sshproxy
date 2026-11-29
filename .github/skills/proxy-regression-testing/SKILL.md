---
name: proxy-regression-testing
description: Design deterministic end-to-end regression tests for HTTP forward proxy, HTTP CONNECT, SOCKS5, and bidirectional tunnel behavior.
---

# Proxy protocol regression testing skill

## Test at the observable boundary

- Start the actual protocol server on a loopback `TcpListener`.
- Connect with a real `TcpStream` client and perform the wire-level handshake.
- Inject the upstream result through a fake `Connector`; do not require a live SSH server or public destination.
- Use `tokio::io::duplex` for deterministic upstream streams and deliberately small capacities to exercise backpressure.

## Required scenarios

1. Connector error: assert the exact HTTP status or SOCKS5 reply byte.
2. Client closes before/after tunnel establishment: assert upstream observes EOF and the server drains.
3. Full duplex: send distinct payloads in both directions concurrently and assert byte-for-byte equality.
4. Half-close: shut down each writer independently; assert the opposite reader receives all bytes followed by EOF.
5. Timeout/cancellation: bound the test and verify the server can shut down without hanging.
6. Error path: inject read/write failure when the behavior under test requires it; assert the peer and task lifecycle are deterministic.

## Reliability rules

- Wrap potentially blocking phases in `tokio::time::timeout` with enough headroom for CI.
- Do not use sleeps as synchronization when a read, EOF, oneshot, or watch signal can prove the event.
- Avoid tests depending on DNS, public internet, wall-clock time, or platform-specific socket behavior.
- Assert complete data and reply bytes, not just successful task completion.
- Ensure every spawned server is signaled to shut down and awaited, even when assertions fail where practical.
- Keep tests isolated: each test owns its listener, connector, streams, and shutdown channel.
