# sshproxy 0.0.5 — SSH channel close correctness

This release fixes a remote SSH channel-close edge case that could leave an established proxy tunnel waiting indefinitely.

### Reliability

- Treat SSH `CHANNEL_CLOSE` as terminal read-side EOF even when the peer does not send `CHANNEL_EOF` first.
- Prevent the channel reader from remaining pending and repeatedly self-waking after the peer has closed the channel.
- Preserve existing full-duplex copying, half-close propagation, SSH flow control, and Session scheduling.
- Include the copy direction and failing I/O operation in established-tunnel error logs to distinguish client-to-upstream from upstream-to-client read/write/flush/shutdown failures.

### Regression coverage

- Add a focused vendored-russh regression test for standalone `CHANNEL_CLOSE`.
- Retain explicit `CHANNEL_EOF` behavior coverage.
- Add directional read/write failure tests, including partial byte-count preservation.
- Run the existing HTTP CONNECT, SOCKS5, TLS, OpenSSH, load/backpressure, and shutdown regression suites.

This is a targeted protocol correctness fix. It does not change SSH queue priority, queue capacity, window accounting, packet scheduling, or reconnect policy. It does not claim Production Ready; see [PRODUCTION_READINESS.md](https://github.com/aisearchkit/sshproxy/blob/v0.0.5/PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.4...v0.0.5
