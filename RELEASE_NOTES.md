# sshproxy 0.0.10 — HTTP request-body completion and timeout correctness

sshproxy 0.0.10 is a focused HTTP forwarding reliability patch. It fixes request-body completion tracking for fixed-length HTTP requests, ensuring the response-header deadline starts only after the complete request has been written and flushed upstream.

## Reliability fix

- Detect fixed-length request-body completion using the declared body length and the data frames actually forwarded by Hyper. Continue requiring a successful upstream transport flush before treating the send phase as complete.
- Preserve `request_send_timeout` cancellation when an upload is still blocked by upstream backpressure.
- Verify that a delayed upstream response is not incorrectly charged against `request_send_timeout` after the request has been fully sent.
- Verify upstream driver cleanup after response timeout and continued use of the client's HTTP keep-alive connection for a subsequent request.

## Compatibility

No configuration keys, defaults, or timeout values change in this release. Existing v0.0.9 configurations remain valid without migration.

## Validation

- 136/136 application tests in debug and release.
- 198/198 vendored russh tests.
- Clippy with warnings denied, formatting, dependency audit, debug/release builds, and signal-shutdown tests.
- Real OpenSSH integration covering TLS payload integrity, FIN/RST, network impairment, backpressure, reconnect, and concurrent tunnels.

## Production readiness

**This release is not declared Production Ready.** The loopback concurrency tests and short soak smoke validate functionality and the test harness; they do not establish production throughput SLOs or long-duration stability. A 6–24 hour soak on production-equivalent hardware, agreed throughput/latency/error targets, and environment-specific operational sign-off remain required. See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.9...v0.0.10
