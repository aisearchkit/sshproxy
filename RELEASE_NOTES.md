# sshproxy 0.0.18 — SSH open retry recovery and tunnel close timelines

sshproxy 0.0.18 improves recovery when a browser retries a destination while an earlier SSH channel-open is still unanswered, and adds elapsed close-timeline diagnostics for tunnel EOF and I/O failures.

## Repository structure and maintainability

- Split configuration parsing and schema into focused modules behind the existing `config` facade; no YAML keys or runtime defaults were intentionally changed.
- Organize tunnel tests by copy semantics, half-close behavior, real TCP lifecycle and benchmark purpose.
- Add architecture/ownership and test-strategy documentation, and synchronize the development and production-readiness guides.

## Browser retry recovery

- A locally timed-out but still-pending channel-open no longer causes an immediate `Suspended` failure for a subsequent request to the same destination.
- The subsequent request waits for the earlier open to receive a response or for its Session slot to be released, then submits its own channel-open.
- The implementation preserves the no-overlapping-open protection and bounds waiting by the channel-open timeout and total setup deadline.
- Regression tests cover late server answers, Session teardown and deadline expiry.
- Refresh the lockfile to compatible, non-yanked `ecdsa`, `serde` and `pin-project-lite` releases; dependency audit passes without expanding the reviewed-warning allowlist.

## Tunnel close timelines

- Record when client/upstream EOF is observed and propagated, and when the first tunnel I/O error occurs.
- Add these timings to connection close and I/O diagnostics, helping distinguish orderly half-close from a later reset.
- Extend real TCP FIN/RST coverage for ordering, classification and cleanup.

## Validation

- 187 application tests passed; 1 test ignored.
- Formatting, Clippy with warnings denied, all-target/all-feature tests and vendored russh channel lifecycle regressions passed.
- Release checksum tooling tests passed (4/4); transactional deployment/rollback tests passed (11/11); local Markdown links, workflow action pins and harness syntax checks passed.
- Real OpenSSH integration passed, including delayed channel-open, panic supervision, FD exhaustion recovery, TLS FIN/RST, channel-open load probes and 1024/2048 concurrent tunnels.
- OpenSSH shutdown/soak, signal drain, real systemd lifecycle and Prometheus/Alertmanager webhook delivery tests passed.
- GitHub CI and the five-target native platform smoke matrix passed for the release-candidate commit. The optimized Linux release binary smoke also passed. Actual browser + SSH server + aTrustVPN runtime verification remains outstanding. Remote destination refusals and upstream EOFs are separate failure modes and are not claimed as fixed by this change.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.17...v0.0.18
