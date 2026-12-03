# sshproxy 0.0.12 — deployment safety and SSH lifecycle hardening

sshproxy 0.0.12 consolidates the SSH lifecycle, deployment and rollback safeguards, native platform smoke coverage, and CI hardening merged since v0.0.11.

## Reliability and SSH lifecycle

- Supervise detached SSH channel-open tasks and fail closed by disconnecting only the owning Session generation if a task panics. Add real OpenSSH fault-injection coverage proving the client request recovers on a replacement Session.
- Scope pending channel-open state to both Session generation and individual attempt IDs, preventing stale timeout/late-response races from poisoning replacement Sessions.
- Preserve early upstream HTTP rejection while a client is still uploading a request body, and release the upstream request driver without forwarding the remaining body.
- Refactor SSH client configuration and reconnect/disconnect decisions into focused lifecycle helpers without changing retry policy.

## Deployment, rollback and platform coverage

- Add transactional Linux/systemd deployment with archive checksum/version validation, safe extraction, binary/config snapshots, atomic replacement, readiness checks, automatic rollback and explicit snapshot rollback.
- Add isolated deployment transaction tests and a real-systemd live rehearsal harness covering pinned-host-key OpenSSH, HTTP CONNECT/SOCKS5 echo, explicit rollback, and automatic rollback after injected E2E/startup failures.
- Run native runtime smoke tests on Linux GNU x86_64/ARM64, macOS Intel/ARM64 and Windows x86_64; Linux musl targets remain build-only.
- Verify release archives against SHA-256 sidecars before upload and provide a portable downloaded-artifact verifier.

## Security and CI

- Redact proxy credentials, authorization headers, cookies and query values from logs while preserving end-to-end forwarding.
- Enforce safe SSH private-key and generated config permissions; warn about manually maintained configs readable by group/other users.
- Reject unsafe unauthenticated remote listener exposure unless explicitly opted in.
- Pin third-party GitHub Actions to immutable commit SHAs and guard against mutable action references.
- Handle Windows Ctrl+Break as graceful shutdown for native smoke processes.

## Validation

The merged changes passed the repository CI suite, including Rust tests, Clippy, dependency audit, OpenSSH integration/fault injection, low-file-descriptor recovery, 1024/2048 tunnel concurrency, systemd lifecycle, deployment transaction tests, and five native platform smoke targets. The live systemd upgrade/rollback rehearsal also passed on the development Box's Ubuntu 24.04 systemd host.

## Operational qualification

**This release is not declared Production Ready.** A separately provisioned disposable-VM rehearsal using an actual previous-release archive, production-equivalent long-duration soak testing, numeric throughput/latency/error SLOs, and environment-specific operational sign-off remain outstanding. See [PRODUCTION_READINESS.md](PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.11...v0.0.12
