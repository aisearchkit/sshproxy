## sshproxy 0.0.4 — Persistent diagnostic logging

This release adds optional persistent logs for diagnosing long-running proxy and SSH channel behavior.

### Highlights

- Add `--log-file <FILE>` to write the same logs to a daily-rotated UTC file while preserving stderr/UI output and `RUST_LOG` filtering.
- Append to the current day's file after restart; create the parent directory automatically.
- Send file writes through a bounded background worker to avoid blocking proxy tasks on disk I/O; report any dropped-line count if the queue saturates.
- Drain pending log writes during graceful shutdown.
- Accept `--noui` as an alias for `--no-ui`.
- Update process-memory metrics for `sysinfo 0.40`; metrics collection remains best-effort if system initialization fails.

### Usage

```bash
RUST_LOG=debug sshproxy -c ~/sshproxy.yml --noui --log-file ./logs/sshproxy.log
```

The example produces files such as `logs/sshproxy.2026-12-01.log`.

### Validation

This release contains no changes to SSH Session scheduling, channel flow control, or tunnel behavior. Automated test and integration results are reported in the release workflow. This release does not claim Production Ready; see [PRODUCTION_READINESS.md](https://github.com/aisearchkit/sshproxy/blob/v0.0.4/PRODUCTION_READINESS.md).

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.3...v0.0.4
