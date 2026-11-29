---
name: rust-development
description: Safely implement and review Rust changes in sshproxy, preserving its async, SSH-session, configuration, and resource-lifecycle invariants.
---

# Rust development skill

1. Read `AGENTS.md` and `DEVELOPMENT.md` at the repository root before editing.
2. Trace the public behavior through callers, trait boundaries, error mappings, and shutdown paths before changing implementation.
3. Preserve the `Connector` abstraction: protocol code must not depend on `russh` internals.
4. Keep destination failures distinct from SSH session failures. Do not trigger SSH reconnects for ordinary destination refusal, timeout, or block-list outcomes.
5. Treat cancellation as a first-class path. Ensure guards, permits, pending markers, and spawned tasks are released on drop or timeout.
6. Never hold a synchronous mutex guard across `.await`; use bounded state and bounded waits.
7. Add a focused regression test for every bug fix. Prefer deterministic fake connectors and loopback networking over external dependencies.
8. Update docs/changelog when behavior, configuration, or user-visible diagnostics change.
9. Run the complete validation suite in `DEVELOPMENT.md`; report only commands that actually passed.
10. Review the full diff for secrets, internal endpoints, unrelated churn, and accidental generated files before commit.

## Completion criteria

A change is not complete until the relevant regression tests pass, formatting and Clippy pass, the full locked test suite passes, the dependency audit is checked, and the Git diff is clean.
