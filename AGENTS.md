# Agent and contributor instructions

This file is the repository-wide source of truth for automated coding agents and human contributors. Read it together with [DEVELOPMENT.md](DEVELOPMENT.md) before changing code.

## Project invariants

- Keep the `Connector` abstraction independent of SSH implementation details. HTTP and SOCKS5 adapters must consume the same `ConnectError` semantics.
- Do not conflate destination failures (`Rejected`, `Blocked`, `OpenTimeout`) with SSH transport/session failures (`NoSession`, `SessionLost`). Do not reconnect the SSH session merely because one destination failed.
- A tunnel is a byte stream: do not parse, rewrite, retry, or replay payload bytes after a CONNECT/SOCKS5 tunnel is established.
- Preserve full-duplex transfer and independent half-close propagation. Bound waits for connection setup, protocol negotiation, and channel close.
- Keep resource accounting correct on success, failure, cancellation, and early client disconnect. Permits, guards, and spawned tasks must not leak. Detached SSH channel-open tasks must remain supervised; a panic after uncertain protocol enqueue must fail closed by disconnecting only that Session generation.
- Bound attacker-controlled or remote-controlled state and concurrency. Validate configuration at the boundary; reject malformed or unknown configuration rather than silently guessing.
- Never commit credentials, tokens, private keys, production endpoints, internal hostnames, or user data. Do not print secret values in logs or tool output.

## Change workflow

1. Inspect the relevant implementation, tests, call sites, and recent history before editing.
2. Make the smallest coherent change; avoid unrelated refactors and new dependencies unless justified.
3. Add regression tests at the layer where the behavior is observable. Protocol behavior should have a real TCP end-to-end test where practical, not only a helper/unit assertion.
4. Update `DEVELOPMENT.md`, user docs, configuration examples, and `CHANGELOG.md` when behavior or contributor workflow changes.
5. Run the complete local validation suite listed in `DEVELOPMENT.md`; do not claim checks that were not run.
6. Inspect `git diff --check`, the complete diff, and `git status` before committing.
7. Use a focused conventional commit. Push only to the intended branch. Verify GitHub Actions and report exact run links and outcomes.

## Rust conventions

- Follow the pinned toolchain and formatting configuration.
- Avoid `unwrap`/`expect` in production paths unless an invariant is locally proven; tests may use them with descriptive assertions.
- Prefer typed errors and explicit timeouts over string matching or unbounded waits.
- Keep async cancellation safe: dropping a future must not leave shared state permanently marked busy or leak a permit.
- Avoid holding synchronous mutex guards across `.await`.
- Keep unsafe code out of the project unless there is a compelling, documented reason and a reviewable safety argument.

## Issues and pull requests

- Bug reports must include expected/actual behavior, reproducible steps, sanitized logs, version/platform, and whether the failure affects HTTP, CONNECT, SOCKS5, or SSH transport.
- Never ask reporters to attach secrets, private keys, raw tokens, or unredacted production configuration.
- A fix PR must link its issue, explain root cause and behavior change, list regression coverage, and record all validation commands/results.
- Protocol changes must discuss compatibility, status/reply mapping, cancellation, timeout, backpressure, and half-close behavior.
- Keep PRs focused and ensure CI passes before merge.

## Skill guides

- [Rust development](.github/skills/rust-development/SKILL.md)
- [Proxy protocol regression testing](.github/skills/proxy-regression-testing/SKILL.md)
- [Issue triage](.github/skills/issue-triage/SKILL.md)
