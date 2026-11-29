## Summary

<!-- What changed and why? -->

## Related issue

<!-- Fixes #123 -->

## Behavior and compatibility

- [ ] User-visible behavior and compatibility impact are described.
- [ ] HTTP and SOCKS5 mappings remain consistent where applicable.
- [ ] Cancellation, timeout, backpressure, and half-close paths were considered.

## Regression coverage

<!-- Describe the tests added/updated and the failure mode they prevent. -->

## Validation

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --all-targets --all-features --locked -- -D warnings`
- [ ] `cargo test --all-targets --all-features --locked`
- [ ] `cargo test --release --all-targets --all-features --locked`
- [ ] `cargo audit --deny warnings --ignore RUSTSEC-2026-0543`
- [ ] `git diff --check`

## Security and documentation

- [ ] No secrets, private keys, tokens, internal endpoints, or customer data are included.
- [ ] Documentation and `CHANGELOG.md` are updated when needed.
