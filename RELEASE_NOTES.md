# sshproxy 0.0.20 — Case-insensitive size units

sshproxy 0.0.20 improves configuration compatibility by accepting lowercase as well as uppercase binary size suffixes.

## Configuration compatibility

- `K` and `k` both mean KiB; `M` and `m` both mean MiB; `G` and `g` both mean GiB.
- Applies consistently to `buffer_size`, SSH `window_size`, and `max_packet_size`.
- Existing uppercase configurations and plain byte counts retain their behavior.
- Example: `window_size: 128k` is now valid and equivalent to `window_size: 128K`.

## Validation

- Regression tests cover both cases for each supported unit, plain byte counts, invalid suffixes and arithmetic overflow.
- Full test, lint, formatting and release-build results are recorded with the release workflow.

**Full Changelog:** https://github.com/aisearchkit/sshproxy/compare/v0.0.19...v0.0.20
