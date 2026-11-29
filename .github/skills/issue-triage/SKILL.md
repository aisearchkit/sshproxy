---
name: issue-triage
description: Triage sshproxy bug reports and feature requests with reproducible evidence, security hygiene, and protocol-aware classification.
---

# Issue triage skill

1. Classify the affected area: configuration/CLI, HTTP forwarding, HTTP CONNECT, SOCKS5, tunnel I/O, SSH session lifecycle, metrics/logging, or release/build.
2. Separate observed symptoms from proven root cause. A TLS EOF or closed SSH channel alone does not prove whether the destination, SSH server, or an intermediate network device closed the connection.
3. Ask for version/commit, OS/architecture, protocol, sanitized configuration, exact error, reproduction steps, and frequency only when missing and necessary.
4. Never request or reproduce credentials, private keys, tokens, authorization headers, customer payloads, or unredacted internal endpoints.
5. Check whether the report has a minimal reproduction and whether it can be tested using a fake `Connector` and loopback TCP.
6. For protocol issues, identify expected wire-level behavior (HTTP status, SOCKS5 reply, tunnel payload, EOF/half-close, timeout).
7. For suspected security vulnerabilities, direct the reporter to GitHub's private security reporting channel; do not ask them to publish exploit details.
8. Before closing, summarize the verified cause, affected versions, workaround/fix, and regression test added.
