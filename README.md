# sshproxy

A high-performance HTTP CONNECT / forward-HTTP and SOCKS5 proxy carried over one persistent SSH connection. It reconnects when the SSH transport itself fails, while isolating destination failures so one unreachable host does not take down healthy tunnels.

## Quick start

```bash
sshproxy init
sshproxy -c ~/sshproxy.yml
```

`init` asks for the SSH endpoint, user, identity key and local proxy ports. It fetches the SSH server host key for pinning; **verify the displayed key fingerprint with the server administrator before trusting it**. Host-key pinning is mandatory: sshproxy refuses to connect if the configured key is missing or does not match.

A minimal configuration looks like this:

```yaml
proxy:
  http:
    listen: 127.0.0.1:2080
  socks5:
    listen: 127.0.0.1:3080
ssh:
  user: myuser
  identity_file: ~/.ssh/id_ed25519
  server: ssh.example.com:22
  server_public_key_file: ~/.ssh/ssh.example.com.pub
  # Optional: a stable TCP service reachable only through the VPN/private network.
  # health:
  #   probe: 10.0.0.10:443
  #   interval: 15s
  #   timeout: 3s
  #   failure_threshold: 3
```

Then configure applications to use `http://127.0.0.1:2080` or `socks5://127.0.0.1:3080`.

## Production defaults

- SSH server host-key verification is required for both the target and an optional jump host.
- On Unix, SSH private-key files must not grant group/other access; sshproxy rejects insecure modes before opening the SSH session. Use `chmod 600 ~/.ssh/id_ed25519` (or `chmod 400` for a read-only key). The `sshproxy init` wizard writes generated config files atomically with mode `0600`; manually maintained config files with group/other access produce a startup warning. On Windows, protect config and key files with restrictive NTFS ACLs.
- Proxy and metrics listeners bind to loopback by default. Binding any unauthenticated listener to a non-loopback address is rejected unless `proxy.allow_unauthenticated_remote: true` is explicitly set. There is no built-in client authentication; only enable remote binding behind a restrictive firewall or private network.
- HTTP/SOCKS5 share a bounded concurrency limit (default 1024). The 512 MiB capacity budget includes both copy buffers, each SSH channel receive window, per-channel task/state allowance, and one shared Jump Host transport window. Linux also reserves 32 file descriptors for runtime/SSH/listener/logging resources and caps active connections to the remaining soft RLIMIT_NOFILE capacity.
- HTTP request headers have a 30-second client-read deadline and a 64 KiB size limit; forwarding the complete request (headers and body) has a 60-second send deadline, followed by a separate 10-second upstream response-header deadline. There is no upstream-handshake timer because Hyper's HTTP/1 handshake is local setup, not network I/O.
- SOCKS5 negotiation defaults to 10 seconds. SSH tunnel establishment has separate 10-second Session-readiness and Channel-open phase limits, under a 30-second total setup deadline. All stages are independently configurable.
- SIGINT/SIGTERM stop listeners and drain active connections for up to 30 seconds before forced shutdown.
- SSH keepalives detect silent dead links; reconnect backoff prevents rapid reconnect storms. Optional `ssh.health` probes a stable private-network TCP endpoint through the SSH server, independently of the SSH keepalive. Three consecutive failures (configurable) mark the private path unavailable without reconnecting SSH; a successful probe restores the reachable state.

## Interactive dashboard

When started in an interactive terminal, sshproxy opens a full-screen live dashboard instead of streaming log lines. It shows SSH session health, listener and connection counts, throughput, traffic totals, SSH channel lifecycle counters, memory use, and a bounded recent-event list. Successful HTTP CONNECT, HTTP forward and SOCKS5 destinations are shown with their SSH channel setup duration.

Dashboard shortcuts (Unix interactive terminals):

- `D` toggles temporary DEBUG logging when `RUST_LOG` is not set; an explicit `RUST_LOG` filter remains authoritative and the dashboard explains why the shortcut is inactive. Toggling DEBUG off restores the default INFO level, and the shortcut state is never persisted.
- `P` starts/stops a full bidirectional payload capture for HTTP forward, HTTP CONNECT and SOCKS5 tunnels. Captures are standard Ethernet/IPv4/TCP PCAP files that can be opened in Wireshark; stream endpoints are synthetic and the capture represents bytes observed at the proxy tunnel boundary, not physical-network frames.
- Captures are written to the system temporary directory as `sshproxy-capture-<timestamp>.pcap`, stop at 256 MiB, and remain available after stopping. The dashboard shows the active filename and size. Each trace gets a distinct synthetic TCP endpoint so longer captures do not merge unrelated requests; payload writes are buffered and flushed/synced when capture stops. Capturing adds disk I/O overhead and should be enabled only while investigating an issue.

Use `--log-file` for persistent detailed logs or `--no-ui` for headless/systemd operation.

## Diagnostics

CONNECT/SOCKS5 tunnels are opaque byte streams: sshproxy does not terminate TLS and cannot read TLS alerts or certificate errors. It records the first half-close direction, bytes transferred in both directions, elapsed time, SSH-session invalidation, and TCP reset/EOF errors. A short upstream-first close is called out as a possible cause of a client-side TLS `UNEXPECTED_EOF`, without falsely claiming which network hop caused it.

Every accepted SOCKS5 request and every HTTP forward/CONNECT request gets a process-wide `trace=<id>`. The same ID appears in proxy lifecycle logs, SSH channel-open logs (including slow and late replies), and tunnel completion/error logs. At `RUST_LOG=trace`, HTTP Forward logs the upstream response status when headers arrive, then records response-body completion with data-byte count and elapsed time; body read errors remain warnings, while a body dropped before end-of-stream is a debug diagnostic. These records distinguish receiving response headers from the upstream response body stream reaching its end; they do not claim that the downstream TCP socket has flushed every byte. At the default `RUST_LOG=info`, normal per-connection lifecycle records are suppressed; warnings and errors remain visible, as do slow SSH channel opens (500 ms or longer) and recovery events. Use `RUST_LOG=trace` to show every connection lifecycle stage, including successful HTTP CONNECT, SOCKS5, and HTTP Forward requests, response-body completion, and normal tunnel closure. Use the trace ID to join the events for one request; use `/metrics` for fleet-wide latency and backlog trends.
Request and response headers, bodies, URL paths and query strings are not written to proxy logs. `Proxy-Authorization` is removed before forwarding; end-to-end `Authorization` and `Cookie` headers are forwarded without being logged. SSH private-key contents are never included in parser or authentication diagnostics.

When `ssh.health` is configured, `/metrics` exports `sshproxy_ssh_network_probe_status` (0=disabled, 1=SSH down, 2=unknown/transient failure, 3=private path reachable, 4=path unavailable, 5=SSH server rejected the probe, 6=local probe error) plus success/failure counters. `ConnectFailed` for a business destination is annotated with the latest probe state. RFC 4254 exposes only a generic `ConnectFailed` reason, so even with a healthy probe sshproxy cannot prove whether that particular destination returned `ECONNREFUSED` or failed for a destination-specific routing/DNS reason. The probe endpoint itself must be a stable, normally listening service; if that service stops, its failure is indistinguishable from a private-network outage. The monitor never treats one business destination's failure as a VPN outage and never reconnects an otherwise healthy SSH Session.

For full per-connection lifecycle details, run with `RUST_LOG=trace`:

```bash
RUST_LOG=trace sshproxy -c ~/sshproxy.yml --no-ui
```

To keep a persistent diagnostic log while still printing to stderr, add `--log-file`:

```bash
RUST_LOG=trace sshproxy -c ~/sshproxy.yml --no-ui --log-file ./logs/sshproxy.log
```

The directory is created automatically. Files are appended to and rotated daily in UTC;
for the example above, names look like `logs/sshproxy.2026-12-01.log`. File writes use a
background worker so disk latency does not block proxy tasks. If the bounded queue is
saturated, dropped log-line counts are reported at shutdown. `--log-file` can also be
used with the interactive UI or `--log-format systemd`. The `--noui` spelling is accepted
as an alias for `--no-ui`.

## Deployment and rollback

Linux/systemd operators can use the transactional upgrade/rollback helper and native
platform smoke test documented in [deploy/OPERATIONS.md](deploy/OPERATIONS.md). The
upgrade helper verifies release checksums, snapshots the deployed binary and config,
atomically replaces the executable, checks liveness/readiness, and automatically restores
the previous deployment if verification fails.

## Verifying release downloads

After downloading the platform archive and its `.sha256` sidecar, verify them with:

```bash
python3 scripts/verify_release_checksums.py ./downloads
```

The verifier checks every `.tar.gz`/`.zip` archive in the directory and fails if an archive is missing a sidecar, a sidecar has no matching archive, or any digest differs.

## Documentation

- [Changelog](CHANGELOG.md)
- [Configuration reference](CONFIGURATION.md) — timeouts, keepalive, reconnect backoff, jump hosts, SSH algorithms, channel window and metrics.
- [Development guide](DEVELOPMENT.md) — validation commands, contributor workflow and regression requirements.
- [Architecture](docs/ARCHITECTURE.md) — module ownership, request lifecycle, resource ownership and invariants.
- [Test strategy](docs/TESTING.md) — test layers, behavior coverage matrix and performance evidence rules.
- [Production readiness](PRODUCTION_READINESS.md) — security, recovery, capacity, operations, and release acceptance criteria.
- [Deployment and operations](deploy/OPERATIONS.md) — systemd hardening, health/readiness endpoints, Prometheus alerts, capacity testing, and upgrade/rollback.
- [Agent instructions](AGENTS.md) — repository invariants and contributor rules.
- [Build and release](#build)

## Build

```bash
cargo build --release --locked
cargo test --all-targets --all-features --locked
cargo clippy --all-targets --all-features -- -D warnings
```

The executable and package are named `sshproxy` on Linux, macOS and Windows. Release archives use `sshproxy-<version>-<target>`.

## License

See [LICENSE](LICENSE).
