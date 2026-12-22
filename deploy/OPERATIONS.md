# Deployment and operations

## systemd deployment (Linux)

The example unit is [systemd/sshproxy.service](systemd/sshproxy.service). It assumes:

- The binary is installed at `/usr/local/bin/sshproxy`.
- A dedicated unprivileged `sshproxy` user/group exists.
- Configuration and SSH key material are under `/etc/sshproxy/`.
- The service has outbound TCP access to the target SSH server and, if configured, its jump host.

Create the service account and install the configuration/key files using your OS package
management and secret-distribution process. The SSH identity must be readable by the service
user and should be mode `0600`; the configuration should be mode `0600` or `0640` with a
restricted group. Verify host-key fingerprints out of band before installing the pinned
public-key files. Do not use `ssh-keyscan` output as a trusted pin until independently verified.

The service example applies filesystem/kernel hardening, runs without privileges, caps open
files at 65536 and memory at 768 MiB, and allows 35 seconds for the application's 30-second
graceful-drain deadline plus process exit overhead. Review the limits against the actual
connection count and buffer-size configuration before deployment.

```sh
sudo install -m 0644 deploy/systemd/sshproxy.service /etc/systemd/system/sshproxy.service
sudo systemctl daemon-reload
sudo systemctl enable --now sshproxy
sudo systemctl status sshproxy
sudo journalctl -u sshproxy -f
```

Use a metrics listener restricted to loopback, for example:

```yaml
metrics:
  listen: 127.0.0.1:9090
```

The metrics listener has no built-in authentication. Do not expose it directly to untrusted
networks. The following endpoints are served on that listener:

- `GET /healthz`: liveness only; returns 200 while the HTTP metrics server is responding.
  It deliberately remains healthy while SSH is reconnecting, so an upstream outage does not
  cause an orchestrator restart loop.
- `GET /readyz`: readiness; returns 200 only while an SSH session is established, otherwise
  503. Use this for routing decisions only if temporary SSH reconnect should remove the proxy
  from service.
- `GET /metrics`: Prometheus exposition format.

```sh
curl --fail http://127.0.0.1:9090/healthz
curl --fail http://127.0.0.1:9090/readyz
curl --fail http://127.0.0.1:9090/metrics
```

For SSH forwarding diagnosis, inspect these Prometheus series:

- `sshproxy_ssh_channel_open_in_flight`: requests still awaiting an SSH server response,
  including requests whose local proxy caller already timed out.
- `sshproxy_ssh_channel_open_timeouts_total` and
  `sshproxy_ssh_channel_open_late_responses_total`: distinguishes a local timeout from a
  delayed response that eventually arrived.
- `sshproxy_ssh_channel_open_duration_seconds`: russh-submission-to-response histogram;
  correlate it with the proxy timeout and `sshproxy_ssh_reconnects_total`.
- `sshproxy_ssh_channel_open_confirmed_total`, `_rejected_total`, and `_errors_total`:
  separates successful forwarding, destination rejection, and transport/russh errors.

A rising in-flight gauge after local timeouts means the SSH requests have not yet received
server responses; it does not by itself prove the target application is unhealthy. The
channel-open duration measures the russh API wait, not the exact packet's wire-send timestamp.

### Following one connection through the logs

Each SOCKS5 TCP request and each HTTP forward/CONNECT request receives a process-wide
`trace=<id>`. Search journald or the configured log sink for that exact value to join
request admission, destination selection, SSH channel-open, client protocol reply, and
tunnel termination. The trace ID is intentionally not a Prometheus label, avoiding
high-cardinality time series.

At the default `RUST_LOG=info`, normal per-connection success records are suppressed.
Warnings/errors, SSH recovery events, and channel opens taking 500 ms or longer remain
visible; slow opens include separate russh round-trip, connector elapsed time, and total
request elapsed time. The channel-open sequence number and SSH session generation are
also logged. Late confirmations are explicitly logged and orphan channels are closed.
Use `RUST_LOG=trace` to inspect the complete successful connection lifecycle, including
fast channel opens and protocol-level request/response progress.

For plain HTTP Forward requests, `RUST_LOG=trace` also exposes the upstream response
lifecycle: `upstream response headers received` includes the HTTP status, while the terminal
`upstream response body stream completed` record includes cumulative body data bytes, body
elapsed time, and total response elapsed time. This records upstream body-stream completion,
not a downstream TCP flush acknowledgement. A `upstream response body stream failed`
warning means the upstream body stream returned an I/O/protocol error; `upstream response
body stream dropped before end` at debug level means the downstream response body was
abandoned or its handler was cancelled before end-of-stream. The latter does not by itself identify which downstream action
caused the drop. No headers, body content, URL path, or query string are logged.

For a slow trace, compare these intervals:

1. SOCKS5 negotiation / request parsing (SOCKS5 only).
2. `connector_wait` and `admission_to_submit` in SSH channel-open admission logs.
3. `russh_round_trip` from russh API submission until the server response.
4. Client protocol reply / HTTP CONNECT upgrade.
5. Tunnel lifetime, byte counts, first EOF direction, and final I/O error.

A long russh round-trip means the delay is after local admission and before russh receives
the SSH server's channel-open response; it is not by itself proof that the destination
application accepted or rejected the TCP connection. Packet capture on the SSH server is
needed to split sshd scheduling/DNS/TCP connect from the SSH protocol response path.

Merge [prometheus/sshproxy-prometheus.yml](prometheus/sshproxy-prometheus.yml) into the
Prometheus server configuration and install
[prometheus/sshproxy-alerts.yml](prometheus/sshproxy-alerts.yml) at the referenced rule path.
The memory threshold assumes the example 768 MiB systemd limit; tune it to the actual host
budget. Validate the configuration with `promtool check rules` and `promtool check config`
before reloading Prometheus. The repository's `scripts/test-prometheus-alert-delivery.sh`
starts isolated Prometheus and Alertmanager processes and verifies that a firing
`SSHProxySSHSessionUnavailable` alert reaches a local HTTP webhook. It accelerates the
pending duration for the smoke only; it does not validate your production receiver,
credentials, routing, or on-call acknowledgement. Exercise those with a controlled alert
in the target monitoring environment.

The hardened unit can be smoke-tested on a real systemd host with:

```sh
sudo scripts/test-systemd.sh
```

This installs a temporary service under a dedicated unprivileged account, verifies
liveness/readiness/metrics, checks the configured FD and stop-timeout limits, and stops it
through systemd. It skips the runtime portion when PID 1 is not systemd, but still verifies
unit syntax.

## Upgrade and rollback (automated, Linux/systemd)

The repository includes `scripts/deploy-systemd.sh` for a transactional Linux/systemd
upgrade. It verifies the selected service's `ExecStart` references the supplied binary/config,
requires an already-active service and explicit liveness/readiness URLs; do not run it against a service whose metrics listener is disabled. Download the
archive and its adjacent `.sha256` sidecar from the same official GitHub release, then run:

```sh
python3 scripts/verify_release_checksums.py ./downloads
sudo scripts/deploy-systemd.sh upgrade \
  --archive ./downloads/sshproxy-vX.Y.Z-x86_64-unknown-linux-gnu.tar.gz \
  --config /etc/sshproxy/config.yml \
  --health-url http://127.0.0.1:9090/healthz \
  --ready-url http://127.0.0.1:9090/readyz \
  --smoke-script /usr/local/libexec/sshproxy-e2e-smoke.sh
```

The script re-verifies the adjacent checksum sidecar, rejects unsafe archive paths and
links, checks that the archive name matches the embedded binary version, snapshots the
current binary and exact config metadata under `/var/backups/sshproxy/`, installs the new
binary using a same-filesystem atomic rename, restarts systemd, and waits up to 30 seconds
for both endpoints and `systemctl is-active`. If supplied, the executable `--smoke-script`
runs after health/readiness checks with `SSHPROXY_BINARY`, `SSHPROXY_CONFIG`,
`SSHPROXY_SERVICE` and `SSHPROXY_ACTION` environment variables; use it for a real HTTP
CONNECT and SOCKS5 echo through the configured SSH path. A failed restart, health/readiness
check or E2E smoke automatically restores the snapshot and starts the previous version. The
smoke script has a 60-second default timeout (override with `SSHPROXY_SMOKE_TIMEOUT_SECONDS`).
It never edits the configuration during upgrade; the config copy is retained so a rollback can restore the
exact known-good binary/config pair. Record the printed snapshot path with the change ticket.

To explicitly roll back to a prior snapshot:

```sh
sudo scripts/deploy-systemd.sh rollback \
  --backup-dir /var/backups/sshproxy/upgrade-<timestamp>.<suffix> \
  --config /etc/sshproxy/config.yml \
  --health-url http://127.0.0.1:9090/healthz \
  --ready-url http://127.0.0.1:9090/readyz \
  --smoke-script /usr/local/libexec/sshproxy-e2e-smoke.sh
```

Explicit rollback first snapshots the current deployment as a safety copy. If the selected
rollback target fails readiness, the script restores that pre-rollback deployment instead.
Keep snapshots until the observation window and change approval are complete. The helper
supports Linux/systemd only, with x86_64 GNU and aarch64 GNU release archives; macOS and
Windows deployments require their own service manager and installation/rollback procedure. It does not replace an end-to-end HTTP CONNECT and
SOCKS5 check against the real SSH destination after deployment.

For a real systemd transaction rehearsal, use the live integration harness on a disposable
Linux VM (root required):

```sh
cargo build --release --locked
sudo scripts/test-deploy-systemd-live.sh
```

The harness creates uniquely named temporary service/SSH accounts, a temporary systemd unit,
an isolated sshd with a generated pinned host key, and a loopback TCP echo target. It exercises
a real binary replacement, HTTP CONNECT and SOCKS5 bidirectional echo over SSH, explicit
snapshot rollback, automatic rollback after an injected E2E failure, and automatic rollback
after a candidate executable fails to start. It removes the temporary unit, accounts, binaries,
configuration, snapshots and processes on exit. Run it only on a disposable VM; it is not a
production service test and does not validate the operator's real SSH endpoint or credentials.

Exercise the transaction logic without touching a real systemd service using:

```sh
python3 scripts/test-deploy-systemd.py
```

This test uses isolated `systemctl`/`curl` shims and an injected E2E smoke command. It verifies
successful upgrade, explicit rollback, checksum and sidecar-name rejection, unsafe archive
rejection, snapshot integrity, and automatic restoration after failed restart, readiness and
E2E smoke checks. Before
production use, still rehearse the helper on a disposable Linux VM with the actual unit,
permissions, config, metrics endpoints and SSH path.

## Native runtime smoke tests

The release and PR workflows execute `scripts/native_runtime_smoke.py` on native Linux
x86_64/ARM64, macOS Intel/ARM64 and Windows x86_64 runners. The test checks executable
version/help, rejects malformed config, creates temporary SSH test keys, starts the actual
binary with loopback HTTP/SOCKS5/metrics listeners, checks the SOCKS5 greeting, HTTP CONNECT error mapping and metrics
health/readiness endpoints, and verifies the platform's graceful-stop signal. Linux musl targets are cross-compiled and build-only; they are not reported as runtime-tested. Run the
same smoke locally with:

```sh
python3 scripts/native_runtime_smoke.py ./target/release/sshproxy
```

This is a startup/protocol/health/shutdown smoke with an intentionally unavailable SSH
endpoint. It is not a substitute for the real OpenSSH end-to-end integration suite or a
production network test.


## Sustained SOCKS5 soak and SLO characterization

Use `scripts/soak-socks5.py` only against a dedicated echo service reachable from the SSH
server. Run it from a host with the same CPU/memory class, kernel, NIC, network path and
systemd limits intended for production. The harness keeps the requested number of tunnels
open, continuously verifies bidirectional payload integrity, samples RTT, and reports
throughput, CPU, RSS and FD counts. It can write a JSON report for comparison between runs.

Example six-hour run (choose concurrency and payload sizes to match the expected workload):

```sh
python3 scripts/soak-socks5.py \
  --proxy-host 127.0.0.1 --proxy-port 3080 \
  --target-host <test-echo-host> --target-port <test-echo-port> \
  --duration-seconds 21600 --concurrency 128 --payload-bytes 65536 \
  --pid <sshproxy-pid> --report-json soak-6h-64k.json
```

Repeat with a 1 MiB payload profile and the planned peak concurrency. Agree numeric
throughput, p95/p99 RTT, error-rate, CPU, RSS and recovery SLOs before the run; the loopback
CI numbers are not production thresholds. Record hardware, OS/kernel, SSH endpoint, network
path, workload profile and the JSON report in the release acceptance record.

### Large bidirectional payload benchmark

Run `scripts/benchmark-socks5-throughput.py` against a dedicated echo target reachable
from the SSH server. It opens one real SOCKS5/SSH tunnel per size, streams deterministic
payloads in one direction while validating the echoed bytes in the reverse direction,
and reports one-way and aggregate bidirectional throughput. Optional process sampling
records sshproxy CPU time, RSS and FD deltas.

```sh
python3 scripts/benchmark-socks5-throughput.py \
  --proxy-host 127.0.0.1 --proxy-port 3080 \
  --target-host <test-echo-ip> --target-port <test-echo-port> \
  --sizes-mib 1 10 100 --pid <sshproxy-pid> \
  --report-json bulk-throughput.json
```

The OpenSSH integration suite runs this benchmark automatically after its concurrent
channel-load phase. Loopback throughput is a regression baseline only; compare results
on the intended network path before setting production performance targets.

## Controlled capacity test

Run `scripts/stress-socks5.py` from a host that can reach the local SOCKS5 listener. The
`--target-host`/`--target-port` must point to a disposable echo service reachable from the
SSH server (not merely from the client machine). Start with a small count, then increase to
1024 and 2048 only after confirming host FD and memory limits:

```sh
python3 scripts/stress-socks5.py \
  --proxy-host 127.0.0.1 --proxy-port 3080 \
  --target-host <test-echo-host> --target-port <test-echo-port> \
  --connections 1024 --concurrency 1024 --payload-bytes 65536 --hold-seconds 5 --pid <sshproxy-pid>
```

The harness verifies SOCKS5 negotiation, CONNECT replies and exact echoed payloads. It
reports successful/failed connections, throughput, p50/p95/p99 setup-plus-transfer latency,
and (on Linux with `--pid`) before/after RSS, sampled peak RSS, start/peak/end FD counts and CPU time. It waits one second after completion for SSH channel-close handshakes before recording the end FD count. `--hold-seconds` keeps each verified tunnel open to measure sustained concurrency rather than only short-lived connection churn. Run it
only against infrastructure explicitly provisioned for load testing.
