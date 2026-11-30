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

At `RUST_LOG=info`, SSH channel opens taking 500 ms or longer and all rejected/errored
opens include separate timings for russh round-trip, connector elapsed time, and total
request elapsed time. The channel-open sequence number and SSH session generation are
also logged. Late confirmations are explicitly logged and orphan channels are closed.
Fast successful opens are debug-level; use `RUST_LOG=debug` when investigating local
admission/scheduling details for those requests.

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

## Upgrade and rollback

1. Record the currently deployed version, release tag, binary SHA-256, config backup location,
   and the last known-good service state.
2. Download the intended release archive and its `.sha256` sidecar from the official GitHub
   release. Verify the archive before extracting or installing it (the sidecar filename and
   archive filename must match exactly):

   ```sh
   sha256sum -c sshproxy-<version>-<target>.tar.gz.sha256
   ```

3. Back up the current binary and configuration. Review `CHANGELOG.md` for breaking config or
   service-name changes before replacing anything.
4. Install the new binary atomically (write to a temporary file on the same filesystem, then
   rename it), run `sshproxy --version`, and restart the service.
5. Verify `systemctl is-active sshproxy`, `/healthz`, `/readyz`, `/metrics`, a real HTTP CONNECT
   request and a SOCKS5 request. Watch SSH reconnects and tunnel failure counters during the
   observation window.
6. If verification fails, stop the service, restore the previous binary and its matching
   configuration backup, restart, and repeat the same checks. Preserve failed-version logs
   for diagnosis; do not delete the known-good artifact until the rollback window closes.

Do not roll forward or roll back by moving a mutable `latest` pointer. Pin deployments to a
specific release version and verified checksum. Practice the rollback procedure on a disposable
host before relying on it during an incident.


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
