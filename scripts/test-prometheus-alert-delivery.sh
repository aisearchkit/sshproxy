#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
for command in promtool prometheus prometheus-alertmanager amtool python3 curl; do
  command -v "$command" >/dev/null || { echo "$command is required" >&2; exit 1; }
done
work="$(mktemp -d)"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  rm -rf "$work"
}
trap cleanup EXIT

free_port() {
  python3 - <<'PY'
import socket
with socket.socket() as s: s.bind(('127.0.0.1',0)); print(s.getsockname()[1])
PY
}
metrics_port="$(free_port)"
webhook_port="$(free_port)"
alertmanager_port="$(free_port)"
prometheus_port="$(free_port)"

# Parse the complete production rule file unchanged.
promtool check rules "$repo_root/deploy/prometheus/sshproxy-alerts.yml"
# For the delivery smoke only, retain the production alert expression/labels but
# reduce its 2-minute pending period to zero so CI validates routing quickly. The
# complete, unchanged production rules are separately parsed above.
{
  printf 'groups:\n  - name: sshproxy-delivery-smoke\n    rules:\n'
  awk '/- alert: SSHProxySSHSessionUnavailable/ { capture=1 } capture && /- alert: SSHProxySSHConnectFailures/ { exit } capture { print }' \
    "$repo_root/deploy/prometheus/sshproxy-alerts.yml"
} | sed 's/for: 2m/for: 0s/' >"$work/test-rules.yml"
promtool check rules "$work/test-rules.yml"
sed "s#- /etc/prometheus/rules/sshproxy-alerts.yml#- $repo_root/deploy/prometheus/sshproxy-alerts.yml#" \
  "$repo_root/deploy/prometheus/sshproxy-prometheus.yml" >"$work/deploy-prometheus.yml"
promtool check config "$work/deploy-prometheus.yml"
cat >"$work/alertmanager.yml" <<CONFIG
global:
  resolve_timeout: 1m
route:
  receiver: local-webhook
  group_wait: 1s
  group_interval: 1s
  repeat_interval: 1h
receivers:
  - name: local-webhook
    webhook_configs:
      - url: http://127.0.0.1:${webhook_port}/alerts
        send_resolved: false
CONFIG
amtool check-config "$work/alertmanager.yml"
cat >"$work/prometheus.yml" <<CONFIG
global:
  scrape_interval: 1s
  evaluation_interval: 1s
alerting:
  alertmanagers:
    - static_configs:
        - targets: [127.0.0.1:${alertmanager_port}]
rule_files:
  - ${work}/test-rules.yml
scrape_configs:
  - job_name: sshproxy
    static_configs:
      - targets: [127.0.0.1:${metrics_port}]
CONFIG
promtool check config "$work/prometheus.yml"

cat >"$work/metrics.py" <<'PY'
from http.server import BaseHTTPRequestHandler, HTTPServer
import sys
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"# HELP sshproxy_ssh_session_up Whether the SSH session is established.\n# TYPE sshproxy_ssh_session_up gauge\nsshproxy_ssh_session_up 0\n"
        self.send_response(200); self.send_header("Content-Type", "text/plain; version=0.0.4"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *_): pass
HTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
cat >"$work/webhook.py" <<'PY'
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import sys
class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        Path(sys.argv[2]).write_bytes(body)
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *_): pass
HTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY

python3 -u "$work/metrics.py" "$metrics_port" >"$work/metrics.log" 2>&1 & pids+=("$!")
python3 -u "$work/webhook.py" "$webhook_port" "$work/delivered.json" >"$work/webhook.log" 2>&1 & pids+=("$!")
prometheus-alertmanager --config.file="$work/alertmanager.yml" --storage.path="$work/alertmanager-data" \
  --web.listen-address="127.0.0.1:${alertmanager_port}" --cluster.listen-address="127.0.0.1:0" --cluster.advertise-address="127.0.0.1:9094" >"$work/alertmanager.log" 2>&1 & pids+=("$!")
prometheus --config.file="$work/prometheus.yml" --storage.tsdb.path="$work/prometheus-data" \
  --web.listen-address="127.0.0.1:${prometheus_port}" --storage.tsdb.retention.time=1h \
  >"$work/prometheus.log" 2>&1 & pids+=("$!")

received=0
for _ in $(seq 1 90); do
  if [[ -s "$work/delivered.json" ]]; then
    received=1
    break
  fi
  if ! kill -0 "${pids[2]}" 2>/dev/null || ! kill -0 "${pids[3]}" 2>/dev/null; then
    cat "$work/alertmanager.log" "$work/prometheus.log" >&2
    echo "Prometheus or Alertmanager exited during alert delivery test" >&2
    exit 1
  fi
  sleep 1
done
if (( ! received )); then
  cat "$work/alertmanager.log" "$work/prometheus.log" >&2
  echo "timed out waiting for webhook alert delivery" >&2
  exit 1
fi
grep -q 'SSHProxySSHSessionUnavailable' "$work/delivered.json" || {
  cat "$work/delivered.json" >&2
  echo "webhook received a payload without SSHProxySSHSessionUnavailable" >&2
  exit 1
}
echo "PASS: production Prometheus rules parsed; Prometheus fired SSHProxySSHSessionUnavailable and Alertmanager POSTed it to the local webhook"
