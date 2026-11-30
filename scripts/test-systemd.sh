#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
command -v systemd-analyze >/dev/null || { echo "systemd-analyze is required" >&2; exit 1; }
command -v systemctl >/dev/null || { echo "systemctl is required" >&2; exit 1; }
[[ "$EUID" -eq 0 ]] || { echo "run as root (e.g. sudo $0)" >&2; exit 1; }
syntax_unit="$(mktemp --suffix=.service)"
trap 'rm -f "$syntax_unit"' EXIT
sed 's/^User=sshproxy$/User=root/; s/^Group=sshproxy$/Group=root/; s#^ExecStart=.*#ExecStart=/usr/bin/true#' \
  "$repo_root/deploy/systemd/sshproxy.service" >"$syntax_unit"
systemd-analyze verify "$syntax_unit"
rm -f "$syntax_unit"
trap - EXIT
if [[ "$(cat /proc/1/comm)" != systemd ]]; then
  echo "SKIP: PID 1 is not systemd; systemd-analyze unit syntax verification passed"
  exit 0
fi

binary="${repo_root}/target/debug/sshproxy"
[[ -x "$binary" ]] || { echo "debug binary not found; run cargo build first" >&2; exit 1; }
name="sshproxy-test-$$"
unit="${name}.service"
unit_file="/run/systemd/system/${unit}"
install_binary="/usr/local/bin/${name}"
config_dir="/etc/${name}"
user="$name"
http_port="$(python3 - <<'PY'
import socket
with socket.socket() as s: s.bind(('127.0.0.1',0)); print(s.getsockname()[1])
PY
)"
socks_port="$(python3 - <<'PY'
import socket
with socket.socket() as s: s.bind(('127.0.0.1',0)); print(s.getsockname()[1])
PY
)"
metrics_port="$(python3 - <<'PY'
import socket
with socket.socket() as s: s.bind(('127.0.0.1',0)); print(s.getsockname()[1])
PY
)"
cleanup() {
  systemctl stop "$unit" >/dev/null 2>&1 || true
  rm -f "$unit_file" "$install_binary"
  rm -rf "$config_dir"
  if getent passwd "$user" >/dev/null; then userdel "$user" || true; fi
  if getent group "$user" >/dev/null; then groupdel "$user" || true; fi
  systemctl daemon-reload >/dev/null 2>&1 || true
}
trap cleanup EXIT

groupadd --system "$user"
useradd --system --gid "$user" --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$user"
install -m 0755 "$binary" "$install_binary"
install -d -o root -g "$user" -m 0750 "$config_dir"
ssh-keygen -q -t ed25519 -N '' -f "$config_dir/client_key"
chown "$user:$user" "$config_dir/client_key" "$config_dir/client_key.pub"
chmod 0600 "$config_dir/client_key"
chmod 0640 "$config_dir/client_key.pub"
cat >"$config_dir/config.yml" <<CONFIG
proxy:
  http:
    listen: 127.0.0.1:${http_port}
  socks5:
    listen: 127.0.0.1:${socks_port}
metrics:
  listen: 127.0.0.1:${metrics_port}
ssh:
  user: systemd-smoke
  identity_file: ${config_dir}/client_key
  server: 127.0.0.1:9
  server_public_key_file: ${config_dir}/client_key.pub
  backoff:
    min_delay: 200ms
    max_delay: 1s
    factor: 2.0
CONFIG
chown root:"$user" "$config_dir/config.yml"
chmod 0640 "$config_dir/config.yml"
sed "s/^User=sshproxy$/User=${user}/; s/^Group=sshproxy$/Group=${user}/; s#^ExecStart=.*#ExecStart=${install_binary} -c ${config_dir}/config.yml --no-ui --log-format systemd#" \
  "$repo_root/deploy/systemd/sshproxy.service" >"$unit_file"
chmod 0644 "$unit_file"
systemd-analyze verify "$unit_file"
systemctl daemon-reload
systemctl start "$unit"

ready=0
for _ in $(seq 1 100); do
  if curl --silent --show-error --fail "http://127.0.0.1:${metrics_port}/healthz" >/dev/null 2>&1; then
    ready=1
    break
  fi
  if ! systemctl is-active --quiet "$unit"; then
    journalctl --no-pager -u "$unit" >&2
    echo "systemd service exited before metrics became ready" >&2
    exit 1
  fi
  sleep 0.1
done
if (( ! ready )); then
  journalctl --no-pager -u "$unit" >&2
  echo "systemd service did not expose /healthz" >&2
  exit 1
fi
systemctl is-active --quiet "$unit"
curl --silent --show-error --fail "http://127.0.0.1:${metrics_port}/healthz" | grep -qx ok
ready_status="$(curl --silent -o /dev/null -w '%{http_code}' "http://127.0.0.1:${metrics_port}/readyz")"
[[ "$ready_status" == 503 ]] || { echo "expected /readyz=503 while SSH is unavailable, got ${ready_status}" >&2; exit 1; }
curl --silent --show-error --fail "http://127.0.0.1:${metrics_port}/metrics" | grep -q '^sshproxy_ssh_session_up 0$'
limit="$(systemctl show "$unit" -p LimitNOFILE --value)"
timeout="$(systemctl show "$unit" -p TimeoutStopUSec --value)"
[[ "$limit" == 65536 ]] || { echo "unexpected systemd LimitNOFILE=${limit}" >&2; exit 1; }
[[ "$timeout" == 35s ]] || { echo "unexpected systemd TimeoutStopSec=${timeout}" >&2; exit 1; }
systemctl stop "$unit"
[[ "$(systemctl is-active "$unit" 2>/dev/null || true)" == inactive ]]
journalctl --no-pager -u "$unit" | grep -q 'Shutting down; stopping listeners and draining active connections'
echo "PASS: real systemd start/health/readiness/metrics/SIGTERM stop; LimitNOFILE=${limit}, TimeoutStopSec=${timeout}"
