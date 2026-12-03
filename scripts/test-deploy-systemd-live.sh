#!/usr/bin/env bash
# Real systemd upgrade/rollback rehearsal using an isolated sshd and echo target.
# Run only on a disposable Linux host: sudo scripts/test-deploy-systemd-live.sh
set -Eeuo pipefail
umask 077

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary_source="${repo_root}/target/release/sshproxy"
[[ "$(uname -s)" == Linux ]] || { echo "Linux is required" >&2; exit 1; }
[[ "$EUID" -eq 0 ]] || { echo "run as root: sudo $0" >&2; exit 1; }
for command in systemctl systemd-analyze sshd ssh-keygen python3 curl sha256sum tar useradd userdel groupadd groupdel usermod openssl timeout; do
  command -v "$command" >/dev/null || { echo "missing required command: $command" >&2; exit 1; }
done
[[ -x "$binary_source" ]] || { echo "release binary not found; run cargo build --release first" >&2; exit 1; }
release_version="$("$binary_source" --version | awk '{print $2}')"
case "$(uname -m)" in x86_64) release_target=x86_64-unknown-linux-gnu ;; aarch64) release_target=aarch64-unknown-linux-gnu ;; *) echo "unsupported live-test architecture: $(uname -m)" >&2; exit 1 ;; esac
[[ "$(cat /proc/1/comm)" == systemd ]] || { echo "PID 1 is not systemd" >&2; exit 1; }

id="$$"
service="sshproxy-deploy-live-${id}"
unit="${service}.service"
unit_file="/run/systemd/system/${unit}"
service_user="$service"
ssh_user="${service}-ssh"
install_dir="/usr/local/lib/${service}"
binary="/usr/local/bin/${service}"
config_dir="/etc/${service}"
config="${config_dir}/config.yml"
backup_root="/var/backups/${service}"
work="$(mktemp -d "/var/tmp/${service}.XXXXXX")"
chmod 0711 "$work" # sshd privilege separation must traverse to the authorized_keys home.
http_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
socks_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
metrics_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
ssh_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
echo_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
ssh_home="${work}/ssh-home"
sshd_pid=""
echo_pid=""

cleanup() {
  local status=$?
  set +e
  [[ -z "$sshd_pid" ]] || kill "$sshd_pid" 2>/dev/null
  [[ -z "$echo_pid" ]] || kill "$echo_pid" 2>/dev/null
  [[ -z "$sshd_pid" ]] || wait "$sshd_pid" 2>/dev/null
  [[ -z "$echo_pid" ]] || wait "$echo_pid" 2>/dev/null
  systemctl stop "$unit" >/dev/null 2>&1
  rm -f "$unit_file" "$binary"
  rm -rf "$install_dir" "$config_dir" "$backup_root" "$work"
  userdel "$ssh_user" >/dev/null 2>&1
  userdel "$service_user" >/dev/null 2>&1
  groupdel "$ssh_user" >/dev/null 2>&1
  groupdel "$service_user" >/dev/null 2>&1
  systemctl daemon-reload >/dev/null 2>&1
  systemctl reset-failed "$unit" >/dev/null 2>&1
  if (( status == 0 )); then echo "PASS: isolated real-systemd upgrade, E2E, explicit rollback and automatic rollback"; else echo "FAIL: live systemd deployment rehearsal (status=$status)" >&2; fi
  exit "$status"
}
trap cleanup EXIT

mkdir -p "$install_dir" "$config_dir" "$backup_root"
chmod 0750 "$install_dir" "$config_dir"
chmod 0700 "$backup_root"
groupadd --system "$service_user"
useradd --system --gid "$service_user" --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$service_user"
chown root:"$service_user" "$install_dir" "$config_dir"
groupadd --system "$ssh_user"
useradd --gid "$ssh_user" --create-home --home-dir "$ssh_home" --shell /bin/sh "$ssh_user"
# OpenSSH rejects accounts whose shadow password field is explicitly locked even when
# public-key-only auth is configured. Set an unusable hash; password auth remains disabled.
usermod -p "$(openssl passwd -6 "$(cat /proc/sys/kernel/random/uuid)")" "$ssh_user"

# Local TCP echo service reached through sshd direct-tcpip forwarding.
cat >"$work/echo.py" <<'PY'
import socket, threading
listener = socket.socket(); listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", int(__import__('sys').argv[1]))); listener.listen()
def serve(client):
    with client:
        while True:
            data = client.recv(65536)
            if not data: return
            client.sendall(data)
while True:
    client, _ = listener.accept()
    threading.Thread(target=serve, args=(client,), daemon=True).start()
PY
python3 -u "$work/echo.py" "$echo_port" >"$work/echo.log" 2>&1 & echo_pid=$!

ssh-keygen -q -t ed25519 -N '' -f "$work/host_key"
ssh-keygen -q -t ed25519 -N '' -f "$work/client_key"
install -d -o "$ssh_user" -g "$ssh_user" -m 0700 "$ssh_home/.ssh"
install -o "$ssh_user" -g "$ssh_user" -m 0600 "$work/client_key.pub" "$ssh_home/.ssh/authorized_keys"
cat >"$work/sshd_config" <<SSHD
Port ${ssh_port}
ListenAddress 127.0.0.1
HostKey ${work}/host_key
PidFile ${work}/sshd.pid
AuthorizedKeysFile ${ssh_home}/.ssh/authorized_keys
PasswordAuthentication no
KbdInteractiveAuthentication no
PubkeyAuthentication yes
UsePAM no
StrictModes yes
AllowUsers ${ssh_user}
AllowTcpForwarding local
PermitOpen 127.0.0.1:${echo_port}
PermitTTY no
PrintMotd no
LogLevel DEBUG2
SSHD
/usr/sbin/sshd -t -f "$work/sshd_config"
/usr/sbin/sshd -D -e -f "$work/sshd_config" >"$work/sshd.log" 2>&1 & sshd_pid=$!
for _ in $(seq 1 100); do
  if ssh -p "$ssh_port" -i "$work/client_key" -o BatchMode=yes -o IdentitiesOnly=yes \
      -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=1 \
      "${ssh_user}@127.0.0.1" true >/dev/null 2>&1; then break; fi
  kill -0 "$sshd_pid" 2>/dev/null || { cat "$work/sshd.log" >&2; exit 1; }
  sleep 0.1
done
if ! ssh -p "$ssh_port" -i "$work/client_key" -o BatchMode=yes -o IdentitiesOnly=yes \
  -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=2 \
  "${ssh_user}@127.0.0.1" true >/dev/null; then
  tail -100 "$work/sshd.log" >&2
  exit 1
fi

install -o "$service_user" -g "$service_user" -m 0600 "$work/client_key" "$config_dir/client_key"
install -o root -g "$service_user" -m 0640 "$work/host_key.pub" "$config_dir/host_key.pub"
cat >"$config" <<CONFIG
proxy:
  http:
    listen: 127.0.0.1:${http_port}
  socks5:
    listen: 127.0.0.1:${socks_port}
ssh:
  user: ${ssh_user}
  identity_file: ${config_dir}/client_key
  server: 127.0.0.1:${ssh_port}
  server_public_key_file: ${config_dir}/host_key.pub
  backoff:
    min_delay: 200ms
    max_delay: 1s
    factor: 2.0
metrics:
  listen: 127.0.0.1:${metrics_port}
CONFIG
chown root:"$service_user" "$config"
chmod 0640 "$config"

install -o root -g root -m 0755 "$binary_source" "$binary"
unit_template="${repo_root}/deploy/systemd/sshproxy.service"
sed "s/^User=sshproxy$/User=${service_user}/; s/^Group=sshproxy$/Group=${service_user}/; s#^ExecStart=.*#ExecStart=${binary} -c ${config} --no-ui --log-format systemd#; s/^Restart=on-failure$/Restart=no/" \
  "$unit_template" >"$unit_file"
chmod 0644 "$unit_file"
systemd-analyze verify "$unit_file"
systemctl daemon-reload
systemctl start "$unit"

health_url="http://127.0.0.1:${metrics_port}/healthz"
ready_url="http://127.0.0.1:${metrics_port}/readyz"
smoke="${work}/e2e-smoke.sh"
cat >"$smoke" <<'SMOKE'
#!/usr/bin/env bash
set -euo pipefail
[[ -x "$SSHPROXY_BINARY" && -f "$SSHPROXY_CONFIG" ]]
if [[ "${TEST_FAIL_SMOKE:-0}" == 1 && "$SSHPROXY_ACTION" == upgrade ]]; then exit 42; fi
python3 - "$SSHPROXY_ACTION" "$SSHPROXY_HTTP_PORT" "$SSHPROXY_SOCKS5_PORT" "$SSHPROXY_ECHO_PORT" <<'PY'
import socket, struct, sys
_, action, http_port, socks_port, echo_port = sys.argv
http_port, socks_port, echo_port = map(int, (http_port, socks_port, echo_port))
payload = ("sshproxy-live-systemd-" + action).encode()
# HTTP CONNECT and bidirectional echo over a real SSH direct-tcpip channel.
with socket.create_connection(("127.0.0.1", http_port), timeout=5) as s:
    s.settimeout(5)
    s.sendall(f"CONNECT 127.0.0.1:{echo_port} HTTP/1.1\r\nHost: 127.0.0.1:{echo_port}\r\n\r\n".encode())
    response = bytearray()
    while b"\r\n\r\n" not in response and len(response) < 8192:
        response.extend(s.recv(4096))
    if not response.startswith(b"HTTP/1.1 200"):
        raise SystemExit(f"HTTP CONNECT failed: {bytes(response)!r}")
    s.sendall(payload)
    if s.recv(len(payload)) != payload: raise SystemExit("HTTP CONNECT echo mismatch")
# SOCKS5 CONNECT and bidirectional echo over another SSH direct-tcpip channel.
with socket.create_connection(("127.0.0.1", socks_port), timeout=5) as s:
    s.settimeout(5)
    s.sendall(b"\x05\x01\x00")
    if s.recv(2) != b"\x05\x00": raise SystemExit("SOCKS5 method negotiation failed")
    s.sendall(b"\x05\x01\x00\x01\x7f\x00\x00\x01" + struct.pack("!H", echo_port))
    reply = s.recv(10)
    if len(reply) != 10 or reply[:2] != b"\x05\x00": raise SystemExit(f"SOCKS5 CONNECT failed: {reply!r}")
    s.sendall(payload)
    if s.recv(len(payload)) != payload: raise SystemExit("SOCKS5 echo mismatch")
print(f"PASS: {action} HTTP CONNECT and SOCKS5 bidirectional echo through SSH")
PY
SMOKE
chmod 0755 "$smoke"

# Poll until SSH has authenticated and /readyz is 200 before asking deploy helper to run.
ready=0
for _ in $(seq 1 150); do
  if curl --fail --silent --max-time 1 "$health_url" >/dev/null 2>&1 \
    && curl --fail --silent --max-time 1 "$ready_url" >/dev/null 2>&1; then ready=1; break; fi
  if ! systemctl is-active --quiet "$unit"; then journalctl -u "$unit" --no-pager >&2; exit 1; fi
  sleep 0.2
done
(( ready )) || { journalctl -u "$unit" --no-pager >&2; echo "SSH Session did not become ready" >&2; exit 1; }

common=(--config "$config" --binary "$binary" --service "$service" --backup-root "$backup_root" \
  --health-url "$health_url" --ready-url "$ready_url" --smoke-script "$smoke")
export SSHPROXY_HTTP_PORT="$http_port" SSHPROXY_SOCKS5_PORT="$socks_port" SSHPROXY_ECHO_PORT="$echo_port"

# Upgrade a real ELF binary to a wrapper which execs that same real sshproxy binary.
# The content/hash changes, while --version and the complete live service remain valid.
real_binary="${install_dir}/sshproxy.real"
install -m 0755 "$binary_source" "$real_binary"
make_archive() {
  local kind="$1"
  local staging="${work}/${kind}/sshproxy-v${release_version}"
  mkdir -p "$staging"
  if [[ "$kind" == good ]]; then
    cat >"$staging/sshproxy" <<WRAPPER
#!/usr/bin/env bash
if [[ \${1:-} == --version ]]; then echo 'sshproxy ${release_version}'; exit 0; fi
exec '${real_binary}' "\$@"
WRAPPER
  else
    cat >"$staging/sshproxy" <<WRAPPER
#!/usr/bin/env bash
if [[ \${1:-} == --version ]]; then echo 'sshproxy ${release_version}'; exit 0; fi
echo 'injected startup failure' >&2
exit 42
WRAPPER
  fi
  chmod 0755 "$staging/sshproxy"
  local archive="${work}/${kind}/sshproxy-v${release_version}-${release_target}.tar.gz"
  tar -czf "$archive" -C "$(dirname "$staging")" "$(basename "$staging")"
  sha256sum "$archive" | sed "s#  .*#  $(basename "$archive")#" >"${archive}.sha256"
  printf '%s' "$archive"
}
good_archive="$(make_archive good)"
bad_archive="$(make_archive bad)"
initial_sha="$(sha256sum "$binary" | awk '{print $1}')"

upgrade_output="$(SSHPROXY_HEALTH_TIMEOUT_SECONDS=10 "$repo_root/scripts/deploy-systemd.sh" upgrade --archive "$good_archive" "${common[@]}")"
printf '%s\n' "$upgrade_output"
new_sha="$(sha256sum "$binary" | awk '{print $1}')"
[[ "$new_sha" != "$initial_sha" ]] || { echo "upgrade did not replace the binary" >&2; exit 1; }
snapshot="$(sed -n 's/^Rollback snapshot: //p' <<<"$upgrade_output")"
[[ -n "$snapshot" && -d "$snapshot" ]]

# Explicit rollback restores the original ELF and still passes both live protocols.
SSHPROXY_HEALTH_TIMEOUT_SECONDS=10 "$repo_root/scripts/deploy-systemd.sh" rollback --backup-dir "$snapshot" "${common[@]}"
[[ "$(sha256sum "$binary" | awk '{print $1}')" == "$initial_sha" ]]

# An E2E failure after readiness must trigger automatic rollback and a successful
# post-rollback smoke. The helper itself must still return failure for the attempted upgrade.
if TEST_FAIL_SMOKE=1 SSHPROXY_HEALTH_TIMEOUT_SECONDS=10 "$repo_root/scripts/deploy-systemd.sh" upgrade --archive "$good_archive" "${common[@]}"; then
  echo "injected E2E failure unexpectedly allowed upgrade" >&2; exit 1
fi
[[ "$(sha256sum "$binary" | awk '{print $1}')" == "$initial_sha" ]]
systemctl is-active --quiet "$unit"

# A candidate that reports the expected version but exits on launch must also roll back.
if SSHPROXY_HEALTH_TIMEOUT_SECONDS=10 "$repo_root/scripts/deploy-systemd.sh" upgrade --archive "$bad_archive" "${common[@]}"; then
  echo "injected startup failure unexpectedly allowed upgrade" >&2; exit 1
fi
[[ "$(sha256sum "$binary" | awk '{print $1}')" == "$initial_sha" ]]
systemctl is-active --quiet "$unit"
curl --fail --silent "$ready_url" >/dev/null

echo "PASS: real systemd transaction verified on $(. /etc/os-release; echo "$PRETTY_NAME")"
echo "PASS: upgrade hash ${initial_sha:0:12} -> ${new_sha:0:12}; explicit and automatic rollback restored ${initial_sha:0:12}"
echo "PASS: live HTTP CONNECT and SOCKS5 echo over pinned-host-key SSH validated after upgrade and rollback"
