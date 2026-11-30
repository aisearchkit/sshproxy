#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary="${repo_root}/target/debug/sshproxy"
sshd_bin="$(command -v sshd || true)"
for command in ssh-keygen python3 openssl; do
  command -v "$command" >/dev/null || { echo "$command is required" >&2; exit 1; }
done
[[ -n "$sshd_bin" ]] || { echo "sshd is required" >&2; exit 1; }
[[ -x "$binary" ]] || { echo "debug binary not found; run cargo build first" >&2; exit 1; }

work="$(mktemp -d)"
chmod 755 "$work"
proxy_pid=""
sshd_pids=()
echo_pid=""
ssh_user="sshproxy-it-$$"
root_cmd() {
  if [[ "$EUID" -eq 0 ]]; then "$@"; else sudo -n "$@"; fi
}
cleanup() {
  [[ -n "$proxy_pid" ]] && kill -KILL "$proxy_pid" 2>/dev/null || true
  for pid in "${sshd_pids[@]}"; do root_cmd kill "$pid" 2>/dev/null || true; done
  root_cmd userdel "$ssh_user" 2>/dev/null || true
  [[ -n "$echo_pid" ]] && kill "$echo_pid" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

free_port() {
  python3 - <<'PY'
import socket
with socket.socket() as s:
    s.bind(('127.0.0.1', 0))
    print(s.getsockname()[1])
PY
}

client_key="$work/client_key"
ssh-keygen -q -t ed25519 -N '' -f "$client_key"
ssh-keygen -q -t ed25519 -N '' -f "$work/wrong_key"
ssh-keygen -q -t ed25519 -N '' -f "$work/host_key_1"
ssh-keygen -q -t ed25519 -N '' -f "$work/host_key_2"
root_cmd chown root:root "$work/host_key_1" "$work/host_key_2"
install -m 600 "$client_key.pub" "$work/authorized_keys"

# Use a disposable, unlocked account: hosted CI runner accounts are commonly locked,
# and OpenSSH correctly refuses public-key login for a locked Unix account.
password_hash="$(openssl passwd -6 "$(openssl rand -hex 32)")"
root_cmd useradd --user-group --no-create-home --home-dir "$work/home" --shell /bin/bash --password "$password_hash" "$ssh_user"
root_cmd chown "$ssh_user:$ssh_user" "$work/authorized_keys"
user="$ssh_user"
start_sshd() {
  local name="$1" port="$2" host_key="$3"
  local config="$work/sshd-${name}.conf"
  cat >"$config" <<CONFIG
Port ${port}
ListenAddress 127.0.0.1
HostKey ${host_key}
PidFile ${work}/sshd-${name}.pid
AuthorizedKeysFile ${work}/authorized_keys
PubkeyAuthentication yes
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
StrictModes no
UsePAM no
AllowUsers ${user}
AllowTcpForwarding yes
PermitOpen any
LogLevel VERBOSE
CONFIG
  root_cmd "$sshd_bin" -D -e -f "$config" >"$work/sshd-${name}.log" 2>&1 &
  local launcher_pid=$!
  for _ in $(seq 1 100); do
    if python3 - "$port" <<'PY' >/dev/null 2>&1
import socket,sys
s=socket.socket(); s.settimeout(.1)
try: s.connect(('127.0.0.1', int(sys.argv[1])))
except OSError: raise SystemExit(1)
finally: s.close()
PY
    then
      local daemon_pid
      daemon_pid="$(root_cmd cat "${work}/sshd-${name}.pid")"
      sshd_pids+=("$daemon_pid")
      return 0
    fi
    kill -0 "$launcher_pid" 2>/dev/null || { cat "$work/sshd-${name}.log" >&2; return 1; }
    sleep .05
  done
  cat "$work/sshd-${name}.log" >&2
  echo "sshd ${name} did not become ready" >&2
  return 1
}

# Deterministic TCP echo target, reachable from sshd's network namespace.
echo_port="$(free_port)"
python3 - "$echo_port" <<'PY' >"$work/echo.log" 2>&1 &
import socketserver,sys
class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        while True:
            data=self.request.recv(65536)
            if not data: return
            self.request.sendall(data)
class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address=True
    daemon_threads=True
Server(('127.0.0.1',int(sys.argv[1])),Echo).serve_forever()
PY
echo_pid=$!

ssh_port_1="$(free_port)"
ssh_port_2="$(free_port)"
socks_port="$(free_port)"
start_sshd direct "$ssh_port_1" "$work/host_key_1"
start_sshd target "$ssh_port_2" "$work/host_key_2"

write_config() {
  local path="$1" key="$2" pin="$3" port="$4" use_jump="$5"
  cat >"$path" <<CONFIG
proxy:
  socks5:
    listen: 127.0.0.1:${socks_port}
  max_connections: 64
ssh:
  user: ${user}
  identity_file: ${key}
  server: 127.0.0.1:${port}
  server_public_key_file: ${pin}
  backoff:
    min_delay: 200ms
    max_delay: 1s
    factor: 2.0
  keepalive:
    interval: 1s
    threshold: 2
  log_repeat_interval: 1s
CONFIG
  if [[ "$use_jump" == yes ]]; then
    cat >>"$path" <<CONFIG
  jump:
    server: 127.0.0.1:${ssh_port_1}
    server_public_key_file: ${work}/host_key_1.pub
CONFIG
  fi
}

wait_log() {
  local log="$1" pattern="$2" description="$3"
  for _ in $(seq 1 200); do
    grep -q "$pattern" "$log" && return 0
    if [[ -n "$proxy_pid" ]] && ! kill -0 "$proxy_pid" 2>/dev/null; then cat "$log" >&2; return 1; fi
    sleep .05
  done
  cat "$log" >&2
  echo "timed out waiting for ${description}" >&2
  return 1
}

probe_socks() {
  python3 - "$socks_port" "$echo_port" <<'PY'
import socket,sys
proxy,port=int(sys.argv[1]),int(sys.argv[2])
s=socket.create_connection(('127.0.0.1',proxy),timeout=5); s.settimeout(5)
def exact(n):
    data=b''
    while len(data)<n:
        chunk=s.recv(n-len(data))
        if not chunk: raise RuntimeError('unexpected EOF')
        data+=chunk
    return data
s.sendall(b'\x05\x01\x00')
assert exact(2)==b'\x05\x00'
s.sendall(b'\x05\x01\x00\x01\x7f\x00\x00\x01'+port.to_bytes(2,'big'))
r=exact(4); assert r[1]==0, f'SOCKS5 CONNECT reply: {r!r}'
if r[3]==1: exact(6)
elif r[3]==4: exact(18)
elif r[3]==3: exact(exact(1)[0]+2)
payload=b'OpenSSH integration: bidirectional payload\x00\xff'
s.sendall(payload)
received=b''
while len(received)<len(payload): received+=s.recv(len(payload)-len(received))
assert received==payload, (received,payload)
s.close()
PY
}

# Direct SSH authentication, pinned host key and an end-to-end SOCKS5 tunnel.
config="$work/direct.yml"; log="$work/direct.log"
write_config "$config" "$client_key" "$work/host_key_1.pub" "$ssh_port_1" no
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
wait_log "$log" 'Established SSH session #1' 'direct SSH session'
probe_socks
echo "PASS: direct OpenSSH public-key authentication, host-key pin and SOCKS5 tunnel"

# Stop the daemon; the proxy must reconnect when the same pinned host returns.
root_cmd pkill -KILL -u "$ssh_user" sshd 2>/dev/null || true
root_cmd kill "${sshd_pids[0]}"
for _ in $(seq 1 100); do
  root_cmd kill -0 "${sshd_pids[0]}" 2>/dev/null || break
  sleep .05
done
start_sshd direct-restarted "$ssh_port_1" "$work/host_key_1"
wait_log "$log" 'Established SSH session #2' 'SSH reconnect after server restart'
probe_socks
echo "PASS: SSH server restart and automatic session recovery"
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""

# Two independent sshd endpoints: the target is reachable only through the jump host.
config="$work/jump.yml"; log="$work/jump.log"
write_config "$config" "$client_key" "$work/host_key_2.pub" "$ssh_port_2" yes
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
wait_log "$log" 'Established SSH session #1' 'jump-host SSH session'
probe_socks
echo "PASS: two-hop Jump Host authentication, both pinned host keys and end-to-end tunnel"
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""

# A valid server presenting a different key must never establish a session.
config="$work/mismatch.yml"; log="$work/mismatch.log"
write_config "$config" "$client_key" "$work/host_key_2.pub" "$ssh_port_1" no
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
for _ in $(seq 1 100); do
  grep -Eqi 'host key|server key|fingerprint' "$log" && break
  sleep .05
done
if grep -q 'Established SSH session' "$log"; then cat "$log" >&2; echo 'host-key mismatch was accepted' >&2; exit 1; fi
grep -Eqi 'host key|server key|fingerprint' "$log" || { cat "$log" >&2; echo 'host-key mismatch was not diagnosed' >&2; exit 1; }
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
echo "PASS: target host-key mismatch is rejected"

# The jump host is independently pinned and must fail closed on a mismatched key too.
config="$work/jump-mismatch.yml"; log="$work/jump-mismatch.log"
write_config "$config" "$client_key" "$work/host_key_2.pub" "$ssh_port_2" yes
sed -i "s#${work}/host_key_1.pub#${work}/host_key_2.pub#" "$config"
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
for _ in $(seq 1 100); do
  grep -Eqi 'host key|server key|fingerprint' "$log" && break
  sleep .05
done
if grep -q 'Established SSH session' "$log"; then cat "$log" >&2; echo 'jump-host key mismatch was accepted' >&2; exit 1; fi
grep -Eqi 'host key|server key|fingerprint' "$log" || { cat "$log" >&2; echo 'jump-host key mismatch was not diagnosed' >&2; exit 1; }
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
echo "PASS: jump-host host-key mismatch is rejected independently"

# Wrong client key must fail public-key authentication without exposing key contents.
config="$work/auth-failure.yml"; log="$work/auth-failure.log"
write_config "$config" "$work/wrong_key" "$work/host_key_1.pub" "$ssh_port_1" no
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
for _ in $(seq 1 100); do
  grep -Eqi 'authentication.*rejected|authentication failed' "$log" && break
  sleep .05
done
if grep -q 'Established SSH session' "$log"; then cat "$log" >&2; echo 'invalid client key was accepted' >&2; exit 1; fi
grep -Eqi 'authentication.*rejected|authentication failed' "$log" || { cat "$log" >&2; echo 'authentication failure was not diagnosed' >&2; exit 1; }
if grep -Eq 'BEGIN OPENSSH PRIVATE KEY|BEGIN RSA PRIVATE KEY' "$log"; then echo 'private key material leaked to logs' >&2; exit 1; fi
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
echo "PASS: invalid client key is rejected and private key material is absent from logs"
