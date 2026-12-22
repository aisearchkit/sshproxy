#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary="${repo_root}/target/debug/sshproxy"
sshd_bin="$(command -v sshd || true)"
for command in ssh-keygen python3 openssl nft; do
  command -v "$command" >/dev/null || { echo "$command is required" >&2; exit 1; }
done
[[ -n "$sshd_bin" ]] || { echo "sshd is required" >&2; exit 1; }
[[ -x "$binary" ]] || { echo "debug binary not found; run cargo build first" >&2; exit 1; }

work="$(mktemp -d)"
if [[ "$(ulimit -n)" -lt 8192 ]]; then ulimit -n 8192; fi
chmod 755 "$work"
proxy_pid=""
sshd_pids=()
echo_pid=""
late_target_pid=""
http_upstream_pid=""
late_nft_table=""
netem_active=0
ssh_user="sshproxy-it-$$"
root_cmd() {
  if [[ "$EUID" -eq 0 ]]; then "$@"; else sudo -n "$@"; fi
}
cleanup() {
  if [[ -n "$late_nft_table" ]]; then root_cmd nft delete table inet "$late_nft_table" 2>/dev/null || true; fi
  if [[ "$netem_active" -eq 1 ]]; then root_cmd tc qdisc del dev lo root 2>/dev/null || true; fi
  [[ -n "$proxy_pid" ]] && kill -KILL "$proxy_pid" 2>/dev/null || true
  for pid in "${sshd_pids[@]}"; do root_cmd kill "$pid" 2>/dev/null || true; done
  root_cmd userdel "$ssh_user" 2>/dev/null || true
  [[ -n "$echo_pid" ]] && kill "$echo_pid" 2>/dev/null || true
  [[ -n "$late_target_pid" ]] && kill "$late_target_pid" 2>/dev/null || true
  [[ -n "${http_upstream_pid:-}" ]] && kill "$http_upstream_pid" 2>/dev/null || true
  wait 2>/dev/null || true
  if [[ "${KEEP_TEST_ARTIFACTS:-0}" == 1 ]]; then
    echo "integration artifacts retained at $work" >&2
  else
    rm -rf "$work"
  fi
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
  root_cmd bash -c 'ulimit -n 16384; exec "$@"' _ "$sshd_bin" -D -e -f "$config" >"$work/sshd-${name}.log" 2>&1 &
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
import asyncio,sys
async def handle(reader,writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()
        try: await writer.wait_closed()
        except OSError: pass
async def main():
    server=await asyncio.start_server(handle,'127.0.0.1',int(sys.argv[1]),backlog=8192)
    async with server: await server.serve_forever()
asyncio.run(main())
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
  max_connections: 2048
ssh:
  user: ${user}
  identity_file: ${key}
  server: 127.0.0.1:${port}
  server_public_key_file: ${pin}
  window_size: 128K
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
  chmod 600 "$path"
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

# Unauthenticated proxy and metrics listeners must not start on non-loopback
# addresses unless the operator explicitly opts in. Exercise the actual process
# startup path for HTTP, SOCKS5 and metrics separately (not just config parsing).
security_base="$work/listener-security-base.yml"
write_config "$security_base" "$client_key" "$work/host_key_1.pub" "$ssh_port_1" no

# Unix private keys with group/other permissions must be rejected before any SSH
# session is started, even when the test process runs as root.
chmod 644 "$client_key"
set +e
"$binary" -c "$security_base" --no-ui --log-format systemd >"$work/insecure-key-permissions.log" 2>&1
key_status=$?
set -e
chmod 600 "$client_key"
[[ "$key_status" == 3 ]] || { cat "$work/insecure-key-permissions.log" >&2; echo "insecure private-key permissions should exit 3, got $key_status" >&2; exit 1; }
grep -q 'SSH private key has insecure permissions' "$work/insecure-key-permissions.log" || {
  cat "$work/insecure-key-permissions.log" >&2
  echo "insecure private-key permissions did not produce the expected diagnostic" >&2
  exit 1
}
echo "PASS: insecure SSH private-key permissions rejected before session startup"

# A separately configured ProxyJump identity must receive the same permission
# validation as the target identity (the target key remains secure in this case).
ssh-keygen -q -t ed25519 -N '' -f "$work/jump_client_key"
jump_permission_config="$work/jump-key-permissions.yml"
write_config "$jump_permission_config" "$client_key" "$work/host_key_2.pub" "$ssh_port_2" yes
sed -i "/^  jump:/a\    identity_file: ${work}/jump_client_key" "$jump_permission_config"
chmod 644 "$work/jump_client_key"
set +e
"$binary" -c "$jump_permission_config" --no-ui --log-format systemd >"$work/insecure-jump-key-permissions.log" 2>&1
jump_key_status=$?
set -e
chmod 600 "$work/jump_client_key"
[[ "$jump_key_status" == 3 ]] || { cat "$work/insecure-jump-key-permissions.log" >&2; echo "insecure jump-host key permissions should exit 3, got $jump_key_status" >&2; exit 1; }
grep -q 'SSH identity file for the jump host.*insecure permissions' "$work/insecure-jump-key-permissions.log" || {
  cat "$work/insecure-jump-key-permissions.log" >&2
  echo "insecure jump-host key permissions did not produce the expected diagnostic" >&2
  exit 1
}
echo "PASS: insecure ProxyJump identity permissions rejected before session startup"

assert_remote_bind_rejected() {
  local name="$1" path="$2" status
  local log_path="$work/listener-${name}.log"
  set +e
  "$binary" -c "$path" --no-ui --log-format systemd >"$log_path" 2>&1
  status=$?
  set -e
  [[ "$status" == 3 ]] || { cat "$log_path" >&2; echo "$name remote bind should exit 3, got $status" >&2; exit 1; }
  grep -q 'bound to a non-loopback address' "$log_path" || { cat "$log_path" >&2; echo "$name remote bind did not report the safety guard" >&2; exit 1; }
  echo "PASS: unauthenticated remote $name listener rejected before SSH session startup"
}
remote_socks_config="$work/remote-socks.yml"
sed 's/listen: 127.0.0.1:[0-9][0-9]*/listen: 0.0.0.0:0/' "$security_base" >"$remote_socks_config"
assert_remote_bind_rejected SOCKS5 "$remote_socks_config"
remote_http_config="$work/remote-http.yml"
sed -e 's/^  socks5:/  http:/' -e 's/listen: 127.0.0.1:[0-9][0-9]*/listen: 0.0.0.0:0/' "$security_base" >"$remote_http_config"
assert_remote_bind_rejected HTTP "$remote_http_config"
remote_metrics_config="$work/remote-metrics.yml"
cat "$security_base" >"$remote_metrics_config"
printf '\nmetrics:\n  listen: 0.0.0.0:0\n' >>"$remote_metrics_config"
assert_remote_bind_rejected metrics "$remote_metrics_config"
remote_opt_in_config="$work/remote-opt-in.yml"
sed -e '/^proxy:/a\  allow_unauthenticated_remote: true' \
  -e 's/listen: 127.0.0.1:[0-9][0-9]*/listen: 0.0.0.0:0/' \
  "$security_base" >"$remote_opt_in_config"
remote_opt_in_log="$work/remote-opt-in.log"
RUST_LOG=debug "$binary" -c "$remote_opt_in_config" --no-ui --log-format systemd >"$remote_opt_in_log" 2>&1 & proxy_pid=$!
wait_log "$remote_opt_in_log" 'Established SSH session #1' 'explicitly opted-in remote listener'
grep -q 'SOCKS5 proxy is exposed on a non-loopback address without client authentication' "$remote_opt_in_log" || {
  cat "$remote_opt_in_log" >&2
  echo "explicit remote listener opt-in did not emit its exposure warning" >&2
  exit 1
}
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
echo "PASS: explicit remote-listener opt-in is accepted and emits the firewall warning"

# Sensitive HTTP request material must never appear in proxy logs. Verify both
# proxy-only credentials (stripped before forwarding) and end-to-end values.
http_proxy_port="$(free_port)"
http_upstream_port="$(free_port)"
http_config="$work/http-redaction.yml"
python3 - "$security_base" "$http_config" "$http_proxy_port" <<'PYHTTP'
import sys
source, target, port = sys.argv[1:]
config = open(source, encoding='utf-8').read()
config = config.replace('proxy:\n', f'proxy:\n  http:\n    listen: 127.0.0.1:{port}\n', 1)
open(target, 'w', encoding='utf-8').write(config)
PYHTTP
chmod 600 "$http_config"
python3 - "$http_upstream_port" >"$work/http-upstream.log" 2>&1 <<'PYUPSTREAM' &
import socket,sys
server=socket.socket(); server.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
server.bind(('127.0.0.1',int(sys.argv[1]))); server.listen(1)
conn,_=server.accept(); data=b''
while b'\r\n\r\n' not in data:
    chunk=conn.recv(4096)
    if not chunk: raise SystemExit('upstream received an incomplete HTTP request')
    data+=chunk
lower=data.lower()
assert b'proxy-authorization:' not in lower, 'Proxy-Authorization must not reach the upstream'
assert b'authorization: bearer origin-auth-canary' in lower, 'origin Authorization should remain end-to-end'
assert b'cookie: session=cookie-canary' in lower, 'Cookie should remain end-to-end'
assert b'token=query-canary' in lower, 'query string should reach the upstream'
conn.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok')
conn.close(); server.close()
print('PASS: upstream received expected end-to-end headers and no proxy credentials')
PYUPSTREAM
http_upstream_pid=$!
RUST_LOG=debug "$binary" -c "$http_config" --no-ui --log-format systemd >"$work/http-redaction.log" 2>&1 & proxy_pid=$!
wait_log "$work/http-redaction.log" 'Established SSH session #1' 'HTTP log-redaction SSH session'
python3 - "$http_proxy_port" "$http_upstream_port" <<'PYCLIENT'
import socket,sys
proxy,upstream=map(int,sys.argv[1:])
s=socket.create_connection(('127.0.0.1',proxy),timeout=5); s.settimeout(5)
request=(f'GET http://127.0.0.1:{upstream}/path?token=query-canary HTTP/1.1\r\n'
         f'Host: 127.0.0.1:{upstream}\r\n'
         'Proxy-Authorization: Bearer proxy-auth-canary\r\n'
         'Authorization: Bearer origin-auth-canary\r\n'
         'Cookie: session=cookie-canary\r\n'
         'Connection: close\r\n\r\n').encode()
s.sendall(request); response=b''
while chunk:=s.recv(4096): response+=chunk
assert response.startswith(b'HTTP/1.1 200'), response[:200]
assert response.endswith(b'ok'), response[-100:]
s.close()
PYCLIENT
wait "$http_upstream_pid" || { cat "$work/http-upstream.log" >&2; exit 1; }
http_upstream_pid=""
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
for canary in proxy-auth-canary origin-auth-canary cookie-canary query-canary; do
  if grep -q "$canary" "$work/http-redaction.log"; then
    cat "$work/http-redaction.log" >&2
    echo "sensitive HTTP request value leaked into proxy logs: $canary" >&2
    exit 1
  fi
done
echo "PASS: HTTP Authorization, Cookie, proxy credentials and query values are absent from proxy logs"

# Invalid private-key parser diagnostics must not echo the key file contents.
printf '%s\n' 'PRIVATE_KEY_CONTENT_CANARY_MUST_NEVER_APPEAR_IN_LOGS' >"$work/invalid_private_key"
chmod 600 "$work/invalid_private_key"
invalid_key_config="$work/invalid-private-key.yml"
write_config "$invalid_key_config" "$work/invalid_private_key" "$work/host_key_1.pub" "$ssh_port_1" no
set +e
"$binary" -c "$invalid_key_config" --no-ui --log-format systemd >"$work/invalid-private-key.log" 2>&1
invalid_key_status=$?
set -e
[[ "$invalid_key_status" == 3 ]] || { cat "$work/invalid-private-key.log" >&2; echo "invalid private key should exit 3, got $invalid_key_status" >&2; exit 1; }
if grep -q 'PRIVATE_KEY_CONTENT_CANARY' "$work/invalid-private-key.log"; then
  echo "private-key file contents leaked through parser diagnostics" >&2
  exit 1
fi
echo "PASS: invalid private-key diagnostics do not echo private-key file contents"

# Direct SSH authentication, pinned host key and an end-to-end SOCKS5 tunnel.
config="$work/direct.yml"; log="$work/direct.log"
write_config "$config" "$client_key" "$work/host_key_1.pub" "$ssh_port_1" no
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
wait_log "$log" 'Established SSH session #1' 'direct SSH session'
probe_socks
echo "PASS: direct OpenSSH public-key authentication, host-key pin and SOCKS5 tunnel"

# Inject one panic after the first real direct-tcpip channel has been confirmed.
# The supervisor must request disconnect on Session #1 before the connector retries;
# the same client request must then succeed on Session #2 without killing the proxy.
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
panic_log="$work/open-task-panic.log"
SSH_PROXY_TEST_PANIC_AFTER_CHANNEL_OPEN=1 RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$panic_log" 2>&1 & proxy_pid=$!
wait_log "$panic_log" 'Established SSH session #1' 'panic-injection SSH session'
probe_socks
wait_log "$panic_log" 'channel-open background task panicked on session #1' 'injected channel-open task panic'
wait_log "$panic_log" 'Established SSH session #2' 'replacement SSH session after injected panic'
panic_count="$(grep -c 'channel-open background task panicked' "$panic_log" || true)"
[[ "$panic_count" == 1 ]] || { cat "$panic_log" >&2; echo "expected exactly one injected channel-open panic, got $panic_count" >&2; exit 1; }
echo "PASS: injected post-confirmation panic disconnected Session #1 and the same request recovered on Session #2"
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""

# Delay sshd's TCP connect to a direct-tcpip destination past the caller's
# channel_open_timeout, then allow it to complete. The caller must receive a SOCKS5
# timeout, while the detached russh task must consume the late confirmation and close
# the orphan channel instead of leaving the server-side TCP connection open.
late_socks_port="$(free_port)"
late_metrics_port="$(free_port)"
late_target_port="$(free_port)"
late_config="$work/late-channel-open.yml"
late_log="$work/late-channel-open.log"
late_accepted="$work/late-channel-accepted"
late_closed="$work/late-channel-closed"
late_ready="$work/late-channel-ready"
python3 - "$late_target_port" "$late_accepted" "$late_closed" "$late_ready" <<'PYLATE_SERVER' >"$work/late-target.log" 2>&1 &
import asyncio,sys
port,accepted,closed,ready=int(sys.argv[1]),sys.argv[2],sys.argv[3],sys.argv[4]
async def handle(reader,writer):
    open(accepted,'w').write('accepted')
    try:
        data=await asyncio.wait_for(reader.read(1), timeout=10)
        open(closed,'w').write('eof' if data == b'' else 'data')
    except asyncio.TimeoutError:
        open(closed,'w').write('timeout')
    finally:
        writer.close()
        try: await writer.wait_closed()
        except OSError: pass
async def main():
    server=await asyncio.start_server(handle,'127.0.0.1',port)
    open(ready,'w').write('ready')
    async with server: await server.serve_forever()
asyncio.run(main())
PYLATE_SERVER
late_target_pid=$!
for _ in $(seq 1 100); do [[ -s "$late_ready" ]] && break; sleep .02; done
[[ -s "$late_ready" ]] || { echo 'late-open target listener did not become ready' >&2; exit 1; }
cat >"$late_config" <<CONFIG
proxy:
  socks5:
    listen: 127.0.0.1:${late_socks_port}
  session_ready_timeout: 10s
  channel_open_timeout: 500ms
  tunnel_setup_timeout: 5s
ssh:
  user: ${user}
  identity_file: ${client_key}
  server: 127.0.0.1:${ssh_port_1}
  server_public_key_file: ${work}/host_key_1.pub
  backoff:
    min_delay: 200ms
    max_delay: 1s
    factor: 2.0
  keepalive:
    interval: 1s
    threshold: 2
metrics:
  listen: 127.0.0.1:${late_metrics_port}
CONFIG
RUST_LOG=debug "$binary" -c "$late_config" --no-ui --log-format systemd >"$late_log" 2>&1 & proxy_pid=$!
wait_log "$late_log" 'Established SSH session #1' 'late-channel test SSH session'
late_nft_table="sshproxy_late_$$"
root_cmd nft add table inet "$late_nft_table"
root_cmd nft add chain inet "$late_nft_table" output '{' type filter hook output priority 0 ';' policy accept ';' '}'
root_cmd nft add rule inet "$late_nft_table" output oifname lo ip daddr 127.0.0.1 tcp dport "$late_target_port" drop
python3 - "$late_socks_port" "$late_target_port" <<'PYSOCKS'
import socket,sys
proxy,target=int(sys.argv[1]),int(sys.argv[2])
s=socket.create_connection(('127.0.0.1',proxy),timeout=5); s.settimeout(5)
def exact(n):
    data=b''
    while len(data)<n:
        part=s.recv(n-len(data))
        if not part: raise RuntimeError('unexpected EOF')
        data+=part
    return data
s.sendall(b'\x05\x01\x00')
assert exact(2)==b'\x05\x00'
s.sendall(b'\x05\x01\x00\x01\x7f\x00\x00\x01'+target.to_bytes(2,'big'))
reply=exact(4)
assert reply[1]==6, f'expected SOCKS5 ConnectionTimeout (6), got {reply!r}'
if reply[3]==1: exact(6)
elif reply[3]==4: exact(18)
elif reply[3]==3: exact(exact(1)[0]+2)
s.close()
PYSOCKS
# Let the first SYN and its first retransmission be dropped. Releasing the rule
# allows the already-enqueued direct-tcpip request to complete after its caller left.
sleep 2
root_cmd nft delete table inet "$late_nft_table"
late_nft_table=""
python3 - "$late_metrics_port" "$late_accepted" "$late_closed" <<'PYLATE_CHECK'
import os,sys,time,urllib.request
metrics_port,accepted,closed=int(sys.argv[1]),sys.argv[2],sys.argv[3]
deadline=time.monotonic()+10
while time.monotonic()<deadline:
    try:
        body=urllib.request.urlopen(f'http://127.0.0.1:{metrics_port}/metrics',timeout=1).read().decode()
    except Exception:
        time.sleep(.1); continue
    value=next((line.split()[-1] for line in body.splitlines()
                if line.startswith('sshproxy_ssh_channel_open_late_responses_total ')), '0')
    if value != '0' and os.path.exists(accepted):
        break
    time.sleep(.1)
else:
    raise SystemExit('late SSH channel-open confirmation was not observed')
close_deadline=time.monotonic()+6
while time.monotonic()<close_deadline:
    if os.path.exists(closed):
        result=open(closed).read()
        if result != 'eof': raise SystemExit(f'late channel was not closed cleanly: {result}')
        break
    time.sleep(.1)
else:
    raise SystemExit('late-confirmed SSH channel remained open; orphan close was not observed')
PYLATE_CHECK
grep -q 'was confirmed late' "$late_log" || { cat "$late_log" >&2; echo 'missing late channel confirmation log' >&2; exit 1; }
grep -q 'closing orphan channel' "$late_log" || { cat "$late_log" >&2; echo 'missing orphan channel close log' >&2; exit 1; }
socks_port="$late_socks_port"
probe_socks
session_count="$(grep -c 'Established SSH session' "$late_log" || true)"
[[ "$session_count" == 1 ]] || { cat "$late_log" >&2; echo "late-open test unexpectedly reconnected SSH (${session_count} sessions)" >&2; exit 1; }
echo "PASS: timed-out direct-tcpip open completed late; orphan channel was closed and the SSH session stayed healthy"
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
kill "$late_target_pid" 2>/dev/null || true; wait "$late_target_pid" 2>/dev/null || true; late_target_pid=""
socks_port="$(free_port)"
config="$work/direct-after-late.yml"; log="$work/direct-after-late.log"
write_config "$config" "$client_key" "$work/host_key_1.pub" "$ssh_port_1" no
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
wait_log "$log" 'Established SSH session #1' 'direct SSH session after late-open regression'
probe_socks

# Constrain only this proxy process to 64 descriptors. Startup must cap active
# proxy connections to the safe descriptor budget (32 after the 32-FD reserve),
# then accept new tunnels after the idle clients are released.
normal_socks_port="$socks_port"
normal_proxy_pid="$proxy_pid"
socks_port="$(free_port)"
low_fd_config="$work/low-fd.yml"; low_fd_log="$work/low-fd.log"
write_config "$low_fd_config" "$client_key" "$work/host_key_1.pub" "$ssh_port_1" no
(ulimit -n 64; exec env RUST_LOG=debug "$binary" -c "$low_fd_config" --no-ui --log-format systemd) >"$low_fd_log" 2>&1 &
proxy_pid=$!
wait_log "$low_fd_log" 'Established SSH session #1' 'low-FD SSH session'
low_fd_limit="$(awk '/Max open files/ {print $4}' "/proc/${proxy_pid}/limits")"
[[ "$low_fd_limit" == 64 ]] || { echo "expected soft RLIMIT_NOFILE=64, got ${low_fd_limit}" >&2; exit 1; }
python3 "$repo_root/scripts/test-low-fd-recovery.py" --proxy-port "$socks_port" --target-port "$echo_port"
grep -q 'capping active connections at 32' "$low_fd_log" || {
  cat "$low_fd_log" >&2
  echo "low-FD startup did not apply the expected 32-connection safe capacity" >&2
  exit 1
}
if grep -Eq 'Too many open files|os error 24' "$low_fd_log"; then
  cat "$low_fd_log" >&2
  echo "safe descriptor cap should prevent EMFILE in this test" >&2
  exit 1
fi
kill -TERM "$proxy_pid"
wait "$proxy_pid" 2>/dev/null || true
proxy_pid="$normal_proxy_pid"
socks_port="$normal_socks_port"
echo "PASS: RLIMIT_NOFILE=64 capped active connections at 32 and recovered after idle descriptors were released"

# Real TLS application data over SOCKS5 -> SSH -> TCP. This distinguishes a
# correct TLS close_notify from an abrupt TCP FIN/RST and verifies byte-for-byte
# delivery at 1 KiB, 64 KiB, 1 MiB and across concurrent channels.
tls_port="$(free_port)"
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$work/tls.key" -out "$work/tls.crt" \
  -subj '/CN=localhost' -days 1 >/dev/null 2>&1
if command -v tc >/dev/null 2>&1 && root_cmd tc qdisc add dev lo root netem delay 40ms 10ms loss 0.5%; then
  netem_active=1
  echo "RUN: tc netem delay 40ms +/-10ms, packet loss 0.5% on loopback"
  python3 "$repo_root/scripts/test-tls-tunnel.py" --proxy-port "$socks_port" --target-port "$tls_port" \
    --cert "$work/tls.crt" --key "$work/tls.key"
  root_cmd tc qdisc del dev lo root
  netem_active=0
  echo "PASS: TLS tunnel tests under tc netem delay/jitter/loss"
else
  echo "SKIP: tc netem unavailable or CAP_NET_ADMIN denied; running TLS tests without packet shaping"
  python3 "$repo_root/scripts/test-tls-tunnel.py" --proxy-port "$socks_port" --target-port "$tls_port" \
    --cert "$work/tls.crt" --key "$work/tls.key"
fi

# Exercise channel-open scheduling on the SAME SSH session while established
# direct-tcpip channels continuously transfer data. The dedicated harness includes
# a single bulk channel, multiple bulk channels, and a non-reading destination that
# forces SSH channel/TCP backpressure before new channel-open probes are issued.
# Use a dedicated small-capacity session with a larger SSH window for the
# channel-open scheduling benchmark. The 2048-tunnel capacity run below uses the
# lower-window profile so the configured receive-window budget remains bounded.
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
channel_config="$work/channel-open.yml"
sed -e 's/max_connections: 2048/max_connections: 128/' -e 's/window_size: 128K/window_size: 2M/' "$config" >"$channel_config"
channel_log="$work/channel-open.log"
RUST_LOG=debug "$binary" -c "$channel_config" --no-ui --log-format systemd >"$channel_log" 2>&1 & proxy_pid=$!
wait_log "$channel_log" 'Established SSH session #1' 'channel-open performance SSH session'
channel_open_stall_port="$(free_port)"
channel_open_log_start="$(($(wc -l < "$channel_log") + 1))"
if ! timeout 45 python3 "$repo_root/scripts/test-channel-open-under-load.py" \
  --proxy-port "$socks_port" --target-host 127.0.0.1 \
  --echo-port "$echo_port" --stall-port "$channel_open_stall_port" \
  --bulk-channels 4 --probes 30 --warmup 2 --backpressure-warmup 0.2 \
  --timeout 5 --max-open-ms 5000 --max-p95-regression-ms 3000 \
  >"$work/channel-open-under-load.log" 2>&1; then
  cat "$work/channel-open-under-load.log" >&2
  echo "channel-open-under-load regression failed or exceeded 45 seconds" >&2
  exit 1
fi
cat "$work/channel-open-under-load.log"
# Correlate russh's local queue-admission and Session-dispatch timings with the
# application-level channel-open response time. This separates local scheduling
# delay from the SSH request/confirmation round trip instead of inferring one from
# total SOCKS5 CONNECT latency.
python3 - "$channel_log" "$channel_open_log_start" "$echo_port" <<'PYMETRICS'
import math, re, sys

path, start_line, echo_port = sys.argv[1], int(sys.argv[2]), sys.argv[3]
enqueue = {}
dispatch = {}
round_trip = {}
number = r"([0-9]+(?:\.[0-9]+)?)"
for index, line in enumerate(open(path, errors="replace"), 1):
    if index < start_line:
        continue
    match = re.search(r"russh_channel_open_enqueue diagnostic_id=(trace-\d+-open-\d+) destination=127\.0\.0\.1:" + re.escape(echo_port) + r" queue_send_wait_us=(\d+)", line)
    if match:
        enqueue[match.group(1)] = float(match.group(2)) / 1000
    match = re.search(r"russh_channel_open_dispatch diagnostic_id=(trace-\d+-open-\d+) channel_id=\d+ destination=127\.0\.0\.1:" + re.escape(echo_port) + r" session_queue_wait_us=(\d+)", line)
    if match:
        dispatch[match.group(1)] = float(match.group(2)) / 1000
    match = re.search(r"trace=(\d+) \S+ SSH channel-open #(\d+) confirmed for 127\.0\.0\.1:" + re.escape(echo_port) + r" on session #\d+ in " + number + r"(ms|s)", line)
    if match:
        value = float(match.group(3)) * (1 if match.group(4) == "ms" else 1000)
        round_trip[f"trace-{match.group(1)}-open-{match.group(2)}"] = value

def report(label, values):
    if not values:
        raise SystemExit(f"no correlated {label} diagnostics found for echo destination")
    values.sort()
    def pct(fraction):
        return values[min(len(values) - 1, math.ceil(fraction * len(values)) - 1)]
    print(f"{label}: n={len(values)} p50={pct(.50):.3f}ms p95={pct(.95):.3f}ms p99={pct(.99):.3f}ms max={values[-1]:.3f}ms", flush=True)

common = set(enqueue) & set(dispatch) & set(round_trip)
if len(common) < 10:
    raise SystemExit(f"only {len(common)} channel-open events had all three correlated timings")
report("russh local queue admission", [enqueue[key] for key in common])
report("russh Session dispatch wait", [dispatch[key] for key in common])
report("SSH channel-open request/confirmation", [round_trip[key] for key in common])
PYMETRICS
# The test is intentionally run without reconnects: all phases must share the
# original single SSH session, otherwise the scheduling result would be invalid.
session_count="$(grep -c 'Established SSH session' "$channel_log" || true)"
[[ "$session_count" == 1 ]] || { echo "expected exactly one SSH session during channel-open load test, found ${session_count}" >&2; exit 1; }
echo "PASS: all channel-open load phases used one unchanged SSH session"
for diagnostic in russh_channel_open_enqueue russh_channel_open_dispatch russh_channel_window_credit_blocked; do
  grep -q "$diagnostic" "$channel_log" || { echo "missing expected russh diagnostic: $diagnostic" >&2; exit 1; }
done
stall_channel_id="$(python3 - "$channel_log" "$channel_open_stall_port" <<'PYLOG'
import re, sys
log_path, port = sys.argv[1:]
pattern = re.compile(r"russh_channel_open_dispatch .*channel_id=(\d+) destination=127\.0\.0\.1:" + re.escape(port) + r"\b")
for line in open(log_path, errors="replace"):
    match = pattern.search(line)
    if match:
        print(match.group(1))
        break
PYLOG
)"
[[ -n "$stall_channel_id" ]] || { echo "could not correlate stalled destination to an SSH channel ID" >&2; exit 1; }
grep -q "russh_channel_window_credit_blocked channel=${stall_channel_id} " "$channel_log" || {
  echo "stalled destination channel ${stall_channel_id} never exhausted SSH peer window credit" >&2
  exit 1
}
echo "PASS: russh enqueue, dispatch and peer-window exhaustion observed on stalled channel ${stall_channel_id}"
echo "russh internal observations: pending_data gate activations=$(grep -c 'russh_session_flow_gate .*has_any_pending_data=true' "$channel_log" || true), channel-data queue waits >=1ms=$(grep -c 'russh_channel_data_queue_wait' "$channel_log" || true), ordinary queue full samples=$(grep -c 'queue_occupancy_before=10' "$channel_log" || true)"
echo "russh Session diagnostic samples:"
grep -E 'russh_channel_open_(enqueue|dispatch)|russh_session_(flow_gate|pending_data_cleared)|russh_channel_window_credit_(blocked|wait)|russh_channel_data_queue_wait' "$channel_log" | head -40 || true

# Restore the bounded high-concurrency profile before the 1024/2048 tunnel runs.
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
wait_log "$log" 'Established SSH session #1' 'high-concurrency SSH session'

# Exercise real, simultaneously open SSH direct-tcpip channels at the requested scale.
for count in 1024 2048; do
  echo "Running ${count}-concurrent real SSH tunnel load test..."
  python3 "$repo_root/scripts/stress-socks5.py" \
    --proxy-port "$socks_port" --target-host 127.0.0.1 --target-port "$echo_port" \
    --connections "$count" --concurrency "$count" --payload-bytes 4096 \
    --hold-seconds 5 --timeout 180 --pid "$proxy_pid"
done

# Verify large bidirectional payloads over the real SSH-backed SOCKS5 tunnel.
python3 "$repo_root/scripts/benchmark-socks5-throughput.py" \
  --proxy-port "$socks_port" --target-host 127.0.0.1 --target-port "$echo_port" \
  --pid "$proxy_pid" --report-json "$work/bulk-throughput.json"

# Sustained multiplexed traffic crosses SSH rekey thresholds while each channel
# periodically forces TCP backpressure. This catches Session-wide pending-buffer
# limits that incorrectly treat a per-channel receive window as a global budget.
python3 "$repo_root/scripts/soak-socks5.py" \
  --proxy-port "$socks_port" --target-host 127.0.0.1 --target-port "$echo_port" \
  --duration-seconds 45 --concurrency 32 --payload-bytes 1048576 --interval-ms 250 \
  --timeout 30 --backpressure-hold-seconds 5 --backpressure-interval-seconds 10 \
  --pid "$proxy_pid" --report-json "$work/rekey-soak.json"

# Keep established tunnels active while abruptly killing the SSH daemon. Every
# tunnel must observe EOF/reset, then a new session must recover and serve new work.
active_ready="$work/active-ready"
python3 "$repo_root/scripts/test-active-tunnel-drop.py" \
  --proxy-port "$socks_port" --target-port "$echo_port" \
  --connections 32 --timeout 15 --ready-file "$active_ready" >"$work/active-drop.log" 2>&1 &
active_pid=$!
for _ in $(seq 1 200); do
  [[ -s "$active_ready" ]] && break
  kill -0 "$active_pid" 2>/dev/null || { cat "$work/active-drop.log" >&2; exit 1; }
  sleep .05
done
[[ -s "$active_ready" ]] || { cat "$work/active-drop.log" >&2; echo 'active tunnel setup timed out' >&2; exit 1; }
root_cmd pkill -KILL -u "$ssh_user" sshd 2>/dev/null || true
root_cmd kill -KILL "${sshd_pids[0]}"
if ! wait "$active_pid"; then cat "$work/active-drop.log" >&2; exit 1; fi
cat "$work/active-drop.log"
start_sshd direct-restarted "$ssh_port_1" "$work/host_key_1"
wait_log "$log" 'Established SSH session #2' 'SSH reconnect after initial server restart'
probe_socks
echo "PASS: initial SSH server restart and automatic session recovery"

# Repeat abrupt server loss/restart while active channels exist. The reconnect
# storm must settle after each cycle and the proxy's descriptor count must return
# close to its pre-fault baseline rather than growing with every generation.
fd_baseline="$(find "/proc/${proxy_pid}/fd" -maxdepth 1 -type l 2>/dev/null | wc -l)"
for round in 1 2 3; do
  ready_file="$work/restart-${round}-ready"
  python3 "$repo_root/scripts/test-active-tunnel-drop.py" \
    --proxy-port "$socks_port" --target-port "$echo_port" \
    --connections 8 --timeout 15 --ready-file "$ready_file" >"$work/restart-${round}.log" 2>&1 &
  active_pid=$!
  for _ in $(seq 1 200); do
    [[ -s "$ready_file" ]] && break
    kill -0 "$active_pid" 2>/dev/null || { cat "$work/restart-${round}.log" >&2; exit 1; }
    sleep .05
  done
  [[ -s "$ready_file" ]] || { echo "restart round ${round}: active tunnel setup timed out" >&2; exit 1; }
  root_cmd pkill -KILL -u "$ssh_user" sshd 2>/dev/null || true
  root_cmd kill -KILL "${sshd_pids[-1]}" 2>/dev/null || true
  if ! wait "$active_pid"; then cat "$work/restart-${round}.log" >&2; exit 1; fi
  start_sshd "direct-restarted-${round}" "$ssh_port_1" "$work/host_key_1"
  expected_session=$((round + 2))
  wait_log "$log" "Established SSH session #${expected_session}" "SSH reconnect round ${round}"
  probe_socks
  sleep 1
  fd_now="$(find "/proc/${proxy_pid}/fd" -maxdepth 1 -type l 2>/dev/null | wc -l)"
  echo "PASS: restart round ${round}/3 recovered; proxy FDs baseline=${fd_baseline}, current=${fd_now}"
  if (( fd_now > fd_baseline + 24 )); then
    echo "FD count grew after restart round ${round}: ${fd_baseline} -> ${fd_now}" >&2
    exit 1
  fi
done
echo "PASS: repeated SSH server restart storm recovered without FD growth"
kill "$proxy_pid"; wait "$proxy_pid" 2>/dev/null || true; proxy_pid=""

# Two independent sshd endpoints: the target is reachable only through the jump host.
config="$work/jump.yml"; log="$work/jump.log"
write_config "$config" "$client_key" "$work/host_key_2.pub" "$ssh_port_2" yes
RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 & proxy_pid=$!
wait_log "$log" 'Established SSH session #1' 'jump-host SSH session'
probe_socks
echo "PASS: two-hop Jump Host authentication, both pinned host keys and end-to-end tunnel"

# Keep established end-to-end tunnels active while the jump-host sshd is killed.
# The target SSH session is carried inside a jump-host channel, so this validates
# both the outer failure signal and complete connector generation replacement.
jump_ready="$work/jump-active-ready"
python3 "$repo_root/scripts/test-active-tunnel-drop.py" \
  --proxy-port "$socks_port" --target-port "$echo_port" \
  --connections 16 --timeout 15 --ready-file "$jump_ready" >"$work/jump-active-drop.log" 2>&1 &
active_pid=$!
for _ in $(seq 1 200); do
  [[ -s "$jump_ready" ]] && break
  kill -0 "$active_pid" 2>/dev/null || { cat "$work/jump-active-drop.log" >&2; exit 1; }
  sleep .05
done
[[ -s "$jump_ready" ]] || { echo 'jump-host active tunnel setup timed out' >&2; exit 1; }
root_cmd pkill -KILL -u "$ssh_user" sshd 2>/dev/null || true
root_cmd kill -KILL "${sshd_pids[-1]}" 2>/dev/null || true
if ! wait "$active_pid"; then cat "$work/jump-active-drop.log" >&2; exit 1; fi
cat "$work/jump-active-drop.log"
start_sshd jump-restarted "$ssh_port_1" "$work/host_key_1"
wait_log "$log" 'Established SSH session #2' 'reconnect after jump-host restart'
probe_socks
echo "PASS: active Jump Host tunnels dropped and new end-to-end tunnels recovered"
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
