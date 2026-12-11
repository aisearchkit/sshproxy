#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary="$repo_root/target/debug/sshproxy"
sshd_bin="$(command -v sshd || true)"
for command in ssh-keygen python3 openssl; do command -v "$command" >/dev/null || { echo "$command is required" >&2; exit 1; }; done
[[ -x "$binary" ]] || { echo "debug binary not found; run cargo build first" >&2; exit 1; }
[[ -n "$sshd_bin" ]] || { echo "sshd is required" >&2; exit 1; }

work="$(mktemp -d)"
chmod 755 "$work"
proxy_pid=""
sshd_pid=""
sshd_launcher=""
echo_pid=""
echo_active_file=""
ssh_user="sshproxy-shutdown-$$"
root_cmd() { if [[ "$EUID" -eq 0 ]]; then "$@"; else sudo -n "$@"; fi; }
cleanup() {
  [[ -n "$proxy_pid" ]] && kill -KILL "$proxy_pid" 2>/dev/null || true
  [[ -n "$sshd_pid" ]] && root_cmd kill "$sshd_pid" 2>/dev/null || true
  [[ -n "$sshd_launcher" ]] && kill "$sshd_launcher" 2>/dev/null || true
  [[ -n "$echo_pid" ]] && kill "$echo_pid" 2>/dev/null || true
  root_cmd userdel "$ssh_user" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT
free_port() {
  python3 - <<'PY'
import socket
with socket.socket() as s: s.bind(('127.0.0.1', 0)); print(s.getsockname()[1])
PY
}

ssh-keygen -q -t ed25519 -N '' -f "$work/client_key"
ssh-keygen -q -t ed25519 -N '' -f "$work/host_key"
root_cmd chown root:root "$work/host_key"
install -m 600 "$work/client_key.pub" "$work/authorized_keys"
password_hash="$(openssl passwd -6 "$(openssl rand -hex 32)")"
root_cmd useradd --user-group --no-create-home --home-dir "$work/home" --shell /bin/bash --password "$password_hash" "$ssh_user"
root_cmd chown "$ssh_user:$ssh_user" "$work/authorized_keys"

ssh_port="$(free_port)"
echo_port="$(free_port)"
http_port="$(free_port)"
socks_port="$(free_port)"
metrics_port="$(free_port)"
cat >"$work/sshd.conf" <<CONFIG
Port ${ssh_port}
ListenAddress 127.0.0.1
HostKey ${work}/host_key
PidFile ${work}/sshd.pid
AuthorizedKeysFile ${work}/authorized_keys
PubkeyAuthentication yes
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
StrictModes no
UsePAM no
AllowUsers ${ssh_user}
AllowTcpForwarding yes
PermitOpen any
LogLevel VERBOSE
CONFIG
root_cmd bash -c 'ulimit -n 16384; exec "$@"' _ "$sshd_bin" -D -e -f "$work/sshd.conf" >"$work/sshd.log" 2>&1 &
sshd_launcher=$!
for _ in $(seq 1 100); do
  if python3 - "$ssh_port" <<'PY' >/dev/null 2>&1
import socket,sys
s=socket.socket(); s.settimeout(.1)
try: s.connect(('127.0.0.1', int(sys.argv[1])))
except OSError: raise SystemExit(1)
finally: s.close()
PY
  then sshd_pid="$(root_cmd cat "$work/sshd.pid")"; break; fi
  kill -0 "$sshd_launcher" 2>/dev/null || { cat "$work/sshd.log" >&2; exit 1; }
  sleep .05
done
[[ -n "$sshd_pid" ]] || { cat "$work/sshd.log" >&2; echo "sshd did not start" >&2; exit 1; }

echo_active_file="$work/echo-active"
python3 - "$echo_port" "$echo_active_file" <<'PY' >"$work/echo.log" 2>&1 &
import asyncio,sys
active=0
state=sys.argv[2]
def publish():
    tmp=state+'.tmp'
    with open(tmp,'w',encoding='ascii') as f: f.write(str(active)+'\n')
    import os; os.replace(tmp,state)
async def handle(reader,writer):
    global active
    active += 1; publish()
    try:
        while data := await reader.read(65536): writer.write(data); await writer.drain()
    finally:
        writer.close()
        try: await writer.wait_closed()
        except OSError: pass
        active -= 1; publish()
async def main():
    publish()
    server=await asyncio.start_server(handle,'127.0.0.1',int(sys.argv[1]),backlog=256)
    async with server: await server.serve_forever()
asyncio.run(main())
PY
echo_pid=$!
for _ in $(seq 1 100); do
  if python3 - "$echo_port" <<'PYPROBE' >/dev/null 2>&1
import socket,sys
s=socket.socket(); s.settimeout(.1)
try: s.connect(('127.0.0.1', int(sys.argv[1])))
except OSError: raise SystemExit(1)
finally: s.close()
PYPROBE
  then break; fi
  kill -0 "$echo_pid" 2>/dev/null || { cat "$work/echo.log" >&2; exit 1; }
  sleep .05
done

cat >"$work/proxy.yml" <<CONFIG
proxy:
  http:
    listen: 127.0.0.1:${http_port}
  socks5:
    listen: 127.0.0.1:${socks_port}
  max_connections: 64
metrics:
  listen: 127.0.0.1:${metrics_port}
ssh:
  user: ${ssh_user}
  identity_file: ${work}/client_key
  server: 127.0.0.1:${ssh_port}
  server_public_key_file: ${work}/host_key.pub
  backoff:
    min_delay: 200ms
    max_delay: 1s
    factor: 2.0
  keepalive:
    interval: 1s
    threshold: 2
CONFIG

start_proxy() {
  local name="$1"
  RUST_LOG=debug "$binary" -c "$work/proxy.yml" --no-ui --log-format systemd >"$work/${name}.log" 2>&1 &
  proxy_pid=$!
  for _ in $(seq 1 200); do
    grep -q 'Established SSH session #1' "$work/${name}.log" && return 0
    kill -0 "$proxy_pid" 2>/dev/null || { cat "$work/${name}.log" >&2; return 1; }
    sleep .05
  done
  cat "$work/${name}.log" >&2
  echo "${name} proxy did not establish SSH" >&2
  return 1
}

start_proxy drain
python3 "$repo_root/scripts/soak-socks5.py" \
  --proxy-port "$socks_port" --target-host 127.0.0.1 --target-port "$echo_port" \
  --duration-seconds 10 --concurrency 16 --payload-bytes 1048576 --pid "$proxy_pid" \
  --backpressure-hold-seconds 2 --backpressure-interval-seconds 1 --rss-limit-mib 256 \
  --report-json "$work/soak-smoke.json"
python3 "$repo_root/scripts/test-shutdown-tunnels.py" \
  --http-port "$http_port" --socks-port "$socks_port" --target-port "$echo_port" \
  --ready-file "$work/drain-ready" --release-file "$work/release" >"$work/drain-client.log" 2>&1 &
client_pid=$!
for _ in $(seq 1 200); do [[ -s "$work/drain-ready" ]] && break; kill -0 "$client_pid" 2>/dev/null || { cat "$work/drain-client.log" >&2; exit 1; }; sleep .05; done
[[ -s "$work/drain-ready" ]] || { cat "$work/drain-client.log" >&2; exit 1; }
kill -TERM "$proxy_pid"
sleep .2
python3 - "$http_port" "$socks_port" <<'PY'
import socket,sys
for port in map(int,sys.argv[1:]):
    try: socket.create_connection(('127.0.0.1',port),timeout=1)
    except OSError: continue
    raise SystemExit(f'listener {port} still accepts new connections after SIGTERM')
PY
touch "$work/release"
wait "$client_pid"
set +e; wait "$proxy_pid"; status=$?; set -e
proxy_pid=""
[[ "$status" -eq 0 ]] || { cat "$work/drain.log" >&2; echo "graceful SIGTERM exit=${status}, expected 0" >&2; exit 1; }
grep -q 'active tunnels drained; pre-accepted SOCKS5 request was rejected after SIGTERM' "$work/drain-client.log"
! grep -q 'Graceful shutdown deadline exceeded' "$work/drain.log"
grep -q 'Stopping SSH session #1 after proxy tunnels drained' "$work/drain.log"
grep -q 'SSH session #1 disconnect callback completed' "$work/drain.log"
echo "PASS: active HTTP CONNECT and SOCKS5 tunnels continued transferring data during SIGTERM drain"

# Reuse the local sshd as both the Jump Host and target SSH endpoint. This exercises
# the two-hop intentional-disconnect path without requiring a second daemon.
cat >"$work/jump-proxy.yml" <<CONFIG
proxy:
  http:
    listen: 127.0.0.1:${http_port}
  socks5:
    listen: 127.0.0.1:${socks_port}
  max_connections: 64
metrics:
  listen: 127.0.0.1:${metrics_port}
ssh:
  user: ${ssh_user}
  identity_file: ${work}/client_key
  server: 127.0.0.1:${ssh_port}
  server_public_key_file: ${work}/host_key.pub
  jump:
    server: 127.0.0.1:${ssh_port}
    server_public_key_file: ${work}/host_key.pub
  backoff:
    min_delay: 200ms
    max_delay: 1s
    factor: 2.0
  keepalive:
    interval: 1s
    threshold: 2
CONFIG
RUST_LOG=debug "$binary" -c "$work/jump-proxy.yml" --no-ui --log-format systemd >"$work/jump-drain.log" 2>&1 &
proxy_pid=$!
for _ in $(seq 1 200); do
  grep -q 'Established SSH session #1' "$work/jump-drain.log" && break
  kill -0 "$proxy_pid" 2>/dev/null || { cat "$work/jump-drain.log" >&2; exit 1; }
  sleep .05
done
grep -q 'Established SSH session #1' "$work/jump-drain.log" || { cat "$work/jump-drain.log" >&2; echo "Jump Host proxy did not establish SSH" >&2; exit 1; }
python3 "$repo_root/scripts/test-shutdown-tunnels.py" \
  --http-port "$http_port" --socks-port "$socks_port" --target-port "$echo_port" \
  --ready-file "$work/jump-drain-ready" --release-file "$work/jump-release" >"$work/jump-drain-client.log" 2>&1 &
client_pid=$!
for _ in $(seq 1 200); do [[ -s "$work/jump-drain-ready" ]] && break; kill -0 "$client_pid" 2>/dev/null || { cat "$work/jump-drain-client.log" >&2; exit 1; }; sleep .05; done
[[ -s "$work/jump-drain-ready" ]] || { cat "$work/jump-drain-client.log" >&2; exit 1; }
kill -TERM "$proxy_pid"
sleep .2
touch "$work/jump-release"
wait "$client_pid"
set +e; wait "$proxy_pid"; status=$?; set -e
proxy_pid=""
[[ "$status" -eq 0 ]] || { cat "$work/jump-drain.log" >&2; echo "Jump Host graceful SIGTERM exit=${status}, expected 0" >&2; exit 1; }
grep -q 'SSH session #1 disconnect callback completed' "$work/jump-drain.log"
grep -q 'Jump Host disconnect callback for SSH session #1 completed' "$work/jump-drain.log"
echo "PASS: target and Jump Host both completed SSH disconnect callbacks after tunnel drain"

start_proxy force
python3 "$repo_root/scripts/test-shutdown-tunnels.py" \
  --http-port "$http_port" --socks-port "$socks_port" --target-port "$echo_port" \
  --ready-file "$work/force-ready" --hold >"$work/force-client.log" 2>&1 &
client_pid=$!
for _ in $(seq 1 200); do [[ -s "$work/force-ready" ]] && break; kill -0 "$client_pid" 2>/dev/null || { cat "$work/force-client.log" >&2; exit 1; }; sleep .05; done
[[ -s "$work/force-ready" ]] || { cat "$work/force-client.log" >&2; exit 1; }
python3 - "$metrics_port" "$echo_active_file" <<'PYMETRICS'
import socket,sys,time,urllib.request
port=int(sys.argv[1]); active_file=sys.argv[2]
for _ in range(100):
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{port}/metrics',timeout=1) as r: body=r.read().decode()
        break
    except Exception: time.sleep(.05)
else: raise SystemExit('metrics endpoint did not respond')
for metric in ('sshproxy_http_active_connections 1','sshproxy_socks5_active_connections 1'):
    if metric not in body: raise SystemExit(f'expected active tunnel gauge {metric!r}; metrics:\n{body}')
for _ in range(100):
    try: active=int(open(active_file,encoding='ascii').read().strip())
    except (OSError,ValueError): active=-1
    if active == 2: break
    time.sleep(.05)
if active != 2: raise SystemExit(f'expected two real sshd direct-tcpip target sockets, got {active}')
print('PASS: process metrics and sshd target confirm two live HTTP/SOCKS5 tunnels')
PYMETRICS
started_ms="$(date +%s%3N)"
kill -TERM "$proxy_pid"
exited=0
for _ in $(seq 1 360); do
  state="$(ps -o stat= -p "$proxy_pid" 2>/dev/null | tr -d ' ' || true)"
  if [[ -z "$state" || "$state" == Z* ]]; then exited=1; break; fi
  sleep .1
done
elapsed_ms=$(( $(date +%s%3N) - started_ms ))
if (( ! exited )); then cat "$work/force.log" >&2; kill -KILL "$proxy_pid" 2>/dev/null || true; echo "proxy did not exit within 36s" >&2; exit 1; fi
set +e; wait "$proxy_pid"; status=$?; set -e
proxy_pid=""
if ! wait "$client_pid"; then cat "$work/force-client.log" >&2; echo "forced-shutdown client failed" >&2; exit 1; fi
[[ "$status" -eq 0 ]] || { cat "$work/force.log" >&2; echo "forced SIGTERM exit=${status}, expected 0" >&2; exit 1; }
(( elapsed_ms >= 29000 && elapsed_ms <= 36000 )) || { echo "forced shutdown elapsed ${elapsed_ms}ms, expected 29000..36000ms" >&2; exit 1; }
grep -q 'Graceful drain deadline exceeded; cancelling remaining HTTP/SOCKS5 connections' "$work/force.log" || { cat "$work/force.log" >&2; echo "30-second forced-cancellation transition missing" >&2; exit 1; }
grep -Eq 'Shutdown resource accounting: http_active=0 socks5_active=0 ssh_channel_open_in_flight=0 ssh_channel_close_in_flight=0 ssh_channel_close_completed=[1-9][0-9]* ssh_channel_close_errors=0 ssh_channel_close_timeouts=0 ssh_session_up=false' "$work/force.log" || { cat "$work/force.log" >&2; echo "shutdown resource counters did not reach zero before exit" >&2; exit 1; }
grep -q 'SSH session #1 disconnect callback completed' "$work/force.log" || { cat "$work/force.log" >&2; echo "russh SSH disconnect callback did not complete" >&2; exit 1; }
if grep -q 'Forced connection cleanup did not finish' "$work/force.log"; then cat "$work/force.log" >&2; echo "forced cleanup fell back to process::exit" >&2; exit 1; fi
python3 - "$echo_active_file" <<'PYACTIVE'
import sys,time
path=sys.argv[1]
for _ in range(100):
    try: active=int(open(path,encoding='ascii').read().strip())
    except (OSError,ValueError): active=-1
    if active == 0: break
    time.sleep(.05)
if active != 0: raise SystemExit(f'sshd direct-tcpip target sockets remain open after proxy exit: {active}')
print('PASS: both sshd-side TCP forwarding sockets closed')
PYACTIVE
grep -q 'Received disconnect from .*sshproxy shutting down' "$work/sshd.log" || { cat "$work/sshd.log" >&2; echo "OpenSSH server did not observe the client's SSH disconnect" >&2; exit 1; }
grep -q 'forced shutdown closed 2 active tunnels' "$work/force-client.log" || { cat "$work/force-client.log" >&2; exit 1; }
echo "PASS: after ${elapsed_ms}ms, both tunnels closed, all counters reached zero, russh callback completed, and sshd received SSH disconnect"

# A connector that is in its reconnect/backoff loop must also stop promptly; it must
# not continue retrying after the listeners have shut down.
root_cmd kill "$sshd_pid"
sshd_pid=""
sleep .2
RUST_LOG=debug "$binary" -c "$work/proxy.yml" --no-ui --log-format systemd >"$work/reconnect.log" 2>&1 &
proxy_pid=$!
for _ in $(seq 1 200); do
  grep -q 'retrying' "$work/reconnect.log" && break
  kill -0 "$proxy_pid" 2>/dev/null || { cat "$work/reconnect.log" >&2; exit 1; }
  sleep .05
done
grep -q 'retrying' "$work/reconnect.log" || { cat "$work/reconnect.log" >&2; echo "connector did not enter reconnect backoff" >&2; exit 1; }
kill -TERM "$proxy_pid"
for _ in $(seq 1 100); do
  state="$(ps -o stat= -p "$proxy_pid" 2>/dev/null | tr -d ' ' || true)"
  if [[ -z "$state" || "$state" == Z* ]]; then break; fi
  sleep .05
done
set +e; wait "$proxy_pid"; status=$?; set -e
proxy_pid=""
[[ "$status" -eq 0 ]] || { cat "$work/reconnect.log" >&2; echo "shutdown during reconnect exited ${status}, expected 0" >&2; exit 1; }
grep -q 'SSH connector stopped during connection/reconnection attempt' "$work/reconnect.log" || { cat "$work/reconnect.log" >&2; echo "connector did not confirm reconnect-loop cancellation" >&2; exit 1; }
echo "PASS: SIGTERM cancelled SSH reconnect/backoff without another connection attempt"
