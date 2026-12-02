#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
binary="${repo_root}/target/debug/sshproxy"
if [[ ! -x "$binary" ]]; then
  echo "debug binary not found; run cargo build first" >&2
  exit 1
fi
command -v ssh-keygen >/dev/null || { echo "ssh-keygen is required" >&2; exit 1; }

work="$(mktemp -d)"
child_pid=""
client_fd_open=0
cleanup() {
  if [[ -n "$child_pid" ]] && kill -0 "$child_pid" 2>/dev/null; then
    kill -KILL "$child_pid" 2>/dev/null || true
    wait "$child_pid" 2>/dev/null || true
  fi
  if (( client_fd_open )); then
    exec 3>&- 3<&-
  fi
  rm -rf "$work"
}
trap cleanup EXIT

ssh-keygen -q -t ed25519 -N '' -f "$work/client_key"

free_port() {
  python3 - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
}

run_case() {
  local signal="$1" expected_status="$2"
  local http_port socks_port config log status
  http_port="$(free_port)"
  socks_port="$(free_port)"
  config="$work/${signal}.yml"
  log="$work/${signal}.log"
  cat >"$config" <<CONFIG
proxy:
  http:
    listen: 127.0.0.1:${http_port}
  socks5:
    listen: 127.0.0.1:${socks_port}
ssh:
  user: shutdown-smoke
  identity_file: ${work}/client_key
  server: 127.0.0.1:9
  server_public_key_file: ${work}/client_key.pub
CONFIG

  RUST_LOG=debug "$binary" -c "$config" --no-ui --log-format systemd >"$log" 2>&1 &
  child_pid=$!

  local ready=0
  for _ in $(seq 1 100); do
    if grep -q "HTTP proxy listening on 127.0.0.1:${http_port}" "$log" \
      && grep -q "SOCKS5 proxy listening on 127.0.0.1:${socks_port}" "$log"; then
      ready=1
      break
    fi
    if ! kill -0 "$child_pid" 2>/dev/null; then
      cat "$log" >&2
      echo "sshproxy exited before listeners became ready" >&2
      return 1
    fi
    sleep 0.05
  done
  if (( ! ready )); then
    cat "$log" >&2
    echo "listeners did not become ready" >&2
    return 1
  fi

  # Hold one accepted HTTP client open across the signal. The server must close
  # this idle keep-alive connection itself; the test must not help shutdown along.
  exec 3<>"/dev/tcp/127.0.0.1/${http_port}"
  client_fd_open=1
  for _ in $(seq 1 100); do
    if grep -q 'Accepted connection from' "$log"; then break; fi
    sleep 0.02
  done
  grep -q 'Accepted connection from' "$log" || {
    cat "$log" >&2
    echo "HTTP client was not accepted" >&2
    return 1
  }
  printf 'CONNECT https://invalid.test/ HTTP/1.1\r\nHost: invalid.test\r\n\r\n' >&3
  local status_line header_line headers_complete=0
  IFS= read -r -t 2 -u 3 status_line || {
    cat "$log" >&2
    echo "HTTP keep-alive client did not receive its test response" >&2
    return 1
  }
  [[ "$status_line" == HTTP/1.1\ 400* ]] || {
    cat "$log" >&2
    echo "unexpected HTTP keep-alive test response: $status_line" >&2
    return 1
  }
  while IFS= read -r -t 2 -u 3 header_line; do
    if [[ -z "$header_line" || "$header_line" == $'\r' ]]; then headers_complete=1; break; fi
  done
  if (( ! headers_complete )); then
    cat "$log" >&2
    echo "HTTP keep-alive test response headers were incomplete" >&2
    return 1
  fi

  kill -s "$signal" "$child_pid"
  local exited=0 state
  for _ in $(seq 1 100); do
    state="$(ps -o stat= -p "$child_pid" 2>/dev/null | tr -d ' ' || true)"
    if [[ -z "$state" || "$state" == Z* ]]; then exited=1; break; fi
    sleep 0.05
  done
  if (( ! exited )); then
    cat "$log" >&2
    echo "sshproxy did not close an idle keep-alive connection after SIG${signal}" >&2
    return 1
  fi
  timeout 1s cat <&3 >/dev/null || {
    cat "$log" >&2
    echo "idle HTTP client did not observe EOF after SIG${signal}" >&2
    return 1
  }
  exec 3>&- 3<&-
  client_fd_open=0

  set +e
  wait "$child_pid"
  status=$?
  set -e
  child_pid=""
  if [[ "$status" -ne "$expected_status" ]]; then
    cat "$log" >&2
    echo "expected exit ${expected_status} for SIG${signal}, got ${status}" >&2
    return 1
  fi
  grep -q 'Shutting down; stopping listeners and draining active connections' "$log" || {
    cat "$log" >&2
    echo "shutdown path was not logged" >&2
    return 1
  }
  echo "SIG${signal}: listener stopped, active client drained, exit ${status}"
}

run_case TERM 0
run_case INT 130
