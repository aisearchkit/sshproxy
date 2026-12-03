#!/usr/bin/env python3
"""Native cross-platform startup, listener, health and graceful-stop smoke test."""

from __future__ import annotations

import argparse
import os
import queue
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def read_lines(stream, output: queue.Queue[str]) -> None:
    for line in iter(stream.readline, ""):
        output.put(line.rstrip())
    stream.close()


def wait_for_startup(process: subprocess.Popen[str], lines: queue.Queue[str], timeout: float) -> list[str]:
    expected = {
        "HTTP proxy listening on",
        "SOCKS5 proxy listening on",
        "Metrics endpoint listening on",
    }
    seen: set[str] = set()
    captured: list[str] = []
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and seen != expected:
        if process.poll() is not None:
            break
        try:
            line = lines.get(timeout=0.1)
        except queue.Empty:
            continue
        captured.append(line)
        for marker in expected:
            if marker in line:
                seen.add(marker)
    if seen != expected:
        raise RuntimeError(
            f"proxy did not start all listeners; missing={sorted(expected - seen)}; "
            f"exit={process.poll()}; logs={captured}"
        )
    return captured


def http_status(url: str, timeout: float = 3.0) -> tuple[int, bytes]:
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def check_tcp_listener(port: int, label: str) -> None:
    with socket.create_connection(("127.0.0.1", port), timeout=3):
        pass
    print(f"PASS: {label} TCP listener accepts loopback connections")


def check_http_connect_failure(port: int) -> None:
    with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
        client.settimeout(5)
        client.sendall(
            b"CONNECT 127.0.0.1:9 HTTP/1.1\r\n"
            b"Host: 127.0.0.1:9\r\n"
            b"Proxy-Connection: close\r\n\r\n"
        )
        response = bytearray()
        while b"\r\n\r\n" not in response and len(response) < 8192:
            chunk = client.recv(4096)
            if not chunk:
                break
            response.extend(chunk)
    first_line = bytes(response).split(b"\r\n", 1)[0]
    fields = first_line.split()
    if len(fields) < 2 or fields[0] != b"HTTP/1.1" or fields[1] not in (b"503", b"504"):
        raise RuntimeError(f"HTTP CONNECT should return a bounded upstream-unavailable response, got {first_line!r}")
    print(f"PASS: HTTP CONNECT returns bounded unavailable-upstream status {fields[1].decode()}")


def check_socks_greeting(port: int) -> None:
    with socket.create_connection(("127.0.0.1", port), timeout=3) as client:
        client.settimeout(3)
        client.sendall(b"\x05\x01\x00")
        response = client.recv(2)
        if response != b"\x05\x00":
            raise RuntimeError(f"unexpected SOCKS5 greeting response: {response!r}")
    print("PASS: SOCKS5 no-authentication greeting")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--startup-timeout", type=float, default=15.0)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file():
        raise SystemExit(f"binary does not exist: {binary}")

    version = subprocess.run([str(binary), "--version"], check=True, capture_output=True, text=True).stdout.strip()
    if not version.startswith("sshproxy "):
        raise RuntimeError(f"unexpected --version output: {version!r}")
    subprocess.run([str(binary), "--help"], check=True, stdout=subprocess.DEVNULL)
    print(f"PASS: native executable version/help ({version})")

    keygen = "ssh-keygen.exe" if os.name == "nt" else "ssh-keygen"
    with tempfile.TemporaryDirectory(prefix="sshproxy-native-smoke-") as temporary:
        work = Path(temporary)
        identity = work / "smoke_ed25519"
        subprocess.run(
            [keygen, "-q", "-t", "ed25519", "-N", "", "-f", str(identity)],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        http_port, socks_port, metrics_port = free_port(), free_port(), free_port()
        config = work / "config.yml"
        config.write_text(
            "\n".join(
                [
                    "proxy:",
                    "  session_ready_timeout: 1s",
                    "  tunnel_setup_timeout: 2s",
                    "  http:",
                    f"    listen: 127.0.0.1:{http_port}",
                    "  socks5:",
                    f"    listen: 127.0.0.1:{socks_port}",
                    "ssh:",
                    "  user: native-smoke",
                    f"  identity_file: {identity.as_posix()}",
                    "  server: 127.0.0.1:9",
                    f"  server_public_key_file: {(work / 'smoke_ed25519.pub').as_posix()}",
                    "metrics:",
                    f"  listen: 127.0.0.1:{metrics_port}",
                    "",
                ]
            ),
            encoding="utf-8",
        )
        invalid_config = work / "invalid.yml"
        invalid_config.write_text("proxy: [invalid", encoding="utf-8")
        invalid = subprocess.run(
            [str(binary), "-c", str(invalid_config), "--no-ui", "--log-format", "systemd"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if invalid.returncode != 3:
            raise RuntimeError(
                f"invalid config should exit 3, got {invalid.returncode}: {invalid.stdout}{invalid.stderr}"
            )
        print("PASS: invalid configuration is rejected with exit code 3")

        creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        process_env = os.environ.copy()
        process_env["RUST_LOG"] = "info"
        process = subprocess.Popen(
            [str(binary), "-c", str(config), "--no-ui", "--log-format", "systemd"],
            env=process_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            creationflags=creationflags,
        )
        assert process.stdout is not None
        lines: queue.Queue[str] = queue.Queue()
        reader = threading.Thread(target=read_lines, args=(process.stdout, lines), daemon=True)
        reader.start()
        all_logs: list[str] = []
        try:
            all_logs.extend(wait_for_startup(process, lines, args.startup_timeout))
            check_tcp_listener(http_port, "HTTP")
            check_tcp_listener(metrics_port, "metrics")
            check_http_connect_failure(http_port)
            check_socks_greeting(socks_port)

            status, body = http_status(f"http://127.0.0.1:{metrics_port}/healthz")
            if status != 200 or b"ok" not in body.lower():
                raise RuntimeError(f"/healthz expected 200 ok, got {status}: {body!r}")
            print("PASS: metrics /healthz returns 200")

            status, _ = http_status(f"http://127.0.0.1:{metrics_port}/readyz")
            if status != 503:
                raise RuntimeError(f"/readyz should be 503 while the test SSH endpoint is unavailable, got {status}")
            print("PASS: metrics /readyz reports 503 until SSH is connected")

            status, body = http_status(f"http://127.0.0.1:{metrics_port}/metrics")
            if status != 200 or b"sshproxy_" not in body:
                raise RuntimeError(f"/metrics did not return sshproxy metrics: status={status}")
            print("PASS: metrics endpoint exports sshproxy metrics")
        finally:
            if process.poll() is None:
                try:
                    if os.name == "nt":
                        process.send_signal(signal.CTRL_BREAK_EVENT)
                    else:
                        process.send_signal(signal.SIGTERM)
                    exit_code = process.wait(timeout=35)
                except (OSError, subprocess.TimeoutExpired):
                    process.kill()
                    process.wait(timeout=5)
                    raise RuntimeError("native process did not stop gracefully within 35 seconds")
                reader.join(timeout=2)
                while not lines.empty():
                    try:
                        all_logs.append(lines.get_nowait())
                    except queue.Empty:
                        break
                if os.name == "nt":
                    if exit_code not in (0, 130, -signal.SIGINT):
                        raise RuntimeError(f"Windows Ctrl+C shutdown returned {exit_code}; logs={all_logs}")
                elif exit_code != 0:
                    raise RuntimeError(f"SIGTERM shutdown should exit 0, got {exit_code}; logs={all_logs}")
                if not any("Shutting down; stopping listeners" in line for line in all_logs):
                    raise RuntimeError(f"shutdown handler log was not observed: {all_logs}")
                print(f"PASS: graceful native shutdown (exit {exit_code})")
            else:
                raise RuntimeError(f"native proxy exited before shutdown: {process.returncode}")

    print("Native runtime smoke passed.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, subprocess.SubprocessError, RuntimeError) as error:
        print(f"native runtime smoke failed: {error}", file=sys.stderr)
        raise SystemExit(1)
