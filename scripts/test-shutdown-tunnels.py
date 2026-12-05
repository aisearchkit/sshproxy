#!/usr/bin/env python3
"""Hold simultaneous HTTP CONNECT and SOCKS5 tunnels during SIGTERM."""
import argparse
import socket
import time
from pathlib import Path


def recv_exact(sock: socket.socket, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError("proxy closed tunnel")
        data.extend(chunk)
    return bytes(data)


def open_socks(port: int, target_port: int) -> socket.socket:
    sock = socket.create_connection(("127.0.0.1", port), timeout=8)
    sock.settimeout(8)
    sock.sendall(b"\x05\x01\x00")
    assert recv_exact(sock, 2) == b"\x05\x00"
    sock.sendall(b"\x05\x01\x00\x01\x7f\x00\x00\x01" + target_port.to_bytes(2, "big"))
    reply = recv_exact(sock, 4)
    if reply[1] != 0:
        raise RuntimeError(f"SOCKS5 CONNECT failed: {reply!r}")
    if reply[3] == 1:
        recv_exact(sock, 6)
    elif reply[3] == 4:
        recv_exact(sock, 18)
    elif reply[3] == 3:
        recv_exact(sock, recv_exact(sock, 1)[0] + 2)
    return sock


def open_http(port: int, target_port: int) -> socket.socket:
    sock = socket.create_connection(("127.0.0.1", port), timeout=8)
    sock.settimeout(8)
    sock.sendall(
        f"CONNECT 127.0.0.1:{target_port} HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{target_port}\r\n\r\n".encode()
    )
    response = bytearray()
    while b"\r\n\r\n" not in response:
        chunk = sock.recv(1)
        if not chunk:
            raise EOFError("HTTP proxy closed before CONNECT response")
        response.extend(chunk)
        if len(response) > 16384:
            raise RuntimeError("oversized CONNECT response")
    if not response.startswith(b"HTTP/1.1 200"):
        raise RuntimeError(f"HTTP CONNECT failed: {response!r}")
    return sock


def round_trip(sock: socket.socket, payload: bytes) -> None:
    sock.sendall(payload)
    if recv_exact(sock, len(payload)) != payload:
        raise RuntimeError("tunnel echo mismatch")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--http-port", type=int, required=True)
    parser.add_argument("--socks-port", type=int, required=True)
    parser.add_argument("--target-port", type=int, required=True)
    parser.add_argument("--ready-file", required=True)
    parser.add_argument("--release-file")
    parser.add_argument("--hold", action="store_true")
    args = parser.parse_args()

    tunnels = [
        open_http(args.http_port, args.target_port),
        open_socks(args.socks_port, args.target_port),
    ]
    pending = None
    if args.release_file:
        # A TCP connection accepted before SIGTERM but not yet issued CONNECT must
        # not be allowed to open a new SSH channel after tunnel admission closes.
        pending = socket.create_connection(("127.0.0.1", args.socks_port), timeout=8)
        pending.settimeout(8)
        pending.sendall(b"\x05\x01\x00")
        assert recv_exact(pending, 2) == b"\x05\x00"
    for index, sock in enumerate(tunnels):
        round_trip(sock, f"initial-{index}-before-signal".encode())
    Path(args.ready_file).write_text("ready\n")
    print("READY: HTTP CONNECT and SOCKS5 tunnels established", flush=True)

    if args.release_file:
        deadline = time.monotonic() + 15
        while not Path(args.release_file).exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("release marker was not created")
            time.sleep(0.02)
        for index, sock in enumerate(tunnels):
            round_trip(sock, f"payload-during-drain-{index}".encode())
        assert pending is not None
        pending.sendall(b"\x05\x01\x00\x01\x7f\x00\x00\x01" + args.target_port.to_bytes(2, "big"))
        rejection = recv_exact(pending, 10)
        if rejection[1] == 0:
            raise RuntimeError("pre-accepted SOCKS5 request opened a new tunnel after SIGTERM")
        print("PASS: active tunnels drained; pre-accepted SOCKS5 request was rejected after SIGTERM", flush=True)
        for sock in tunnels:
            sock.close()
        pending.close()
        return

    if not args.hold:
        raise ValueError("choose --release-file or --hold")
    for sock in tunnels:
        sock.settimeout(36)
    closed = 0
    for sock in tunnels:
        try:
            while sock.recv(4096):
                pass
        except (ConnectionResetError, BrokenPipeError):
            pass
        except socket.timeout:
            raise TimeoutError("proxy did not enforce the 30-second shutdown deadline")
        finally:
            sock.close()
        closed += 1
    print(f"PASS: forced shutdown closed {closed} active tunnels", flush=True)


if __name__ == "__main__":
    main()
