#!/usr/bin/env python3
"""Exercise a low-RLIMIT_NOFILE connection cap, then prove it recovers."""
import argparse
import socket
import time


def recv_exact(sock: socket.socket, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise RuntimeError("unexpected EOF")
        data.extend(chunk)
    return bytes(data)


def probe(port: int, target_port: int) -> None:
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(b"\x05\x01\x00")
        if recv_exact(sock, 2) != b"\x05\x00":
            raise RuntimeError("SOCKS5 no-auth negotiation failed")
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
        payload = b"recovered-after-low-FD-cap\x00\xff"
        sock.sendall(payload)
        if recv_exact(sock, len(payload)) != payload:
            raise RuntimeError("echo payload mismatch after low-FD capacity recovery")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--proxy-port", type=int, required=True)
    parser.add_argument("--target-port", type=int, required=True)
    parser.add_argument("--connections", type=int, default=96)
    args = parser.parse_args()

    sockets = []
    failures = []
    for _ in range(args.connections):
        sock = socket.socket()
        sock.settimeout(2)
        try:
            sock.connect(("127.0.0.1", args.proxy_port))
            sockets.append(sock)
        except OSError as exc:
            failures.append(str(exc))
            sock.close()
    if len(sockets) < 40:
        raise RuntimeError(f"only {len(sockets)} clients connected; expected connection-cap pressure")
    print(f"opened {len(sockets)}/{args.connections} idle clients; connect errors={len(failures)}")
    time.sleep(0.5)
    for sock in sockets:
        sock.close()
    time.sleep(1.0)
    probe(args.proxy_port, args.target_port)
    print("PASS: proxy accepted a new SOCKS5 tunnel and echoed payload after descriptor-cap pressure")


if __name__ == "__main__":
    main()
