#!/usr/bin/env python3
"""Hold real SOCKS5 tunnels open and require them to fail when the SSH transport dies."""

import argparse
import select
import socket
import time


def exact(sock: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        part = sock.recv(size - len(chunks))
        if not part:
            raise RuntimeError("unexpected EOF during SOCKS5 negotiation")
        chunks.extend(part)
    return bytes(chunks)


def open_tunnel(proxy_host: str, proxy_port: int, target_host: str, target_port: int, index: int):
    sock = socket.create_connection((proxy_host, proxy_port), timeout=3)
    sock.settimeout(3)
    try:
        sock.sendall(b"\x05\x01\x00")
        if exact(sock, 2) != b"\x05\x00":
            raise RuntimeError("SOCKS5 no-auth negotiation failed")
        octets = bytes(map(int, target_host.split(".")))
        if len(octets) != 4:
            raise ValueError("target host must be IPv4")
        sock.sendall(b"\x05\x01\x00\x01" + octets + target_port.to_bytes(2, "big"))
        reply = exact(sock, 4)
        if reply[1] != 0:
            raise RuntimeError(f"SOCKS5 CONNECT failed: reply={reply[1]}")
        if reply[3] == 1:
            exact(sock, 6)
        elif reply[3] == 4:
            exact(sock, 18)
        elif reply[3] == 3:
            exact(sock, exact(sock, 1)[0] + 2)
        payload = f"active-ssh-tunnel-{index}".encode()
        sock.sendall(payload)
        if exact(sock, len(payload)) != payload:
            raise RuntimeError("echo verification failed before fault injection")
        sock.settimeout(None)
        return sock
    except Exception:
        sock.close()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-host", default="127.0.0.1")
    parser.add_argument("--proxy-port", required=True, type=int)
    parser.add_argument("--target-host", default="127.0.0.1")
    parser.add_argument("--target-port", required=True, type=int)
    parser.add_argument("--connections", type=int, default=16)
    parser.add_argument("--timeout", type=float, default=15)
    parser.add_argument("--ready-file", required=True)
    args = parser.parse_args()

    sockets = []
    try:
        for index in range(args.connections):
            last_error = None
            for attempt in range(15):
                try:
                    sockets.append(open_tunnel(args.proxy_host, args.proxy_port, args.target_host, args.target_port, index))
                    last_error = None
                    break
                except (RuntimeError, TimeoutError, OSError) as exc:
                    last_error = exc
                    # A just-restarted SSH session can briefly still be draining
                    # old channel-open state. Retry only an explicit SOCKS5
                    # connection-refused reply; authentication/protocol failures
                    # remain immediate test failures.
                    if not isinstance(exc, TimeoutError) and "SOCKS5 CONNECT failed: reply=5" not in str(exc) and "SOCKS5 CONNECT failed: reply=6" not in str(exc):
                        raise
                    time.sleep(0.2)
            if last_error is not None:
                raise RuntimeError(f"could not establish active tunnel {index} after retry window: {last_error}")
        with open(args.ready_file, "w", encoding="utf-8") as ready_file:
            ready_file.write(str(len(sockets)))
        print(f"READY: {len(sockets)} active SSH-backed SOCKS5 tunnels", flush=True)

        deadline = time.monotonic() + args.timeout
        active = set(sockets)
        while active and time.monotonic() < deadline:
            readable, _, exceptional = select.select(list(active), [], list(active), min(0.25, deadline - time.monotonic()))
            for sock in set(readable) | set(exceptional):
                try:
                    data = sock.recv(1)
                    if data:
                        raise RuntimeError("unexpected payload while waiting for SSH transport loss")
                except OSError:
                    pass
                active.remove(sock)
                sock.close()
        if active:
            raise RuntimeError(f"{len(active)}/{len(sockets)} active tunnels survived the SSH transport-loss deadline")
        print(f"PASS: all {len(sockets)} active tunnels observed EOF/reset after SSH transport loss")
    finally:
        for sock in sockets:
            try:
                sock.close()
            except OSError:
                pass


if __name__ == "__main__":
    main()
