#!/usr/bin/env python3
"""Verify and benchmark large bidirectional payloads through a SOCKS5 SSH tunnel."""

import argparse
import json
import os
import socket
import threading
import time
from pathlib import Path

CHUNK_BYTES = 64 * 1024


def exact(sock: socket.socket, count: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < count:
        part = sock.recv(count - len(chunks))
        if not part:
            raise ConnectionError(f"unexpected EOF after {len(chunks)}/{count} bytes")
        chunks.extend(part)
    return bytes(chunks)


def pattern(offset: int, count: int) -> bytes:
    return bytes(((offset + index) * 31 + 7) & 0xFF for index in range(count))


def open_tunnel(args) -> socket.socket:
    sock = socket.create_connection((args.proxy_host, args.proxy_port), timeout=args.timeout)
    sock.settimeout(args.timeout)
    sock.sendall(b"\x05\x01\x00")
    if exact(sock, 2) != b"\x05\x00":
        raise RuntimeError("SOCKS5 no-auth negotiation failed")
    host = socket.inet_aton(args.target_host)
    sock.sendall(b"\x05\x01\x00\x01" + host + args.target_port.to_bytes(2, "big"))
    version, reply, _reserved, address_type = exact(sock, 4)
    if version != 5 or reply != 0:
        raise RuntimeError(f"SOCKS5 CONNECT failed: version={version}, reply={reply}")
    if address_type == 1:
        exact(sock, 6)
    elif address_type == 4:
        exact(sock, 18)
    elif address_type == 3:
        exact(sock, exact(sock, 1)[0] + 2)
    else:
        raise RuntimeError(f"invalid SOCKS5 bound address type: {address_type}")
    return sock


def process_snapshot(pid: int | None):
    if pid is None or not Path(f"/proc/{pid}").exists():
        return None
    status = Path(f"/proc/{pid}/status").read_text(errors="replace")
    values = {}
    for line in status.splitlines():
        if line.startswith(("VmRSS:", "VmHWM:")):
            key, value, *_ = line.split()
            values[key.rstrip(":")] = int(value) * 1024
    values["open_fds"] = len(list(Path(f"/proc/{pid}/fd").iterdir()))
    stat = Path(f"/proc/{pid}/stat").read_text().split()
    values["cpu_seconds"] = (int(stat[13]) + int(stat[14])) / os.sysconf("SC_CLK_TCK")
    return values


def run_size(args, mib: int) -> dict:
    total = mib * 1024 * 1024
    sock = open_tunnel(args)
    sent = 0
    send_error = []

    def send_all():
        nonlocal sent
        try:
            while sent < total:
                count = min(CHUNK_BYTES, total - sent)
                sock.sendall(pattern(sent, count))
                sent += count
            sock.shutdown(socket.SHUT_WR)
        except Exception as exc:  # propagate worker-thread errors to the main thread
            send_error.append(f"{type(exc).__name__}: {exc}")

    sender = threading.Thread(target=send_all, name="sshproxy-bulk-sender")
    started = time.perf_counter()
    sender.start()
    received = 0
    try:
        while received < total:
            count = min(CHUNK_BYTES, total - received)
            actual = exact(sock, count)
            if actual != pattern(received, count):
                raise RuntimeError(f"payload mismatch at byte offset {received}")
            received += count
        sender.join(timeout=args.timeout)
        if sender.is_alive():
            raise TimeoutError("payload sender did not finish before timeout")
        if send_error:
            raise RuntimeError(send_error[0])
    finally:
        sock.close()
        sender.join(timeout=1)

    elapsed = time.perf_counter() - started
    return {
        "payload_mib_each_direction": mib,
        "bytes_each_direction": total,
        "elapsed_seconds": elapsed,
        "one_way_mib_per_second": mib / elapsed,
        "bidirectional_mib_per_second": 2 * mib / elapsed,
        "verified": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-host", default="127.0.0.1")
    parser.add_argument("--proxy-port", type=int, default=3080)
    parser.add_argument("--target-host", required=True, help="IPv4 echo target reachable from sshd")
    parser.add_argument("--target-port", type=int, required=True)
    parser.add_argument("--sizes-mib", type=int, nargs="+", default=[1, 10, 100])
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--pid", type=int, help="sshproxy PID for CPU/RSS/FD sampling")
    parser.add_argument("--report-json", type=Path)
    args = parser.parse_args()
    if not (1 <= args.proxy_port <= 65535 and 1 <= args.target_port <= 65535):
        parser.error("ports must be in 1..65535")
    if not args.sizes_mib or any(size < 1 for size in args.sizes_mib) or args.timeout <= 0:
        parser.error("sizes and timeout must be positive")
    try:
        socket.inet_aton(args.target_host)
    except OSError:
        parser.error("target-host must be an IPv4 address")

    before = process_snapshot(args.pid)
    reports = []
    for size in args.sizes_mib:
        result = run_size(args, size)
        reports.append(result)
        print(
            f"{size:>3} MiB verified each direction; elapsed={result['elapsed_seconds']:.3f}s; "
            f"one-way={result['one_way_mib_per_second']:.2f} MiB/s; "
            f"bidirectional={result['bidirectional_mib_per_second']:.2f} MiB/s",
            flush=True,
        )
    after = process_snapshot(args.pid)
    report = {"results": reports, "process_before": before, "process_after": after}
    if before and after:
        report["process_delta"] = {
            "cpu_seconds": after["cpu_seconds"] - before["cpu_seconds"],
            "rss_bytes": after.get("VmRSS", 0) - before.get("VmRSS", 0),
            "open_fds": after["open_fds"] - before["open_fds"],
        }
        print(
            f"sshproxy CPU delta={report['process_delta']['cpu_seconds']:.2f}s; "
            f"RSS delta={report['process_delta']['rss_bytes'] / 1048576:.1f} MiB; "
            f"FD delta={report['process_delta']['open_fds']}",
            flush=True,
        )
    if args.report_json:
        args.report_json.write_text(json.dumps(report, indent=2) + "\n")
        print(f"JSON report: {args.report_json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
