#!/usr/bin/env python3
"""Concurrent SOCKS5 CONNECT/echo load test for an isolated sshproxy deployment."""

import argparse
import asyncio
import ipaddress
import os
import statistics
import time
from pathlib import Path


def encode_address(host: str) -> bytes:
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        encoded = host.encode("idna")
        if not encoded or len(encoded) > 255:
            raise ValueError("target host must encode to 1..255 IDNA bytes")
        return b"\x03" + bytes([len(encoded)]) + encoded
    if address.version == 4:
        return b"\x01" + address.packed
    return b"\x04" + address.packed


async def read_socks5_reply(reader: asyncio.StreamReader) -> int:
    version, reply, _reserved, address_type = await reader.readexactly(4)
    if version != 5:
        raise RuntimeError(f"invalid SOCKS5 reply version: {version}")
    if address_type == 1:
        await reader.readexactly(4 + 2)
    elif address_type == 4:
        await reader.readexactly(16 + 2)
    elif address_type == 3:
        length = (await reader.readexactly(1))[0]
        await reader.readexactly(length + 2)
    else:
        raise RuntimeError(f"invalid SOCKS5 reply address type: {address_type}")
    return reply


async def one_tunnel(args, semaphore: asyncio.Semaphore, index: int, counters: dict) -> float:
    async with semaphore:
        counters["active"] += 1
        counters["peak_active"] = max(counters["peak_active"], counters["active"])
        established = False
        started = time.perf_counter()
        reader = writer = None
        try:
            async with asyncio.timeout(args.timeout):
                reader, writer = await asyncio.open_connection(args.proxy_host, args.proxy_port)
                writer.write(b"\x05\x01\x00")
                await writer.drain()
                if await reader.readexactly(2) != b"\x05\x00":
                    raise RuntimeError("proxy rejected no-auth SOCKS5 negotiation")

                request = b"\x05\x01\x00" + encode_address(args.target_host) + args.target_port.to_bytes(2, "big")
                writer.write(request)
                await writer.drain()
                reply = await read_socks5_reply(reader)
                if reply != 0:
                    raise RuntimeError(f"SOCKS5 CONNECT failed with reply code {reply}")

                established = True
                counters["established"] += 1
                counters["peak_established"] = max(counters["peak_established"], counters["established"])
                payload = bytes(((offset + index) & 0xFF) for offset in range(args.payload_bytes))
                writer.write(payload)
                await writer.drain()
                echoed = await reader.readexactly(len(payload))
                if echoed != payload:
                    raise RuntimeError("echo payload mismatch")
                latency = time.perf_counter() - started
                if args.hold_seconds:
                    await asyncio.sleep(args.hold_seconds)
                return latency
        finally:
            if established:
                counters["established"] -= 1
            counters["active"] -= 1
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass


def process_snapshot(pid: int | None):
    if pid is None or not Path(f"/proc/{pid}").exists():
        return None
    status = Path(f"/proc/{pid}/status").read_text(errors="replace")
    fields = {}
    for line in status.splitlines():
        if line.startswith(("VmRSS:", "VmHWM:")):
            name, value, *_ = line.split()
            fields[name.rstrip(":")] = int(value) * 1024
    fields["open_fds"] = len(list(Path(f"/proc/{pid}/fd").iterdir()))
    stat = Path(f"/proc/{pid}/stat").read_text().split()
    ticks = int(stat[13]) + int(stat[14])
    fields["cpu_seconds"] = ticks / os.sysconf("SC_CLK_TCK")
    return fields


async def monitor_process(pid: int | None, stop: asyncio.Event, peaks: dict):
    if pid is None:
        return
    while not stop.is_set():
        snapshot = process_snapshot(pid)
        if snapshot:
            peaks["open_fds"] = max(peaks["open_fds"], snapshot["open_fds"])
            peaks["rss_bytes"] = max(peaks["rss_bytes"], snapshot.get("VmRSS", 0))
        await asyncio.sleep(0.02)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-host", default="127.0.0.1")
    parser.add_argument("--proxy-port", type=int, default=3080)
    parser.add_argument("--target-host", required=True, help="host/IP of a test echo service reachable from sshd")
    parser.add_argument("--target-port", type=int, required=True)
    parser.add_argument("--connections", type=int, default=1024)
    parser.add_argument("--concurrency", type=int, default=1024)
    parser.add_argument("--payload-bytes", type=int, default=65536)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--hold-seconds", type=float, default=0.0, help="keep each verified tunnel open for this long to measure sustained concurrency")
    parser.add_argument("--pid", type=int, help="sshproxy PID; samples Linux RSS, high-water RSS, CPU and FD count")
    args = parser.parse_args()
    if min(args.proxy_port, args.target_port) < 1 or max(args.proxy_port, args.target_port) > 65535:
        parser.error("ports must be in 1..65535")
    if args.connections < 1 or args.concurrency < 1 or args.payload_bytes < 1:
        parser.error("connections, concurrency and payload bytes must be positive")

    if args.hold_seconds < 0:
        parser.error("hold-seconds must not be negative")
    semaphore = asyncio.Semaphore(args.concurrency)
    counters = {"active": 0, "peak_active": 0, "established": 0, "peak_established": 0}
    before = process_snapshot(args.pid)
    peaks = {"open_fds": before["open_fds"] if before else 0, "rss_bytes": before.get("VmRSS", 0) if before else 0}
    stop_monitor = asyncio.Event()
    monitor = asyncio.create_task(monitor_process(args.pid, stop_monitor, peaks))
    started = time.perf_counter()
    results = await asyncio.gather(
        *(one_tunnel(args, semaphore, index, counters) for index in range(args.connections)),
        return_exceptions=True,
    )
    elapsed = time.perf_counter() - started
    # Let asynchronous SSH channel-close handshakes and socket cleanup settle before
    # recording the post-run FD count; peak sampling remains active during this drain.
    await asyncio.sleep(1.0)
    stop_monitor.set()
    await monitor
    after = process_snapshot(args.pid)
    latencies = sorted(result for result in results if isinstance(result, float))
    failures = [result for result in results if isinstance(result, BaseException)]
    transferred = len(latencies) * args.payload_bytes * 2

    def percentile(fraction):
        if not latencies:
            return float("nan")
        index = min(len(latencies) - 1, int((len(latencies) - 1) * fraction))
        return latencies[index] * 1000

    print(f"connections: {len(latencies)}/{args.connections} succeeded; {len(failures)} failed")
    print(f"elapsed: {elapsed:.3f}s; throughput: {transferred / max(elapsed, 1e-9) / 1024 / 1024:.2f} MiB/s")
    print(f"peak active tasks: {counters['peak_active']}; peak established tunnels: {counters['peak_established']}")
    if latencies:
        print(f"latency ms: p50={percentile(0.50):.1f} p95={percentile(0.95):.1f} p99={percentile(0.99):.1f}")
    if before and after:
        print(f"RSS: {before.get('VmRSS', 0) / 1024 / 1024:.1f} -> {after.get('VmRSS', 0) / 1024 / 1024:.1f} MiB; peak={after.get('VmHWM', 0) / 1024 / 1024:.1f} MiB")
        print(f"open FDs: start={before['open_fds']} peak={peaks['open_fds']} end={after['open_fds']}; CPU: {after['cpu_seconds'] - before['cpu_seconds']:.2f}s")
        print(f"sampled peak RSS: {peaks['rss_bytes'] / 1024 / 1024:.1f} MiB")
    for error in failures[:10]:
        print(f"failure: {type(error).__name__}: {error}")
    if len(failures) > 10:
        print(f"... {len(failures) - 10} additional failures omitted")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
