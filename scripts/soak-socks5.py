#!/usr/bin/env python3
"""Sustained bidirectional SOCKS5 tunnel soak for a dedicated test deployment."""

import argparse
import asyncio
import ipaddress
import json
import os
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


async def read_reply(reader: asyncio.StreamReader) -> int:
    version, reply, _reserved, address_type = await reader.readexactly(4)
    if version != 5:
        raise RuntimeError(f"invalid SOCKS5 reply version: {version}")
    if address_type == 1:
        await reader.readexactly(6)
    elif address_type == 4:
        await reader.readexactly(18)
    elif address_type == 3:
        await reader.readexactly((await reader.readexactly(1))[0] + 2)
    else:
        raise RuntimeError(f"invalid SOCKS5 reply address type: {address_type}")
    return reply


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
    fields["cpu_seconds"] = (int(stat[13]) + int(stat[14])) / os.sysconf("SC_CLK_TCK")
    return fields


async def soak_worker(args, index: int, deadline: float, result: dict) -> None:
    reader = writer = None
    worker_started = time.monotonic()
    phase = "connect"
    try:
        async with asyncio.timeout(args.timeout):
            reader, writer = await asyncio.open_connection(args.proxy_host, args.proxy_port)
            phase = "SOCKS5 method negotiation write"
            writer.write(b"\x05\x01\x00")
            await writer.drain()
            phase = "SOCKS5 method negotiation read"
            if await reader.readexactly(2) != b"\x05\x00":
                raise RuntimeError("proxy rejected no-auth SOCKS5 negotiation")
            request = b"\x05\x01\x00" + encode_address(args.target_host) + args.target_port.to_bytes(2, "big")
            phase = "SOCKS5 CONNECT write"
            writer.write(request)
            await writer.drain()
            phase = "SOCKS5 CONNECT reply"
            reply = await read_reply(reader)
            if reply != 0:
                raise RuntimeError(f"SOCKS5 CONNECT failed with reply code {reply}")
        result["established"] = True
        result["established_elapsed_seconds"] = time.monotonic() - worker_started
        result["last_success_elapsed_seconds"] = time.monotonic() - worker_started

        sequence = 0
        payload = bytes(((offset + index) & 0xFF) for offset in range(args.payload_bytes))
        next_backpressure = time.monotonic() + args.backpressure_interval_seconds
        while time.monotonic() < deadline:
            if args.backpressure_hold_seconds and time.monotonic() >= next_backpressure:
                # Deliberately stop reading while the target echoes this payload.
                # The remote writer should block on SSH channel flow control until
                # this client resumes reading, then recover without data loss.
                phase = "backpressure payload drain"
                writer.write(payload)
                await asyncio.wait_for(writer.drain(), timeout=args.timeout)
                phase = "intentional backpressure hold"
                await asyncio.sleep(args.backpressure_hold_seconds)
                phase = "backpressure echo read"
                echoed = await asyncio.wait_for(reader.readexactly(len(payload)), timeout=args.timeout)
                if echoed != payload:
                    raise RuntimeError("backpressure recovery payload mismatch")
                result["round_trips"] += 1
                result["backpressure_events"] += 1
                result["bytes_each_direction"] += len(payload)
                result["last_success_elapsed_seconds"] = time.monotonic() - worker_started
                next_backpressure = time.monotonic() + args.backpressure_interval_seconds
                continue
            started = time.perf_counter()
            phase = "payload drain"
            writer.write(payload)
            await asyncio.wait_for(writer.drain(), timeout=args.timeout)
            phase = "echo read"
            echoed = await asyncio.wait_for(reader.readexactly(len(payload)), timeout=args.timeout)
            if echoed != payload:
                raise RuntimeError("echo payload mismatch")
            result["round_trips"] += 1
            result["bytes_each_direction"] += len(payload)
            result["last_success_elapsed_seconds"] = time.monotonic() - worker_started
            phase = "idle interval"
            sample_limit = max(1, 100000 // args.concurrency)
            if sequence % args.latency_sample_every == 0 and len(result["latency_ms"]) < sample_limit:
                result["latency_ms"].append((time.perf_counter() - started) * 1000)
            sequence += 1
            if args.interval_ms:
                await asyncio.sleep(args.interval_ms / 1000)
    except Exception as exc:
        result["failure_elapsed_seconds"] = time.monotonic() - worker_started
        result["failure_phase"] = phase
        result["error"] = (
            f"worker={index} phase={phase} elapsed={result['failure_elapsed_seconds']:.3f}s "
            f"round_trips={result['round_trips']} bytes_each_direction={result['bytes_each_direction']} "
            f"{type(exc).__name__}: {exc}"
        )
    finally:
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass


async def monitor(pid: int | None, stop: asyncio.Event, peaks: dict) -> None:
    if pid is None:
        return
    while not stop.is_set():
        snapshot = process_snapshot(pid)
        if snapshot:
            peaks["open_fds"] = max(peaks["open_fds"], snapshot["open_fds"])
            peaks["rss_bytes"] = max(peaks["rss_bytes"], snapshot.get("VmRSS", 0))
        await asyncio.sleep(1)


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-host", default="127.0.0.1")
    parser.add_argument("--proxy-port", type=int, default=3080)
    parser.add_argument("--target-host", required=True, help="dedicated echo target reachable from sshd")
    parser.add_argument("--target-port", type=int, required=True)
    parser.add_argument("--duration-seconds", type=float, default=3600)
    parser.add_argument("--concurrency", type=int, default=128)
    parser.add_argument("--payload-bytes", type=int, default=65536)
    parser.add_argument("--interval-ms", type=float, default=0, help="idle between echo round trips per tunnel")
    parser.add_argument("--timeout", type=float, default=15)
    parser.add_argument("--backpressure-hold-seconds", type=float, default=0,
                        help="periodically pause reads while the target echoes a payload")
    parser.add_argument("--backpressure-interval-seconds", type=float, default=60,
                        help="seconds between deliberate backpressure intervals")
    parser.add_argument("--rss-limit-mib", type=float,
                        help="fail if sampled sshproxy peak RSS exceeds this MiB limit")
    parser.add_argument("--latency-sample-every", type=int, default=100)
    parser.add_argument("--pid", type=int, help="sshproxy PID; samples Linux RSS, CPU and FD count")
    parser.add_argument("--report-json", type=Path, help="write machine-readable results to this path")
    args = parser.parse_args()
    if not 1 <= args.proxy_port <= 65535 or not 1 <= args.target_port <= 65535:
        parser.error("ports must be in 1..65535")
    if args.duration_seconds <= 0 or args.concurrency < 1 or args.payload_bytes < 1:
        parser.error("duration, concurrency and payload bytes must be positive")
    if (args.interval_ms < 0 or args.timeout <= 0 or args.latency_sample_every < 1
            or args.backpressure_hold_seconds < 0 or args.backpressure_interval_seconds <= 0
            or (args.rss_limit_mib is not None and args.rss_limit_mib <= 0)):
        parser.error("interval/backpressure hold must be non-negative; backpressure interval, timeout, sample interval and RSS limit must be positive")

    before = process_snapshot(args.pid)
    peaks = {
        "open_fds": before["open_fds"] if before else 0,
        "rss_bytes": before.get("VmRSS", 0) if before else 0,
    }
    stop_monitor = asyncio.Event()
    monitor_task = asyncio.create_task(monitor(args.pid, stop_monitor, peaks))
    started = time.monotonic()
    deadline = started + args.duration_seconds
    results = [
        {"index": index, "established": False, "round_trips": 0, "backpressure_events": 0, "bytes_each_direction": 0, "latency_ms": [], "error": None}
        for index in range(args.concurrency)
    ]
    await asyncio.gather(*(soak_worker(args, i, deadline, result) for i, result in enumerate(results)))
    elapsed = time.monotonic() - started
    await asyncio.sleep(2)
    stop_monitor.set()
    await monitor_task
    after = process_snapshot(args.pid)

    established = sum(result["established"] for result in results)
    failures = [result["error"] for result in results if result["error"]]
    round_trips = sum(result["round_trips"] for result in results)
    backpressure_events = sum(result["backpressure_events"] for result in results)
    bytes_each_direction = sum(result["bytes_each_direction"] for result in results)
    samples = sorted(sample for result in results for sample in result["latency_ms"])
    transferred = bytes_each_direction * 2

    def percentile(fraction: float):
        if not samples:
            return None
        return samples[min(len(samples) - 1, int((len(samples) - 1) * fraction))]

    report = {
        "duration_seconds": elapsed,
        "requested_concurrency": args.concurrency,
        "established_tunnels": established,
        "failed_tunnels": len(failures),
        "round_trips": round_trips,
        "backpressure_events": backpressure_events,
        "payload_bytes_each_direction": bytes_each_direction,
        "total_bytes_both_directions": transferred,
        "throughput_mib_per_second": transferred / max(elapsed, 1e-9) / 1024 / 1024,
        "latency_sample_count": len(samples),
        "latency_ms": {"p50": percentile(0.50), "p95": percentile(0.95), "p99": percentile(0.99)},
        "process_before": before,
        "process_after": after,
        "process_peaks": peaks,
        "errors": failures[:20],
        "workers": [
            {key: value for key, value in result.items() if key != "latency_ms"}
            for result in results
        ],
    }
    print(
        f"soak: {elapsed:.1f}s; tunnels={established}/{args.concurrency}; "
        f"round_trips={round_trips}; backpressure_events={backpressure_events}; failures={len(failures)}"
    )
    print(
        f"bidirectional throughput: {report['throughput_mib_per_second']:.2f} MiB/s; "
        f"payload bytes each direction={bytes_each_direction}"
    )
    if samples:
        print(
            f"sampled RTT ms: p50={percentile(0.50):.2f} "
            f"p95={percentile(0.95):.2f} p99={percentile(0.99):.2f} (n={len(samples)})"
        )
    if before and after:
        print(
            f"RSS: {before.get('VmRSS', 0) / 1048576:.1f} -> {after.get('VmRSS', 0) / 1048576:.1f} MiB; "
            f"peak={peaks['rss_bytes'] / 1048576:.1f} MiB; "
            f"FDs: {before['open_fds']} -> {after['open_fds']} (peak={peaks['open_fds']}); "
            f"CPU delta={after['cpu_seconds'] - before['cpu_seconds']:.2f}s"
        )
    for error in failures[:10]:
        print(f"failure: {error}")
    if args.report_json:
        args.report_json.write_text(json.dumps(report, indent=2) + "\n")
        print(f"JSON report: {args.report_json}")
    rss_over_limit = (
        args.rss_limit_mib is not None
        and peaks["rss_bytes"] > args.rss_limit_mib * 1024 * 1024
    )
    if args.backpressure_hold_seconds and backpressure_events == 0:
        print("FAIL: no deliberate backpressure interval completed")
    if rss_over_limit:
        print(f"FAIL: sampled peak RSS {peaks['rss_bytes'] / 1048576:.1f} MiB exceeds limit {args.rss_limit_mib:.1f} MiB")
    return 1 if failures or established != args.concurrency or rss_over_limit or (args.backpressure_hold_seconds and backpressure_events == 0) else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
