#!/usr/bin/env python3
"""Measure SSH channel-open latency while one SSH session carries busy channels.

The test uses real SOCKS5 clients and a real OpenSSH server. All probes and load
channels share sshproxy's single established SSH session. No external network is
used. The backpressure phase deliberately stops reading one destination socket
until the SOCKS client observes TCP write backpressure on that channel.
"""

import argparse
import asyncio
import math
import time


CHUNK = 256 * 1024
PAYLOAD = bytes((i * 37 + 11) & 0xFF for i in range(CHUNK))


def address(host: str, port: int) -> bytes:
    encoded = host.encode("idna")
    return b"\x03" + bytes([len(encoded)]) + encoded + port.to_bytes(2, "big")


async def socks_connect(proxy_host: str, proxy_port: int, target_host: str, target_port: int):
    writer = None
    try:
        reader, writer = await asyncio.open_connection(proxy_host, proxy_port)
        writer.write(b"\x05\x01\x00")
        await writer.drain()
        if await asyncio.wait_for(reader.readexactly(2), 10) != b"\x05\x00":
            raise RuntimeError("SOCKS5 no-auth negotiation failed")
        started = time.perf_counter()
        writer.write(b"\x05\x01\x00" + address(target_host, target_port))
        await writer.drain()
        version, reply, _reserved, atyp = await asyncio.wait_for(reader.readexactly(4), 15)
        if version != 5 or reply != 0:
            raise RuntimeError(f"SOCKS5 CONNECT reply={reply}, atyp={atyp}")
        if atyp == 1:
            await reader.readexactly(6)
        elif atyp == 4:
            await reader.readexactly(18)
        elif atyp == 3:
            length = (await reader.readexactly(1))[0]
            await reader.readexactly(length + 2)
        else:
            raise RuntimeError(f"invalid SOCKS5 bound address type {atyp}")
        return reader, writer, (time.perf_counter() - started) * 1000
    except BaseException:
        if writer is not None:
            await close_writer(writer)
        raise


async def stalled_handler(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    accepted: asyncio.Event, release: asyncio.Event,
):
    # Keep the target's receive window deliberately small. sshd can then no
    # longer absorb an entire default SSH channel window into its TCP send
    # buffer before it must stop consuming SSH channel data.
    import socket
    sock = writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    accepted.set()
    try:
        # Intentionally do not read: eventually the SSH channel window and TCP
        # receive buffers apply backpressure to the sender.
        await release.wait()
    finally:
        await close_writer(writer)


async def close_writer(writer: asyncio.StreamWriter):
    # Tests deliberately close channels while their peer may be backpressured;
    # abort locally instead of waiting for a graceful SSH channel-close handshake.
    writer.close()
    writer.transport.abort()


async def probe(args, target_port: int) -> float:
    reader = writer = None
    try:
        reader, writer, elapsed_ms = await asyncio.wait_for(
            socks_connect(args.proxy_host, args.proxy_port, args.target_host, target_port),
            args.timeout,
        )
        marker = b"channel-open-probe-" + time.monotonic_ns().to_bytes(8, "big")
        writer.write(marker)
        await writer.drain()
        echoed = await asyncio.wait_for(reader.readexactly(len(marker)), args.timeout)
        if echoed != marker:
            raise RuntimeError("probe payload mismatch")
        return elapsed_ms
    finally:
        if writer is not None:
            await close_writer(writer)


async def bulk_echo(args, stop: asyncio.Event, stats: dict, index: int):
    reader, writer, _ = await socks_connect(args.proxy_host, args.proxy_port, args.target_host, args.echo_port)
    try:
        while not stop.is_set():
            writer.write(PAYLOAD)
            await writer.drain()
            echoed = await asyncio.wait_for(reader.readexactly(len(PAYLOAD)), args.timeout)
            if echoed != PAYLOAD:
                raise RuntimeError(f"bulk channel {index}: payload mismatch")
            stats[index] = stats.get(index, 0) + len(PAYLOAD) * 2
    finally:
        await close_writer(writer)


async def bulk_stalled(args, accepted: asyncio.Event, started: asyncio.Event):
    _reader, writer, _ = await socks_connect(args.proxy_host, args.proxy_port, args.target_host, args.stall_port)
    # Buffer substantially more than the default SSH channel window locally so
    # the sender can exhaust peer window credit before asyncio pauses this writer.
    writer.transport.set_write_buffer_limits(high=16 * 1024 * 1024, low=8 * 1024 * 1024)
    pending_drain = None
    try:
        # Continue until asyncio's local TCP writer actually pauses. A drain
        # remaining pending for 50 ms confirms backpressure from the proxy/SSH/
        # destination path, rather than merely queuing a small amount of data.
        for _ in range(512):
            writer.write(PAYLOAD)
            pending_drain = asyncio.create_task(writer.drain())
            done, _ = await asyncio.wait({pending_drain}, timeout=0.05)
            if not done:
                started.set()
                await asyncio.Future()  # hold the blocked write until the probes finish
            await pending_drain
            pending_drain = None
        raise RuntimeError("stalled destination did not produce TCP write backpressure")
    finally:
        if pending_drain is not None:
            pending_drain.cancel()
            await asyncio.gather(pending_drain, return_exceptions=True)
        await close_writer(writer)


def percentile(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return math.nan
    return ordered[min(len(ordered) - 1, math.ceil(fraction * len(ordered)) - 1)]


async def measure_phase(args, name: str, load_tasks, stop: asyncio.Event | None, target_port: int):
    async def timed_probe(index):
        await asyncio.sleep(index * args.probe_interval)
        return await asyncio.wait_for(probe(args, target_port), args.timeout)

    # Launch probes on a paced schedule but do not serialize their completion. This
    # bounds the whole phase even if the behavior under test is a stuck channel-open.
    outcomes = await asyncio.gather(
        *(timed_probe(index) for index in range(args.probes)), return_exceptions=True
    )
    print(f"{name}: probe tasks completed", flush=True)
    latencies = [value for value in outcomes if isinstance(value, (int, float))]
    failures = [f"{type(value).__name__}: {value}" for value in outcomes if isinstance(value, BaseException)]
    if stop is not None:
        stop.set()
    for task in load_tasks:
        task.cancel()
    if load_tasks:
        load_outcomes = await asyncio.gather(*load_tasks, return_exceptions=True)
        for outcome in load_outcomes:
            if isinstance(outcome, BaseException) and not isinstance(outcome, asyncio.CancelledError):
                failures.append(f"bulk channel: {type(outcome).__name__}: {outcome}")
    if latencies:
        p50, p95, p99 = (percentile(latencies, p) for p in (0.50, 0.95, 0.99))
        print(
            f"{name}: opens={len(latencies)}/{args.probes} failures={len(failures)} "
            f"p50={p50:.1f}ms p95={p95:.1f}ms p99={p99:.1f}ms max={max(latencies):.1f}ms",
            flush=True,
        )
    else:
        print(f"{name}: opens=0/{args.probes} failures={len(failures)}", flush=True)
    for failure in failures[:5]:
        print(f"  failure: {failure}", flush=True)
    return latencies, failures


async def main_async(args):
    stall_accepted = asyncio.Event()
    stall_release = asyncio.Event()
    async def stall(reader, writer):
        await stalled_handler(reader, writer, stall_accepted, stall_release)

    # The integration harness already owns the echo target used by all other
    # SOCKS5 checks; only create the deliberately stalled target here.
    stall_server = await asyncio.start_server(stall, args.target_host, args.stall_port, backlog=128)
    results = {}
    failures = []
    try:
        # Keep the listener open during the phases; close it explicitly below.
        print("Starting idle baseline", flush=True)
        baseline, errors = await measure_phase(args, "idle", [], None, args.echo_port)
        failures.extend(errors)
        results["idle"] = baseline

        for count, label in ((1, "single-bulk-channel"), (args.bulk_channels, "multi-bulk-channels")):
            stop = asyncio.Event()
            stats = {}
            tasks = [asyncio.create_task(bulk_echo(args, stop, stats, i)) for i in range(count)]
            await asyncio.sleep(args.warmup)
            if any(task.done() and task.exception() for task in tasks):
                raise RuntimeError(f"{label}: bulk channel failed during warmup")
            latencies, errors = await measure_phase(args, label, tasks, stop, args.echo_port)
            failures.extend(errors)
            results[label] = latencies
            transferred = sum(stats.values())
            print(f"  verified bidirectional payload: {transferred / 1024 / 1024:.1f} MiB", flush=True)
            if transferred < args.min_bulk_mib * 1024 * 1024:
                failures.append(f"{label}: only {transferred / 1024 / 1024:.1f} MiB transferred")

        accepted = stall_accepted
        started = asyncio.Event()
        print("window-backpressure: opening stalled channel", flush=True)
        stalled = asyncio.create_task(bulk_stalled(args, accepted, started))
        await asyncio.wait_for(accepted.wait(), args.timeout)
        print("window-backpressure: destination accepted connection", flush=True)
        await asyncio.wait_for(started.wait(), args.timeout)
        print("window-backpressure: TCP writer drain blocked for >50ms; probing now", flush=True)
        # Allow remote channel window and socket buffers to fill before probing.
        await asyncio.sleep(args.backpressure_warmup)
        print("window-backpressure: issuing channel-open probes", flush=True)
        latencies, errors = await measure_phase(args, "window-backpressure", [stalled], None, args.echo_port)
        print("window-backpressure: probes and load cleanup complete", flush=True)
        failures.extend(errors)
        results["window-backpressure"] = latencies
    finally:
        print("window-backpressure: releasing stalled destination", flush=True)
        stall_release.set()
        stall_server.close()
        await stall_server.wait_closed()
        print("window-backpressure: destination server stopped", flush=True)

    idle_p95 = percentile(results.get("idle", []), 0.95)
    for name in ("single-bulk-channel", "multi-bulk-channels", "window-backpressure"):
        values = results.get(name, [])
        if values and idle_p95 == idle_p95:
            delta = percentile(values, 0.95) - idle_p95
            print(f"  {name} p95 delta vs idle: {delta:+.1f}ms", flush=True)
            if delta > args.max_p95_regression_ms:
                failures.append(f"{name}: p95 regression {delta:.1f}ms exceeds {args.max_p95_regression_ms:.1f}ms")
        if values and max(values) > args.max_open_ms:
            failures.append(f"{name}: max open {max(values):.1f}ms exceeds {args.max_open_ms:.1f}ms")
        if len(values) < args.probes:
            failures.append(f"{name}: only {len(values)}/{args.probes} probes succeeded")

    if len(results.get("idle", [])) < args.probes:
        failures.append("idle baseline did not complete all probes")
    if failures:
        print("FAIL: channel-open-under-load regression", flush=True)
        for failure in failures:
            print(f"  - {failure}", flush=True)
        return 1
    print("PASS: channel-open remained responsive under bulk traffic and forced backpressure", flush=True)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-host", default="127.0.0.1")
    parser.add_argument("--proxy-port", type=int, required=True)
    parser.add_argument("--target-host", default="127.0.0.1")
    parser.add_argument("--echo-port", type=int, required=True)
    parser.add_argument("--stall-port", type=int, required=True)
    parser.add_argument("--bulk-channels", type=int, default=4)
    parser.add_argument("--probes", type=int, default=30)
    parser.add_argument("--probe-interval", type=float, default=0.05)
    parser.add_argument("--warmup", type=float, default=2.0)
    parser.add_argument("--backpressure-warmup", type=float, default=3.0)
    parser.add_argument("--timeout", type=float, default=20.0)
    parser.add_argument("--min-bulk-mib", type=float, default=8.0)
    parser.add_argument("--max-open-ms", type=float, default=5000.0)
    parser.add_argument("--max-p95-regression-ms", type=float, default=3000.0)
    args = parser.parse_args()
    if min(args.proxy_port, args.echo_port, args.stall_port) < 1 or max(args.proxy_port, args.echo_port, args.stall_port) > 65535:
        parser.error("ports must be in 1..65535")
    if args.bulk_channels < 2 or args.probes < 5:
        parser.error("bulk-channels must be >=2 and probes >=5")
    raise SystemExit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
