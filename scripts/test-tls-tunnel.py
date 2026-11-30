#!/usr/bin/env python3
"""Exercise real TLS records over SOCKS5 -> SSH -> TCP, including clean and abrupt close."""

import argparse
import asyncio
import socket
import ssl
import struct


def exact(sock: socket.socket | ssl.SSLSocket, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError(f"TLS EOF after {len(data)}/{size} bytes")
        data.extend(chunk)
    return bytes(data)


def open_socks(proxy_port: int, target_port: int) -> socket.socket:
    sock = socket.create_connection(("127.0.0.1", proxy_port), timeout=15)
    sock.settimeout(15)
    sock.sendall(b"\x05\x01\x00")
    if exact(sock, 2) != b"\x05\x00":
        raise RuntimeError("SOCKS5 method negotiation failed")
    sock.sendall(b"\x05\x01\x00\x01\x7f\x00\x00\x01" + target_port.to_bytes(2, "big"))
    reply = exact(sock, 4)
    if len(reply) != 4 or reply[1] != 0:
        raise RuntimeError(f"SOCKS5 CONNECT failed: {reply!r}")
    if reply[3] == 1:
        exact(sock, 6)
    elif reply[3] == 4:
        exact(sock, 18)
    elif reply[3] == 3:
        n = exact(sock, 1)[0]
        exact(sock, n + 2)
    return sock


async def tls_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    try:
        mode = await reader.readexactly(1)
        size = struct.unpack("!I", await reader.readexactly(4))[0]
        payload = await reader.readexactly(size)
        if mode == b"E":
            writer.write(struct.pack("!I", len(payload)) + payload)
            await writer.drain()
            # Graceful TLS shutdown: asyncio's SSL transport emits close_notify.
            writer.close()
            await writer.wait_closed()
        elif mode == b"F":
            raw = writer.get_extra_info("socket")
            raw.shutdown(socket.SHUT_WR)
            writer.transport.abort()
        elif mode == b"R":
            raw = writer.get_extra_info("socket")
            raw.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            writer.transport.abort()
        elif mode == b"C":
            writer.write(struct.pack("!I", len(payload)) + payload)
            await writer.drain()
            # Wait for the client's TLS close_notify and answer with our own.
            await reader.read()
            writer.close()
            await writer.wait_closed()
        else:
            raise ValueError(f"unknown test mode {mode!r}")
    except (asyncio.IncompleteReadError, ConnectionError, OSError, ssl.SSLError):
        pass
    finally:
        if not writer.is_closing():
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError, ssl.SSLError):
                pass


def tls_client(proxy_port: int, target_port: int, mode: bytes, payload: bytes):
    raw = open_socks(proxy_port, target_port)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    tls = context.wrap_socket(raw, server_hostname="localhost")
    try:
        tls.sendall(mode + struct.pack("!I", len(payload)) + payload)
        if mode in (b"E", b"C"):
            size = struct.unpack("!I", exact(tls, 4))[0]
            received = exact(tls, size)
            if received != payload:
                raise AssertionError(f"TLS payload mismatch: expected {len(payload)}, got {len(received)}")
        if mode == b"E":
            # recv() returning b'' means the TLS close_notify was processed.
            if tls.recv(1) != b"":
                raise AssertionError("expected clean TLS EOF after close_notify")
        elif mode == b"C":
            # unwrap sends close_notify and waits for the peer's close_notify.
            tls.unwrap().close()
            return "clean-close-notify"
        elif mode in (b"F", b"R"):
            try:
                data = tls.recv(1)
                if data:
                    raise AssertionError(f"unexpected TLS application data after abrupt close: {data!r}")
                # OpenSSL may surface a raw TCP EOF as b'' from recv(). unwrap()
                # is the decisive check: without close_notify, TLS shutdown fails.
                tls.unwrap().close()
            except (ssl.SSLError, ConnectionResetError, OSError):
                return "abrupt-transport-close-detected"
            raise AssertionError("abrupt TCP close was incorrectly accepted as clean TLS shutdown")
        return "clean-close-notify"
    finally:
        try:
            tls.close()
        except OSError:
            pass


async def main_async(args):
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(args.cert, args.key)
    server = await asyncio.start_server(tls_handler, "127.0.0.1", args.target_port, ssl=server_context)
    async with server:
        # Small, medium and large TLS application records; concurrent sessions exercise
        # independent russh channels while the TLS server remains asynchronous.
        for size in (1024, 65536, 1048576):
            payload = bytes((i * 31 + 7) % 256 for i in range(size))
            result = await asyncio.to_thread(tls_client, args.proxy_port, args.target_port, b"E", payload)
            print(f"PASS: TLS {size}-byte exact payload and close_notify ({result})", flush=True)
        payload = b"client initiated close_notify"
        result = await asyncio.to_thread(tls_client, args.proxy_port, args.target_port, b"C", payload)
        print(f"PASS: bidirectional TLS close_notify ({result})", flush=True)
        for mode, label in ((b"F", "TCP FIN without TLS close_notify"), (b"R", "TCP RST")):
            try:
                result = await asyncio.to_thread(tls_client, args.proxy_port, args.target_port, mode, b"abrupt-close")
            except (ssl.SSLError, ConnectionResetError, OSError) as exc:
                # Some OpenSSL versions report the transport error during the handshake
                # or first application read rather than as SSLEOFError specifically.
                result = f"transport-error ({type(exc).__name__})"
            print(f"PASS: {label} surfaced to TLS client: {result}", flush=True)
        payload = b"concurrent-tls-channel-" * 1024
        tasks = [asyncio.to_thread(tls_client, args.proxy_port, args.target_port, b"E", payload) for _ in range(24)]
        results = await asyncio.gather(*tasks)
        if len(results) != 24:
            raise AssertionError("concurrent TLS session count mismatch")
        print("PASS: 24 concurrent TLS sessions preserve exact payload and clean shutdown", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proxy-port", type=int, required=True)
    parser.add_argument("--target-port", type=int, required=True)
    parser.add_argument("--cert", required=True)
    parser.add_argument("--key", required=True)
    args = parser.parse_args()
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
