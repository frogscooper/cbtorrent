"""Bounded HTTP(S) and UDP tracker discovery (BEP 3/23/15/7).

A tracker named by host name is announced to over IPv4 and IPv6 in parallel
(BEP 7), because a tracker registers the source address of each announce: one
announce per family puts this client in both peer lists. Results are merged.
An IP-literal tracker URL is announced to once, over its own family.
"""
import asyncio
import ipaddress
import math
import os
import socket
import struct
from dataclasses import dataclass
from urllib.parse import urlencode, urlsplit, urljoin, quote
import ssl

from .bencode import decode

MAX_RESPONSE = 1024 * 1024
# After one family answers, the other gets this long to finish before its
# announce is abandoned; a dead IPv6 path must not delay usable IPv4 peers.
FAMILY_GRACE = 2.0


@dataclass(frozen=True)
class Announce:
    peers: tuple[tuple[str, int], ...]
    interval: int
    response_bytes: int


def compact_peers(raw, *, ipv6=False):
    width = 18 if ipv6 else 6
    if not isinstance(raw, bytes) or len(raw) % width:
        raise ValueError("invalid compact peer list")
    peers = []
    for offset in range(0, len(raw), width):
        host = str(ipaddress.ip_address(raw[offset:offset + width - 2]))
        port = int.from_bytes(raw[offset + width - 2:offset + width], "big")
        if port:
            peers.append((host, port))
    return peers


def parse_response(raw):
    response = decode(raw, max_size=MAX_RESPONSE)
    if not isinstance(response, dict):
        raise ValueError("tracker response must be a dictionary")
    if b"failure reason" in response:
        raise ValueError(f"tracker rejected announce: {response[b'failure reason']!r}")
    interval = response.get(b"interval")
    if type(interval) is not int or interval <= 0:
        raise ValueError("invalid tracker interval")
    value = response.get(b"peers", b"")
    if isinstance(value, bytes):
        peers = compact_peers(value)
    elif isinstance(value, list):
        peers = []
        for item in value:
            if not isinstance(item, dict) or not isinstance(item.get(b"ip"), bytes):
                raise ValueError("invalid dictionary peer")
            port = item.get(b"port")
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("invalid peer port")
            host = item[b"ip"].decode("ascii")
            if not host or len(host) > 253:
                raise ValueError("invalid peer host")
            peers.append((host, port))
    else:
        raise ValueError("invalid tracker peers")
    peers.extend(compact_peers(response.get(b"peers6", b""), ipv6=True))
    return Announce(tuple(dict.fromkeys(peers))[:200], max(1, interval), len(raw))


async def _http(url, info_hash, peer_id, port, downloaded, uploaded, left, event, timeout, family=0):
    params = dict(info_hash=info_hash, peer_id=peer_id, port=port, uploaded=uploaded,
                  downloaded=downloaded, left=left, compact=1, numwant=80)
    if event:
        params["event"] = event
    parsed = urlsplit(url)
    target = url + ("&" if parsed.query else "?") + urlencode(params, quote_via=quote)
    async with asyncio.timeout(timeout):
        for redirect in range(4):
            parsed = urlsplit(target)
            if (parsed.scheme not in ("http", "https") or not parsed.hostname
                    or parsed.fragment or parsed.username or any(ord(c) < 32 for c in target)):
                raise ValueError("invalid HTTP tracker URL")
            secure = parsed.scheme == "https"
            reader, writer = await asyncio.open_connection(
                parsed.hostname, parsed.port or (443 if secure else 80), family=family,
                ssl=ssl.create_default_context() if secure else None, limit=65536)
            try:
                path = (parsed.path or "/") + ("?" + parsed.query if parsed.query else "")
                request = (f"GET {path} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
                           "User-Agent: cbtorrent/0.2\r\nAccept-Encoding: identity\r\n"
                           "Connection: close\r\n\r\n")
                writer.write(request.encode("ascii"))
                await writer.drain()
                try:
                    raw_headers = await reader.readuntil(b"\r\n\r\n")
                except (asyncio.LimitOverrunError, asyncio.IncompleteReadError) as error:
                    raise ValueError("invalid or oversized HTTP headers") from error
                lines = raw_headers[:-4].split(b"\r\n")
                status = lines[0].split()
                if len(status) < 2 or not status[0].startswith(b"HTTP/") or not status[1].isdigit():
                    raise ValueError("invalid tracker HTTP status")
                status = int(status[1])
                headers = {}
                for line in lines[1:]:
                    key, separator, value = line.partition(b":")
                    if not separator:
                        raise ValueError("malformed tracker HTTP header")
                    key = key.lower()
                    if key in headers and key in (b"content-length", b"transfer-encoding"):
                        raise ValueError("ambiguous tracker framing")
                    headers[key] = value.strip()
                if status in (301, 302, 303, 307, 308):
                    if redirect == 3 or b"location" not in headers:
                        raise ValueError("too many or invalid tracker redirects")
                    target = urljoin(target, headers[b"location"].decode("ascii"))
                    continue
                if status != 200:
                    raise ValueError(f"tracker HTTP status {status}")
                if headers.get(b"content-encoding", b"identity").lower() != b"identity":
                    raise ValueError("unsupported tracker content encoding")
                if b"transfer-encoding" in headers:
                    if headers[b"transfer-encoding"].lower() != b"chunked" or b"content-length" in headers:
                        raise ValueError("unsupported or ambiguous tracker transfer encoding")
                    body = bytearray()
                    while True:
                        line = await reader.readline()
                        try:
                            size = int(line.strip().split(b";", 1)[0], 16)
                        except ValueError as error:
                            raise ValueError("invalid HTTP chunk") from error
                        if size < 0 or size + len(body) > MAX_RESPONSE:
                            raise ValueError("tracker response exceeds size limit")
                        if size == 0:
                            break
                        body.extend(await reader.readexactly(size))
                        if await reader.readexactly(2) != b"\r\n":
                            raise ValueError("invalid HTTP chunk terminator")
                    raw = bytes(body)
                elif b"content-length" in headers:
                    size = int(headers[b"content-length"])
                    if not 0 <= size <= MAX_RESPONSE:
                        raise ValueError("tracker response exceeds size limit")
                    raw = await reader.readexactly(size)
                else:
                    body = bytearray()
                    while chunk := await reader.read(min(65536, MAX_RESPONSE + 1 - len(body))):
                        body.extend(chunk)
                        if len(body) > MAX_RESPONSE:
                            raise ValueError("tracker response exceeds size limit")
                    raw = bytes(body)
                return parse_response(raw)
            finally:
                writer.close()
                try:
                    async with asyncio.timeout(min(timeout, 1)):
                        await writer.wait_closed()
                except (OSError, asyncio.TimeoutError):
                    pass


async def _udp(url, info_hash, peer_id, port, downloaded, uploaded, left, event, timeout,
               family=socket.AF_INET):
    parsed = urlsplit(url)
    if not parsed.hostname or not parsed.port:
        raise ValueError("UDP tracker requires host and port")
    loop = asyncio.get_running_loop()
    addresses = await loop.getaddrinfo(parsed.hostname, parsed.port, family=family,
                                       type=socket.SOCK_DGRAM)
    if not addresses:
        raise OSError(f"no {'IPv6' if family == socket.AF_INET6 else 'IPv4'} address for UDP tracker")
    sock = socket.socket(family, socket.SOCK_DGRAM)
    sock.setblocking(False)
    received_bytes = 0
    try:
        await loop.sock_connect(sock, addresses[0][4])

        async def exchange(action, body):
            nonlocal received_bytes
            transaction = os.urandom(4)
            packet = body[:8] + struct.pack("!I", action) + transaction + body[8:]
            await loop.sock_sendall(sock, packet)
            async with asyncio.timeout(timeout):
                while True:
                    response = await loop.sock_recv(sock, 65536)
                    received_bytes += len(response)
                    if len(response) < 8 or response[4:8] != transaction:
                        continue
                    result_action = int.from_bytes(response[:4], "big")
                    if result_action == 3:
                        raise ValueError(f"UDP tracker error: {response[8:]!r}")
                    if result_action != action:
                        raise ValueError("unexpected UDP tracker action")
                    return response[8:]

        connection = await exchange(0, struct.pack("!Q", 0x41727101980))
        if len(connection) != 8:
            raise ValueError("invalid UDP connection response")
        event_id = {"": 0, "completed": 1, "started": 2, "stopped": 3}[event]
        body = connection + info_hash + peer_id + struct.pack("!QQQII", downloaded, left, uploaded, event_id, 0)
        body += os.urandom(4) + struct.pack("!iH", 80, port)
        response = await exchange(1, body)
        if len(response) < 12:
            raise ValueError("truncated UDP announce response")
        interval = int.from_bytes(response[:4], "big")
        if not interval:
            raise ValueError("invalid UDP tracker interval")
        # BEP 15: an announce over IPv6 is answered with 18-byte IPv6 peers.
        peers = compact_peers(response[12:], ipv6=family == socket.AF_INET6)
        return Announce(tuple(peers)[:200], interval, received_bytes)
    finally:
        sock.close()


async def announce(url, info_hash, peer_id, *, port, downloaded=0, uploaded=0, left=0,
                   event="started", timeout=10.0, ipv6=True):
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("tracker timeout must be positive and finite")
    if len(info_hash) != 20 or len(peer_id) != 20 or not 1 <= port <= 65535:
        raise ValueError("invalid announce identity or port")
    if event not in ("started", "completed", "stopped", ""):
        raise ValueError("invalid tracker event")
    if min(downloaded, uploaded, left) < 0:
        raise ValueError("negative tracker counters")
    args = (url, info_hash, peer_id, port, downloaded, uploaded, left, event, timeout)
    udp = urlsplit(url).scheme == "udp"

    async def one(family):
        if udp:
            async with asyncio.timeout(timeout * 2):
                return await _udp(*args, family=family)
        try:
            return await _http(*args, family=family)
        except asyncio.IncompleteReadError as error:
            raise ValueError("truncated tracker HTTP response") from error

    host = urlsplit(url).hostname or ""
    try:
        literal = ipaddress.ip_address(host.strip("[]")).version
    except ValueError:
        literal = None
    if literal is not None:
        return await one(socket.AF_INET6 if literal == 6 else socket.AF_INET)
    if not ipv6:
        return await one(socket.AF_INET)
    return await _dual(one)


async def _dual(one):
    """Announce over IPv4 and IPv6 at once; merge whatever succeeds.

    Once one family has answered, the other gets FAMILY_GRACE seconds. If both
    fail, the IPv4 error is raised (the IPv6 one when IPv4 never ran).
    """
    tasks = {family: asyncio.create_task(one(family)) for family in (socket.AF_INET, socket.AF_INET6)}
    try:
        pending = set(tasks.values())
        deadline = None
        while pending:
            wait = None if deadline is None else max(0.0, deadline - asyncio.get_running_loop().time())
            done, pending = await asyncio.wait(pending, timeout=wait, return_when=asyncio.FIRST_COMPLETED)
            if not done:
                break  # grace expired
            if deadline is None and any(not t.exception() for t in done):
                deadline = asyncio.get_running_loop().time() + FAMILY_GRACE
    finally:
        for task in tasks.values():
            task.cancel()
        await asyncio.gather(*tasks.values(), return_exceptions=True)
    results = [t.result() for t in tasks.values()
               if t.done() and not t.cancelled() and t.exception() is None]
    if not results:
        for task in tasks.values():
            if task.done() and not task.cancelled() and task.exception() is not None:
                raise task.exception()
        raise TimeoutError("tracker announce did not finish")
    # Each family's list is already capped at 200; keep both.
    peers = tuple(dict.fromkeys(p for r in results for p in r.peers))[:400]
    return Announce(peers, min(r.interval for r in results), sum(r.response_bytes for r in results))


def scrape_url(announce_url: str) -> str:
    """Derive a BEP 48 HTTP(S) scrape URL from an announce URL."""
    parts = urlsplit(announce_url)
    path = parts.path
    slash = path.rfind("/")
    tail = path[slash + 1:]
    if not tail.startswith("announce"):
        raise ValueError("tracker URL does not support BEP 48 scrape conversion")
    new_path = path[:slash + 1] + "scrape" + tail[len("announce"):]
    return parts._replace(path=new_path, query="", fragment="").geturl()


def parse_scrape_response(raw: bytes, info_hash: bytes) -> dict[str, int]:
    """Parse a BEP 48 bencoded scrape response for one info_hash."""
    if len(info_hash) != 20:
        raise ValueError("invalid info_hash length")
    data = decode(raw, max_size=MAX_RESPONSE)
    if not isinstance(data, dict):
        raise ValueError("invalid scrape response")
    if b"failure reason" in data:
        reason = data[b"failure reason"]
        raise ValueError(reason.decode("utf-8", "replace") if isinstance(reason, bytes) else str(reason))
    files = data.get(b"files")
    if not isinstance(files, dict):
        raise ValueError("scrape response missing files dict")
    entry = files.get(info_hash)
    if not isinstance(entry, dict):
        raise ValueError("scrape response missing requested info_hash")
    def _num(key):
        val = entry.get(key, 0)
        return val if type(val) is int and val >= 0 else 0
    return {
        "complete": _num(b"complete"),
        "incomplete": _num(b"incomplete"),
        "downloaded": _num(b"downloaded"),
    }


async def scrape(url: str, info_hash: bytes, *, timeout: float = 10.0) -> dict[str, int]:
    """Query BEP 48 HTTP(S) or BEP 15 UDP scrape counts for one info_hash."""
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("tracker timeout must be positive and finite")
    if len(info_hash) != 20:
        raise ValueError("invalid info_hash length")
    parts = urlsplit(url)
    if parts.scheme == "udp":
        host = (parts.hostname or "").strip("[]")
        port = parts.port or 80
        if not host or not 1 <= port <= 65535:
            raise ValueError("invalid UDP tracker URL")
        family = socket.AF_INET6 if ":" in host else socket.AF_INET
        sock = socket.socket(family, socket.SOCK_DGRAM)
        sock.setblocking(False)
        loop = asyncio.get_running_loop()
        try:
            async with asyncio.timeout(timeout * 2):
                infos = await loop.getaddrinfo(host, port, family=family, type=socket.SOCK_DGRAM)
                target = infos[0][4]
                tx = int.from_bytes(os.urandom(4), "big")
                await loop.sock_sendto(sock, struct.pack("!QII", UDP_MAGIC, 0, tx) + b"", target)
                while True:
                    reply = await loop.sock_recv(sock, 2048)
                    if len(reply) >= 16:
                        action, r_tx, conn_id = struct.unpack("!IIQ", reply[:16])
                        if action == 0 and r_tx == tx:
                            break
                tx = int.from_bytes(os.urandom(4), "big")
                await loop.sock_sendto(sock, struct.pack("!QII", conn_id, 2, tx) + info_hash, target)
                while True:
                    reply = await loop.sock_recv(sock, 2048)
                    if len(reply) >= 20:
                        action, r_tx = struct.unpack("!II", reply[:8])
                        if action == 2 and r_tx == tx:
                            seeders, completed, leechers = struct.unpack("!III", reply[8:20])
                            return {"complete": seeders, "downloaded": completed, "incomplete": leechers}
                        if action == 3 and r_tx == tx:
                            raise ValueError(reply[8:].decode("utf-8", "replace"))
        finally:
            sock.close()
    target_url = scrape_url(url) if parts.path.rsplit("/", 1)[-1].startswith("announce") else url
    t_parts = urlsplit(target_url)
    if t_parts.scheme not in ("http", "https"):
        raise ValueError("unsupported tracker scrape scheme")
    host = (t_parts.hostname or "").strip("[]")
    port = t_parts.port or (443 if t_parts.scheme == "https" else 80)
    query = urlencode({"info_hash": info_hash})
    path = (t_parts.path or "/") + (f"?{t_parts.query}&{query}" if t_parts.query else f"?{query}")
    use_ssl = t_parts.scheme == "https"
    async with asyncio.timeout(timeout):
        reader, writer = await asyncio.open_connection(
            host, port, ssl=use_ssl, server_hostname=host if use_ssl else None)
        try:
            req = (
                f"GET {path} HTTP/1.0\r\n"
                f"Host: {t_parts.netloc}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("latin-1")
            writer.write(req)
            await writer.drain()
            raw = await reader.read(MAX_RESPONSE + 1)
            if len(raw) > MAX_RESPONSE:
                raise ValueError("scrape response exceeds limit")
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass
    header, sep, body = raw.partition(b"\r\n\r\n")
    if not sep:
        raise ValueError("malformed HTTP scrape response")
    status_line = header.split(b"\r\n", 1)[0]
    parts_line = status_line.split(b" ", 2)
    if len(parts_line) < 2 or not parts_line[1].startswith(b"2"):
        raise ValueError(f"tracker scrape HTTP error: {status_line.decode('latin-1', 'replace')}")
    return parse_scrape_response(body, info_hash)
