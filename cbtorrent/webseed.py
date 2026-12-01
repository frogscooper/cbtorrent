"""Bounded pure-stdlib BEP 19 HTTP/HTTPS WebSeed range client.

Uses persistent HTTP/1.1 keep-alive connections with strict SSRF protection
(rejecting non-global IPs unless `allow_local=True` for tests), bounded header
and body reads, redirect limits, and clean asyncio cancellation. Callers
(`client.py`) always SHA-1 verify every piece before committing to `Storage`.
"""
import asyncio
from bisect import bisect_right
import ipaddress
import socket
import ssl
from urllib.parse import quote, urljoin, urlsplit

MAX_HEADER_BYTES = 16 * 1024
MAX_REDIRECTS = 3
MAX_RANGE_BYTES = 4 * 1024 * 1024
_SSL_CTX: ssl.SSLContext | None = None


def _ssl_context() -> ssl.SSLContext:
    global _SSL_CTX
    if _SSL_CTX is None:
        _SSL_CTX = ssl.create_default_context()
    return _SSL_CTX


class WebSeedError(OSError):
    """Raised on HTTP/protocol/policy errors from a BEP 19 WebSeed."""


def _is_global_ip(raw_ip: str) -> bool:
    try:
        ip = ipaddress.ip_address(raw_ip)
    except ValueError:
        return False
    return ip.is_global and not (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast)


async def _resolve_safe(host: str, port: int, *, allow_local: bool) -> str:
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    if not infos:
        raise WebSeedError(f"could not resolve webseed host: {host}")
    for _, _, _, _, sockaddr in infos:
        ip = sockaddr[0]
        if allow_local or _is_global_ip(ip):
            return ip
    raise WebSeedError(f"webseed host resolves only to non-global address: {host}")


class WebSeedClient:
    """Persistent HTTP/1.1 keep-alive BEP 19 range fetcher for one base URL."""

    def __init__(self, base_url: str, torrent, *, timeout: float = 12.0, allow_local: bool = False):
        self.base_url = base_url
        self.torrent = torrent
        self.timeout = timeout
        self.allow_local = allow_local
        self._ends = tuple(f.offset + f.length for f in torrent.files) if torrent.multi_file else ()
        self._conn_key: tuple[str, str, int] | None = None
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._resolved_urls: dict[str, str] = {}

    def _file_url(self, file_parts: tuple[str, ...] | None = None) -> str:
        if file_parts is None:
            if self.base_url.endswith("/"):
                return self.base_url + quote(self.torrent.name, safe="")
            return self.base_url
        base = self.base_url.rstrip("/")
        rel = "/".join(quote(p, safe="") for p in (self.torrent.name, *file_parts))
        return f"{base}/{rel}"

    async def close(self) -> None:
        if self._writer is not None:
            self._writer.close()
            try:
                await asyncio.wait_for(self._writer.wait_closed(), 0.5)
            except (OSError, TimeoutError):
                pass
            self._writer = None
            self._reader = None
            self._conn_key = None

    async def _ensure_connection(self, scheme: str, host: str, port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        key = (scheme, host, port)
        if (self._conn_key == key and self._reader is not None and self._writer is not None
                and not self._writer.is_closing() and not self._reader.at_eof()):
            return self._reader, self._writer
        await self.close()
        ip = await _resolve_safe(host, port, allow_local=self.allow_local)
        ssl_ctx = ssl.create_default_context() if scheme == "https" else None
        reader, writer = await asyncio.open_connection(
            ip, port, ssl=ssl_ctx, server_hostname=host if ssl_ctx else None,
        )
        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 262144)
            except OSError:
                pass
        self._conn_key = key
        self._reader, self._writer = reader, writer
        return reader, writer

    async def _get_url_range(self, url: str, start: int, length: int, total_file_len: int) -> bytes:
        if not 0 < length <= MAX_RANGE_BYTES:
            raise ValueError("webseed range length out of bounds")
        end = start + length - 1
        current = url
        for _ in range(MAX_REDIRECTS + 1):
            parsed = urlsplit(current)
            if parsed.scheme not in ("http", "https") or not parsed.hostname:
                raise WebSeedError("unsupported webseed URL")
            host = parsed.hostname
            port = parsed.port or (443 if parsed.scheme == "https" else 80)
            path = parsed.path or "/"
            if parsed.query:
                path += "?" + parsed.query
            host_hdr = f"{host}:{port}" if parsed.port else host
            req = (
                f"GET {path} HTTP/1.1\r\n"
                f"Host: {host_hdr}\r\n"
                f"User-Agent: cbtorrent/0.3\r\n"
                f"Range: bytes={start}-{end}\r\n"
                f"Connection: keep-alive\r\n\r\n"
            ).encode("ascii")

            for attempt in range(2):
                try:
                    async with asyncio.timeout(self.timeout):
                        reader, writer = await self._ensure_connection(parsed.scheme, host, port)
                        writer.write(req)
                        await writer.drain()
                        raw_hdr = await reader.readuntil(b"\r\n\r\n")
                        if len(raw_hdr) > MAX_HEADER_BYTES:
                            raise WebSeedError("webseed response header exceeded limit")
                        lines = raw_hdr[:-4].decode("iso-8859-1").split("\r\n")
                        parts = lines[0].split(" ", 2)
                        if len(parts) < 2 or not parts[0].startswith("HTTP/1."):
                            raise WebSeedError("malformed HTTP status line")
                        status = int(parts[1])
                        headers = {}
                        for line in lines[1:]:
                            k, sep, v = line.partition(":")
                            if sep:
                                headers[k.strip().lower()] = v.strip()

                        if status in (301, 302, 303, 307, 308):
                            loc = headers.get("location")
                            if not loc:
                                raise WebSeedError("redirect without Location header")
                            await self.close()
                            current = urljoin(current, loc)
                            break

                        if status == 206:
                            cl = int(headers.get("content-length", "-1"))
                            if cl != length:
                                raise WebSeedError(f"unexpected 206 Content-Length {cl} != {length}")
                        elif status == 200 and start == 0 and length == total_file_len:
                            cl = int(headers.get("content-length", "-1"))
                            if cl != length:
                                raise WebSeedError(f"unexpected 200 Content-Length {cl} != {length}")
                        else:
                            await self.close()
                            raise WebSeedError(f"unexpected HTTP status {status}")

                        body = await reader.readexactly(length)
                        if headers.get("connection", "").lower() == "close":
                            await self.close()
                        return body
                except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
                    await self.close()
                    if attempt == 0:
                        continue  # Retry once on stale keep-alive socket.
                    raise
                except Exception:
                    await self.close()
                    raise
            else:
                continue
        raise WebSeedError("too many webseed redirects")

    async def fetch_range(self, start: int, length: int) -> bytes:
        """Fetch an exact byte span across single-file or multi-file torrent layout."""
        if not self.torrent.multi_file:
            return await self._get_url_range(self._file_url(), start, length, self.torrent.length)
        out = bytearray()
        pos = start
        remaining = length
        idx = bisect_right(self._ends, pos)
        while remaining > 0 and idx < len(self.torrent.files):
            file = self.torrent.files[idx]
            take = min(remaining, file.offset + file.length - pos)
            if take > 0:
                chunk = await self._get_url_range(
                    self._file_url(file.path), pos - file.offset, take, file.length,
                )
                out.extend(chunk)
                pos += take
                remaining -= take
            idx += 1
        if len(out) != length:
            raise WebSeedError("short multi-file webseed read")
        return bytes(out)
