"""Bounded BEP 14 Local Service Discovery (LAN multicast peer announcements).

An announce is a tiny HTTP-like datagram sent to a well-known multicast group:

    BT-SEARCH * HTTP/1.1\\r\\n
    Host: 239.192.152.143:6771\\r\\n
    Port: 6881\\r\\n
    Infohash: <40 hex digits>\\r\\n
    cookie: <random token>\\r\\n
    \\r\\n

Another client on the same LAN that holds the same torrent connects to
(source IP of the datagram, announced Port). Announces are hints, never
verified content: discovered peers go through the client's normal bounded
candidate list and handshake checks. The cookie lets us ignore our own
packets, which the kernel loops back to every member on this host.
"""
import asyncio
import os
import socket
import struct
from dataclasses import dataclass
from time import monotonic

from .diagnostics import describe_error
from .pex import contact

LSD_PORT = 6771
LSD_GROUP4 = "239.192.152.143"
LSD_GROUP6 = "ff15::efc0:988f"
# One announce is a few hundred bytes; anything larger is not an announce.
MAX_PACKET = 1400
MAX_LINES = 16
MAX_LINE = 200
MAX_INFOHASHES = 8
MAX_COOKIE = 64
ANNOUNCE_INTERVAL = 300.0  # BEP 14: re-announce each torrent every ~5 minutes
MIN_ANNOUNCE_GAP = 60.0    # never more than once a minute, whoever asks
# Received-peer admission: per source host, at most SOURCE_BURST announces per
# SOURCE_WINDOW seconds; at most MAX_SOURCES tracked hosts and MAX_PEERS peers.
SOURCE_WINDOW, SOURCE_BURST = 60.0, 4
MAX_SOURCES, MAX_PEERS = 256, 200
MAX_ERRORS = 20
BIND_TIMEOUT = 5.0
# How long the scheduler waits on LSD alone before giving up on an idle swarm.
INITIAL_WINDOW = 3.0


@dataclass(frozen=True)
class Announce:
    port: int
    infohashes: tuple
    cookie: bytes | None


def format_announce(infohashes, port, cookie=None, *, host=f"{LSD_GROUP4}:{LSD_PORT}"):
    """Build one BT-SEARCH datagram for up to MAX_INFOHASHES 20-byte info hashes."""
    infohashes = tuple(infohashes)
    if not 1 <= len(infohashes) <= MAX_INFOHASHES or any(
            not isinstance(h, bytes) or len(h) != 20 for h in infohashes):
        raise ValueError(f"LSD announces carry 1..{MAX_INFOHASHES} 20-byte info hashes")
    if not isinstance(port, int) or not 1 <= port <= 65535:
        raise ValueError("invalid LSD port")
    lines = ["BT-SEARCH * HTTP/1.1", f"Host: {host}", f"Port: {port}"]
    lines.extend(f"Infohash: {h.hex()}" for h in infohashes)
    if cookie is not None:
        if not _token(cookie):
            raise ValueError("invalid LSD cookie")
        lines.append(f"cookie: {cookie.decode('ascii')}")
    return ("\r\n".join(lines) + "\r\n\r\n\r\n").encode("ascii")


def _token(value):
    return (isinstance(value, bytes) and 1 <= len(value) <= MAX_COOKIE
            and all(0x21 <= byte <= 0x7e for byte in value))


def parse_announce(data):
    """Strictly parse a BT-SEARCH datagram; raise ValueError on anything else."""
    if not isinstance(data, (bytes, bytearray)) or not 0 < len(data) <= MAX_PACKET:
        raise ValueError("LSD packet empty or oversized")
    data = bytes(data)
    end = data.find(b"\r\n\r\n")
    if end < 0:
        raise ValueError("LSD packet has no header terminator")
    if data[end + 4:].strip(b"\r\n"):
        raise ValueError("LSD packet carries a body")
    lines = data[:end].split(b"\r\n")
    if len(lines) > MAX_LINES:
        raise ValueError("too many LSD header lines")
    if lines[0] != b"BT-SEARCH * HTTP/1.1":
        raise ValueError("not an LSD BT-SEARCH request")
    port = cookie = host = None
    infohashes = []
    for line in lines[1:]:
        if len(line) > MAX_LINE or any(byte < 0x20 or byte > 0x7e for byte in line):
            raise ValueError("invalid LSD header line")
        name, sep, value = line.partition(b":")
        if not sep or not name or name != name.strip():
            raise ValueError("malformed LSD header")
        name, value = name.lower(), value.strip()
        if name == b"host":
            if host is not None or not value:
                raise ValueError("duplicate or empty LSD Host")
            host = value
        elif name == b"port":
            if port is not None or not value.isdigit() or len(value) > 5:
                raise ValueError("duplicate or invalid LSD Port")
            port = int(value)
            if not 1 <= port <= 65535:
                raise ValueError("LSD Port out of range")
        elif name == b"infohash":
            if len(value) != 40 or any(chr(byte) not in "0123456789abcdefABCDEF" for byte in value):
                raise ValueError("invalid LSD Infohash")
            digest = bytes.fromhex(value.decode("ascii"))
            if digest in infohashes:
                raise ValueError("duplicate LSD Infohash")
            infohashes.append(digest)
            if len(infohashes) > MAX_INFOHASHES:
                raise ValueError("too many LSD Infohash headers")
        elif name == b"cookie":
            if cookie is not None or not _token(value):
                raise ValueError("duplicate or invalid LSD cookie")
            cookie = value
        # Unknown headers are tolerated but still count toward MAX_LINES.
    if host is None or port is None or not infohashes:
        raise ValueError("LSD announce requires Host, Port, and Infohash")
    return Announce(port, tuple(infohashes), cookie)


class SourceLimiter:
    """Admit at most `burst` announces per source host per `window` seconds."""

    def __init__(self, *, window=SOURCE_WINDOW, burst=SOURCE_BURST,
                 max_sources=MAX_SOURCES, clock=monotonic):
        self.window, self.burst, self.max_sources, self.clock = window, burst, max_sources, clock
        self.seen = {}

    def admit(self, host):
        now = self.clock()
        stamps = [t for t in self.seen.get(host, ()) if now - t < self.window]
        if len(stamps) >= self.burst:
            self.seen[host] = stamps
            return False
        if host not in self.seen and len(self.seen) >= self.max_sources:
            for old in [h for h, ts in self.seen.items() if not ts or now - ts[-1] >= self.window]:
                del self.seen[old]
            if len(self.seen) >= self.max_sources:
                return False
        stamps.append(now)
        self.seen[host] = stamps
        return True


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, owner):
        self.owner = owner

    def datagram_received(self, data, address):
        self.owner._received(data, address)

    def error_received(self, error):
        self.owner._error(error)


def _membership_socket(family, group, port, interface):
    sock = socket.socket(family, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        sock.setblocking(False)
        if family == socket.AF_INET:
            sock.bind(("", port))
            local = socket.inet_aton(interface or "0.0.0.0")
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP,
                            socket.inet_aton(group) + local)
            if interface:
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, local)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        else:
            sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind(("", port))
            index = socket.if_nametoindex(interface) if interface else 0
            sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_JOIN_GROUP,
                            socket.inet_pton(socket.AF_INET6, group) + struct.pack("@I", index))
            if index:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_MULTICAST_IF, index)
            sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_MULTICAST_HOPS, 1)
            sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_MULTICAST_LOOP, 1)
        return sock
    except BaseException:
        sock.close()
        raise


class LsdService:
    """One multicast group membership that announces and hears info hashes.

    `on_peers(info_hash, [(host, port), ...])` receives admitted contacts. The
    service owns its socket and periodic task; `close()` releases both.
    """

    def __init__(self, info_hashes, port, *, on_peers=None, metrics=None,
                 group=(LSD_GROUP4, LSD_PORT), interface=None, interval=ANNOUNCE_INTERVAL,
                 min_gap=MIN_ANNOUNCE_GAP, limiter=None, clock=monotonic, cookie=None):
        self.info_hashes = tuple(dict.fromkeys(info_hashes))[:MAX_INFOHASHES]
        if not self.info_hashes:
            raise ValueError("LSD needs at least one info hash")
        if not 1 <= port <= 65535:
            raise ValueError("invalid LSD port")
        self.port, self.on_peers, self.metrics = port, on_peers, metrics
        self.group = group
        self.family = socket.AF_INET6 if ":" in group[0] else socket.AF_INET
        self.interface = interface
        self.interval, self.min_gap, self.clock = interval, min_gap, clock
        self.limiter = limiter or SourceLimiter(clock=clock)
        self.cookie = cookie or os.urandom(8).hex().encode("ascii")
        host = f"[{group[0]}]:{group[1]}" if self.family == socket.AF_INET6 else f"{group[0]}:{group[1]}"
        self.packet = format_announce(self.info_hashes, port, self.cookie, host=host)
        self.known = set()
        self.errors = []
        self.last_sent = None
        self.transport = None
        self.task = None

    async def start(self):
        loop = asyncio.get_running_loop()
        sock = _membership_socket(self.family, self.group[0], self.group[1], self.interface)
        try:
            self.transport, _ = await asyncio.wait_for(
                loop.create_datagram_endpoint(lambda: _Protocol(self), sock=sock), BIND_TIMEOUT)
        except BaseException:
            sock.close()
            raise
        self.task = asyncio.create_task(self._run())

    async def _run(self):
        while True:
            self.announce()
            await asyncio.sleep(self.interval)

    def announce(self):
        """Send one announce unless the last one went out less than min_gap ago."""
        now = self.clock()
        if self.transport is None or (self.last_sent is not None and now - self.last_sent < self.min_gap):
            return False
        self.last_sent = now
        try:
            # Windows' Proactor sendto parses a (host, port) tuple as IPv4
            # only; the 4-tuple form works for IPv6 on every platform.
            target = self.group if self.family == socket.AF_INET else (*self.group[:2], 0, 0)
            self.transport.sendto(self.packet, target)
        except OSError as error:
            self._error(error)
            return False
        if self.metrics is not None:
            self.metrics.lsd_announces += 1
            self.metrics.lsd_sent_bytes += len(self.packet)
        return True

    def _error(self, error):
        if len(self.errors) < MAX_ERRORS:
            self.errors.append(describe_error(error))

    def _received(self, data, address):
        if self.metrics is not None:
            self.metrics.lsd_received_bytes += len(data)
        try:
            message = parse_announce(data)
        except ValueError:
            if self.metrics is not None:
                self.metrics.lsd_rejected += 1
            return
        if message.cookie == self.cookie:
            return  # our own announce, looped back by the kernel
        wanted = [h for h in message.infohashes if h in self.info_hashes]
        if not wanted:
            return
        host = address[0].split("%", 1)[0]
        peer = contact(host, message.port)
        if peer is None or not self.limiter.admit(peer[0]):
            if self.metrics is not None:
                self.metrics.lsd_rejected += 1
            return
        for info_hash in wanted:
            key = (info_hash, peer)
            if key in self.known or len(self.known) >= MAX_PEERS:
                continue
            self.known.add(key)
            if self.on_peers is not None:
                self.on_peers(info_hash, [peer])

    async def close(self):
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None
        if self.transport is not None:
            self.transport.close()
            self.transport = None


class LsdDiscovery:
    """Session-scoped LSD for one torrent: IPv4 always, IPv6 best effort.

    Mirrors DhtDiscovery: `start()` never raises (setup errors are recorded),
    `first_done` fires after a short listening window, and `close()` is safe
    to call repeatedly.
    """

    def __init__(self, torrent, port, metrics, *, on_peers=None, interface=None,
                 groups=((LSD_GROUP4, LSD_PORT), (LSD_GROUP6, LSD_PORT)),
                 initial_window=INITIAL_WINDOW, **options):
        if torrent.private:
            raise ValueError("LSD is disabled for private torrents")
        self.torrent, self.port, self.metrics = torrent, port, metrics
        self.on_peers, self.interface, self.groups = on_peers, interface, groups
        self.initial_window, self.options = initial_window, options
        self.services = []
        self.setup_errors = []
        self.first_done = asyncio.Event()
        self.changed = asyncio.Event()
        self.task = None

    @property
    def errors(self):
        found = list(self.setup_errors)
        for service in self.services:
            found.extend(service.errors)
        return found[:MAX_ERRORS]

    def start(self):
        self.task = asyncio.create_task(self._run())

    def _found(self, info_hash, peers):
        if info_hash == self.torrent.info_hash and self.on_peers is not None:
            self.on_peers(peers)
        self.changed.set()

    async def _run(self):
        try:
            for index, group in enumerate(self.groups):
                family = socket.AF_INET6 if ":" in group[0] else socket.AF_INET
                interface = self.interface if family == socket.AF_INET else None
                service = LsdService((self.torrent.info_hash,), self.port, on_peers=self._found,
                                     metrics=self.metrics, group=group, interface=interface,
                                     **self.options)
                try:
                    await service.start()
                except (OSError, ValueError, asyncio.TimeoutError) as error:
                    await service.close()
                    # IPv6 multicast is often unavailable; only the first
                    # (IPv4) group's failure counts as an LSD setup failure.
                    if index == 0:
                        self.metrics.lsd_failures += 1
                    if len(self.setup_errors) < MAX_ERRORS:
                        name = "ipv6" if family == socket.AF_INET6 else "ipv4"
                        self.setup_errors.append(f"setup {name}: {describe_error(error)}")
                    continue
                self.services.append(service)
            await asyncio.sleep(self.initial_window if self.services else 0)
        finally:
            self.first_done.set()
            self.changed.set()

    async def close(self):
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        # Services stay listed after closing so the report keeps their errors.
        await asyncio.gather(*(service.close() for service in self.services), return_exceptions=True)
