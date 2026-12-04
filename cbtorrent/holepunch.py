"""ut_holepunch: mediated UDP hole punching for uTP peers (BEP 10 extension).

A peer behind a NAT (the target) asks a connected peer that can accept
incoming connections (the mediator) to open a mapping for it.  Messages are
small bencoded dictionaries:

- ``msg=0`` (connect): ``addr`` is the target's own IPv4 address as a compact
  4-byte address plus 2-byte port.  ``port`` and ``peer_id`` are optional.
- ``msg=1`` (rendezvous): ``addr`` is the target's address as observed by the
  mediator; ``port`` is the observed port and ``peer_id`` is echoed.

The mediator only acts when the IP in ``addr`` is exactly the address it
already observes for that peer - a peer's real source address cannot be
spoofed over the established connection, so it is never tricked into punching
a third party. It sends a few one-byte UDP datagrams from the same uTP socket
to the observed endpoint (opening or keeping the NAT mapping) and then replies
with rendezvous. The target learns its external address from the reply and
makes one short, best-effort uTP connection back to it.

The compact address format is IPv4 only, so IPv6 peers are ignored.  Parsing
is strict and bounded; unknown dictionary keys are ignored for forward
compatibility.
"""
import asyncio
import ipaddress
import struct
from collections import deque
from dataclasses import dataclass
from time import perf_counter

from .bencode import decode, encode
from .extensions import MAX_EXTENDED, extended

EXTENSION_NAME = b"ut_holepunch"
EXTENSION_ID = 3  # Our incoming extension id, advertised in the BEP 10 handshake.
MSG_CONNECT = 0
MSG_RENDEZVOUS = 1
MAX_MESSAGE = 256  # A connect message is ~50 bytes; leave room for extensions.
MAX_PEER_ID = 20
COMPACT_ADDR = struct.Struct("!4sH")

PUNCH_DATAGRAM = b"\x00"  # Shorter than a uTP header, so peers ignore it.
PUNCH_COUNT = 3
MIN_PUNCH_INTERVAL = 2.0  # Seconds between punches for one observed endpoint.
MAX_PUNCHES = 20  # Global budget ...
PUNCH_WINDOW = 10.0  # ... per sliding window.
RENDEZVOUS_TIMEOUT = 5.0
CONNECT_TIMEOUT = 3.0


def normalize_addr(addr) -> tuple:
    """Drop an IPv4-mapped IPv6 prefix and coerce the port to int."""
    host, port = addr[0], addr[1]
    if host.startswith("::ffff:"):
        host = host[7:]
    return host, int(port)


def compact_addr(addr) -> bytes:
    """Encode an IPv4 (host, port) as 4 address bytes plus 2 port bytes."""
    host, port = normalize_addr(addr)
    try:
        packed = ipaddress.IPv4Address(host).packed
    except ipaddress.AddressValueError as error:
        raise ValueError("ut_holepunch requires an IPv4 address") from error
    if not 0 <= port <= 65535:
        raise ValueError("invalid ut_holepunch port")
    return COMPACT_ADDR.pack(packed, port)


def parse_compact_addr(raw: bytes) -> tuple:
    if not isinstance(raw, bytes) or len(raw) != COMPACT_ADDR.size:
        raise ValueError("invalid compact ut_holepunch address")
    packed, port = COMPACT_ADDR.unpack(raw)
    return str(ipaddress.IPv4Address(packed)), port


def is_punchable(host: str) -> bool:
    """True for a unicast address a mediator may send UDP datagrams to.

    Public addresses are included: a peer behind a NAT is observed at its
    public mapping, and that is exactly the endpoint the punch must open.
    """
    try:
        address = ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return False
    if address.is_multicast or address.is_unspecified or address.is_reserved:
        return False
    return str(address) != "255.255.255.255"


@dataclass(frozen=True)
class HolepunchMessage:
    msg: int
    addr: tuple
    port: int | None = None
    peer_id: bytes | None = None


def encode_message(msg: int, addr, *, port: int | None = None,
                   peer_id: bytes | None = None) -> bytes:
    if type(msg) is not int or msg not in (MSG_CONNECT, MSG_RENDEZVOUS):
        raise ValueError("invalid ut_holepunch message type")
    fields = {b"msg": msg, b"addr": compact_addr(addr)}
    if port is not None:
        if type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("invalid ut_holepunch port")
        fields[b"port"] = port
    if peer_id:
        if not isinstance(peer_id, bytes) or len(peer_id) > MAX_PEER_ID:
            raise ValueError("invalid ut_holepunch peer id")
        fields[b"peer_id"] = peer_id
    data = encode(fields)
    if len(data) > MAX_MESSAGE:
        raise ValueError("ut_holepunch message too large")
    return data


def decode_message(data: bytes) -> HolepunchMessage:
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise ValueError("ut_holepunch message must be bytes")
    data = bytes(data)
    if not data or len(data) > MAX_MESSAGE:
        raise ValueError("invalid ut_holepunch message length")
    fields = decode(data, max_size=MAX_MESSAGE)
    if not isinstance(fields, dict):
        raise ValueError("ut_holepunch message must be a dictionary")
    msg = fields.get(b"msg")
    if type(msg) is not int or msg not in (MSG_CONNECT, MSG_RENDEZVOUS):
        raise ValueError("invalid ut_holepunch message type")
    addr = parse_compact_addr(fields.get(b"addr"))
    port = fields.get(b"port")
    if port is not None and (type(port) is not int or not 0 <= port <= 65535):
        raise ValueError("invalid ut_holepunch port")
    peer_id = fields.get(b"peer_id")
    if peer_id is not None and (not isinstance(peer_id, bytes) or len(peer_id) > MAX_PEER_ID):
        raise ValueError("invalid ut_holepunch peer id")
    return HolepunchMessage(msg, addr, port, peer_id)


def negotiate(payload: bytes) -> int | None:
    """Return the peer's ut_holepunch extension id from a BEP 10 handshake."""
    if not payload or len(payload) > MAX_EXTENDED:
        return None
    try:
        fields = decode(payload, max_size=MAX_EXTENDED)
    except ValueError:
        return None
    if not isinstance(fields, dict):
        return None
    mapping = fields.get(b"m")
    if not isinstance(mapping, dict):
        return None
    identifier = mapping.get(EXTENSION_NAME)
    if type(identifier) is int and 1 <= identifier <= 255:
        return identifier
    return None


class HolepunchSession:
    """Mediation and rendezvous state for one uTP endpoint.

    `connect` defaults to the endpoint's own `connect`; tests inject a
    callback to record the attempt without needing a real NAT.  `clock` drives
    the punch rate limits and can also be injected.
    """

    def __init__(self, endpoint, *, connect=None, clock=perf_counter,
                 punch_count: int = PUNCH_COUNT,
                 min_punch_interval: float = MIN_PUNCH_INTERVAL,
                 max_punches: int = MAX_PUNCHES, punch_window: float = PUNCH_WINDOW,
                 rendezvous_timeout: float = RENDEZVOUS_TIMEOUT,
                 connect_timeout: float = CONNECT_TIMEOUT):
        if (punch_count < 1 or min_punch_interval < 0 or max_punches < 1
                or punch_window <= 0 or rendezvous_timeout <= 0 or connect_timeout <= 0):
            raise ValueError("invalid ut_holepunch limits")
        self.endpoint = endpoint
        self._connect = connect or endpoint.connect
        self._clock = clock
        self.punch_count = punch_count
        self.min_punch_interval = min_punch_interval
        self.max_punches = max_punches
        self.punch_window = punch_window
        self.rendezvous_timeout = rendezvous_timeout
        self.connect_timeout = connect_timeout
        self._last_punch: dict[tuple, float] = {}
        self._punch_times: deque[float] = deque()
        self._pending: dict[int, asyncio.Future] = {}
        self._connect_tasks: set[asyncio.Task] = set()
        self._closed = False
        self.stats = dict(punches=0, punch_datagrams=0, rendezvous=0, connects=0,
                          connect_failures=0, rejected=0, invalid=0)

    async def on_message(self, peer, payload: bytes, observed, remote_id: int) -> bool:
        """Handle one ut_holepunch payload from `peer`.

        `observed` is the peer's address as this endpoint sees it and
        `remote_id` is the extension id the peer expects replies on.  Returns
        True when a well-formed message was handled.
        """
        if self._closed:
            return False
        try:
            message = decode_message(payload)
        except ValueError:
            self.stats["invalid"] += 1
            return False
        observed = normalize_addr(observed)
        if message.msg == MSG_CONNECT:
            await self._mediate(peer, message, observed, remote_id)
        else:
            self._rendezvous(peer, message)
        return True

    def _allow_punch(self, observed: tuple) -> bool:
        now = self._clock()
        last = self._last_punch.get(observed)
        if last is not None and now - last < self.min_punch_interval:
            return False
        times = self._punch_times
        while times and now - times[0] >= self.punch_window:
            times.popleft()
        if len(times) >= self.max_punches:
            return False
        self._last_punch[observed] = now
        times.append(now)
        if len(self._last_punch) > 256:
            cutoff = now - self.punch_window
            self._last_punch = {key: stamp for key, stamp in self._last_punch.items()
                                if stamp >= cutoff}
        return True

    async def _mediate(self, peer, message: HolepunchMessage, observed: tuple,
                       remote_id: int) -> bool:
        # Only ever punch the address we already see for this peer, and only
        # when the peer's claim matches that IP.
        if message.addr[0] != observed[0] or not is_punchable(observed[0]) \
                or not self._allow_punch(observed):
            self.stats["rejected"] += 1
            return False
        for _ in range(self.punch_count):
            self.endpoint._send_datagram(PUNCH_DATAGRAM, observed)
        self.stats["punches"] += 1
        self.stats["punch_datagrams"] += self.punch_count
        reply = encode_message(MSG_RENDEZVOUS, observed, port=observed[1],
                               peer_id=message.peer_id)
        try:
            await peer.send(extended(remote_id, reply))
        except (OSError, ConnectionError):
            pass
        return True

    def _rendezvous(self, peer, message: HolepunchMessage) -> None:
        host, port = message.addr
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            return
        if port == 0 or address.is_multicast or address.is_unspecified:
            return
        future = self._pending.get(id(peer))
        if future is None or future.done():
            return
        self.stats["rendezvous"] += 1
        future.set_result(message.addr)
        task = asyncio.create_task(self._try_connect(message.addr))
        self._connect_tasks.add(task)
        task.add_done_callback(self._connect_tasks.discard)

    async def _try_connect(self, address: tuple) -> None:
        self.stats["connects"] += 1
        try:
            async with asyncio.timeout(self.connect_timeout):
                _, writer = await self._connect(address)
        except (OSError, TimeoutError):
            self.stats["connect_failures"] += 1
            return
        try:
            writer.close()
            await writer.wait_closed()
        except (OSError, TimeoutError):
            pass

    async def holepunch(self, address, peer, remote_id: int | None = None, *,
                        timeout: float | None = None):
        """Ask `peer` to mediate a punch for our `address`.

        `remote_id` defaults to the peer's negotiated `holepunch_id`.  Returns
        the mediator-observed address on rendezvous, or None on timeout or
        when the peer goes away first.  One request per peer at a time.
        """
        if self._closed:
            raise OSError("ut_holepunch session is closed")
        if remote_id is None:
            remote_id = getattr(peer, "holepunch_id", None)
        if type(remote_id) is not int or not 1 <= remote_id <= 255:
            raise ValueError("invalid ut_holepunch extension id")
        compact_addr(address)  # Validate before touching the peer.
        key = id(peer)
        if key in self._pending:
            raise ValueError("ut_holepunch already pending for this peer")
        future = asyncio.get_running_loop().create_future()
        self._pending[key] = future
        try:
            await peer.send(extended(remote_id, encode_message(MSG_CONNECT, address)))
            async with asyncio.timeout(self.rendezvous_timeout if timeout is None else timeout):
                return await future
        except TimeoutError:
            return None
        finally:
            self._pending.pop(key, None)

    def peer_closed(self, peer) -> None:
        future = self._pending.pop(id(peer), None)
        if future is not None and not future.done():
            future.set_result(None)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for future in self._pending.values():
            if not future.done():
                future.set_result(None)
        self._pending.clear()
        tasks = tuple(self._connect_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._connect_tasks.clear()
