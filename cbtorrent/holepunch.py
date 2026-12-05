"""Bounded BEP 55 NAT hole-punching extension (`ut_holepunch`).

Message format (BEP 55):
- msg_type  (1 byte): 0 = rendezvous, 1 = connect, 2 = error
- addr_type (1 byte): 0 = IPv4 (4 bytes), 1 = IPv6 (16 bytes)
- addr      (4 or 16 bytes, network byte order)
- port      (2 bytes, big-endian uint16)
- err_code  (4 bytes, big-endian uint32; 0 for rendezvous/connect)

Holepunch messages are untrusted NAT traversal hints: every address is
validated with `pex.contact` and incoming requests are token-bucket limited.
"""
import ipaddress
import struct
from time import monotonic

from .bencode import decode
from .extensions import MAX_EXTENDED, extended
from .pex import contact

HOLEPUNCH_ID = 3

MSG_RENDEZVOUS = 0
MSG_CONNECT = 1
MSG_ERROR = 2

ADDR_IPV4 = 0
ADDR_IPV6 = 1

ERR_NO_SUCH_PEER = 1
ERR_NOT_CONNECTED = 2
ERR_NO_SUPPORT = 3
ERR_NO_SELF = 4
ERR_INVALID_ADDR = 5


def pack_message(msg_type: int, address: tuple[str, int], err_code: int = 0) -> bytes:
    """Serialize one BEP 55 holepunch payload (without extended header)."""
    if msg_type not in (MSG_RENDEZVOUS, MSG_CONNECT, MSG_ERROR):
        raise ValueError("invalid holepunch msg_type")
    cleaned = contact(*address)
    if cleaned is None:
        raise ValueError("invalid holepunch target address")
    ip = ipaddress.ip_address(cleaned[0])
    addr_type = ADDR_IPV6 if ip.version == 6 else ADDR_IPV4
    code = int(err_code) if msg_type == MSG_ERROR else 0
    if not 0 <= code <= 0xFFFFFFFF:
        raise ValueError("invalid holepunch error code")
    return struct.pack("!BB", msg_type, addr_type) + ip.packed + struct.pack("!HI", cleaned[1], code)


def parse_message(payload: bytes) -> tuple[int, tuple[str, int], int]:
    """Validate and parse a BEP 55 payload -> (msg_type, (host, port), err_code)."""
    if len(payload) < 2:
        raise ValueError("truncated holepunch message")
    msg_type, addr_type = payload[0], payload[1]
    if msg_type not in (MSG_RENDEZVOUS, MSG_CONNECT, MSG_ERROR):
        raise ValueError("invalid holepunch msg_type")
    if addr_type == ADDR_IPV4:
        if len(payload) != 12:
            raise ValueError("invalid IPv4 holepunch message length")
        addr_bytes = payload[2:6]
        port, err_code = struct.unpack("!HI", payload[6:12])
    elif addr_type == ADDR_IPV6:
        if len(payload) != 24:
            raise ValueError("invalid IPv6 holepunch message length")
        addr_bytes = payload[2:18]
        port, err_code = struct.unpack("!HI", payload[18:24])
    else:
        raise ValueError("invalid holepunch addr_type")
    host = str(ipaddress.ip_address(addr_bytes))
    cleaned = contact(host, port)
    if cleaned is None:
        raise ValueError("invalid holepunch address")
    return msg_type, cleaned, err_code


class HolepunchSession:
    """Per-peer BEP 55 state, negotiation, and token-bucket rate limiter."""

    def __init__(self, remote: tuple[str, int], *,
                 on_rendezvous=None, on_connect=None, on_error=None, clock=monotonic):
        self.remote = contact(*remote)
        self.on_rendezvous = on_rendezvous
        self.on_connect = on_connect
        self.on_error = on_error
        self.clock = clock
        self.remote_id = 0
        self.tokens = 4.0
        self.refilled = clock()
        self.received = 0

    def negotiate(self, payload: bytes, reserved_ids=()) -> int:
        fields = decode(payload, max_size=MAX_EXTENDED)
        mapping = fields.get(b"m", {}) if isinstance(fields, dict) else None
        if not isinstance(mapping, dict):
            raise ValueError("invalid holepunch negotiation")
        if b"ut_holepunch" in mapping:
            identifier = mapping[b"ut_holepunch"]
            if type(identifier) is not int or not 0 <= identifier <= 255:
                raise ValueError("invalid ut_holepunch extension ID")
            if identifier and identifier in reserved_ids:
                raise ValueError("ut_holepunch extension ID collides")
            self.remote_id = identifier
        return self.remote_id

    def _take_token(self) -> bool:
        now = self.clock()
        elapsed = max(0.0, now - self.refilled)
        self.tokens = min(4.0, self.tokens + 2.0 * elapsed)
        self.refilled = now
        if self.tokens < 1.0:
            return False
        self.tokens -= 1.0
        return True

    def receive(self, payload: bytes):
        if not self._take_token():
            return None  # Rate-limited: drop silently.
        msg_type, target, err_code = parse_message(payload)
        self.received += 1
        if msg_type == MSG_RENDEZVOUS and self.on_rendezvous is not None:
            return self.on_rendezvous(self.remote, target)
        if msg_type == MSG_CONNECT and self.on_connect is not None:
            return self.on_connect(self.remote, target)
        if msg_type == MSG_ERROR and self.on_error is not None:
            return self.on_error(self.remote, target, err_code)
        return None

    def make_rendezvous(self, target: tuple[str, int]) -> bytes | None:
        if not self.remote_id:
            return None
        return extended(self.remote_id, pack_message(MSG_RENDEZVOUS, target))

    def make_connect(self, target: tuple[str, int]) -> bytes | None:
        if not self.remote_id:
            return None
        return extended(self.remote_id, pack_message(MSG_CONNECT, target))

    def make_error(self, target: tuple[str, int], err_code: int) -> bytes | None:
        if not self.remote_id:
            return None
        return extended(self.remote_id, pack_message(MSG_ERROR, target, err_code))
