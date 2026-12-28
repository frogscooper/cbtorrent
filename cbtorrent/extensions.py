"""BEP 10 negotiation and bounded BEP 9 metadata serving."""
import struct

from .bencode import decode, decode_prefix, encode

RESERVED = b"\x00\x00\x00\x00\x00\x10\x00\x04"  # BEP 10 (0x10 at byte 5) + BEP 6 Fast (0x04 at byte 7)
V2_SUPPORT = 0x10  # BEP 52: 4th most significant bit of the last reserved byte
BLOCK = 16 * 1024
MAX_METADATA = 8 * 1024 * 1024
MAX_EXTENDED = BLOCK + 1024
METADATA_ID = 1  # Our incoming ID; the remote peer chooses its own incoming ID.
DEFAULT_REQQ = 250  # Advertised incoming request queue depth (BEP 10).
MAX_REQQ = 512


def reserved(v2=False):
    """Handshake reserved bytes, with the BEP 52 v2 bit when the torrent is v2."""
    if not v2:
        return RESERVED
    return RESERVED[:-1] + bytes((RESERVED[-1] | V2_SUPPORT,))


def extended(identifier, payload):
    body = bytes((20, identifier)) + payload
    return struct.pack("!I", len(body)) + body


def handshake(info=b"", *, pex=False, holepunch=False, reqq=DEFAULT_REQQ):
    fields = {b"m": {b"ut_metadata": METADATA_ID}, b"reqq": max(1, min(MAX_REQQ, int(reqq)))}
    if pex:
        fields[b"m"][b"ut_pex"] = 2
    if holepunch:
        fields[b"m"][b"ut_holepunch"] = 3
    if info:
        fields[b"metadata_size"] = len(info)
    return extended(0, encode(fields))


def negotiate_handshake(payload):
    """Parse BEP 10 extension handshake -> (ut_metadata_id, metadata_size, remote_reqq)."""
    fields = decode(payload, max_size=MAX_EXTENDED)
    if not isinstance(fields, dict) or not isinstance(fields.get(b"m", {}), dict):
        raise ValueError("invalid extension handshake")
    identifier = fields.get(b"m", {}).get(b"ut_metadata")
    if identifier is not None and (type(identifier) is not int or not 0 <= identifier <= 255):
        raise ValueError("invalid ut_metadata extension ID")
    size = fields.get(b"metadata_size")
    if size is not None and (type(size) is not int or not 1 <= size <= MAX_METADATA):
        raise ValueError("metadata size exceeds limit")
    reqq = fields.get(b"reqq")
    if type(reqq) is int and reqq > 0:
        reqq = min(reqq, MAX_REQQ)
    else:
        reqq = None
    return identifier, size, reqq


def negotiation(payload):
    identifier, size, _ = negotiate_handshake(payload)
    return identifier, size


def metadata_message(payload):
    fields, end = decode_prefix(payload, max_size=MAX_EXTENDED)
    if not isinstance(fields, dict) or type(fields.get(b"msg_type")) is not int:
        raise ValueError("invalid metadata message")
    piece = fields.get(b"piece")
    if fields[b"msg_type"] in (0, 1, 2) and (type(piece) is not int or piece < 0):
        raise ValueError("invalid metadata piece")
    return fields, payload[end:]


class MetadataServer:
    def __init__(self, torrent):
        raw = torrent.info_bytes
        self.info = raw if not torrent.private and 0 < len(raw) <= MAX_METADATA else b""
        self.remote_id = 0
        self.remote_reqq = None
        self.requests = 0

    def receive(self, payload):
        if not payload or len(payload) > MAX_EXTENDED:
            raise ValueError("invalid extended message")
        identifier, body = payload[0], payload[1:]
        if identifier == 0:
            remote_id, _, remote_reqq = negotiate_handshake(body)
            if remote_id is not None:
                self.remote_id = remote_id
            if remote_reqq is not None:
                self.remote_reqq = remote_reqq
            return None
        if identifier != METADATA_ID:
            return None  # Unknown extensions are safely ignored.
        fields, data = metadata_message(body)
        if fields[b"msg_type"] != 0:
            return None
        if data:
            raise ValueError("metadata request has trailing data")
        count = (len(self.info) + BLOCK - 1) // BLOCK
        self.requests += 1
        if self.requests > 2 * count + 16:
            raise ValueError("metadata request budget exceeded")
        if not self.remote_id:
            return None
        piece = fields[b"piece"]
        if piece >= count:
            return extended(self.remote_id, encode({b"msg_type": 2, b"piece": piece}))
        block = self.info[piece * BLOCK:(piece + 1) * BLOCK]
        return extended(self.remote_id, encode({b"msg_type": 1, b"piece": piece,
                                               b"total_size": len(self.info)}) + block)
