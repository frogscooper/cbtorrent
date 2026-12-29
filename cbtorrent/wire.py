"""BEP 3/6 TCP messages with bounded zero-copy framing and byte accounting.

TCP connections (plaintext, or MSE/PE with the RC4 state handed to the core
after the handshake) use the Zig data plane (native.py) when it is built:
sockets, framing, the request table, and block assembly run natively while
this module keeps every scheduling decision and policy callback.
"""
import asyncio
import ctypes
import socket
import struct
from time import perf_counter

from . import native
from .metrics import Metrics
from .extensions import (MAX_EXTENDED, MetadataServer, handshake as extension_handshake,
                         reserved)

PROTOCOL = b"\x13BitTorrent protocol"
BLOCK_SIZE = 16 * 1024
_HAVE_PACK = struct.Struct("!IBI").pack
MAX_FAST_PIECES = 64  # Bounded BEP 6 allowed-fast / suggest sets per peer.
_TCP_HIGH_WATER = 4 * 1024 * 1024
_TCP_LOW_WATER = 1024 * 1024
_UNPACK_U32 = struct.Struct("!I").unpack_from
_UNPACK_PIECE_HDR = struct.Struct("!II").unpack_from
_PACK_REQ_FRAME = struct.Struct("!IBIII").pack
HASH_FIELDS = struct.Struct("!32sIIII")  # BEP 52 pieces root, base, index, length, proof layers
MAX_HASH_LENGTH = 512
MAX_PROOF_LAYERS = 32
MAX_HASH_MESSAGE = 1 + HASH_FIELDS.size + MAX_HASH_LENGTH * 32 + MAX_PROOF_LAYERS * 32
_BIT_REVERSE = bytes(int(f"{b:08b}"[::-1], 2) for b in range(256))
_BLOCK_LAYOUTS: dict[int, tuple[tuple[int, int], ...]] = {}


def _block_layout(size: int) -> tuple[tuple[int, int], ...]:
    layout = _BLOCK_LAYOUTS.get(size)
    if layout is None:
        layout = tuple((offset, min(BLOCK_SIZE, size - offset))
                       for offset in range(0, size, BLOCK_SIZE))
        if len(_BLOCK_LAYOUTS) < 64:
            _BLOCK_LAYOUTS[size] = layout
    return layout


def iter_mask_indices(mask: int):
    """Yield piece indices set in a big-int bitmask in ascending order."""
    while mask:
        lsb = mask & -mask
        yield lsb.bit_length() - 1
        mask ^= lsb


class _FastTcpProtocol(asyncio.Protocol):
    """Push-based asyncio TCP transport avoiding StreamReader per-chunk copies."""

    def __init__(self, loop: asyncio.AbstractEventLoop):
        self._loop = loop
        self.transport: asyncio.Transport | None = None
        self._buf = bytearray()
        self._pos = 0
        self._eof = False
        self._exc: BaseException | None = None
        self._paused_read = False
        self._read_waiter: asyncio.Future | None = None
        self._drain_event = asyncio.Event()
        self._drain_event.set()
        self._closed_event = asyncio.Event()
        self._read_want = 1  # wake the reader only once this much is buffered
        # Optional callback run on new data before the reader is woken; it
        # may consume whole frames at the head and returns True if it did.
        self.on_data = None
        self.served_epoch = 0  # bumped whenever on_data consumed frames

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        transport.set_write_buffer_limits(high=262144, low=65536)
        sock = transport.get_extra_info("socket")
        if sock is not None:
            try:
                # Keep TCP_NODELAY for instant REQUEST transmission, and bound
                # unsent kernel send-queue bytes via TCP_NOTSENT_LOWAT so upload
                # bursts never bloat RTT and stall download ACKs/REQUESTs.
                # Do NOT set SO_RCVBUF: on Linux it disables receive auto-tuning.
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                if hasattr(socket, "TCP_NOTSENT_LOWAT"):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NOTSENT_LOWAT, 32768)
            except OSError:
                pass

    def _wake_reader(self) -> None:
        w = self._read_waiter
        if w is not None and not w.done():
            w.set_result(None)

    def data_received(self, data: bytes) -> None:
        self._buf.extend(data)
        if self.on_data is not None:
            try:
                if self.on_data():
                    self.served_epoch += 1
                    if self._read_waiter is not None:
                        self._read_want = _frame_need(self._buf, self._pos)
            except Exception:
                # Stop the shortcut; the reader meets the same frame in receive().
                self.on_data = None
        if not self._paused_read and len(self._buf) - self._pos >= _TCP_HIGH_WATER:
            if self.transport is not None:
                self.transport.pause_reading()
                self._paused_read = True
        if self._paused_read or len(self._buf) - self._pos >= self._read_want:
            self._wake_reader()

    def eof_received(self) -> bool:
        self._eof = True
        self._wake_reader()
        return False

    def pause_writing(self) -> None:
        self._drain_event.clear()

    def resume_writing(self) -> None:
        self._drain_event.set()

    def connection_lost(self, exc: BaseException | None) -> None:
        self.on_data = None
        self._eof = True
        if exc is not None and self._exc is None:
            self._exc = exc
        self._drain_event.set()
        self._closed_event.set()
        self._wake_reader()

    def _maybe_resume_reading(self) -> None:
        if self._paused_read and len(self._buf) - self._pos <= _TCP_LOW_WATER:
            if self.transport is not None and not self.transport.is_closing():
                self.transport.resume_reading()
            self._paused_read = False

    def _compact(self) -> None:
        if self._pos == len(self._buf):
            self._buf.clear()
            self._pos = 0
        elif self._pos >= 65536:
            del self._buf[:self._pos]
            self._pos = 0
        self._maybe_resume_reading()

    async def _wait_data(self, want: int = 1) -> None:
        """Wait until `want` bytes are buffered (or EOF/error, or a pause)."""
        if self._eof:
            return
        w = self._loop.create_future()
        self._read_waiter = w
        self._read_want = max(1, want)
        try:
            await w
        finally:
            if self._read_waiter is w:
                self._read_waiter = None
                self._read_want = 1

    async def read(self, n: int = -1) -> bytes:
        while self._pos >= len(self._buf):
            if self._exc is not None:
                raise self._exc
            if self._eof:
                return b""
            await self._wait_data()
        avail = len(self._buf) - self._pos
        take = avail if n < 0 or n >= avail else n
        out = bytes(self._buf[self._pos:self._pos + take])
        self._pos += take
        self._compact()
        return out

    async def readexactly(self, n: int) -> bytes:
        if n < 0:
            raise ValueError("readexactly size must be non-negative")
        if n == 0:
            return b""
        while len(self._buf) - self._pos < n:
            if self._exc is not None and self._pos >= len(self._buf):
                raise self._exc
            if self._eof:
                partial = bytes(self._buf[self._pos:])
                self._buf.clear()
                self._pos = 0
                raise asyncio.IncompleteReadError(partial, n)
            await self._wait_data()
        out = bytes(self._buf[self._pos:self._pos + n])
        self._pos += n
        self._compact()
        return out

    def at_eof(self) -> bool:
        return self._eof and self._pos >= len(self._buf)

    def write(self, data: bytes) -> None:
        if self.transport is None or self.transport.is_closing():
            raise ConnectionResetError("connection already closed")
        self.transport.write(data)

    async def drain(self) -> None:
        if self._exc is not None:
            raise self._exc
        if self.transport is None or self.transport.is_closing():
            raise ConnectionResetError("connection already closed")
        if not self._drain_event.is_set():
            await self._drain_event.wait()
            if self._exc is not None:
                raise self._exc

    def close(self) -> None:
        if self.transport is not None and not self.transport.is_closing():
            self.transport.close()

    async def wait_closed(self) -> None:
        await self._closed_event.wait()

    def is_closing(self) -> bool:
        return self.transport is None or self.transport.is_closing()

    def get_extra_info(self, name, default=None):
        return self.transport.get_extra_info(name, default) if self.transport is not None else default


def _frame_need(buf, pos) -> int:
    """Bytes needed at `pos` to hold the next whole length-prefixed frame."""
    if len(buf) - pos < 4:
        return 4
    return 4 + _UNPACK_U32(buf, pos)[0]


async def start_fast_server(callback, host, port):
    """Like asyncio.start_server, but connections are `_FastTcpProtocol`s.

    `callback(proto, proto)` runs from connection_made, as a plain function.
    """
    loop = asyncio.get_running_loop()

    class _Accepted(_FastTcpProtocol):
        def connection_made(self, transport):
            super().connection_made(transport)
            callback(self, self)

    return await loop.create_server(lambda: _Accepted(loop), host, port)


async def open_fast_connection(host: str, port: int):
    """Open a TCP connection: native when available, else `_FastTcpProtocol`."""
    if native.active():
        return await native.open_connection(host, port)
    loop = asyncio.get_running_loop()
    _, proto = await loop.create_connection(lambda: _FastTcpProtocol(loop), host, port)
    return proto, proto


class PyPieceBuffer:
    """One bounded assembly shared by at most two connections.

    All mutation runs on the event loop. Only client.py verifies and commits it.
    """
    def __init__(self, size):
        self.data = bytearray(size)
        self.blocks = _block_layout(size)
        self.received = set()
        self.in_flight = set()
        self.received_bytes = 0
        self.last_progress = perf_counter()  # when any owner last added a block
        self.owners = set()
        self.raced = False
        self.invalid = False

    @property
    def missing_bytes(self):
        return len(self.data) - self.received_bytes

    @property
    def unrequested_count(self):
        return max(0, len(self.blocks) - len(self.received) - len(self.in_flight))

    def accept(self, offset, block):
        self.in_flight.discard(offset)
        if offset in self.received:
            return False
        self.data[offset:offset + len(block)] = block
        self.received.add(offset)
        self.received_bytes += len(block)
        self.last_progress = perf_counter()
        return True


class _BlockSet:
    """Set-of-offsets view over a native piece bitmap (received / in_flight)."""
    __slots__ = ("_bits", "_state", "_field", "_nblocks")

    def __init__(self, bits, state, field, nblocks):
        self._bits, self._state, self._field, self._nblocks = bits, state, field, nblocks

    def __contains__(self, offset):
        if offset & (BLOCK_SIZE - 1) or offset < 0:
            return False
        bi = offset >> 14
        return bi < self._nblocks and (self._bits[bi >> 3] >> (bi & 7)) & 1 == 1

    def __len__(self):
        return getattr(self._state, self._field)

    def __bool__(self):
        return getattr(self._state, self._field) > 0

    def __iter__(self):
        bits = self._bits
        return iter([bi * BLOCK_SIZE for bi in range(self._nblocks) if (bits[bi >> 3] >> (bi & 7)) & 1])

    def add(self, offset):
        bi = offset >> 14
        mask = 1 << (bi & 7)
        if not self._bits[bi >> 3] & mask:
            self._bits[bi >> 3] |= mask
            setattr(self._state, self._field, getattr(self._state, self._field) + 1)

    def clear(self):
        for i in range(len(self._bits)):
            self._bits[i] = 0
        setattr(self._state, self._field, 0)

    def discard(self, offset):
        if offset & (BLOCK_SIZE - 1) or offset < 0:
            return
        bi = offset >> 14
        if bi >= self._nblocks:
            return
        mask = 1 << (bi & 7)
        if self._bits[bi >> 3] & mask:
            self._bits[bi >> 3] &= ~mask & 0xFF
            setattr(self._state, self._field, getattr(self._state, self._field) - 1)


class NativePieceBuffer:
    """PieceBuffer whose bitmaps and counters the Zig core can update in place.

    Memory is Python-owned (bytearrays pinned by ctypes views), so it lives as
    long as any owner holds the buffer; native code only sees it while a
    connection has it registered in its hand.
    """
    __slots__ = ("data", "blocks", "received", "in_flight", "owners", "invalid",
                 "state", "state_address", "_rbits", "_fbits", "_pins")

    def __init__(self, size):
        self.data = bytearray(size)
        self.blocks = _block_layout(size)
        nblocks = len(self.blocks)
        self._rbits = bytearray((nblocks + 7) // 8)
        self._fbits = bytearray((nblocks + 7) // 8)
        pins = tuple((ctypes.c_char * len(b)).from_buffer(b) for b in (self.data, self._rbits, self._fbits))
        self._pins = pins
        state = self.state = native.PieceState()
        state.data, state.recv_bits, state.inflight_bits = (ctypes.addressof(p) for p in pins)
        state.size, state.nblocks = size, nblocks
        state.last_progress = perf_counter()
        self.state_address = ctypes.addressof(state)
        self.received = _BlockSet(self._rbits, state, "recv_count", nblocks)
        self.in_flight = _BlockSet(self._fbits, state, "inflight_count", nblocks)
        self.owners = set()
        self.invalid = False

    def reset(self):
        self._rbits[:] = bytes(len(self._rbits))
        self._fbits[:] = bytes(len(self._fbits))
        state = self.state
        state.received_bytes = 0
        state.recv_count = 0
        state.inflight_count = 0
        state.raced = 0
        state.hashed_blocks = 0
        state.sha_done = 0
        state.last_progress = perf_counter()
        self.owners.clear()
        self.invalid = False

    @property
    def last_progress(self):
        return self.state.last_progress

    @last_progress.setter
    def last_progress(self, value):
        self.state.last_progress = float(value)

    @property
    def raced(self):
        return bool(self.state.raced)

    @raced.setter
    def raced(self, value):
        self.state.raced = int(bool(value))

    @property
    def received_bytes(self):
        return self.state.received_bytes

    @property
    def missing_bytes(self):
        return self.state.size - self.state.received_bytes

    @property
    def unrequested_count(self):
        state = self.state
        return max(0, state.nblocks - state.recv_count - state.inflight_count)

    def accept(self, offset, block):
        if native.lib is not None:
            accepted = native.piece_accept(self.state_address, offset, block)
            if accepted:
                self.last_progress = perf_counter()
            return accepted
        self.in_flight.discard(offset)
        if offset in self.received:
            return False
        size = len(block)
        if offset & (BLOCK_SIZE - 1) or offset + size > self.state.size:
            raise ValueError("block outside piece layout")
        self.data[offset:offset + size] = block
        self.received.add(offset)
        self.state.received_bytes += size
        self.last_progress = perf_counter()
        return True


_NATIVE_POOL: dict[int, list[NativePieceBuffer]] = {}
_NATIVE_POOL_BYTES = 0
_NATIVE_POOL_MAX_BYTES = 32 * 1024 * 1024
_NATIVE_POOL_MAX_PER_SIZE = 16


def PieceBuffer(size):
    """A piece assembly: native-capable when the Zig core is active."""
    global _NATIVE_POOL_BYTES
    if not native.active():
        return PyPieceBuffer(size)
    bucket = _NATIVE_POOL.get(size)
    if bucket:
        buf = bucket.pop()
        _NATIVE_POOL_BYTES -= size
        buf.reset()
        return buf
    return NativePieceBuffer(size)


def recycle_piece_buffer(buf) -> None:
    """Return an unreferenced NativePieceBuffer to the bounded free list."""
    global _NATIVE_POOL_BYTES
    if not isinstance(buf, NativePieceBuffer) or buf.owners:
        return
    size = buf.state.size
    if size <= 0 or size > 4 * 1024 * 1024:
        return
    if _NATIVE_POOL_BYTES + size > _NATIVE_POOL_MAX_BYTES:
        return
    bucket = _NATIVE_POOL.setdefault(size, [])
    if len(bucket) >= _NATIVE_POOL_MAX_PER_SIZE:
        return
    bucket.append(buf)
    _NATIVE_POOL_BYTES += size


_PIECE_HEADER = struct.Struct("!IBII")
_REQUEST_PREFIX = b"\x00\x00\x00\x0d\x06"
_REQUEST_BODY = struct.Struct("!III")
SERVE_WRITE_LIMIT = 256 * 1024  # stop answering from callbacks above this much queued output
SERVE_BUDGET = 64  # requests answered per Python serving callback


def message(kind: int, payload: bytes = b"") -> bytes:
    return struct.pack("!IB", 1 + len(payload), kind) + payload


def _check_hash_fields(root, base, index, length, proof_layers):
    if not isinstance(root, bytes) or len(root) != 32:
        raise ValueError("hash message requires a 32-byte pieces root")
    if type(base) is not int or base < 0 or type(index) is not int or index < 0:
        raise ValueError("invalid hash layer or index")
    if (type(length) is not int or length < 2 or length > MAX_HASH_LENGTH
            or length & (length - 1)):
        raise ValueError("hash length must be a power of two in 2..512")
    if index % length:
        raise ValueError("hash index must be a multiple of length")
    if type(proof_layers) is not int or not 0 <= proof_layers <= MAX_PROOF_LAYERS:
        raise ValueError("invalid hash proof layers")


def hash_request(root, base, index, length, proof_layers) -> bytes:
    """BEP 52 hash request payload (message 21)."""
    _check_hash_fields(root, base, index, length, proof_layers)
    return HASH_FIELDS.pack(root, base, index, length, proof_layers)


def parse_hash_request(payload):
    """Validated (root, base, index, length, proof layers) from a request or reject."""
    if len(payload) != HASH_FIELDS.size:
        raise ValueError("invalid hash request size")
    fields = HASH_FIELDS.unpack(payload)
    _check_hash_fields(*fields)
    return fields


def hash_reject(root, base, index, length, proof_layers) -> bytes:
    """BEP 52 hash reject payload (message 23); it repeats the request fields."""
    return hash_request(root, base, index, length, proof_layers)


def parse_hash_reject(payload):
    """Validated fields of a BEP 52 hash reject message."""
    return parse_hash_request(payload)


def _proof_count(length, proof_layers):
    """BEP 52 proof hashes: layers implied by the range are counted but omitted."""
    return max(0, proof_layers - (length.bit_length() - 1) + 1)


def hashes_message(root, base, index, length, proof_layers, hashes, proof) -> bytes:
    """BEP 52 hashes payload (message 22): request fields, hashes, then proof."""
    _check_hash_fields(root, base, index, length, proof_layers)
    hashes, proof = tuple(hashes), tuple(proof)
    if len(hashes) != length or any(len(value) != 32 for value in hashes):
        raise ValueError("hash response has the wrong number of hashes")
    if len(proof) != _proof_count(length, proof_layers) or any(len(value) != 32 for value in proof):
        raise ValueError("hash response has the wrong number of proof hashes")
    return HASH_FIELDS.pack(root, base, index, length, proof_layers) + b"".join(hashes) + b"".join(proof)


def parse_hashes(payload):
    """Validated (fields, hashes, proof) from a BEP 52 hashes message."""
    if len(payload) < HASH_FIELDS.size:
        raise ValueError("invalid hashes message")
    fields = HASH_FIELDS.unpack_from(payload)
    _check_hash_fields(*fields)
    _root, _base, _index, length, proof_layers = fields
    expected = HASH_FIELDS.size + length * 32 + _proof_count(length, proof_layers) * 32
    if len(payload) != expected:
        raise ValueError("invalid hashes message size")
    body = payload[HASH_FIELDS.size:]
    hashes = tuple(body[i:i + 32] for i in range(0, length * 32, 32))
    start = length * 32
    proof = tuple(body[start + i:start + i + 32]
                  for i in range(0, len(body) - start, 32))
    return fields, hashes, proof


class Peer:
    def __init__(self, reader, writer, torrent, metrics: Metrics, timeout: float, *,
                 pex=None, holepunch=None, upload_source=None, on_upload_interest=None):
        self.reader, self.writer = reader, writer
        self.torrent, self.metrics, self.timeout = torrent, metrics, timeout
        self.available_mask = 0
        self.allowed_fast_mask = 0
        self.suggested = set()
        self.fast_ext = False
        self.v2_ext = False
        self.remote_reqq = None
        self.choked = True
        self.peer_interested = False
        self.am_choking = True
        self.seen_message = False
        self._got_bitfield = False
        self.sent_bytes = 0
        self.received_bytes = 0
        self.pending = {}
        self.extensions = MetadataServer(torrent) if hasattr(torrent, "info_bytes") else None
        self.pex = pex
        self.holepunch = holepunch
        self.upload_source = upload_source
        # Verified source whose REQUESTs the native core may answer itself
        # while this peer is unchoked and interested (see _serve_step).
        self.serve_source = upload_source
        self._serve_store = None
        self.on_upload_interest = on_upload_interest
        self.handshake_done = False
        self.handshaken = False
        self.on_close = None  # called once with this Peer when close() starts
        self._advertised = set()
        self._rbuf = bytearray()
        self._rpos = 0
        self._fast_proto = reader if isinstance(reader, _FastTcpProtocol) else None
        self._full_mask = (1 << len(torrent.hashes)) - 1 if hasattr(torrent, "hashes") else 0
        self._nc = reader if native.lib is not None and isinstance(reader, native.NativeConnection) else None
        if self._nc is not None:
            hashes = getattr(torrent, "hashes", ())
            self._nc.set_frame_limit(max(MAX_EXTENDED + 1, MAX_HASH_MESSAGE, 1 + (len(hashes) + 7) // 8))
            self.pending = native.NativePending(self._nc)
        if upload_source is not None:
            self.enable_serving(upload_source)

    async def _ensure_buf(self, size: int):
        """Ensure at least `size` unread bytes sit in the active receive buffer.

        With a serving callback installed (native, or the seeder's fast
        protocol), the callback may consume REQUEST frames while this waits;
        it then returns early, possibly short of `size`, so the caller
        re-plans against the new head frame (receive() and read() loop). The
        timeout covers one wait; answered requests count as peer activity.
        """
        nc = self._nc
        if nc is not None:
            if nc.buffered < size:
                deadline = asyncio.get_running_loop().time() + self.timeout
                while nc.buffered < size:
                    if nc._exc is not None and not nc.buffered:
                        raise nc._exc
                    if nc._eof:
                        partial = nc.take(nc.buffered)
                        self.metrics.wire_received_bytes += len(partial)
                        self.received_bytes += len(partial)
                        raise asyncio.IncompleteReadError(partial, size)
                    epoch = nc.served_epoch
                    try:
                        async with asyncio.timeout_at(deadline):
                            await nc._wait_data(size)
                    except TimeoutError:
                        if nc.served_epoch == epoch:
                            raise
                    if nc.served_epoch != epoch:
                        break
            return None, 0
        fp = self._fast_proto
        if fp is not None:
            if len(fp._buf) - fp._pos < size:
                deadline = asyncio.get_running_loop().time() + self.timeout
                while len(fp._buf) - fp._pos < size:
                    if fp._exc is not None and fp._pos >= len(fp._buf):
                        raise fp._exc
                    if fp._eof:
                        partial = bytes(fp._buf[fp._pos:])
                        fp._buf.clear()
                        fp._pos = 0
                        self.metrics.wire_received_bytes += len(partial)
                        self.received_bytes += len(partial)
                        raise asyncio.IncompleteReadError(partial, size)
                    epoch = fp.served_epoch
                    try:
                        async with asyncio.timeout_at(deadline):
                            await fp._wait_data(size)
                    except TimeoutError:
                        if fp.served_epoch == epoch:
                            raise
                    if fp.served_epoch != epoch:
                        break
            return fp._buf, fp._pos
        buf = self._rbuf
        pos = self._rpos
        if len(buf) - pos < size:
            async with asyncio.timeout(self.timeout):
                while len(buf) - pos < size:
                    chunk = await self.reader.read(max(131072, size - (len(buf) - pos)))
                    if not chunk:
                        partial = bytes(buf[pos:])
                        buf.clear()
                        self._rpos = 0
                        self.metrics.wire_received_bytes += len(partial)
                        self.received_bytes += len(partial)
                        raise asyncio.IncompleteReadError(partial, size)
                    buf.extend(chunk)
        return buf, pos

    def _consume_buf(self, size: int) -> None:
        fp = self._fast_proto
        if fp is not None:
            fp._pos += size
            fp._compact()
        else:
            end = self._rpos + size
            if end == len(self._rbuf):
                self._rbuf.clear()
                self._rpos = 0
            elif end >= 65536:
                del self._rbuf[:end]
                self._rpos = 0
            else:
                self._rpos = end
        self.metrics.wire_received_bytes += size
        self.received_bytes += size

    @property
    def available(self) -> set[int]:
        return set(iter_mask_indices(self.available_mask))

    @property
    def allowed_fast(self) -> set[int]:
        return set(iter_mask_indices(self.allowed_fast_mask))

    def has_piece(self, index: int) -> bool:
        return bool(self.available_mask & (1 << index))

    def has_allowed_fast(self, index: int) -> bool:
        return bool(self.allowed_fast_mask & (1 << index))

    def requestable_mask(self) -> int:
        """Bitmask of pieces currently legal to request from this peer."""
        if not self.choked:
            return self.available_mask
        if self.allowed_fast_mask:
            return self.available_mask & self.allowed_fast_mask
        return 0

    def has_requestable(self, index: int) -> bool:
        return bool(self.requestable_mask() & (1 << index))

    def requestable(self):
        """Pieces currently legal to request from this peer (includes BEP 6 allowed-fast)."""
        return set(iter_mask_indices(self.requestable_mask()))

    async def set_choking(self, choke: bool):
        if self.am_choking == choke:
            return
        self.am_choking = choke
        await self.send(message(0 if choke else 1))
        self._sync_serve_auto()

    async def advertise_have(self, index: int):
        if self.advertise_have_nowait(index):
            await self.drain()

    def advertise_have_nowait(self, index: int, *, _frame=None, _checked=False) -> bool:
        """Queue a HAVE without a coroutine; True when the caller must await drain().

        Lets one verified piece fan out to every peer with plain writes instead
        of a task per peer; only connections under write backpressure wait.
        """
        if not _checked:
            if (not self.handshake_done or not self.seen_message
                    or self.writer.is_closing()
                    or (self.available_mask & (1 << index)) or index in self._advertised):
                return False
        elif index in self._advertised:
            return False
        self._advertised.add(index)
        return self.send_nowait(_HAVE_PACK(5, 4, index) if _frame is None else _frame)

    def send_nowait(self, data) -> bool:
        """The synchronous half of send(): queue `data` and count it.

        Returns True when the transport is over its high-water mark (or is a
        plain stream writer), so `await self.drain()` must follow, as in send().
        """
        nc = self._nc
        if nc is not None:
            nc.write(data)
            self.metrics.wire_sent_bytes += len(data)
            self.sent_bytes += len(data)
            return nc.write_paused
        fp = self._fast_proto
        if fp is not None:
            if fp._exc is not None:
                raise fp._exc
            if fp.transport is None or fp.transport.is_closing():
                raise ConnectionResetError("connection already closed")
            fp.transport.write(data)
            self.metrics.wire_sent_bytes += len(data)
            self.sent_bytes += len(data)
            return not fp._drain_event.is_set()
        if self.writer.is_closing():
            raise ConnectionResetError("connection already closed")
        self.writer.write(data)
        self.metrics.wire_sent_bytes += len(data)
        self.sent_bytes += len(data)
        return True

    async def drain(self):
        """Wait out write backpressure after send_nowait(), bounded like send()."""
        async with asyncio.timeout(self.timeout):
            if self._nc is not None:
                if self._nc.write_paused:
                    await self._nc.drain()
            elif self._fast_proto is not None:
                if not self._fast_proto._drain_event.is_set():
                    await self._fast_proto.drain()
            else:
                await self.writer.drain()

    async def read(self, size):
        if size == 0:
            return b""
        nc = self._nc
        if nc is not None:
            while nc.buffered < size:
                await self._ensure_buf(size)
            data = nc.take(size)
            self.metrics.wire_received_bytes += size
            self.received_bytes += size
            return data
        buf, pos = await self._ensure_buf(size)
        while len(buf) - pos < size:
            buf, pos = await self._ensure_buf(size)
        data = bytes(buf[pos:pos + size])
        self._consume_buf(size)
        return data

    async def send(self, data):
        # Writing to a dropped connection only makes asyncio log
        # "socket.send() raised exception." for every further write.
        if self.send_nowait(data):
            await self.drain()

    async def handshake(self, peer_id):
        v2 = getattr(self.torrent, "meta_version", 1) == 2
        await self.send(PROTOCOL + reserved(v2) + self.torrent.info_hash + peer_id)
        reply = await self.read(68)
        if reply[:20] != PROTOCOL or reply[28:48] != self.torrent.info_hash:
            raise ValueError("peer handshake does not match torrent")
        if reply[48:] == peer_id:
            raise ValueError("self connection")
        self.fast_ext = bool(reply[27] & 0x04)
        self.v2_ext = bool(reply[27] & 0x10)
        if reply[25] & 0x10:
            await self.send(extension_handshake(
                self.extensions.info, pex=self.pex is not None,
                holepunch=self.holepunch is not None))
        await self.send(message(2))
        self.handshake_done = True

    async def adopt_handshaken(self, *, fast_ext: bool, remote_ext: bool,
                               remote_id: int | None = None,
                               remote_reqq: int | None = None,
                               early_frames=()):
        """Adopt a TCP/uTP connection that already completed BT handshake during magnet resolution."""
        self.fast_ext = bool(fast_ext)
        if self.extensions is not None and remote_id is not None:
            self.extensions.remote_id = remote_id
        if remote_reqq is not None:
            self.remote_reqq = remote_reqq
        if remote_ext and (self.pex is not None or self.holepunch is not None
                           or (self.extensions is not None and self.extensions.info)):
            await self.send(extension_handshake(
                self.extensions.info if self.extensions is not None else b"",
                pex=self.pex is not None,
                holepunch=self.holepunch is not None))
        await self.send(message(2))
        self.handshake_done = True
        for kind, payload in early_frames:
            await self._apply_control_frame(kind, payload)

    async def _apply_control_frame(self, kind: int, payload: bytes):
        """Apply one non-extended control/bitfield/fast frame (used by receive and warm handoff)."""
        if kind in (0, 1, 2, 3):
            if payload:
                raise ValueError("invalid control message")
            if kind in (0, 1):
                self.choked = kind == 0
            elif kind == 2:
                self.peer_interested = True
                if self.on_upload_interest is not None:
                    self.on_upload_interest()
                self._sync_serve_auto()
            else:
                self.peer_interested = False
                self._sync_serve_auto()
            self.seen_message = True
        elif kind == 4:
            if len(payload) != 4:
                raise ValueError("invalid have message")
            index = struct.unpack("!I", payload)[0]
            self.torrent.piece_size(index)
            self.available_mask |= 1 << index
            self.seen_message = True
        elif kind == 5:
            count = len(self.torrent.hashes)
            if self._got_bitfield or self.seen_message or len(payload) != (count + 7) // 8:
                raise ValueError("invalid bitfield")
            if count % 8 and payload[-1] & ((1 << (8 - count % 8)) - 1):
                raise ValueError("nonzero spare bitfield bits")
            self._got_bitfield = True
            self.available_mask = int.from_bytes(payload.translate(_BIT_REVERSE), "little")
            await self._offer_missing_pieces()
            self.seen_message = True
        elif kind in (13, 14, 15, 17) and self.fast_ext:
            if kind == 13 and len(payload) == 4:
                index = struct.unpack("!I", payload)[0]
                self.torrent.piece_size(index)
                if len(self.suggested) < MAX_FAST_PIECES:
                    self.suggested.add(index)
            elif kind == 14 and not payload and not self._got_bitfield and not self.seen_message:
                self._got_bitfield = True
                self.available_mask = self._full_mask
                self.seen_message = True
            elif kind == 15 and not payload and not self._got_bitfield and not self.seen_message:
                self._got_bitfield = True
                self.available_mask = 0
                await self._offer_missing_pieces()
                self.seen_message = True
            elif kind == 17 and len(payload) == 4:
                index = struct.unpack("!I", payload)[0]
                self.torrent.piece_size(index)
                bit = 1 << index
                if not (self.allowed_fast_mask & bit) and self.allowed_fast_mask.bit_count() < MAX_FAST_PIECES:
                    self.allowed_fast_mask |= bit

    async def receive(self):
        nc = self._nc
        if nc is not None:
            # One native call per complete frame; the limit was set in __init__.
            try:
                while (size := nc.frame_len()) < 0:
                    await self._ensure_buf(nc.need())
            finally:
                if self.serve_source is not None:
                    self._flush_serve_auto_stats()
            if size == 13 and self.serve_source is not None and not self.am_choking and self.peer_interested:
                if await self._serve_head():
                    # Answered REQUESTs only. Return like a keep-alive so the
                    # caller re-plans: the next frame may be a PIECE that its
                    # own fast path must parse.
                    return None, b""
            data = nc.take_frame(size)
            self.metrics.wire_received_bytes += 4 + size
            self.received_bytes += 4 + size
            if size == 0:
                return None, b""
        elif (fp := self._fast_proto) is not None:
            # Consume only whole frames so the head of the buffer is always a
            # frame boundary (the seeder's serving callback relies on it).
            limit = max(MAX_EXTENDED + 1, MAX_HASH_MESSAGE, 1 + (len(self.torrent.hashes) + 7) // 8)
            while True:
                buf, pos = fp._buf, fp._pos
                avail = len(buf) - pos
                if avail >= 4:
                    size = _UNPACK_U32(buf, pos)[0]
                    if size > limit:
                        raise ValueError("oversized peer message")
                    if avail >= 4 + size:
                        if (size == 13 and fp.on_data is not None and buf[pos + 4] == 6
                                and not self.am_choking and self.peer_interested):
                            if await self._serve_head():
                                return None, b""  # as in the native branch above
                        break
                    await self._ensure_buf(4 + size)
                else:
                    await self._ensure_buf(4)
            data = bytes(buf[pos + 4:pos + 4 + size])
            self._consume_buf(4 + size)
            if size == 0:
                return None, b""
        else:
            size = struct.unpack("!I", await self.read(4))[0]
            limit = max(MAX_EXTENDED + 1, MAX_HASH_MESSAGE, 1 + (len(self.torrent.hashes) + 7) // 8)
            if size > limit:
                raise ValueError("oversized peer message")
            if size == 0:
                return None, b""
            data = await self.read(size)
        kind, payload = data[0], data[1:]
        if kind == 20:
            response = self.extensions.receive(payload)
            if self.extensions.remote_reqq is not None:
                self.remote_reqq = self.extensions.remote_reqq
            if response is not None:
                await self.send(response)
            if self.pex is not None:
                if payload[0] == 0:
                    self.pex.negotiate(payload[1:], self.extensions.remote_id)
                    await self.pex_update()
                elif payload[0] == 2:
                    self.metrics.pex_received_bytes += size + 4
                    self.metrics.pex_messages_received += 1
                    self.pex.receive(payload[1:])
            if self.holepunch is not None:
                if payload[0] == 0:
                    reserved = tuple(x for x in (
                        self.extensions.remote_id if self.extensions is not None else 0,
                        self.pex.remote_id if self.pex is not None else 0,
                    ) if x)
                    self.holepunch.negotiate(payload[1:], reserved)
                elif payload[0] == 3:
                    try:
                        hp_reply = self.holepunch.receive(payload[1:])
                    except ValueError:
                        hp_reply = None
                    if hp_reply is not None:
                        await self.send(hp_reply)
            return kind, payload  # Extension handshake may precede the bitfield.
        if kind == 7 and len(payload) >= 8:
            self.metrics.payload_received_bytes += len(payload) - 8
        if kind in (0, 1, 2, 3):
            if payload:
                raise ValueError("invalid control message")
            if kind in (0, 1):
                self.choked = kind == 0
            elif kind == 2:
                self.peer_interested = True
                if self.on_upload_interest is not None:
                    self.on_upload_interest()
                self._sync_serve_auto()
            else:
                self.peer_interested = False
                self._sync_serve_auto()
        elif kind == 4:
            if len(payload) != 4:
                raise ValueError("invalid have message")
            index = struct.unpack("!I", payload)[0]
            self.torrent.piece_size(index)
            self.available_mask |= 1 << index
        elif kind == 5:
            count = len(self.torrent.hashes)
            if self._got_bitfield or self.seen_message or len(payload) != (count + 7) // 8:
                raise ValueError("invalid bitfield")
            if count % 8 and payload[-1] & ((1 << (8 - count % 8)) - 1):
                raise ValueError("nonzero spare bitfield bits")
            self._got_bitfield = True
            self.available_mask = int.from_bytes(payload.translate(_BIT_REVERSE), "little")
            await self._offer_missing_pieces()
        elif kind == 6 and self.upload_source is not None:
            if len(payload) != 12:
                raise ValueError("invalid request message")
            index, offset, length = struct.unpack("!III", payload)
            if (not self.am_choking and self.peer_interested
                    and 0 < length <= BLOCK_SIZE and index in self.upload_source.verified
                    and offset >= 0 and offset + length <= self.torrent.piece_size(index)):
                sent = await self.send_block(self.upload_source, index, offset, length)
                self.metrics.uploaded_bytes += sent  # after the await: no lost updates
            elif self.fast_ext:
                await self.send(message(16, payload))
        elif kind in (13, 14, 15, 16, 17):
            if not self.fast_ext:
                raise ValueError("BEP 6 fast message from peer without fast extension")
            if kind == 13:  # SUGGEST_PIECE
                if len(payload) != 4:
                    raise ValueError("invalid suggest piece message")
                index = struct.unpack("!I", payload)[0]
                self.torrent.piece_size(index)
                if len(self.suggested) < MAX_FAST_PIECES:
                    self.suggested.add(index)
                return kind, payload
            if kind == 14:  # HAVE_ALL
                if payload or self._got_bitfield or self.seen_message:
                    raise ValueError("invalid have_all message")
                self._got_bitfield = True
                self.available_mask = self._full_mask
            elif kind == 15:  # HAVE_NONE
                if payload or self._got_bitfield or self.seen_message:
                    raise ValueError("invalid have_none message")
                self._got_bitfield = True
                self.available_mask = 0
                await self._offer_missing_pieces()
            elif kind == 16:  # REJECT_REQUEST
                if len(payload) != 12:
                    raise ValueError("invalid reject request message")
            elif kind == 17:  # ALLOWED_FAST
                if len(payload) != 4:
                    raise ValueError("invalid allowed_fast message")
                index = struct.unpack("!I", payload)[0]
                self.torrent.piece_size(index)
                bit = 1 << index
                if not (self.allowed_fast_mask & bit) and self.allowed_fast_mask.bit_count() < MAX_FAST_PIECES:
                    self.allowed_fast_mask |= bit
                return kind, payload
        elif kind in (21, 22, 23):
            # BEP 52 hash exchange: the caller that sent a request validates
            # the response fields against it.
            return kind, payload
        elif kind not in (6, 7, 8):
            raise ValueError("unsupported peer message")
        self.seen_message = True
        return kind, payload

    def _serve_step(self) -> tuple[bool, int]:
        """Answer the REQUEST frames at the head of the native receive buffer.

        Applies only while serve_source is set and this peer is unchoked and
        interested. The core serves well-formed requests for pieces this
        connection has confirmed are in serve_source.verified, straight from
        the native store; any other frame is left for receive(). Returns
        (consumed anything, native SERVE_* status).
        """
        source = self.serve_source
        if source is None or self.am_choking or not self.peer_interested:
            return False, native.SERVE_STOP
        nc = self._nc
        if nc.encrypted:
            # Measured ~10% slower than per-request send_block on MSE/PE
            # connections (README, upload serving), so receive() answers them.
            return False, native.SERVE_STOP
        store = getattr(source, "native_store", None)
        if store is None or (self._serve_store is not None and self._serve_store is not store):
            return False, native.SERVE_STOP
        if self._serve_store is None:
            self._serve_store = store
            if len(source.verified) == store.npieces:
                nc.serve_allow(store)
        metrics = self.metrics
        served = False
        while True:
            status, consumed, blocks, payload, index = nc.serve(store)
            if consumed:
                served = True
                self.seen_message = True
                metrics.wire_received_bytes += consumed
                self.received_bytes += consumed
                sent = 13 * blocks + payload
                metrics.wire_sent_bytes += sent
                self.sent_bytes += sent
                metrics.uploaded_bytes += payload
            if status != native.SERVE_UNKNOWN_PIECE or index not in source.verified:
                return served, status  # an unverified piece goes to receive() to reject
            nc.serve_allow(store, index)

    def _on_native_data(self) -> bool:
        """Native readable callback: answer new REQUESTs without waking a task."""
        return self._serve_step()[0]

    def _on_fast_data(self) -> bool:
        """Fast-protocol data callback: answer new REQUESTs without waking a task."""
        return self._serve_step_py()[0]

    def _flush_serve_auto_stats(self) -> None:
        """Harvest bytes served directly on the Zig reactor thread into Python metrics."""
        nc = self._nc
        if nc is None:
            return
        try:
            consumed, blocks, payload, _queued = nc.drain_serve_auto()
        except Exception:
            return
        if consumed:
            self.seen_message = True
            self.metrics.wire_received_bytes += consumed
            self.received_bytes += consumed
            sent = 13 * blocks + payload
            self.metrics.wire_sent_bytes += sent
            self.sent_bytes += sent
            self.metrics.uploaded_bytes += payload

    def _sync_serve_auto(self) -> None:
        """Enable GIL-free reactor auto-serve when unchoked, interested, plaintext, and backed by NativeStore."""
        nc = self._nc
        if nc is None:
            return
        source = self.serve_source
        if source is not None and not self.am_choking and self.peer_interested and not nc.encrypted:
            store = getattr(source, "native_store", None)
            if store is not None and store.handle:
                if self._serve_store is None:
                    self._serve_store = store
                    if len(source.verified) == store.npieces:
                        nc.serve_allow(store)
                if self._serve_store is store:
                    nc.set_serve_auto(True, store, SERVE_WRITE_LIMIT)
                    return
        nc.set_serve_auto(False)
        self._flush_serve_auto_stats()

    def enable_serving(self, source):
        """Let this connection answer REQUESTs for `source` from its data callback.

        Requests are still only answered while the peer is unchoked and
        interested, and only for pieces in source.verified. The pure-Python
        fast protocol gets the same callback; callers must then consume only
        whole frames from the receive buffer (receive() does).
        """
        self.serve_source = source
        if self._nc is not None:
            self._nc.on_data = self._on_native_data
            self._sync_serve_auto()
        elif self._fast_proto is not None:
            self._fast_proto.on_data = self._on_fast_data

    def _serve_step_py(self) -> tuple[bool, int]:
        """_serve_step for the pure-Python fast protocol: one joined write.

        Same rules and statuses as the native core's serve(); the write
        limit is checked against the transport's buffer before each block.
        """
        source = self.serve_source
        fp = self._fast_proto
        if source is None or self.am_choking or not self.peer_interested:
            return False, native.SERVE_STOP
        transport = fp.transport
        if transport is None or transport.is_closing():
            return False, native.SERVE_STOP
        buf, pos = fp._buf, fp._pos
        start, end = pos, len(buf)
        room = SERVE_WRITE_LIMIT - transport.get_write_buffer_size()
        verified, piece_size = source.verified, self.torrent.piece_size
        parts = []
        payload = 0
        status = native.SERVE_BUDGET
        while len(parts) < 2 * SERVE_BUDGET:
            if room < 0:
                status = native.SERVE_FULL
                break
            if end - pos < 4 or end - pos < _frame_need(buf, pos):
                status = native.SERVE_NEED_DATA
                break
            if buf[pos:pos + 5] != _REQUEST_PREFIX:
                status = native.SERVE_STOP
                break
            index, offset, length = _REQUEST_BODY.unpack_from(buf, pos + 5)
            if index not in verified or not 0 < length <= BLOCK_SIZE or offset + length > piece_size(index):
                status = native.SERVE_STOP
                break  # receive() rejects, ignores, or fails the connection
            try:
                block = source.read(index, offset, length)
            except (OSError, ValueError):
                status = native.SERVE_STOP
                break  # receive() meets the same request and reports the error
            parts.append(_PIECE_HEADER.pack(9 + length, 7, index, offset))
            parts.append(block)
            payload += length
            room -= 13 + length
            pos += 17
        if not parts:
            return False, status
        consumed = pos - start
        fp._pos = pos
        fp._compact()
        data = b"".join(parts)
        transport.write(data)
        metrics = self.metrics
        self.seen_message = True
        metrics.wire_received_bytes += consumed
        self.received_bytes += consumed
        metrics.wire_sent_bytes += len(data)
        self.sent_bytes += len(data)
        metrics.uploaded_bytes += payload
        return True, status

    async def _serve_head(self) -> bool:
        """Serve until the head frame needs receive(); waits out back-pressure."""
        writer = self._nc if self._nc is not None else self._fast_proto
        step_fn = self._serve_step if self._nc is not None else self._serve_step_py
        served = False
        while True:
            step, status = step_fn()
            served |= step
            if status == native.SERVE_FULL:
                async with asyncio.timeout(self.timeout):
                    await writer.drain()
            elif status == native.SERVE_BUDGET:
                await asyncio.sleep(0)  # let other connections run
            else:
                return served

    async def _offer_missing_pieces(self):
        if (self.upload_source is not None and self.upload_source.verified
                and self.available_mask != self._full_mask):
            avail = self.available_mask
            offer = sorted(idx for idx in self.upload_source.verified
                           if not (avail & (1 << idx)) and idx not in self._advertised)
            if offer:
                # Only advertise pieces this peer lacks; zero overhead against full seeds.
                for idx in offer[:32]:
                    self._advertised.add(idx)
                    await self.send(message(4, struct.pack("!I", idx)))

    async def pex_update(self):
        if self.pex is not None:
            data = self.pex.outgoing()
            if data is not None:
                self.metrics.pex_sent_bytes += len(data)
                self.metrics.pex_messages_sent += 1
                await self.send(data)

    async def ready(self):
        while not self.requestable_mask():
            await self.receive()

    async def send_block(self, source, index, offset, length):
        """Send one PIECE message from a verified source; returns payload bytes.

        With a native connection and a native store the block goes from disk
        to the socket buffer without a Python bytes object.
        """
        nc = self._nc
        store = getattr(source, "native_store", None)
        if nc is not None and store is not None:
            if (index not in source.verified or offset < 0 or not 0 < length <= BLOCK_SIZE
                    or offset + length > self.torrent.piece_size(index)):
                raise ValueError("invalid or unavailable block")
            sent = nc.send_block(store, index, offset, length,
                                 index * self.torrent.piece_length + offset)
            self.metrics.wire_sent_bytes += sent
            self.sent_bytes += sent
            if nc.write_paused:
                async with asyncio.timeout(self.timeout):
                    await nc.drain()
            return length
        block = source.read(index, offset, length)
        await self.send(message(7, struct.pack("!II", index, offset) + block))
        return len(block)

    async def send_blocks(self, source, requests):
        """Send PIECE messages for several (index, offset, length) requests.

        Natively each block is queued from the store and flushed together;
        otherwise the messages are joined into one write and one drain check.
        Returns the payload bytes sent.
        """
        nc = self._nc
        if nc is not None and getattr(source, "native_store", None) is not None:
            total = 0
            for index, offset, length in requests:
                total += await self.send_block(source, index, offset, length)
            return total
        parts = []
        total = 0
        for index, offset, length in requests:
            block = source.read(index, offset, length)
            parts.append(_PIECE_HEADER.pack(9 + len(block), 7, index, offset))
            parts.append(block)
            total += len(block)
        await self.send(b"".join(parts))
        return total

    def cancel_block(self, index, offset):
        nc = self._nc
        if nc is not None:
            if nc.is_closing():
                return
            try:
                sent = nc.cancel(index, offset)
            except OSError:
                return
            if sent:
                self.metrics.wire_sent_bytes += sent
                self.sent_bytes += sent
                self.metrics.cancel_requests += 1
            return
        length = self.pending.get((index, offset))
        if length is None or self.writer.is_closing():
            return  # nothing to cancel on a dropped connection
        data = message(8, struct.pack("!III", index, offset, length))
        self.writer.write(data)
        self.metrics.wire_sent_bytes += len(data)
        self.sent_bytes += len(data)
        self.metrics.cancel_requests += 1

    async def download_piece(self, index, pipeline, on_block=None, *, buffer=None,
                             on_data=None, endgame=False, stall_delay=None):
        """Fetch the missing blocks of one piece into buffer.

        An endgame helper (endgame=True with a stall_delay) first probes with
        only the tail block, which an in-order owner would deliver last. It
        races the remaining blocks only if the whole piece then makes no
        progress for stall_delay. A short pause from a live owner therefore
        costs one duplicate block instead of the entire piece.
        """
        buffer = buffer or PieceBuffer(self.torrent.piece_size(index))
        blocks = buffer.blocks[::-1] if endgame else buffer.blocks
        probing = endgame and stall_delay is not None
        probe_sent = False
        cursor = 0
        try:
            while buffer.missing_bytes:
                if probing and probe_sent and not self.pending:
                    if len(buffer.owners) <= 1:
                        # The original owner disconnected or abandoned the piece;
                        # finish the remaining blocks immediately at full pipeline.
                        probing = False
                    else:
                        wait = stall_delay - (perf_counter() - buffer.last_progress)
                        if wait > 0:
                            await asyncio.sleep(min(wait, 0.1))
                            continue
                        probing = False
                limit = 0 if probing and probe_sent else (1 if probing else pipeline)
                can_request = not self.choked or bool(self.allowed_fast_mask & (1 << index))
                batch = bytearray()
                while can_request and cursor < len(blocks) and len(self.pending) < limit:
                    offset, length = blocks[cursor]
                    cursor += 1
                    # Check again just before asking: another owner may have
                    # delivered this block while we waited.
                    if offset in buffer.received:
                        continue
                    probe_sent = True
                    self.pending[index, offset] = length
                    buffer.in_flight.add(offset)
                    if endgame:
                        self.metrics.endgame_requested_bytes += length
                    batch.extend(_PACK_REQ_FRAME(13, 6, index, offset, length))
                if batch:
                    await self.send(bytes(batch))
                kind, payload = await self.receive()
                if kind == 0 and not (self.allowed_fast_mask & (1 << index)):
                    raise ConnectionError("peer choked during piece transfer")
                if kind == 16:
                    r_piece, r_offset, r_len = struct.unpack("!III", payload)
                    if self.pending.get((r_piece, r_offset)) == r_len:
                        del self.pending[r_piece, r_offset]
                        if r_piece == index:
                            buffer.in_flight.discard(r_offset)
                            if r_offset not in buffer.received:
                                raise ConnectionError("peer rejected block request")
                    continue
                if kind == 7:
                    if len(payload) < 8:
                        raise ValueError("truncated piece message")
                    piece, offset = struct.unpack("!II", payload[:8])
                    block = payload[8:]
                    if piece != index or len(block) != self.pending.get((piece, offset)):
                        raise ValueError("unsolicited or incorrectly sized block")
                    del self.pending[piece, offset]
                    if buffer.accept(offset, block):
                        if on_block is not None:
                            on_block(buffer.received_bytes)
                        if on_data is not None:
                            on_data(offset)
                    elif buffer.raced:
                        self.metrics.endgame_duplicate_bytes += len(block)
            return bytes(buffer.data)
        finally:
            # Late replies remain legal only on this attempt. The client closes
            # interrupted/raced connections before reusing the peer address.
            try:
                for piece, offset in tuple(self.pending):
                    if piece == index:
                        buffer.in_flight.discard(offset)
                    self.cancel_block(piece, offset)
                if self.pending:
                    async with asyncio.timeout(min(self.timeout, 0.25)):
                        await self.writer.drain()
            except (OSError, asyncio.TimeoutError):
                pass
            self.pending.clear()

    async def download_stream(self, claim, window, on_piece, *, on_block=None, on_data=None,
                              on_telemetry=None, on_link_stats=None, on_release=None,
                              max_pieces=3, dl_limiter=None):
        """Fetch pieces back to back on one connection without draining its queue.

        claim() returns (index, PieceBuffer) or (index, PieceBuffer, steal_from_back)
        for a further piece, or None to stop taking new work. When steal_from_back is
        True, this peer co-downloads unrequested blocks in reverse order (skipping
        blocks already received or in_flight) with zero duplicate payload bytes.
        on_piece(index, data) is awaited for each completed piece; raising from it
        ends the stream. window() is read again before each request.
        """
        if self._nc is not None:
            return await self._download_stream_native(
                claim, window, on_piece, on_block=on_block, on_data=on_data,
                on_telemetry=on_telemetry, on_link_stats=on_link_stats,
                on_release=on_release, max_pieces=max_pieces, dl_limiter=dl_limiter)
        hand = []  # [index, buffer, next block cursor, steal_from_back], in claim order
        hand_by_index = {}  # index -> entry for O(1) piece lookup
        sent_at = {}  # (index, offset) -> perf_counter() when request was queued
        exhausted = False
        cached_cap = None
        cap_checked_at = 0.0
        frame_limit = max(MAX_EXTENDED + 1, MAX_HASH_MESSAGE, 1 + (len(self.torrent.hashes) + 7) // 8)
        try:
            while True:
                # Reconcile finished/co-owned entries: if a peer finished scanning
                # a shared piece and has no pending blocks left on it, either recover
                # orphaned unrequested blocks (if the other owner left) or release it.
                for e in tuple(hand):
                    e_idx, e_buf, e_pos, _ = e
                    if e_pos >= len(e_buf.blocks) and not any(k[0] == e_idx for k in self.pending):
                        if not e_buf.missing_bytes:
                            hand.remove(e)
                            hand_by_index.pop(e_idx, None)
                            if on_release is not None:
                                on_release(e_idx)
                        elif len(e_buf.owners) <= 1 or e_buf.unrequested_count > 0:
                            e[2] = 0
                        else:
                            hand.remove(e)
                            hand_by_index.pop(e_idx, None)
                            if on_release is not None:
                                on_release(e_idx)

                limit = window()
                # Pipeline refill hysteresis: when limit >= 4 and > 75% of the pipeline
                # is still in flight, wait until at least 2 (or 25%) slots free up so we
                # send one coalesced multi-REQUEST TCP packet instead of 1 syscall/block.
                need_refill = (not self.pending or limit < 4
                               or len(self.pending) <= limit - max(2, limit // 4))
                batch = bytearray()
                now_req = perf_counter() if (need_refill and on_telemetry is not None) else 0.0
                while need_refill and len(self.pending) < limit:
                    entry = next(
                        (e for e in hand if e[2] < len(e[1].blocks)
                         and (not self.choked or bool(self.allowed_fast_mask & (1 << e[0])))),
                        None,
                    )
                    if entry is None:
                        if exhausted or (self.choked and not self.allowed_fast_mask):
                            break
                        if callable(max_pieces):
                            now_cap = perf_counter()
                            if cached_cap is None or now_cap - cap_checked_at >= 0.5:
                                cached_cap = max_pieces()
                                cap_checked_at = now_cap
                            piece_cap = cached_cap
                        else:
                            piece_cap = max_pieces
                        if len(hand) >= piece_cap:
                            break
                        claimed = claim()
                        if claimed is None:
                            exhausted = True
                            break
                        steal = bool(claimed[2]) if len(claimed) > 2 else False
                        new_entry = [claimed[0], claimed[1], 0, steal]
                        hand.append(new_entry)
                        hand_by_index[claimed[0]] = new_entry
                        continue
                    index, buffer, position, steal = entry
                    blocks = buffer.blocks
                    offset, length = blocks[len(blocks) - 1 - position] if steal else blocks[position]
                    entry[2] += 1
                    if offset in buffer.received or ((steal or buffer.raced) and offset in buffer.in_flight):
                        continue
                    self.pending[index, offset] = length
                    buffer.in_flight.add(offset)
                    if on_telemetry is not None:
                        sent_at[index, offset] = now_req
                    batch.extend(_PACK_REQ_FRAME(13, 6, index, offset, length))
                if batch:
                    await self.send(bytes(batch))
                # If a stolen piece had all remaining blocks claimed before we sent
                # anything, drop it cleanly so we don't block with zero pending requests.
                if not self.pending and hand:
                    progressed = False
                    for e in tuple(hand):
                        e_idx, e_buf, e_pos, _ = e
                        if e_pos >= len(e_buf.blocks):
                            if e_buf.missing_bytes and (len(e_buf.owners) <= 1 or e_buf.unrequested_count > 0):
                                e[2] = 0
                                progressed = True
                            else:
                                hand.remove(e)
                                hand_by_index.pop(e_idx, None)
                                if on_release is not None:
                                    on_release(e_idx)
                                progressed = True
                    if progressed:
                        continue
                if not hand:
                    return

                # Zero-copy fast path for PIECE (kind=7) frames straight into PieceBuffer.data.
                # Drain already-buffered PIECE frames in a burst (up to half the pipeline)
                # so the refill sends one coalesced TCP batch instead of 1 syscall per block.
                drain_budget = max(1, limit // 2)
                consumed = 0
                fp = self._fast_proto
                while True:
                    if fp is not None:
                        buf, pos = fp._buf, fp._pos
                    else:
                        buf, pos = self._rbuf, self._rpos
                    avail = len(buf) - pos
                    if avail < 4:
                        if consumed > 0:
                            break
                        # Re-read the head after any wait: a serving callback
                        # may have consumed REQUEST frames meanwhile.
                        await self._ensure_buf(4)
                        continue
                    size = _UNPACK_U32(buf, pos)[0]
                    if size > frame_limit:
                        raise ValueError("oversized peer message")
                    if size == 0:
                        self._consume_buf(4)
                        if consumed > 0:
                            break
                        continue
                    frame_len = 4 + size
                    if avail < frame_len:
                        if consumed > 0:
                            break
                        await self._ensure_buf(frame_len)
                        continue
                    kind = buf[pos + 4]
                    if kind != 7:
                        if consumed > 0:
                            break
                        kind, payload = await self.receive()
                        if kind == 0:
                            if any(not (self.allowed_fast_mask & (1 << e[0])) for e in hand):
                                raise ConnectionError("peer choked during piece transfer")
                        elif kind == 1:
                            exhausted = False
                        elif kind == 16:
                            r_piece, r_offset, r_len = struct.unpack("!III", payload)
                            if self.pending.get((r_piece, r_offset)) == r_len:
                                del self.pending[r_piece, r_offset]
                                sent_at.pop((r_piece, r_offset), None)
                                e_rej = hand_by_index.get(r_piece)
                                if e_rej is not None:
                                    e_rej[1].in_flight.discard(r_offset)
                                    if r_offset not in e_rej[1].received:
                                        raise ConnectionError("peer rejected block request")
                        break
                    if size < 9:
                        raise ValueError("truncated piece message")
                    piece, offset = _UNPACK_PIECE_HDR(buf, pos + 5)
                    blen = size - 9
                    if blen != self.pending.get((piece, offset)):
                        raise ValueError("unsolicited or incorrectly sized block")
                    del self.pending[piece, offset]
                    sent = sent_at.pop((piece, offset), None)
                    self.metrics.payload_received_bytes += blen
                    if dl_limiter is not None and dl_limiter.enabled:
                        await dl_limiter.acquire(blen)
                    self.seen_message = True
                    consumed += 1
                    entry = hand_by_index.get(piece)
                    if entry is None:  # another endgame owner already completed it
                        self._consume_buf(frame_len)
                        self.metrics.endgame_duplicate_bytes += blen
                        if consumed >= drain_budget:
                            break
                        continue
                    buffer = entry[1]
                    mv = memoryview(buf)[pos + 13:pos + frame_len]
                    try:
                        accepted = buffer.accept(offset, mv)
                    finally:
                        mv.release()
                    self._consume_buf(frame_len)
                    if accepted:
                        if on_telemetry is not None:
                            now = perf_counter()
                            rtt = max(1e-5, now - sent) if sent is not None else None
                            on_telemetry(piece, blen, rtt, len(self.pending), now)
                        if on_block is not None:
                            on_block(piece, blen)
                        if on_data is not None:
                            on_data(piece, offset)
                    elif buffer.raced:
                        self.metrics.endgame_duplicate_bytes += blen
                    if not buffer.missing_bytes:
                        hand.remove(entry)
                        hand_by_index.pop(piece, None)
                        cached_cap = None
                        for key in [k for k in self.pending if k[0] == piece]:
                            buffer.in_flight.discard(key[1])
                            self.cancel_block(*key)
                            del self.pending[key]
                            sent_at.pop(key, None)
                        # Freeze a snapshot only if another owner shares this buffer;
                        # otherwise hand the bytearray zero-copy to parallel SHA-1 / disk I/O.
                        await on_piece(piece, bytes(buffer.data) if buffer.raced else buffer.data)
                        if not hand:
                            break
                    if consumed >= drain_budget:
                        break
        finally:
            try:
                for piece, offset in tuple(self.pending):
                    e = hand_by_index.get(piece)
                    if e is not None:
                        e[1].in_flight.discard(offset)
                    self.cancel_block(piece, offset)
                if self.pending:
                    async with asyncio.timeout(min(self.timeout, 0.25)):
                        await self.writer.drain()
            except (OSError, asyncio.TimeoutError):
                pass
            self.pending.clear()
            sent_at.clear()

    async def _download_stream_native(self, claim, window, on_piece, *, on_block, on_data,
                                      on_telemetry, on_link_stats, on_release, max_pieces,
                                      dl_limiter=None):
        """download_stream() over the native pipeline; same decisions, same callbacks.

        Zig queues REQUESTs from the hand, validates PIECE frames against the
        request table, and copies blocks into the registered buffers. This loop
        claims pieces, consults the policy, and replays each accepted block to
        the callbacks in arrival order with the arguments download_stream()
        would have passed (including the in-flight count at that block).
        """
        nc = self._nc
        metrics = self.metrics
        hand = []  # [index, buffer, native slot, steal_from_back], in claim order
        hand_by_index = {}
        exhausted = False
        cached_cap = None
        cap_checked_at = 0.0
        telemetry = on_link_stats is not None or on_telemetry is not None
        allowed_synced = False
        nc.link_start()

        def drop(entry):
            hand.remove(entry)
            hand_by_index.pop(entry[0], None)
            nc.slot_remove(entry[2])
            if on_release is not None:
                on_release(entry[0])

        def account_sent(nbytes):
            if nbytes:
                metrics.wire_sent_bytes += nbytes
                self.sent_bytes += nbytes

        try:
            need_claim = True
            after_auto = False
            piece_cap = max_pieces if not callable(max_pieces) else 1
            while True:
                choked = self.choked
                if choked:
                    fast = self.allowed_fast_mask
                    for e in hand:
                        nc.slot_set_allowed(e[2], bool(fast & (1 << e[0])))
                    allowed_synced = True
                elif allowed_synced:
                    for e in hand:
                        nc.slot_set_allowed(e[2], True)
                    allowed_synced = False

                limit = window()
                if (need_claim or not hand) and not after_auto:
                    need_claim = False
                    for e in tuple(hand):
                        e_idx, e_buf, e_slot, _ = e
                        if nc.slot_pos(e_slot) >= len(e_buf.blocks) and not nc.pending_count_for(e_idx):
                            if not e_buf.missing_bytes:
                                drop(e)
                            elif len(e_buf.owners) <= 1 or e_buf.unrequested_count > 0:
                                nc.slot_set_pos(e_slot, 0)
                            else:
                                drop(e)
                    now_req = perf_counter() if telemetry else 0.0
                    queued = 0
                    while nc.pending_len() < limit:
                        added, status = nc.refill(limit, choked, now_req, telemetry)
                        queued += added
                        if status == 0:
                            break
                        if exhausted or (choked and not self.allowed_fast_mask):
                            break
                        if callable(max_pieces):
                            now_cap = perf_counter()
                            if cached_cap is None or now_cap - cap_checked_at >= 0.15:
                                cached_cap = max_pieces()
                                cap_checked_at = now_cap
                            piece_cap = cached_cap
                        else:
                            piece_cap = max_pieces
                        if len(hand) >= piece_cap:
                            break
                        claimed = claim()
                        if claimed is None:
                            exhausted = True
                            break
                        steal = bool(claimed[2]) if len(claimed) > 2 else False
                        if not isinstance(claimed[1], NativePieceBuffer):
                            raise TypeError("native connections need NativePieceBuffer pieces")
                        slot = nc.slot_add(claimed[0], claimed[1], steal)
                        if allowed_synced:
                            nc.slot_set_allowed(slot, bool(self.allowed_fast_mask & (1 << claimed[0])))
                        entry = [claimed[0], claimed[1], slot, steal]
                        hand.append(entry)
                        hand_by_index[claimed[0]] = entry
                    if queued:
                        account_sent(queued)
                        nc.kick()
                        if nc.write_paused:
                            async with asyncio.timeout(self.timeout):
                                await nc.drain()
                    if not nc.pending_len() and hand:
                        progressed = False
                        for e in tuple(hand):
                            if nc.slot_pos(e[2]) >= len(e[1].blocks):
                                if e[1].missing_bytes and (len(e[1].owners) <= 1 or e[1].unrequested_count > 0):
                                    nc.slot_set_pos(e[2], 0)
                                else:
                                    drop(e)
                                progressed = True
                        if progressed:
                            need_claim = True
                            continue
                    if not hand:
                        return

                after_auto = False
                drain_budget = max(32, limit)
                events, res = nc.step(limit, choked, perf_counter(), telemetry, drain_budget)
                if res.consumed_bytes:
                    metrics.wire_received_bytes += res.consumed_bytes
                    self.received_bytes += res.consumed_bytes
                if res.sent_bytes:
                    account_sent(res.sent_bytes)
                    if nc.write_paused:
                        async with asyncio.timeout(self.timeout):
                            await nc.drain()
                if res.refill_status == 1:
                    need_claim = True
                stats = res.stats
                n = len(events)
                if n or stats.blocks or stats.raced_bytes or stats.no_entry_bytes:
                    self.seen_message = True
                    batch_total = stats.bytes + stats.raced_bytes + stats.no_entry_bytes
                    metrics.payload_received_bytes += batch_total
                    metrics.endgame_duplicate_bytes += stats.raced_bytes + stats.no_entry_bytes
                    if dl_limiter is not None and dl_limiter.enabled and batch_total:
                        await dl_limiter.acquire(batch_total)
                    if stats.blocks:
                        now = perf_counter()
                        if on_link_stats is not None:
                            on_link_stats(stats, now)
                        if on_block is not None:
                            on_block(-1, stats.bytes)
                        if window() > limit:
                            need_claim = True
                    for piece, offset, blen, flags, _sent in events:
                        entry = hand_by_index.get(piece)
                        if entry is None:
                            continue
                        buffer = entry[1]
                        if (flags & native.EV_ACCEPTED) and buffer.raced and on_data is not None:
                            on_data(piece, offset)
                        if flags & native.EV_COMPLETE:
                            hand.remove(entry)
                            hand_by_index.pop(piece, None)
                            cbytes, ccount = nc.cancel_piece(piece)
                            nc.slot_remove(entry[2])
                            if ccount:
                                account_sent(cbytes)
                                metrics.cancel_requests += ccount
                                nc.kick()
                            # A one-piece cap is provisional: the first verified
                            # piece proves the peer is live, so let the next
                            # refill re-ask the policy instead of waiting out
                            # the 0.15 s cache (a large share of a WAN download).
                            if cached_cap == 1:
                                cached_cap = None
                            await on_piece(piece, bytes(buffer.data) if buffer.raced else buffer.data)
                            if not exhausted:
                                need_claim = True
                if not hand:
                    if exhausted:
                        return
                    need_claim = True
                    continue
                if stats.pending == 0:
                    need_claim = True
                if res.drain_status == native.DRAIN_NEED_DATA:
                    if need_claim and (window() > limit or (not exhausted and len(hand) < piece_cap)):
                        continue
                    can_auto = (
                        not choked and nc._reactor is not None
                        and not any(e[1].raced for e in hand)
                    )
                    if can_auto and not nc._eof and nc._exc is None:
                        if nc.buffered < res.need_bytes:
                            nc.set_auto_step(True, limit, False, telemetry, perf_counter())
                            try:
                                async with asyncio.timeout(self.timeout):
                                    await nc._wait_data(res.need_bytes)
                            finally:
                                nc.set_auto_step(False, 0, False, False, 0.0)
                            after_auto = True
                    else:
                        await self._ensure_buf(res.need_bytes)
                    continue
                if res.drain_status == native.DRAIN_NON_PIECE:
                    kind, payload = await self.receive()
                    if kind == 0:
                        if any(not (self.allowed_fast_mask & (1 << e[0])) for e in hand):
                            raise ConnectionError("peer choked during piece transfer")
                    elif kind == 1:
                        exhausted = False
                        need_claim = True
                    elif kind == 16:
                        r_piece, r_offset, r_len = struct.unpack("!III", payload)
                        if self.pending.get((r_piece, r_offset)) == r_len:
                            del self.pending[r_piece, r_offset]
                            e_rej = hand_by_index.get(r_piece)
                            if e_rej is not None:
                                e_rej[1].in_flight.discard(r_offset)
                                if r_offset not in e_rej[1].received:
                                    raise ConnectionError("peer rejected block request")
                    continue
        finally:
            nc.set_auto_step(False, 0, False, False, 0.0)
            try:
                # Flush any blocks/bytes that reactorAutoStep already drained
                # into LinkState before exit; otherwise the next link_start()
                # wipes batch_bytes and undercounts payload_received_bytes.
                _, f_res = nc.step(0, True, perf_counter(), False, 0)
                if f_res.consumed_bytes:
                    metrics.wire_received_bytes += f_res.consumed_bytes
                    self.received_bytes += f_res.consumed_bytes
                if f_res.sent_bytes:
                    account_sent(f_res.sent_bytes)
                f_stats = f_res.stats
                if f_stats.blocks or f_stats.raced_bytes or f_stats.no_entry_bytes:
                    metrics.payload_received_bytes += (
                        f_stats.bytes + f_stats.raced_bytes + f_stats.no_entry_bytes
                    )
                    metrics.endgame_duplicate_bytes += (
                        f_stats.raced_bytes + f_stats.no_entry_bytes
                    )
            except (OSError, ValueError, ConnectionError):
                pass
            try:
                had_pending = nc.pending_len() > 0
                cbytes, ccount = nc.cancel_all()  # also clears in-flight marks
                if ccount:
                    account_sent(cbytes)
                    metrics.cancel_requests += ccount
                    nc.kick()
                if had_pending:
                    async with asyncio.timeout(min(self.timeout, 0.25)):
                        await self.writer.drain()
            except (OSError, ValueError, asyncio.TimeoutError):
                pass
            nc.slot_clear_all()
            self.pending.clear()

    async def close(self):
        if self._nc is not None:
            self._nc.set_serve_auto(False)
            self._flush_serve_auto_stats()
        callback, self.on_close = self.on_close, None
        if callback is not None:
            callback(self)
        self.writer.close()
        try:
            async with asyncio.timeout(self.timeout):
                await self.writer.wait_closed()
        except (OSError, asyncio.TimeoutError):
            pass
