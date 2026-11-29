"""BEP 3/6 TCP messages with bounded zero-copy framing and byte accounting."""
import asyncio
import socket
import struct
from time import perf_counter

from .metrics import Metrics
from .extensions import MAX_EXTENDED, RESERVED, MetadataServer, handshake as extension_handshake

PROTOCOL = b"\x13BitTorrent protocol"
BLOCK_SIZE = 16 * 1024
MAX_FAST_PIECES = 64  # Bounded BEP 6 allowed-fast / suggest sets per peer.
_TCP_HIGH_WATER = 1024 * 1024
_TCP_LOW_WATER = 256 * 1024
_UNPACK_U32 = struct.Struct("!I").unpack_from
_UNPACK_PIECE_HDR = struct.Struct("!II").unpack_from
_PACK_REQ_FRAME = struct.Struct("!IBIII").pack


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

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        transport.set_write_buffer_limits(high=262144, low=65536)
        sock = transport.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 262144)
            except OSError:
                pass

    def _wake_reader(self) -> None:
        w = self._read_waiter
        if w is not None and not w.done():
            w.set_result(None)

    def data_received(self, data: bytes) -> None:
        self._buf.extend(data)
        if not self._paused_read and len(self._buf) - self._pos >= _TCP_HIGH_WATER:
            if self.transport is not None:
                self.transport.pause_reading()
                self._paused_read = True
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

    async def _wait_data(self) -> None:
        if self._eof:
            return
        w = self._loop.create_future()
        self._read_waiter = w
        try:
            await w
        finally:
            if self._read_waiter is w:
                self._read_waiter = None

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


async def open_fast_connection(host: str, port: int):
    """Open a TCP connection backed by push-based `_FastTcpProtocol`."""
    loop = asyncio.get_running_loop()
    _, proto = await loop.create_connection(lambda: _FastTcpProtocol(loop), host, port)
    return proto, proto


class PieceBuffer:
    """One bounded assembly shared by at most two endgame connections.

    All mutation runs on the event loop. Only client.py verifies and commits it.
    """
    def __init__(self, size):
        self.data = bytearray(size)
        self.blocks = tuple((offset, min(BLOCK_SIZE, size - offset))
                            for offset in range(0, size, BLOCK_SIZE))
        self.received = set()
        self.received_bytes = 0
        self.last_progress = perf_counter()  # when any owner last added a block
        self.owners = set()
        self.raced = False
        self.invalid = False

    @property
    def missing_bytes(self):
        return len(self.data) - self.received_bytes

    def accept(self, offset, block):
        if offset in self.received:
            return False
        self.data[offset:offset + len(block)] = block
        self.received.add(offset)
        self.received_bytes += len(block)
        self.last_progress = perf_counter()
        return True


def message(kind: int, payload: bytes = b"") -> bytes:
    return struct.pack("!IB", 1 + len(payload), kind) + payload


class Peer:
    def __init__(self, reader, writer, torrent, metrics: Metrics, timeout: float, *,
                 pex=None, upload_source=None, on_upload_interest=None):
        self.reader, self.writer = reader, writer
        self.torrent, self.metrics, self.timeout = torrent, metrics, timeout
        self.available = set()
        self.allowed_fast = set()
        self.suggested = set()
        self.fast_ext = False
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
        self.upload_source = upload_source
        self.on_upload_interest = on_upload_interest
        self.handshake_done = False
        self.handshaken = False
        self._advertised = set()
        self._rbuf = bytearray()
        self._rpos = 0
        self._fast_proto = reader if isinstance(reader, _FastTcpProtocol) else None

    async def _ensure_buf(self, size: int):
        """Ensure at least `size` unread bytes sit in the active receive buffer."""
        fp = self._fast_proto
        if fp is not None:
            if len(fp._buf) - fp._pos < size:
                async with asyncio.timeout(self.timeout):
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
                        await fp._wait_data()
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

    def requestable(self):
        """Pieces currently legal to request from this peer (includes BEP 6 allowed-fast)."""
        if not self.choked:
            return self.available
        if self.allowed_fast:
            return self.available & self.allowed_fast
        return set()

    async def set_choking(self, choke: bool):
        if self.am_choking == choke:
            return
        self.am_choking = choke
        await self.send(message(0 if choke else 1))

    async def advertise_have(self, index: int):
        if (not self.handshake_done or not self.seen_message
                or self.writer.is_closing()
                or index in self.available or index in self._advertised):
            return
        self._advertised.add(index)
        await self.send(message(4, struct.pack("!I", index)))

    async def read(self, size):
        if size == 0:
            return b""
        buf, pos = await self._ensure_buf(size)
        data = bytes(buf[pos:pos + size])
        self._consume_buf(size)
        return data

    async def send(self, data):
        # Writing to a dropped connection only makes asyncio log
        # "socket.send() raised exception." for every further write.
        fp = self._fast_proto
        if fp is not None:
            if fp._exc is not None:
                raise fp._exc
            if fp.transport is None or fp.transport.is_closing():
                raise ConnectionResetError("connection already closed")
            fp.transport.write(data)
            self.metrics.wire_sent_bytes += len(data)
            self.sent_bytes += len(data)
            if not fp._drain_event.is_set():
                async with asyncio.timeout(self.timeout):
                    await fp.drain()
            return
        if self.writer.is_closing():
            raise ConnectionResetError("connection already closed")
        self.writer.write(data)
        self.metrics.wire_sent_bytes += len(data)
        self.sent_bytes += len(data)
        async with asyncio.timeout(self.timeout):
            await self.writer.drain()

    async def handshake(self, peer_id):
        await self.send(PROTOCOL + RESERVED + self.torrent.info_hash + peer_id)
        reply = await self.read(68)
        if reply[:20] != PROTOCOL or reply[28:48] != self.torrent.info_hash:
            raise ValueError("peer handshake does not match torrent")
        if reply[48:] == peer_id:
            raise ValueError("self connection")
        self.fast_ext = bool(reply[27] & 0x04)
        if reply[25] & 0x10:
            await self.send(extension_handshake(self.extensions.info, pex=self.pex is not None))
        await self.send(message(2))
        self.handshake_done = True

    async def receive(self):
        size = struct.unpack("!I", await self.read(4))[0]
        limit = max(MAX_EXTENDED + 1, 1 + (len(self.torrent.hashes) + 7) // 8)
        if size > limit:
            raise ValueError("oversized peer message")
        if size == 0:
            return None, b""
        data = await self.read(size)
        kind, payload = data[0], data[1:]
        if kind == 20:
            response = self.extensions.receive(payload)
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
            else:
                self.peer_interested = False
        elif kind == 4:
            if len(payload) != 4:
                raise ValueError("invalid have message")
            index = struct.unpack("!I", payload)[0]
            self.torrent.piece_size(index)
            self.available.add(index)
        elif kind == 5:
            count = len(self.torrent.hashes)
            if self._got_bitfield or self.seen_message or len(payload) != (count + 7) // 8:
                raise ValueError("invalid bitfield")
            if count % 8 and payload[-1] & ((1 << (8 - count % 8)) - 1):
                raise ValueError("nonzero spare bitfield bits")
            self._got_bitfield = True
            self.available = {i for i in range(count) if payload[i // 8] & (128 >> (i % 8))}
            await self._offer_missing_pieces()
        elif kind == 6 and self.upload_source is not None:
            if len(payload) != 12:
                raise ValueError("invalid request message")
            index, offset, length = struct.unpack("!III", payload)
            if (not self.am_choking and self.peer_interested
                    and 0 < length <= BLOCK_SIZE and index in self.upload_source.verified
                    and offset >= 0 and offset + length <= self.torrent.piece_size(index)):
                block = self.upload_source.read(index, offset, length)
                await self.send(message(7, struct.pack("!II", index, offset) + block))
                self.metrics.uploaded_bytes += len(block)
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
                self.available = set(range(len(self.torrent.hashes)))
            elif kind == 15:  # HAVE_NONE
                if payload or self._got_bitfield or self.seen_message:
                    raise ValueError("invalid have_none message")
                self._got_bitfield = True
                self.available = set()
                await self._offer_missing_pieces()
            elif kind == 16:  # REJECT_REQUEST
                if len(payload) != 12:
                    raise ValueError("invalid reject request message")
            elif kind == 17:  # ALLOWED_FAST
                if len(payload) != 4:
                    raise ValueError("invalid allowed_fast message")
                index = struct.unpack("!I", payload)[0]
                self.torrent.piece_size(index)
                if len(self.allowed_fast) < MAX_FAST_PIECES:
                    self.allowed_fast.add(index)
                return kind, payload
        elif kind not in (6, 7, 8):
            raise ValueError("unsupported peer message")
        self.seen_message = True
        return kind, payload

    async def _offer_missing_pieces(self):
        if self.upload_source is not None and self.upload_source.verified:
            offer = sorted(self.upload_source.verified - self.available - self._advertised)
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
        while not self.requestable():
            await self.receive()

    def cancel_block(self, index, offset):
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
                    wait = stall_delay - (perf_counter() - buffer.last_progress)
                    if wait > 0:
                        await asyncio.sleep(wait)
                        continue
                    probing = False
                limit = 0 if probing and probe_sent else (1 if probing else pipeline)
                can_request = not self.choked or index in self.allowed_fast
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
                    if endgame:
                        self.metrics.endgame_requested_bytes += length
                    batch.extend(message(6, struct.pack("!III", index, offset, length)))
                if batch:
                    await self.send(bytes(batch))
                kind, payload = await self.receive()
                if kind == 0 and index not in self.allowed_fast:
                    raise ConnectionError("peer choked during piece transfer")
                if kind == 16:
                    r_piece, r_offset, r_len = struct.unpack("!III", payload)
                    if self.pending.get((r_piece, r_offset)) == r_len:
                        del self.pending[r_piece, r_offset]
                        if r_piece == index and r_offset not in buffer.received:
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
                    self.cancel_block(piece, offset)
                if self.pending:
                    async with asyncio.timeout(min(self.timeout, 0.25)):
                        await self.writer.drain()
            except (OSError, asyncio.TimeoutError):
                pass
            self.pending.clear()

    async def download_stream(self, claim, window, on_piece, *, on_block=None, on_data=None,
                              on_telemetry=None, max_pieces=3):
        """Fetch pieces back to back on one connection without draining its queue.

        claim() returns (index, PieceBuffer) for a further piece, or None to stop
        taking new work. It is called only when every block of the pieces in hand
        has been requested and window() still has room, so a new piece's requests
        overlap the previous piece's replies. At most max_pieces buffers are held
        (max_pieces may be an int or zero-argument callable).
        on_piece(index, data) is awaited for each completed piece; raising from it
        ends the stream. window() is read again before each request.
        """
        hand = []  # [index, buffer, next block position], in claim order
        hand_by_index = {}  # index -> entry for O(1) piece lookup
        sent_at = {}  # (index, offset) -> perf_counter() when request was queued
        exhausted = False
        cached_cap = None
        cap_checked_at = 0.0
        frame_limit = max(MAX_EXTENDED + 1, 1 + (len(self.torrent.hashes) + 7) // 8)
        try:
            while True:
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
                         and (not self.choked or e[0] in self.allowed_fast)),
                        None,
                    )
                    if entry is None:
                        if exhausted or (self.choked and not self.allowed_fast):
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
                        new_entry = [claimed[0], claimed[1], 0]
                        hand.append(new_entry)
                        hand_by_index[claimed[0]] = new_entry
                        continue
                    index, buffer, position = entry
                    offset, length = buffer.blocks[position]
                    entry[2] += 1
                    if offset in buffer.received:
                        continue
                    self.pending[index, offset] = length
                    if on_telemetry is not None:
                        sent_at[index, offset] = now_req
                    batch.extend(_PACK_REQ_FRAME(13, 6, index, offset, length))
                if batch:
                    await self.send(bytes(batch))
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
                        buf, pos = await self._ensure_buf(4)
                        avail = len(buf) - pos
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
                        buf, pos = await self._ensure_buf(frame_len)
                    kind = buf[pos + 4]
                    if kind != 7:
                        if consumed > 0:
                            break
                        kind, payload = await self.receive()
                        if kind == 0:
                            if any(e[0] not in self.allowed_fast for e in hand):
                                raise ConnectionError("peer choked during piece transfer")
                        elif kind == 1:
                            exhausted = False
                        elif kind == 16:
                            r_piece, r_offset, r_len = struct.unpack("!III", payload)
                            if self.pending.get((r_piece, r_offset)) == r_len:
                                del self.pending[r_piece, r_offset]
                                sent_at.pop((r_piece, r_offset), None)
                                e_rej = hand_by_index.get(r_piece)
                                if e_rej is not None and r_offset not in e_rej[1].received:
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
                            self.cancel_block(*key)
                            del self.pending[key]
                            sent_at.pop(key, None)
                        # Freeze a snapshot only if an endgame sibling shares this buffer;
                        # otherwise hand the bytearray zero-copy to parallel SHA-1 / disk I/O.
                        await on_piece(piece, bytes(buffer.data) if buffer.raced else buffer.data)
                        if not hand:
                            break
                    if consumed >= drain_budget:
                        break
        finally:
            try:
                for piece, offset in tuple(self.pending):
                    self.cancel_block(piece, offset)
                if self.pending:
                    async with asyncio.timeout(min(self.timeout, 0.25)):
                        await self.writer.drain()
            except (OSError, asyncio.TimeoutError):
                pass
            self.pending.clear()
            sent_at.clear()

    async def close(self):
        self.writer.close()
        try:
            async with asyncio.timeout(self.timeout):
                await self.writer.wait_closed()
        except (OSError, asyncio.TimeoutError):
            pass
