"""BEP 3 TCP messages with bounded reads and byte accounting."""
import asyncio
import struct
from time import perf_counter

from .metrics import Metrics
from .extensions import MAX_EXTENDED, RESERVED, MetadataServer, handshake as extension_handshake

PROTOCOL = b"\x13BitTorrent protocol"
BLOCK_SIZE = 16 * 1024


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
        self.choked = True
        self.peer_interested = False
        self.am_choking = True
        self.seen_message = False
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
        try:
            async with asyncio.timeout(self.timeout):
                data = await self.reader.readexactly(size)
        except asyncio.IncompleteReadError as error:
            self.metrics.wire_received_bytes += len(error.partial)
            self.received_bytes += len(error.partial)
            raise
        self.metrics.wire_received_bytes += len(data)
        self.received_bytes += len(data)
        return data

    async def send(self, data):
        # Writing to a dropped connection only makes asyncio log
        # "socket.send() raised exception." for every further write.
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
            if self.seen_message or len(payload) != (count + 7) // 8:
                raise ValueError("invalid bitfield")
            if count % 8 and payload[-1] & ((1 << (8 - count % 8)) - 1):
                raise ValueError("nonzero spare bitfield bits")
            self.available = {i for i in range(count) if payload[i // 8] & (128 >> (i % 8))}
            if self.upload_source is not None and self.upload_source.verified:
                offer = sorted(self.upload_source.verified - self.available - self._advertised)
                if offer:
                    # Only advertise pieces this peer lacks; zero overhead against full seeds.
                    for idx in offer[:32]:
                        self._advertised.add(idx)
                        await self.send(message(4, struct.pack("!I", idx)))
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
        elif kind not in (6, 7, 8):
            raise ValueError("unsupported peer message")
        self.seen_message = True
        return kind, payload

    async def pex_update(self):
        if self.pex is not None:
            data = self.pex.outgoing()
            if data is not None:
                self.metrics.pex_sent_bytes += len(data)
                self.metrics.pex_messages_sent += 1
                await self.send(data)

    async def ready(self):
        while self.choked or not self.available:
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
                while not self.choked and cursor < len(blocks) and len(self.pending) < limit:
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
                    await self.send(message(6, struct.pack("!III", index, offset, length)))
                kind, payload = await self.receive()
                if kind == 0:
                    raise ConnectionError("peer choked during piece transfer")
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
        sent_at = {}  # (index, offset) -> perf_counter() when request was queued
        exhausted = False
        try:
            while True:
                limit = window()
                while not self.choked and len(self.pending) < limit:
                    entry = next((e for e in hand if e[2] < len(e[1].blocks)), None)
                    if entry is None:
                        piece_cap = max_pieces() if callable(max_pieces) else max_pieces
                        if exhausted or len(hand) >= piece_cap:
                            break
                        claimed = claim()
                        if claimed is None:
                            exhausted = True
                            break
                        hand.append([claimed[0], claimed[1], 0])
                        continue
                    index, buffer, position = entry
                    offset, length = buffer.blocks[position]
                    entry[2] += 1
                    if offset in buffer.received:
                        continue
                    self.pending[index, offset] = length
                    if on_telemetry is not None:
                        sent_at[index, offset] = perf_counter()
                    await self.send(message(6, struct.pack("!III", index, offset, length)))
                if not hand:
                    return
                kind, payload = await self.receive()
                if kind == 0:
                    raise ConnectionError("peer choked during piece transfer")
                if kind != 7:
                    continue
                if len(payload) < 8:
                    raise ValueError("truncated piece message")
                piece, offset = struct.unpack("!II", payload[:8])
                block = payload[8:]
                if len(block) != self.pending.get((piece, offset)):
                    raise ValueError("unsolicited or incorrectly sized block")
                del self.pending[piece, offset]
                sent = sent_at.pop((piece, offset), None)
                entry = next((e for e in hand if e[0] == piece), None)
                if entry is None:  # another endgame owner already completed it
                    self.metrics.endgame_duplicate_bytes += len(block)
                    continue
                buffer = entry[1]
                if buffer.accept(offset, block):
                    if on_telemetry is not None:
                        now = perf_counter()
                        rtt = max(1e-5, now - sent) if sent is not None else None
                        on_telemetry(piece, len(block), rtt, len(self.pending), now)
                    if on_block is not None:
                        on_block(piece, len(block))
                    if on_data is not None:
                        on_data(piece, offset)
                elif buffer.raced:
                    self.metrics.endgame_duplicate_bytes += len(block)
                if not buffer.missing_bytes:
                    hand.remove(entry)
                    for key in [k for k in self.pending if k[0] == piece]:
                        self.cancel_block(*key)
                        del self.pending[key]
                        sent_at.pop(key, None)
                    await on_piece(piece, bytes(buffer.data))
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
