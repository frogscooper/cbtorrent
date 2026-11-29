"""Bounded BEP 29 uTP (Micro Transport Protocol v1) over stdlib asyncio UDP.

Implements:
- BEP 29 v1 20-byte framing (`ST_DATA`, `ST_FIN`, `ST_STATE`, `ST_RESET`, `ST_SYN`)
- Selective ACK (`extension=1`) generation and parsing
- LEDBAT delay-based congestion control (100 ms target queuing delay, base-delay
  tracking, cwnd backoff on queuing or packet loss)
- Fast retransmit (3 SACKed successors) and RTO exponential backoff
- Bounded reorder/send/receive buffers and a single multiplexed UDP `UtpEndpoint`
- `UtpReader` / `UtpWriter` matching asyncio's `StreamReader` / `StreamWriter`
"""
import asyncio
from collections import deque
import os
import struct
from time import monotonic

UTP_VERSION = 1

ST_DATA = 0
ST_FIN = 1
ST_STATE = 2
ST_RESET = 3
ST_SYN = 4

EXT_NONE = 0
EXT_SACK = 1

HEADER_STRUCT = struct.Struct("!BBHIIIHH")
HEADER_LEN = HEADER_STRUCT.size  # 20 bytes

MSS = 1380  # Safe UDP payload below 1500-byte MTU (leaves room for header + SACK)
MAX_PACKET_SIZE = 1500
MAX_EXT_BYTES = 128

TARGET_DELAY_US = 100_000  # 100 ms BEP 29 LEDBAT target
MAX_CWND_INCREASE_PER_RTT = 3000  # BEP 29 constant (bytes)
INIT_CWND = 4 * MSS
MIN_CWND = MSS
MAX_CWND = 1024 * 1024

MAX_SEND_BUF = 2 * 1024 * 1024
MAX_RECV_BUF = 2 * 1024 * 1024
MAX_REORDER_PACKETS = 512
MAX_RETRANSMITS = 6
MIN_RTO = 0.08
MAX_RTO = 4.0
TICK_INTERVAL = 0.025


def seq_diff(a: int, b: int) -> int:
    """Signed 16-bit modular difference (a - b) in [-32768, 32767]."""
    return ((a - b + 0x8000) & 0xFFFF) - 0x8000


def seq_lt(a: int, b: int) -> bool:
    return seq_diff(a, b) < 0


def seq_le(a: int, b: int) -> bool:
    return seq_diff(a, b) <= 0


def timestamp_us(now: float | None = None) -> int:
    t = monotonic() if now is None else now
    return int(t * 1_000_000) & 0xFFFFFFFF


def pack_packet(
    pkt_type: int,
    conn_id: int,
    ts_us: int,
    ts_diff_us: int,
    wnd_size: int,
    seq_nr: int,
    ack_nr: int,
    payload: bytes = b"",
    *,
    sack: bytes = b"",
) -> bytes:
    """Encode a BEP 29 v1 header, optional SACK extension, and payload."""
    type_ver = ((pkt_type & 0x0F) << 4) | UTP_VERSION
    ext = EXT_SACK if sack else EXT_NONE
    hdr = HEADER_STRUCT.pack(
        type_ver,
        ext,
        conn_id & 0xFFFF,
        ts_us & 0xFFFFFFFF,
        ts_diff_us & 0xFFFFFFFF,
        min(0xFFFFFFFF, max(0, wnd_size)),
        seq_nr & 0xFFFF,
        ack_nr & 0xFFFF,
    )
    if sack:
        if len(sack) > 32 or len(sack) % 4 != 0:
            raise ValueError("SACK bitmask must be a 4-byte multiple <= 32 bytes")
        return hdr + bytes((EXT_NONE, len(sack))) + sack + payload
    return hdr + payload


def unpack_packet(data: bytes) -> tuple[int, int, int, int, int, int, int, bytes, bytes]:
    """Decode a BEP 29 v1 packet.

    Returns `(pkt_type, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, payload)`.
    Raises `ValueError` on malformed or unsupported packets.
    """
    if len(data) < HEADER_LEN or len(data) > MAX_PACKET_SIZE:
        raise ValueError("invalid uTP packet length")
    type_ver, ext, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr = HEADER_STRUCT.unpack_from(data, 0)
    version = type_ver & 0x0F
    pkt_type = (type_ver >> 4) & 0x0F
    if version != UTP_VERSION or pkt_type > ST_SYN:
        raise ValueError("unsupported uTP version or packet type")
    pos = HEADER_LEN
    ext_bytes = 0
    sack = b""
    while ext != EXT_NONE:
        if pos + 2 > len(data):
            raise ValueError("truncated uTP extension header")
        next_ext = data[pos]
        ext_len = data[pos + 1]
        pos += 2
        ext_bytes += 2 + ext_len
        if ext_bytes > MAX_EXT_BYTES or pos + ext_len > len(data):
            raise ValueError("oversized or truncated uTP extension")
        if ext == EXT_SACK:
            sack = data[pos:pos + ext_len]
        pos += ext_len
        ext = next_ext
    return pkt_type, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, data[pos:]


class LedbatController:
    """BEP 29 LEDBAT delay-based congestion controller."""

    def __init__(self, *, target_delay_us: int = TARGET_DELAY_US,
                 init_cwnd: int = INIT_CWND, max_cwnd: int = MAX_CWND):
        self.target_delay_us = target_delay_us
        self.cwnd = float(init_cwnd)
        self.max_cwnd = float(max_cwnd)
        self.slow_start = True
        self.base_delay_us: int | None = None
        self._base_history: deque[tuple[float, int]] = deque()
        self.last_queuing_delay_us: int = 0
        self.srtt: float | None = None
        self.rttvar: float = 0.05
        self.rto: float = 0.4

    def observe_rtt(self, rtt: float) -> None:
        if rtt <= 0 or rtt > 30.0:
            return
        if self.srtt is None:
            self.srtt = rtt
            self.rttvar = rtt / 2.0
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - rtt)
            self.srtt = 0.875 * self.srtt + 0.125 * rtt
        self.rto = max(MIN_RTO, min(MAX_RTO, self.srtt + max(0.05, 4.0 * self.rttvar)))

    def observe_delay(self, ts_diff_us: int, acked_bytes: int, now: float) -> None:
        if ts_diff_us == 0 or acked_bytes <= 0:
            return
        # Track minimum raw one-way delay over the last 120 seconds (mod 2^32).
        if self.base_delay_us is None:
            self.base_delay_us = ts_diff_us
            self._base_history.append((now, ts_diff_us))
        else:
            # Signed 32-bit difference handles wrap-around and clock skew.
            diff = ((ts_diff_us - self.base_delay_us + 0x80000000) & 0xFFFFFFFF) - 0x80000000
            if diff < 0:
                self.base_delay_us = ts_diff_us
            if not self._base_history or now - self._base_history[-1][0] >= 5.0:
                self._base_history.append((now, ts_diff_us))
            else:
                # Keep min within current 5-second bucket.
                bt, bval = self._base_history[-1]
                bdiff = ((ts_diff_us - bval + 0x80000000) & 0xFFFFFFFF) - 0x80000000
                if bdiff < 0:
                    self._base_history[-1] = (bt, ts_diff_us)
            cutoff = now - 120.0
            while len(self._base_history) > 1 and self._base_history[0][0] < cutoff:
                self._base_history.popleft()
            # Recompute minimum across active buckets relative to first bucket.
            anchor = self._base_history[0][1]
            best = anchor
            best_rel = 0
            for _, val in self._base_history:
                rel = ((val - anchor + 0x80000000) & 0xFFFFFFFF) - 0x80000000
                if rel < best_rel:
                    best_rel = rel
                    best = val
            self.base_delay_us = best

        queuing = ((ts_diff_us - self.base_delay_us + 0x80000000) & 0xFFFFFFFF) - 0x80000000
        queuing = max(0, queuing)
        self.last_queuing_delay_us = queuing

        off_target = (self.target_delay_us - queuing) / self.target_delay_us
        delay_factor = max(-1.0, min(1.0, off_target))
        if queuing > self.target_delay_us // 2:
            self.slow_start = False

        if self.slow_start and delay_factor > 0:
            gain = acked_bytes * delay_factor
        else:
            window_factor = min(1.0, acked_bytes / max(float(MIN_CWND), self.cwnd))
            gain = MAX_CWND_INCREASE_PER_RTT * delay_factor * window_factor
        self.cwnd = max(float(MIN_CWND), min(self.max_cwnd, self.cwnd + gain))

    def on_loss(self) -> None:
        self.slow_start = False
        self.cwnd = max(float(MIN_CWND), self.cwnd * 0.5)


class _SentPacket:
    __slots__ = ("seq", "pkt_type", "payload", "sent_at", "first_sent_at", "retransmits", "sacked")

    def __init__(self, seq: int, pkt_type: int, payload: bytes, now: float):
        self.seq = seq
        self.pkt_type = pkt_type
        self.payload = payload
        self.sent_at = now
        self.first_sent_at = now
        self.retransmits = 0
        self.sacked = False


class UtpConnection:
    """Single reliable BEP 29 uTP stream multiplexed over a `UtpEndpoint`."""

    def __init__(self, endpoint: "UtpEndpoint", remote: tuple, recv_id: int, send_id: int,
                 *, initiator: bool):
        self.endpoint = endpoint
        self.remote = remote
        self.recv_id = recv_id & 0xFFFF
        self.send_id = send_id & 0xFFFF
        self.initiator = initiator

        self.state = "syn_sent" if initiator else "connected"
        self.seq_nr = 1 if initiator else (int.from_bytes(os.urandom(2), "big") | 1)
        self.ack_nr = 0
        self.remote_wnd = MAX_RECV_BUF
        self.last_remote_ts_diff_us = 0

        self.cc = LedbatController()
        self._inflight: dict[int, _SentPacket] = {}
        self._inflight_bytes = 0
        self._send_buf = bytearray()
        self._recv_buf = bytearray()
        self._reorder: dict[int, bytes] = {}
        self._fin_seq: int | None = None
        self._eof = False
        self._closing = False
        self._closed = False
        self._fin_queued = False
        self._error: BaseException | None = None

        loop = asyncio.get_running_loop()
        self._connected_fut: asyncio.Future = loop.create_future()
        self._read_event = asyncio.Event()
        self._drain_event = asyncio.Event()
        self._drain_event.set()
        self._fin_acked_event = asyncio.Event()
        self._closed_event = asyncio.Event()

        self.reader = UtpReader(self)
        self.writer = UtpWriter(self)

    def _now(self) -> float:
        return self.endpoint.clock()

    def _advertised_wnd(self) -> int:
        return max(0, MAX_RECV_BUF - len(self._recv_buf))

    def _build_sack(self) -> bytes:
        if not self._reorder:
            return b""
        max_bit = -1
        bits = []
        for seq in self._reorder:
            d = seq_diff(seq, self.ack_nr)
            if 2 <= d <= 257:
                bit = d - 2
                bits.append(bit)
                if bit > max_bit:
                    max_bit = bit
        if max_bit < 0:
            return b""
        nbytes = ((max_bit // 8 + 1 + 3) // 4) * 4
        nbytes = min(32, max(4, nbytes))
        mask = bytearray(nbytes)
        for bit in bits:
            if bit < nbytes * 8:
                mask[bit >> 3] |= 1 << (bit & 7)
        return bytes(mask)

    def _send_raw(self, pkt_type: int, seq_nr: int, payload: bytes = b"", *,
                  conn_id: int | None = None, include_sack: bool = False) -> None:
        cid = self.send_id if conn_id is None else conn_id
        sack = self._build_sack() if include_sack else b""
        frame = pack_packet(
            pkt_type,
            cid,
            timestamp_us(self._now()),
            self.last_remote_ts_diff_us,
            self._advertised_wnd(),
            seq_nr,
            self.ack_nr,
            payload,
            sack=sack,
        )
        self.endpoint._send_datagram(frame, self.remote)

    def send_syn(self) -> None:
        now = self._now()
        seq = self.seq_nr
        self.seq_nr = (self.seq_nr + 1) & 0xFFFF
        pkt = _SentPacket(seq, ST_SYN, b"", now)
        self._inflight[seq] = pkt
        # Per BEP 29, ST_SYN carries initiator's recv_id!
        self._send_raw(ST_SYN, seq, conn_id=self.recv_id)

    def send_state(self) -> None:
        # Per BEP 29, ST_STATE does not increment seq_nr.
        self._send_raw(ST_STATE, self.seq_nr, include_sack=bool(self._reorder))

    def _flush_send(self) -> None:
        if self.state != "connected" or self._closed:
            return
        now = self._now()
        eff_wnd = min(int(self.cc.cwnd), max(self.remote_wnd, MSS))
        while self._send_buf and self._inflight_bytes < eff_wnd and len(self._inflight) < 512:
            take = min(MSS, len(self._send_buf), max(MSS, eff_wnd - self._inflight_bytes))
            chunk = bytes(self._send_buf[:take])
            del self._send_buf[:take]
            seq = self.seq_nr
            self.seq_nr = (self.seq_nr + 1) & 0xFFFF
            pkt = _SentPacket(seq, ST_DATA, chunk, now)
            self._inflight[seq] = pkt
            self._inflight_bytes += len(chunk)
            self._send_raw(ST_DATA, seq, chunk)

        if self._fin_queued and not self._send_buf:
            self._fin_queued = False
            seq = self.seq_nr
            self.seq_nr = (self.seq_nr + 1) & 0xFFFF
            pkt = _SentPacket(seq, ST_FIN, b"", now)
            self._inflight[seq] = pkt
            self._send_raw(ST_FIN, seq)

        if len(self._send_buf) + self._inflight_bytes < MAX_SEND_BUF:
            self._drain_event.set()

    def on_packet(self, pkt_type: int, ts_us: int, ts_diff_us: int,
                  wnd_size: int, seq_nr: int, ack_nr: int, sack: bytes, payload: bytes) -> None:
        if self._closed:
            return
        now = self._now()
        self.last_remote_ts_diff_us = (timestamp_us(now) - ts_us) & 0xFFFFFFFF
        self.remote_wnd = wnd_size

        if pkt_type == ST_RESET:
            self._fail(ConnectionResetError("uTP peer sent ST_RESET"))
            return

        # 1) Process cumulative ACK
        acked_bytes = 0
        acked_seqs = [s for s in self._inflight if seq_le(s, ack_nr)]
        for s in acked_seqs:
            pkt = self._inflight.pop(s)
            if pkt.pkt_type == ST_DATA:
                self._inflight_bytes -= len(pkt.payload)
                acked_bytes += len(pkt.payload)
            if pkt.retransmits == 0 and not pkt.sacked:
                self.cc.observe_rtt(now - pkt.first_sent_at)

        # 2) Process SACK bitmask (selective acknowledgments beyond ack_nr + 1)
        sacked_beyond = 0
        if sack:
            for byte_idx, val in enumerate(sack):
                if not val:
                    continue
                for bit in range(8):
                    if val & (1 << bit):
                        s = (ack_nr + 2 + byte_idx * 8 + bit) & 0xFFFF
                        pkt = self._inflight.get(s)
                        if pkt is not None and not pkt.sacked:
                            pkt.sacked = True
                            sacked_beyond += 1

        if acked_bytes > 0:
            self.cc.observe_delay(ts_diff_us, acked_bytes, now)

        # Fast retransmit: if >= 3 packets after the missing gap are SACKed, retransmit gap immediately.
        if self._inflight and (sacked_beyond > 0 or sack):
            gap_seq = (ack_nr + 1) & 0xFFFF
            gap_pkt = self._inflight.get(gap_seq)
            if gap_pkt is not None and not gap_pkt.sacked:
                sacked_after = sum(1 for s, p in self._inflight.items()
                                   if p.sacked and seq_lt(gap_seq, s))
                min_gap = 0.0 if gap_pkt.retransmits == 0 else max(0.05, self.cc.rto * 0.5)
                if sacked_after >= 3 and (now - gap_pkt.sent_at) >= min_gap:
                    self.cc.on_loss()
                    gap_pkt.sent_at = now
                    gap_pkt.retransmits += 1
                    self._send_raw(gap_pkt.pkt_type, gap_pkt.seq, gap_pkt.payload)

        # 3) Handle connection establishment
        if self.state == "syn_sent":
            if pkt_type == ST_STATE and not self._inflight:
                self.state = "connected"
                self.ack_nr = (seq_nr - 1) & 0xFFFF
                if not self._connected_fut.done():
                    self._connected_fut.set_result(None)
            else:
                return

        # 4) Handle incoming data / FIN
        need_ack = False
        if pkt_type in (ST_DATA, ST_FIN):
            need_ack = True
            diff = seq_diff(seq_nr, self.ack_nr)
            if diff == 1:
                if pkt_type == ST_FIN:
                    self._fin_seq = seq_nr
                    self.ack_nr = seq_nr
                elif len(self._recv_buf) + len(payload) <= MAX_RECV_BUF:
                    self._recv_buf.extend(payload)
                    self.ack_nr = seq_nr
                # Drain any contiguous out-of-order packets now unblocked.
                while True:
                    nxt = (self.ack_nr + 1) & 0xFFFF
                    if self._fin_seq is not None and nxt == self._fin_seq:
                        self.ack_nr = nxt
                        break
                    chunk = self._reorder.pop(nxt, None)
                    if chunk is None:
                        break
                    self._recv_buf.extend(chunk)
                    self.ack_nr = nxt
                if self._fin_seq is not None and seq_le(self._fin_seq, self.ack_nr):
                    self._eof = True
                self._read_event.set()
            elif 1 < diff <= MAX_REORDER_PACKETS:
                if pkt_type == ST_FIN:
                    self._fin_seq = seq_nr
                elif seq_nr not in self._reorder and len(self._reorder) < MAX_REORDER_PACKETS:
                    if len(self._recv_buf) + len(payload) <= MAX_RECV_BUF:
                        self._reorder[seq_nr] = payload
            # Duplicate/old packets (diff <= 0) simply trigger an ACK so sender advances.

        if need_ack:
            self.send_state()

        # 5) Push more queued outbound data now that window/ACKs moved.
        self._flush_send()

        # If we sent FIN and everything is acked, signal half-close done; finish once peer also hits EOF.
        if self._closing and not self._send_buf and not self._inflight:
            self._fin_acked_event.set()
            if self._eof:
                self._finish_close()

    def on_tick(self, now: float) -> None:
        if self._closed:
            return
        if not self._inflight:
            return
        rto = self.cc.rto
        lost = False
        for seq, pkt in tuple(self._inflight.items()):
            if pkt.sacked:
                continue
            wait = min(MAX_RTO, rto * (2 ** pkt.retransmits))
            if now - pkt.sent_at >= wait:
                if pkt.retransmits >= MAX_RETRANSMITS:
                    self._fail(TimeoutError("uTP retransmission limit exceeded"))
                    return
                pkt.retransmits += 1
                pkt.sent_at = now
                lost = True
                cid = self.recv_id if pkt.pkt_type == ST_SYN else self.send_id
                self._send_raw(pkt.pkt_type, pkt.seq, pkt.payload, conn_id=cid)
        if lost:
            self.cc.on_loss()

    def queue_write(self, data: bytes) -> None:
        if self._closing or self._closed:
            raise ConnectionResetError("uTP stream is closing")
        if self._error is not None:
            raise self._error
        if not data:
            return
        self._send_buf.extend(data)
        if len(self._send_buf) + self._inflight_bytes >= MAX_SEND_BUF:
            self._drain_event.clear()
        self._flush_send()

    async def drain(self) -> None:
        if self._error is not None:
            raise self._error
        while not self._drain_event.is_set() and not self._closed:
            await self._drain_event.wait()
        if self._error is not None:
            raise self._error

    def close(self) -> None:
        if self._closed or self._closing:
            return
        self._closing = True
        if self.state == "connected":
            self._fin_queued = True
            self._flush_send()
        else:
            self._finish_close()

    def send_reset_and_close(self) -> None:
        if not self._closed:
            try:
                self._send_raw(ST_RESET, self.seq_nr)
            except OSError:
                pass
            self._finish_close()

    def _fail(self, exc: BaseException) -> None:
        if self._error is None:
            self._error = exc
        if not self._connected_fut.done():
            self._connected_fut.set_exception(exc)
        self._finish_close()

    def _finish_close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._eof = True
        self._read_event.set()
        self._drain_event.set()
        self._fin_acked_event.set()
        self._closed_event.set()
        self.endpoint._unregister(self)


class UtpReader:
    """StreamReader-compatible async interface over a `UtpConnection`."""

    def __init__(self, conn: UtpConnection):
        self._conn = conn

    async def readexactly(self, n: int) -> bytes:
        if n < 0:
            raise ValueError("readexactly size must be non-negative")
        if n == 0:
            return b""
        conn = self._conn
        while len(conn._recv_buf) < n:
            if conn._error is not None and not conn._recv_buf:
                raise conn._error
            if conn._eof:
                partial = bytes(conn._recv_buf)
                conn._recv_buf.clear()
                raise asyncio.IncompleteReadError(partial, n)
            conn._read_event.clear()
            await conn._read_event.wait()
        was_full = conn._advertised_wnd() < MSS
        out = bytes(conn._recv_buf[:n])
        del conn._recv_buf[:n]
        if was_full and conn._advertised_wnd() >= MAX_RECV_BUF // 2 and not conn._closed:
            conn.send_state()
        return out

    async def read(self, n: int = -1) -> bytes:
        conn = self._conn
        while not conn._recv_buf:
            if conn._error is not None:
                raise conn._error
            if conn._eof:
                return b""
            conn._read_event.clear()
            await conn._read_event.wait()
        if n < 0 or n >= len(conn._recv_buf):
            out = bytes(conn._recv_buf)
            conn._recv_buf.clear()
        else:
            out = bytes(conn._recv_buf[:n])
            del conn._recv_buf[:n]
        return out

    def at_eof(self) -> bool:
        return self._conn._eof and not self._conn._recv_buf


class UtpWriter:
    """StreamWriter-compatible async interface over a `UtpConnection`."""

    def __init__(self, conn: UtpConnection):
        self._conn = conn

    def write(self, data: bytes) -> None:
        self._conn.queue_write(data)

    async def drain(self) -> None:
        await self._conn.drain()

    def close(self) -> None:
        self._conn.close()

    async def wait_closed(self) -> None:
        try:
            async with asyncio.timeout(0.5):
                await self._conn._fin_acked_event.wait()
        except TimeoutError:
            pass
        self._conn._finish_close()

    def is_closing(self) -> bool:
        return self._conn._closing or self._conn._closed

    def get_extra_info(self, name, default=None):
        if name == "peername":
            return self._conn.remote
        if name == "sockname":
            return self._conn.endpoint.sockname
        if name == "utp":
            return True
        return default


class _UtpProtocol(asyncio.DatagramProtocol):
    def __init__(self, endpoint: "UtpEndpoint"):
        self.endpoint = endpoint

    def datagram_received(self, data: bytes, addr) -> None:
        self.endpoint._on_datagram(data, addr)

    def error_received(self, exc) -> None:
        pass


class UtpEndpoint:
    """Single UDP socket multiplexing up to `max_connections` BEP 29 uTP streams."""

    def __init__(self, *, on_accept=None, max_connections: int = 64, clock=monotonic,
                 drop_hook=None):
        if max_connections < 1:
            raise ValueError("max_connections must be >= 1")
        self.on_accept = on_accept
        self.max_connections = max_connections
        self.clock = clock
        self._drop_hook = drop_hook  # Optional test hook for packet loss / delay simulation.
        self.transport: asyncio.DatagramTransport | None = None
        self.sockname: tuple | None = None
        self._conns: dict[tuple, UtpConnection] = {}
        self._has_conns = asyncio.Event()
        self._ticker: asyncio.Task | None = None
        self._closed = False

    async def start(self, host: str = "0.0.0.0", port: int = 0) -> int:
        loop = asyncio.get_running_loop()
        self.transport, _ = await loop.create_datagram_endpoint(
            lambda: _UtpProtocol(self),
            local_addr=(host, port),
        )
        self.sockname = self.transport.get_extra_info("sockname")
        self._ticker = asyncio.create_task(self._tick_loop())
        return self.sockname[1]

    async def _tick_loop(self) -> None:
        try:
            while not self._closed:
                if not self._conns:
                    self._has_conns.clear()
                    await self._has_conns.wait()
                    continue
                await asyncio.sleep(TICK_INTERVAL)
                now = self.clock()
                for conn in tuple(self._conns.values()):
                    conn.on_tick(now)
        except asyncio.CancelledError:
            pass

    def _send_datagram(self, data: bytes, addr: tuple) -> None:
        if self._closed or self.transport is None or self.transport.is_closing():
            return
        if self._drop_hook is not None and self._drop_hook(data, addr):
            return
        try:
            self.transport.sendto(data, addr)
        except OSError:
            pass

    def _on_datagram(self, data: bytes, addr: tuple) -> None:
        if self._closed:
            return
        try:
            pkt_type, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, payload = unpack_packet(data)
        except ValueError:
            return
        norm_addr = (addr[0], addr[1])
        key = (norm_addr, conn_id)
        conn = self._conns.get(key)
        if conn is not None:
            conn.on_packet(pkt_type, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, payload)
            return

        if pkt_type == ST_SYN and self.on_accept is not None:
            recv_id = (conn_id + 1) & 0xFFFF
            accept_key = (norm_addr, recv_id)
            existing = self._conns.get(accept_key)
            if existing is not None:
                # Duplicate SYN: re-send SYN-ACK (ST_STATE).
                existing.send_state()
                return
            if len(self._conns) >= self.max_connections:
                # Politely reject over-capacity SYNs with ST_RESET.
                rst = pack_packet(ST_RESET, conn_id, timestamp_us(self.clock()), 0, 0, 0, seq_nr)
                self._send_datagram(rst, norm_addr)
                return
            conn = UtpConnection(self, norm_addr, recv_id=recv_id, send_id=conn_id, initiator=False)
            conn.ack_nr = seq_nr
            conn.last_remote_ts_diff_us = (timestamp_us(self.clock()) - ts_us) & 0xFFFFFFFF
            self._conns[accept_key] = conn
            self._has_conns.set()
            conn.send_state()
            self.on_accept(conn.reader, conn.writer)

    def _unregister(self, conn: UtpConnection) -> None:
        key = (conn.remote, conn.recv_id)
        if self._conns.get(key) is conn:
            del self._conns[key]

    async def connect(self, addr: tuple, *, timeout: float = 10.0) -> tuple[UtpReader, UtpWriter]:
        if self._closed or self.transport is None:
            raise OSError("uTP endpoint is not running")
        if len(self._conns) >= self.max_connections:
            raise OSError("uTP connection limit reached")
        if self.sockname and (":" in addr[0]) != (":" in self.sockname[0]):
            raise OSError("uTP address family mismatch")
        norm_addr = (addr[0], addr[1])
        # Pick an unused random 16-bit recv_id for this remote peer.
        for _ in range(16):
            recv_id = int.from_bytes(os.urandom(2), "big")
            if (norm_addr, recv_id) not in self._conns:
                break
        else:
            raise OSError("could not allocate uTP connection id")

        send_id = (recv_id + 1) & 0xFFFF
        conn = UtpConnection(self, norm_addr, recv_id=recv_id, send_id=send_id, initiator=True)
        self._conns[(norm_addr, recv_id)] = conn
        self._has_conns.set()
        conn.send_syn()
        try:
            async with asyncio.timeout(timeout):
                await conn._connected_fut
        except BaseException:
            conn.send_reset_and_close()
            raise
        return conn.reader, conn.writer

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for conn in tuple(self._conns.values()):
            conn._finish_close()
        self._conns.clear()
        if self._ticker is not None:
            self._ticker.cancel()
            try:
                await self._ticker
            except asyncio.CancelledError:
                pass
            self._ticker = None
        if self.transport is not None:
            self.transport.close()
            self.transport = None
