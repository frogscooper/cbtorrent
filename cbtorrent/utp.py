"""Bounded BEP 29 uTP (Micro Transport Protocol v1) over stdlib asyncio UDP.

Implements:
- BEP 29 v1 20-byte framing (`ST_DATA`, `ST_FIN`, `ST_STATE`, `ST_RESET`, `ST_SYN`)
- Selective ACK (`extension=1`) generation and parsing; SACKed packets count as
  delivered (libutp does the same), so they leave the send window at once
- LEDBAT delay-based congestion control (100 ms target queuing delay, base-delay
  tracking, slow start up to ssthresh, at most one cwnd halving per window of
  data on loss, and cwnd = one packet after a retransmission timeout)
- Fast retransmit of a hole with >= 3 SACKed packets after it, once a packet
  sent at least a reordering window later has been delivered (RACK, RFC 8985:
  min_rtt/4, growing after spurious retransmits, capped at srtt); a RACK timer
  for holes near the tail; and one connection-level retransmission timer with
  exponential backoff (go-back-N resend of the outstanding window after a
  timeout, paced by cwnd)
- Deferred ACKs: every datagram read in one receive batch is acknowledged by a
  single ST_STATE (or by the data packet sent in reply), as libutp does
- Bounded reorder/send/receive buffers and a single multiplexed UDP `UtpEndpoint`
- `UtpReader` / `UtpWriter` matching asyncio's `StreamReader` / `StreamWriter`

The endpoint reads with `loop.add_reader` and drains up to `RECV_BATCH`
datagrams per wakeup when the event loop supports it (selector loops); on loops
without it (Windows proactor) it falls back to an asyncio datagram transport.
"""
import asyncio
from collections import deque
import errno
import os
import socket
import struct
# perf_counter: monotonic everywhere, and sub-millisecond on Windows, where
# time.monotonic ticks every ~15.6 ms (too coarse for LEDBAT delay samples).
from time import perf_counter

from . import native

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
_pack_into = HEADER_STRUCT.pack_into
_unpack_from = HEADER_STRUCT.unpack_from

# 1380 + 20-byte header = 1400-byte UDP payload: under a 1500-byte MTU with room
# for IPv6 (40) + UDP (8) headers, a SACK extension, and common tunnel overhead.
MSS = 1380
MAX_PACKET_SIZE = 1500
MAX_EXT_BYTES = 128

TARGET_DELAY_US = 100_000  # 100 ms BEP 29 LEDBAT target
MAX_CWND_INCREASE_PER_RTT = 3000  # BEP 29 constant (bytes)
INIT_CWND = 4 * MSS
MIN_CWND = MSS
MAX_CWND = 1024 * 1024
LOSS_FACTOR = 0.5  # libtorrent's default utp_loss_multiplier (50%)

MAX_SEND_BUF = 2 * 1024 * 1024
MAX_RECV_BUF = 2 * 1024 * 1024
MAX_REORDER_PACKETS = 512
MAX_INFLIGHT_PACKETS = 512
MAX_RETRANSMITS = 6  # consecutive retransmission timeouts before the stream fails
MAX_FAST_RESENDS_PER_ACK = 4
MAX_REO_MULT = 4  # reordering window grows to at most min_rtt (and never above srtt)
REO_DECAY_RECOVERIES = 16  # loss recoveries without a spurious retransmit before it resets
MIN_RTO = 0.08
MAX_RTO = 4.0
TICK_INTERVAL = 0.025
RECV_BATCH = 256  # datagrams drained per socket wakeup before ACKs are flushed
MAX_SEND_QUEUE = 4096  # datagrams buffered while the socket send buffer is full
SOCKET_BUFFER = 1 << 20  # requested SO_RCVBUF/SO_SNDBUF (the kernel may cap it)


def seq_diff(a: int, b: int) -> int:
    """Signed 16-bit modular difference (a - b) in [-32768, 32767]."""
    return ((a - b + 0x8000) & 0xFFFF) - 0x8000


def seq_lt(a: int, b: int) -> bool:
    return seq_diff(a, b) < 0


def seq_le(a: int, b: int) -> bool:
    return seq_diff(a, b) <= 0


def timestamp_us(now: float | None = None) -> int:
    t = perf_counter() if now is None else now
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


def _parse_extensions(data, ext: int) -> tuple[bytes, int]:
    """Walk the extension chain; return (sack bitmask, payload offset)."""
    pos = HEADER_LEN
    ext_bytes = 0
    sack = b""
    n = len(data)
    while ext != EXT_NONE:
        if pos + 2 > n:
            raise ValueError("truncated uTP extension header")
        next_ext = data[pos]
        ext_len = data[pos + 1]
        pos += 2
        ext_bytes += 2 + ext_len
        if ext_bytes > MAX_EXT_BYTES or pos + ext_len > n:
            raise ValueError("oversized or truncated uTP extension")
        if ext == EXT_SACK:
            sack = bytes(data[pos:pos + ext_len])
        pos += ext_len
        ext = next_ext
    return sack, pos


def unpack_packet(data: bytes) -> tuple[int, int, int, int, int, int, int, bytes, bytes]:
    """Decode a BEP 29 v1 packet.

    Returns `(pkt_type, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, payload)`.
    Raises `ValueError` on malformed or unsupported packets.
    """
    if len(data) < HEADER_LEN or len(data) > MAX_PACKET_SIZE:
        raise ValueError("invalid uTP packet length")
    type_ver, ext, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr = _unpack_from(data, 0)
    version = type_ver & 0x0F
    pkt_type = (type_ver >> 4) & 0x0F
    if version != UTP_VERSION or pkt_type > ST_SYN:
        raise ValueError("unsupported uTP version or packet type")
    sack, pos = _parse_extensions(data, ext)
    return pkt_type, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, data[pos:]


def _wrap32(x: int) -> int:
    return ((x + 0x80000000) & 0xFFFFFFFF) - 0x80000000


class LedbatController:
    """BEP 29 LEDBAT delay-based congestion controller."""

    def __init__(self, *, target_delay_us: int = TARGET_DELAY_US,
                 init_cwnd: int = INIT_CWND, max_cwnd: int = MAX_CWND):
        self.target_delay_us = target_delay_us
        self.cwnd = float(init_cwnd)
        self.max_cwnd = float(max_cwnd)
        self.slow_start = True
        self.ssthresh = float(max_cwnd)
        self.base_delay_us: int | None = None
        self._base_history: deque[list] = deque()  # [bucket start, bucket minimum]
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

    def _update_base(self, ts_diff_us: int, now: float) -> None:
        """Minimum one-way delay over ~2 minutes, kept in 5-second buckets (mod 2^32)."""
        history = self._base_history
        if self.base_delay_us is None:
            self.base_delay_us = ts_diff_us
            history.append([now, ts_diff_us])
            return
        if now - history[-1][0] >= 5.0:
            history.append([now, ts_diff_us])
        elif _wrap32(ts_diff_us - history[-1][1]) < 0:
            history[-1][1] = ts_diff_us
        expired = False
        cutoff = now - 120.0
        while len(history) > 1 and history[0][0] < cutoff:
            history.popleft()
            expired = True
        if expired:
            best = history[0][1]
            for _, val in history:
                if _wrap32(val - best) < 0:
                    best = val
            self.base_delay_us = best
        elif _wrap32(ts_diff_us - self.base_delay_us) < 0:
            self.base_delay_us = ts_diff_us

    def observe_delay(self, ts_diff_us: int, acked_bytes: int, now: float) -> None:
        if ts_diff_us == 0 or acked_bytes <= 0:
            return
        self._update_base(ts_diff_us, now)
        queuing = max(0, _wrap32(ts_diff_us - self.base_delay_us))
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
        if self.slow_start and self.cwnd >= self.ssthresh:
            self.slow_start = False

    def on_loss(self) -> None:
        """Multiplicative decrease; callers apply it at most once per window of data."""
        self.slow_start = False
        self.cwnd = max(float(MIN_CWND), self.cwnd * LOSS_FACTOR)
        self.ssthresh = self.cwnd

    def on_timeout(self) -> None:
        """Retransmission timeout: restart from one packet, slow start up to half the old window."""
        self.ssthresh = max(float(2 * MIN_CWND), self.cwnd * LOSS_FACTOR)
        self.cwnd = float(MIN_CWND)
        self.slow_start = True


class _SentPacket:
    """An unacknowledged packet; `frame` is the full datagram, re-stamped on resend."""
    __slots__ = ("seq", "pkt_type", "frame", "size", "sent_at", "first_sent_at", "retransmits",
                 "need_resend", "fast_resent")

    def __init__(self, seq: int, pkt_type: int, frame: bytearray, now: float):
        self.seq = seq
        self.pkt_type = pkt_type
        self.frame = frame
        self.size = len(frame) - HEADER_LEN  # payload bytes counted against the window
        self.sent_at = now
        self.first_sent_at = now
        self.retransmits = 0
        self.need_resend = False
        self.fast_resent = False

    @property
    def payload(self) -> bytes:
        return bytes(self.frame[HEADER_LEN:])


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
        # Unacked packets in send (= sequence) order; SACKed packets are removed.
        self._inflight: dict[int, _SentPacket] = {}
        self._inflight_bytes = 0  # payload bytes believed to be in the network
        self._resend: deque[int] = deque()  # go-back-N queue after a timeout
        self._recovery_seq: int | None = None  # no further cwnd cut for losses before this
        self._timeouts = 0  # consecutive retransmission timeouts
        # RACK-style loss detection (RFC 8985): latest send time and highest
        # sequence number among delivered packets, and the reordering window.
        self._rack_sent_at: float | None = None
        self._rack_seq: int | None = None
        self._min_rtt: float | None = None
        self._reo_mult = 1
        self._reo_recoveries = 0
        self._send_buf = bytearray()
        self._recv_buf = bytearray()
        self._reorder: dict[int, bytes] = {}
        self._fin_seq: int | None = None
        self._eof = False
        self._closing = False
        self._closed = False
        self._fin_queued = False
        self._ack_owed = False
        self._error: BaseException | None = None
        self.stats = dict(packets_sent=0, packets_received=0, data_packets_sent=0, acks_sent=0,
                          fast_retransmits=0, timeout_retransmits=0, timeouts=0,
                          duplicate_packets=0, sacked_packets=0, spurious_retransmits=0)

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
        mask = 0
        ack_nr = self.ack_nr
        for seq in self._reorder:
            d = ((seq - ack_nr) & 0xFFFF) - 2
            if 0 <= d < 256:
                mask |= 1 << d
        if not mask:
            return b""
        nbytes = min(32, ((mask.bit_length() + 31) // 32) * 4)
        return mask.to_bytes(nbytes, "little")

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
        self._ack_owed = False
        self.stats["packets_sent"] += 1
        self.endpoint._send_datagram(frame, self.remote)

    def _transmit(self, pkt: _SentPacket, now: float) -> None:
        """Stamp a queued packet's header with the current ack state and send it."""
        cid = self.recv_id if pkt.pkt_type == ST_SYN else self.send_id
        _pack_into(pkt.frame, 0, (pkt.pkt_type << 4) | UTP_VERSION, EXT_NONE, cid,
                   int(now * 1_000_000) & 0xFFFFFFFF, self.last_remote_ts_diff_us & 0xFFFFFFFF,
                   self._advertised_wnd(), pkt.seq, self.ack_nr)
        pkt.sent_at = now
        # A data packet carries ack_nr but no SACK; while packets are held out
        # of order, keep the ACK owed so a ST_STATE with the SACK still goes out.
        if pkt.pkt_type != ST_SYN and not self._reorder:
            self._ack_owed = False
        self.stats["packets_sent"] += 1
        self.endpoint._send_datagram(pkt.frame, self.remote)

    def _queue_packet(self, pkt_type: int, frame: bytearray, now: float) -> None:
        seq = self.seq_nr
        self.seq_nr = (seq + 1) & 0xFFFF
        pkt = _SentPacket(seq, pkt_type, frame, now)
        self._inflight[seq] = pkt
        self._inflight_bytes += pkt.size
        self._transmit(pkt, now)

    def send_syn(self) -> None:
        # Per BEP 29, ST_SYN carries the initiator's recv_id as its connection id.
        self._queue_packet(ST_SYN, bytearray(HEADER_LEN), self._now())

    def send_state(self) -> None:
        # Per BEP 29, ST_STATE does not increment seq_nr.
        self.stats["acks_sent"] += 1
        self._send_raw(ST_STATE, self.seq_nr, include_sack=bool(self._reorder))

    def _retransmit(self, pkt: _SentPacket, now: float, *, kind: str) -> None:
        pkt.retransmits += 1
        self.stats[kind] += 1
        self._transmit(pkt, now)

    def _flush_send(self) -> None:
        if self.state != "connected" or self._closed:
            return
        now = self._now()
        remote_wnd = self.remote_wnd
        # A zero window still admits one probe packet when nothing is in flight.
        wnd = min(int(self.cc.cwnd), remote_wnd if remote_wnd >= MSS else 0)
        inflight = self._inflight
        resend = self._resend
        while resend and (self._inflight_bytes < wnd or not self._inflight_bytes):
            pkt = inflight.get(resend.popleft())
            if pkt is None or not pkt.need_resend:
                continue
            pkt.need_resend = False
            self._inflight_bytes += pkt.size
            self._retransmit(pkt, now, kind="timeout_retransmits")
        if resend:
            return
        sb = self._send_buf
        if sb:
            pos = 0
            avail = len(sb)
            with memoryview(sb) as view:
                while pos < avail and len(inflight) < MAX_INFLIGHT_PACKETS:
                    # SACKed packets leave `inflight`, so also bound the sequence span
                    # from the oldest unacked packet to the receiver's reorder window.
                    if inflight and ((self.seq_nr - next(iter(inflight))) & 0xFFFF) >= MAX_REORDER_PACKETS:
                        break
                    room = wnd - self._inflight_bytes
                    if room <= 0:
                        if self._inflight_bytes:
                            break
                        room = MSS  # window probe
                    take = min(MSS, avail - pos)
                    if take > room and take == MSS and self._inflight_bytes:
                        break  # wait for a full packet's worth of window
                    frame = bytearray(HEADER_LEN + take)
                    frame[HEADER_LEN:] = view[pos:pos + take]
                    pos += take
                    self.stats["data_packets_sent"] += 1
                    self._queue_packet(ST_DATA, frame, now)
            if pos:
                del sb[:pos]

        if self._fin_queued and not sb:
            self._fin_queued = False
            self._queue_packet(ST_FIN, bytearray(HEADER_LEN), now)

        if len(sb) + self._inflight_bytes < MAX_SEND_BUF:
            self._drain_event.set()

    def on_packet(self, pkt_type: int, ts_us: int, ts_diff_us: int,
                  wnd_size: int, seq_nr: int, ack_nr: int, sack: bytes, payload: bytes,
                  *, deferred: bool = False) -> None:
        """Handle one received packet.

        With `deferred`, the endpoint calls `_after_batch()` once the current
        receive batch is drained, so ACKs and sends are coalesced.
        """
        if self._closed:
            return
        if pkt_type == ST_RESET:
            self._fail(ConnectionResetError("uTP peer sent ST_RESET"))
            return
        # A peer cannot acknowledge a packet we have not sent (ack_nr >= seq_nr).
        if ((ack_nr - self.seq_nr) & 0xFFFF) < 0x8000:
            return
        now = self._now()
        self.stats["packets_received"] += 1
        self.last_remote_ts_diff_us = (int(now * 1_000_000) - ts_us) & 0xFFFFFFFF
        self.remote_wnd = wnd_size
        if wnd_size < MSS:
            self._timeouts = 0  # the peer is alive but its receive buffer is full

        inflight = self._inflight
        if inflight:
            self._process_acks(ts_diff_us, ack_nr, sack, now)

        # Connection establishment.
        if self.state == "syn_sent":
            if pkt_type == ST_STATE and not inflight:
                self.state = "connected"
                self.ack_nr = (seq_nr - 1) & 0xFFFF
                if not self._connected_fut.done():
                    self._connected_fut.set_result(None)
            else:
                return

        # Incoming data / FIN.
        if pkt_type == ST_DATA or pkt_type == ST_FIN:
            self._ack_owed = True
            self._receive(pkt_type, seq_nr, payload)

        if not deferred:
            self._after_batch()

    def _process_acks(self, ts_diff_us: int, ack_nr: int, sack: bytes, now: float) -> None:
        inflight = self._inflight
        delivered: list[_SentPacket] = []
        # 1) Cumulative ACK: `inflight` is in sequence order, so pop from the
        #    front while seq <= ack_nr.
        for s in inflight:
            if ((ack_nr - s) & 0xFFFF) >= 0x8000:
                break
            delivered.append(inflight[s])
        for pkt in delivered:
            del inflight[pkt.seq]
        if delivered:
            self._timeouts = 0

        # 2) Selective ACK: bit i covers ack_nr + 2 + i. SACKed packets are delivered.
        mask = 0
        if sack and inflight:
            mask = int.from_bytes(sack, "little")
            base = ack_nr + 2
            m = mask
            while m:
                low = m & -m
                pkt = inflight.pop((base + low.bit_length() - 1) & 0xFFFF, None)
                if pkt is not None:
                    delivered.append(pkt)
                    self.stats["sacked_packets"] += 1
                m ^= low

        acked_bytes = 0
        rtt_sample = None
        for pkt in delivered:
            if not pkt.need_resend:
                self._inflight_bytes -= pkt.size
            acked_bytes += pkt.size
            if pkt.retransmits == 0:
                rtt_sample = now - pkt.first_sent_at
                self._rack_update(pkt)
            elif self._min_rtt is not None and now - pkt.sent_at < 0.75 * self._min_rtt:
                # Acknowledged sooner than any retransmission could be: the
                # original arrived late, so the "loss" was reordering.
                if pkt.fast_resent:
                    self.stats["spurious_retransmits"] += 1
                    self._reo_mult = min(self._reo_mult + 1, MAX_REO_MULT)
                    self._reo_recoveries = 0
            else:
                self._rack_update(pkt)
        if rtt_sample is not None:
            self.cc.observe_rtt(rtt_sample)
            if self._min_rtt is None or rtt_sample < self._min_rtt:
                self._min_rtt = rtt_sample
        if acked_bytes > 0:
            self.cc.observe_delay(ts_diff_us, acked_bytes, now)

        # 3) Fast retransmit: a hole with >= 3 SACKed packets after it is lost,
        #    once a packet sent at least `reo_wnd` after it has been delivered.
        if mask and inflight and self._rack_sent_at is not None:
            top = mask.bit_length() - 1
            base = ack_nr + 2
            latest_ok = self._rack_sent_at - self._reo_wnd()
            resent = 0
            for s, pkt in tuple(inflight.items()):
                d = (s - base) & 0xFFFF
                if d >= 0x8000:
                    d -= 0x10000
                if d >= top or d < -1:
                    break
                if pkt.need_resend or pkt.sent_at > latest_ok:
                    continue
                above = (mask >> (d + 1)).bit_count() if d >= 0 else mask.bit_count()
                if above < 3:
                    continue
                self._declare_lost(pkt, now)
                resent += 1
                if resent >= MAX_FAST_RESENDS_PER_ACK:
                    break

    def _rack_update(self, pkt: _SentPacket) -> None:
        if self._rack_sent_at is None or pkt.sent_at > self._rack_sent_at:
            self._rack_sent_at = pkt.sent_at
        if self._rack_seq is None or ((pkt.seq - self._rack_seq) & 0xFFFF) < 0x8000:
            self._rack_seq = pkt.seq

    def _reo_wnd(self) -> float:
        """RFC 8985 reordering window: min_rtt/4 per step, never above srtt."""
        if self._min_rtt is None:
            return 0.0
        wnd = self._reo_mult * self._min_rtt / 4
        srtt = self.cc.srtt
        return min(wnd, srtt) if srtt is not None else wnd

    def _declare_lost(self, pkt: _SentPacket, now: float) -> None:
        """Fast-retransmit `pkt`, cutting cwnd at most once per window of data."""
        if self._recovery_seq is None or ((pkt.seq - self._recovery_seq) & 0xFFFF) < 0x8000:
            self.cc.on_loss()
            self._recovery_seq = self.seq_nr
            self._reo_recoveries += 1
            if self._reo_recoveries >= REO_DECAY_RECOVERIES:
                self._reo_mult = 1
                self._reo_recoveries = 0
        pkt.fast_resent = True
        self._retransmit(pkt, now, kind="fast_retransmits")

    def _receive(self, pkt_type: int, seq_nr: int, payload: bytes) -> None:
        diff = ((seq_nr - self.ack_nr + 0x8000) & 0xFFFF) - 0x8000
        if diff == 1:
            if pkt_type == ST_FIN:
                self._fin_seq = seq_nr
                self.ack_nr = seq_nr
            elif len(self._recv_buf) + len(payload) <= MAX_RECV_BUF:
                self._recv_buf += payload
                self.ack_nr = seq_nr
            else:
                return  # receive buffer full: drop, the ACK carries the window
            reorder = self._reorder
            # Drain any contiguous out-of-order packets now unblocked.
            while True:
                nxt = (self.ack_nr + 1) & 0xFFFF
                if self._fin_seq is not None and nxt == self._fin_seq:
                    self.ack_nr = nxt
                    break
                if not reorder:
                    break
                chunk = reorder.pop(nxt, None)
                if chunk is None:
                    break
                self._recv_buf += chunk
                self.ack_nr = nxt
            if self._fin_seq is not None and seq_le(self._fin_seq, self.ack_nr):
                self._eof = True
                reorder.clear()
            self._read_event.set()
        elif 1 < diff <= MAX_REORDER_PACKETS:
            if self._fin_seq is not None and seq_lt(self._fin_seq, seq_nr):
                return  # nothing follows a FIN
            if pkt_type == ST_FIN:
                self._fin_seq = seq_nr
            elif seq_nr in self._reorder:
                self.stats["duplicate_packets"] += 1
            elif len(self._reorder) < MAX_REORDER_PACKETS:
                if len(self._recv_buf) + len(payload) <= MAX_RECV_BUF:
                    self._reorder[seq_nr] = payload
        else:
            # Duplicate/old packets still owe an ACK so the sender advances.
            self.stats["duplicate_packets"] += 1

    def _after_batch(self) -> None:
        """Flush coalesced work: send what the window allows, then ACK if still owed."""
        if self._closed:
            return
        self._flush_send()
        if self._ack_owed:
            self.send_state()
        # If we sent FIN and everything is acked, signal half-close; finish once the peer hits EOF.
        if self._closing and not self._send_buf and not self._inflight and not self._fin_queued:
            self._fin_acked_event.set()
            if self._eof:
                self._finish_close()

    def on_tick(self, now: float) -> None:
        if self._closed or not self._inflight:
            return
        if self._rack_seq is not None and self.cc.srtt is not None and self.state == "connected":
            self._rack_timer(now)
        oldest = min(p.sent_at for p in self._inflight.values() if not p.need_resend) \
            if self._inflight_bytes or not self._resend else None
        if oldest is None:
            # Everything outstanding is already queued for resend; keep pacing it out.
            self._flush_send()
            return
        wait = min(MAX_RTO, self.cc.rto * (2 ** self._timeouts))
        if now - oldest < wait:
            return
        if self._timeouts >= MAX_RETRANSMITS:
            self._fail(TimeoutError("uTP retransmission limit exceeded"))
            return
        self._timeouts += 1
        self.stats["timeouts"] += 1
        self.cc.on_timeout()
        self._recovery_seq = self.seq_nr
        # Go-back-N: every outstanding packet is presumed lost and resent in order as cwnd allows.
        self._resend.clear()
        for seq, pkt in self._inflight.items():
            if not pkt.need_resend:
                pkt.need_resend = True
                self._inflight_bytes -= pkt.size
            self._resend.append(seq)
        if self.state == "syn_sent":
            pkt = next(iter(self._inflight.values()))
            pkt.need_resend = False
            self._resend.clear()
            self._retransmit(pkt, now, kind="timeout_retransmits")
            return
        self._flush_send()

    def _rack_timer(self, now: float) -> None:
        """Tail loss: a packet older than a delivered one, unacked for srtt + reo_wnd, is lost.

        This catches holes too close to the end of a burst for three SACKs to
        follow them, without waiting for the retransmission timeout.
        """
        deadline = self.cc.srtt + self._reo_wnd()
        rack_seq, rack_sent_at = self._rack_seq, self._rack_sent_at
        resent = 0
        for s, pkt in tuple(self._inflight.items()):
            if ((s - rack_seq) & 0xFFFF) < 0x8000:
                break  # not older than the newest delivered packet
            if pkt.need_resend or pkt.sent_at > rack_sent_at or now - pkt.sent_at < deadline:
                continue
            self._declare_lost(pkt, now)
            resent += 1
            if resent >= MAX_FAST_RESENDS_PER_ACK:
                break

    def queue_write(self, data: bytes) -> None:
        if self._closing or self._closed:
            raise ConnectionResetError("uTP stream is closing")
        if self._error is not None:
            raise self._error
        if not data:
            return
        self._send_buf += data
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

    def _consumed(self, was_low: bool) -> None:
        """Send a window update once a reader frees half the receive buffer."""
        if was_low and self._advertised_wnd() >= MAX_RECV_BUF // 2 and not self._closed \
                and self.state == "connected":
            self.send_state()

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
        was_low = conn._advertised_wnd() < MAX_RECV_BUF // 2
        out = bytes(conn._recv_buf[:n])
        del conn._recv_buf[:n]
        conn._consumed(was_low)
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
        was_low = conn._advertised_wnd() < MAX_RECV_BUF // 2
        if n < 0 or n >= len(conn._recv_buf):
            out = bytes(conn._recv_buf)
            conn._recv_buf.clear()
        else:
            out = bytes(conn._recv_buf[:n])
            del conn._recv_buf[:n]
        conn._consumed(was_low)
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
        if name == "utp_stats":
            return dict(self._conn.stats, cwnd=int(self._conn.cc.cwnd), rto=self._conn.cc.rto)
        return default


class _BufLenProxy:
    __slots__ = ("_fn",)

    def __init__(self, fn):
        self._fn = fn

    def __len__(self) -> int:
        return int(self._fn())


def _native_utp_error(code: int) -> Exception:
    if code == native.UTP_ERR_TIMEOUT:
        return TimeoutError("uTP connection timed out")
    return ConnectionResetError("uTP connection reset by peer")


class _NativeUtpConn:
    """Thin Python stream handle backed by utp.zig UtpMux."""

    def __init__(self, endpoint: "UtpEndpoint", mux: "native.NativeUtpMux",
                 stream_id: int, remote: tuple):
        self.endpoint = endpoint
        self._mux = mux
        self.stream_id = stream_id
        self.remote = remote
        self._loop = endpoint._loop
        self._connected_fut = self._loop.create_future()
        self._read_event = asyncio.Event()
        self._drain_event = asyncio.Event()
        self._drain_event.set()
        self._closed_event = asyncio.Event()
        self._closing = False
        self._closed = False
        self._eof = False
        self._error: BaseException | None = None
        self._read_stash = bytearray()
        self._write_stash = bytearray()
        info = mux.stream_info(stream_id) or {}
        self.recv_id = info.get("recv_id", 0)
        self.send_id = info.get("send_id", 0)
        self._recv_buf = _BufLenProxy(self._recv_buffered)
        self._send_buf = _BufLenProxy(self._send_buffered)
        self.reader = _NativeUtpReader(self)
        self.writer = _NativeUtpWriter(self)

    def _info(self) -> dict:
        if self._mux is None or self._mux._closed:
            return {}
        return self._mux.stream_info(self.stream_id) or {}

    @property
    def seq_nr(self) -> int:
        return self._info().get("seq_nr", 0)

    @property
    def _inflight_bytes(self) -> int:
        return self._info().get("inflight_bytes", 0)

    @property
    def _reorder(self) -> dict:
        n = self._info().get("reorder_count", 0)
        return {} if n == 0 else {i: None for i in range(n)}

    def _advertised_wnd(self) -> int:
        if self._closed:
            return 0
        return self._info().get("advertised_wnd", 0)

    def _recv_buffered(self) -> int:
        return len(self._read_stash) + self._info().get("recv_buffered", 0)

    def _send_buffered(self) -> int:
        return len(self._write_stash) + self._info().get("send_buffered", 0)

    def _push_write_stash(self) -> None:
        if not self._write_stash or self._closed or self._mux._closed:
            return
        rc = self._mux.write(self.stream_id, self._write_stash)
        if rc > 0:
            del self._write_stash[:rc]
        elif rc < 0:
            self._fail(_native_utp_error(-rc))

    def queue_write(self, data: bytes) -> None:
        if self._error is not None:
            raise self._error
        if self._closed or self._closing:
            raise ConnectionResetError("uTP stream is closed")
        if not data:
            return
        if MAX_RTO != 4.0 and self._mux is not None:
            self._mux.set_config(max_rto_ms=max(80, int(MAX_RTO * 1000)))
        if self._write_stash:
            self._write_stash.extend(data)
            self._push_write_stash()
        else:
            rc = self._mux.write(self.stream_id, data)
            if rc < 0:
                err = _native_utp_error(-rc)
                self._fail(err)
                raise err
            if rc < len(data):
                self._write_stash.extend(data[rc:])
        if self._send_buffered() >= MAX_SEND_BUF // 2:
            self._drain_event.clear()

    async def drain(self) -> None:
        while True:
            self._push_write_stash()
            if self._error is not None:
                raise self._error
            if self._closed:
                raise ConnectionResetError("uTP stream is closed")
            if not self._write_stash and self._info().get("send_buffered", 0) < MAX_SEND_BUF // 2:
                return
            self._drain_event.clear()
            await self._drain_event.wait()

    def close(self) -> None:
        if self._closed or self._closing:
            return
        self._closing = True
        self._push_write_stash()
        if self._mux is not None and not self._mux._closed:
            self._mux.close_stream(self.stream_id, reset=False)

    def send_reset_and_close(self) -> None:
        if not self._closed:
            if self._mux is not None and not self._mux._closed:
                self._mux.close_stream(self.stream_id, reset=True)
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
        self._closed_event.set()
        self.endpoint._unregister_native(self)


class _NativeUtpReader:
    """StreamReader-compatible async interface over `_NativeUtpConn`."""

    def __init__(self, conn: _NativeUtpConn):
        self._conn = conn

    def _pull_into_stash(self, want: int) -> int:
        conn = self._conn
        if conn._mux is None or conn._mux._closed:
            conn._eof = True
            return -1
        chunk, rc = conn._mux.read(conn.stream_id, want)
        if rc > 0:
            conn._read_stash.extend(chunk)
        elif rc == -1:
            conn._eof = True
        elif rc < -1:
            conn._fail(_native_utp_error(-(rc + 1)))
        return rc

    async def readexactly(self, n: int) -> bytes:
        if n < 0:
            raise ValueError("readexactly size must be non-negative")
        if n == 0:
            return b""
        conn = self._conn
        while len(conn._read_stash) < n:
            rc = self._pull_into_stash(n - len(conn._read_stash))
            if len(conn._read_stash) >= n:
                break
            if rc > 0:
                continue
            if conn._error is not None and not conn._read_stash:
                raise conn._error
            if conn._eof:
                partial = bytes(conn._read_stash)
                conn._read_stash.clear()
                raise asyncio.IncompleteReadError(partial, n)
            conn._read_event.clear()
            await conn._read_event.wait()
        out = bytes(conn._read_stash[:n])
        del conn._read_stash[:n]
        return out

    async def read(self, n: int = -1) -> bytes:
        conn = self._conn
        while not conn._read_stash:
            rc = self._pull_into_stash(n if n > 0 else 256 * 1024)
            if conn._read_stash:
                break
            if rc > 0:
                continue
            if conn._error is not None:
                raise conn._error
            if conn._eof:
                return b""
            conn._read_event.clear()
            await conn._read_event.wait()
        if n < 0 or n >= len(conn._read_stash):
            out = bytes(conn._read_stash)
            conn._read_stash.clear()
        else:
            out = bytes(conn._read_stash[:n])
            del conn._read_stash[:n]
        return out

    def at_eof(self) -> bool:
        return self._conn._eof and not self._conn._read_stash


class _NativeUtpWriter:
    """StreamWriter-compatible async interface over `_NativeUtpConn`."""

    def __init__(self, conn: _NativeUtpConn):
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
                await self._conn._closed_event.wait()
        except TimeoutError:
            pass
        self._conn._finish_close()
        if self._conn._mux is not None and not self._conn._mux._closed:
            self._conn._mux.drop_stream(self._conn.stream_id)

    def is_closing(self) -> bool:
        return self._conn._closing or self._conn._closed

    def get_extra_info(self, name, default=None):
        if name == "peername":
            return self._conn.remote
        if name == "sockname":
            return self._conn.endpoint.sockname
        if name == "utp":
            return True
        if name == "utp_stats":
            info = self._conn._info()
            return dict(
                fast_retransmits=info.get("fast_retransmits", 0),
                timeout_retransmits=info.get("timeout_retransmits", 0),
                timeouts=info.get("timeouts", 0),
                sacked_packets=info.get("sacked_packets", 0),
                cwnd=int(info.get("cwnd", INIT_CWND)),
                rto=info.get("srtt") or 0.4,
            )
        return default


class _UtpProtocol(asyncio.DatagramProtocol):
    """Fallback receive path for loops without `add_reader` (one datagram per callback)."""

    def __init__(self, endpoint: "UtpEndpoint"):
        self.endpoint = endpoint

    def datagram_received(self, data: bytes, addr) -> None:
        self.endpoint._on_datagram(data, addr)
        self.endpoint._schedule_batch_end()

    def error_received(self, exc) -> None:
        pass


class UtpEndpoint:
    """Single UDP socket multiplexing up to `max_connections` BEP 29 uTP streams."""

    def __init__(self, *, on_accept=None, max_connections: int = 64, clock=perf_counter,
                 drop_hook=None):
        if max_connections < 1:
            raise ValueError("max_connections must be >= 1")
        self._on_accept_cb = on_accept
        self.max_connections = max_connections
        self.clock = clock
        self._drop_hook_cb = drop_hook  # Optional test hook for packet loss / delay simulation.
        self.transport: asyncio.DatagramTransport | None = None  # fallback path only
        self.sockname: tuple | None = None
        self._sock: socket.socket | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._reader_mode = False
        self._native_mux = None
        self._native_streams: dict[int, _NativeUtpConn] = {}
        self._sendq: deque = deque()
        self._conns: dict[tuple, UtpConnection] = {}
        self._batch: dict[UtpConnection, None] = {}
        self._batch_scheduled = False
        self._has_conns = asyncio.Event()
        self._ticker: asyncio.Task | None = None
        self._closed = False
        self._family: int | None = None

    @property
    def on_accept(self):
        return self._on_accept_cb

    @on_accept.setter
    def on_accept(self, cb):
        self._on_accept_cb = cb
        if self._native_mux is not None:
            self._native_mux.set_config(accept_enabled=1 if cb is not None else 0)

    @property
    def _drop_hook(self):
        return self._drop_hook_cb

    @_drop_hook.setter
    def _drop_hook(self, hook):
        self._drop_hook_cb = hook
        if self._native_mux is not None:
            mask = 0
            if hook is not None and getattr(hook, "rate", 0.0) >= 1.0:
                for t in getattr(hook, "types", (ST_DATA, ST_FIN, ST_STATE)):
                    if 0 <= t < 8:
                        mask |= 1 << t
            self._native_mux.set_config(drop_type_mask=mask)

    async def start(self, host: str = "0.0.0.0", port: int = 0) -> int:
        loop = self._loop = asyncio.get_running_loop()
        infos = await loop.getaddrinfo(host, port, type=socket.SOCK_DGRAM, flags=socket.AI_PASSIVE)
        if not infos:
            raise OSError(f"cannot resolve {host!r}")
        family, _, proto, _, addr = infos[0]
        sock = socket.socket(family, socket.SOCK_DGRAM, proto)
        use_native = (
            native.active()
            and self._drop_hook_cb is None
            and self.clock is perf_counter
            and type(self) is UtpEndpoint
        )
        try:
            sock.setblocking(False)
            for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
                try:
                    sock.setsockopt(socket.SOL_SOCKET, opt, SOCKET_BUFFER)
                except OSError:
                    pass
            if family == socket.AF_INET6 and host in ("", "::", "0.0.0.0"):
                try:
                    # One socket for both families; Windows defaults to v6-only.
                    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
                except OSError:
                    pass
            sock = self._bind_udp(sock, addr, host, port, family, proto)
            if use_native:
                self._native_mux = native.NativeUtpMux(
                    loop, sock, max_connections=self.max_connections,
                    accept_enabled=self._on_accept_cb is not None,
                    on_events=self._on_native_events,
                )
                self._sock = sock
                self.sockname = sock.getsockname()
                self._family = sock.family
                return self.sockname[1]
            loop.add_reader(sock.fileno(), self._read_ready)
        except NotImplementedError:
            # No add_reader (Windows Proactor). Keep our socket so the family
            # and V6ONLY choice above survives; asyncio's own socket is v6-only.
            try:
                self.transport, _ = await loop.create_datagram_endpoint(
                    lambda: _UtpProtocol(self), sock=sock)
            except OSError:
                sock.close()
                self.transport, _ = await loop.create_datagram_endpoint(
                    lambda: _UtpProtocol(self), local_addr=(host, port))
            self.sockname = self.transport.get_extra_info("sockname")
        except BaseException:
            sock.close()
            raise
        else:
            self._reader_mode = True
            self._sock = sock
            self.sockname = sock.getsockname()
        self._family = self._socket().family
        self._ticker = asyncio.create_task(self._tick_loop())
        return self.sockname[1]

    def _bind_udp(self, sock, addr, host, port, family, proto):
        """Bind sock to addr. Port 0 retries when Windows rejects the chosen port."""
        attempts = 8 if port == 0 else 1
        last_error = None
        original = sock
        for attempt in range(attempts):
            try:
                sock.bind(addr)
                return sock
            except OSError as error:
                last_error = error
                retryable = (
                    isinstance(error, PermissionError)
                    or getattr(error, "winerror", None) in (10013, 10048)
                    or error.errno in (errno.EACCES, errno.EADDRINUSE, errno.EPERM, 10013, 10048)
                )
                if port != 0 or attempt + 1 == attempts or not retryable:
                    if sock is not original:
                        sock.close()
                    raise
                sock.close()
                sock = socket.socket(family, socket.SOCK_DGRAM, proto)
                sock.setblocking(False)
                for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
                    try:
                        sock.setsockopt(socket.SOL_SOCKET, opt, SOCKET_BUFFER)
                    except OSError:
                        pass
                if family == socket.AF_INET6 and host in ("", "::", "0.0.0.0"):
                    try:
                        sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
                    except OSError:
                        pass
                addr = (addr[0], 0) + tuple(addr[2:])
        if sock is not original:
            sock.close()
        raise last_error

    def _on_native_events(self, batch) -> None:
        if self._closed or self._native_mux is None:
            return
        for stream_id, flags, err, addr in batch:
            conn = self._native_streams.get(stream_id)
            if flags & native.UTP_EV_ACCEPT:
                if conn is None:
                    conn = _NativeUtpConn(self, self._native_mux, stream_id, addr)
                    self._native_streams[stream_id] = conn
                    self._conns[(addr, conn.recv_id)] = conn
                    if self._on_accept_cb is not None:
                        self._on_accept_cb(conn.reader, conn.writer)
            if conn is None:
                continue
            if flags & native.UTP_EV_CONNECTED:
                if not conn._connected_fut.done():
                    conn._connected_fut.set_result(None)
            if flags & native.UTP_EV_READABLE:
                conn._read_event.set()
            if flags & native.UTP_EV_WRITABLE:
                conn._push_write_stash()
                conn._drain_event.set()
            if flags & native.UTP_EV_EOF:
                conn._eof = True
                conn._read_event.set()
            if flags & native.UTP_EV_ERROR:
                conn._fail(_native_utp_error(err))
            elif flags & native.UTP_EV_CLOSED:
                conn._finish_close()

    def _unregister_native(self, conn: _NativeUtpConn) -> None:
        key = (conn.remote, conn.recv_id)
        if self._conns.get(key) is conn:
            del self._conns[key]
        if self._native_streams.get(conn.stream_id) is conn:
            del self._native_streams[conn.stream_id]

    def _socket(self) -> socket.socket:
        if self._sock is not None:
            return self._sock
        return self.transport.get_extra_info("socket")

    @staticmethod
    def _peer_address(addr: tuple) -> tuple:
        """Drop the IPv4-mapped IPv6 prefix so peer identity matches TCP/trackers."""
        host, port = addr[0], addr[1]
        if host.startswith("::ffff:"):
            host = host[7:]
        return host, port

    def _socket_address(self, addr: tuple) -> tuple:
        """A full sockaddr for the endpoint's family.

        IPv4 peers are mapped onto a dual-stack IPv6 socket, and IPv6 addresses
        always carry flowinfo/scopeid: Windows silently drops 2-tuple sends.
        """
        host, port = addr[0], addr[1]
        if self._family == socket.AF_INET6:
            if ":" not in host:
                host = f"::ffff:{host}"
            return host, port, 0, 0
        return host, port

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

    def _read_ready(self) -> None:
        sock = self._sock
        if sock is None:
            return
        recvfrom = sock.recvfrom
        on_datagram = self._on_datagram
        for _ in range(RECV_BATCH):
            try:
                data, addr = recvfrom(MAX_PACKET_SIZE + 1)
            except (BlockingIOError, InterruptedError):
                break
            except OSError:
                continue  # e.g. a queued ICMP error; the next read returns data or blocks
            on_datagram(data, addr)
        self._end_batch()

    def _schedule_batch_end(self) -> None:
        if self._batch and not self._batch_scheduled:
            self._batch_scheduled = True
            self._loop.call_soon(self._end_batch)

    def _end_batch(self) -> None:
        self._batch_scheduled = False
        if not self._batch:
            return
        batch = self._batch
        self._batch = {}
        for conn in batch:
            conn._after_batch()

    def _raw_send(self, data, addr: tuple) -> None:
        """Send one datagram, bypassing `drop_hook` (tests re-inject delayed packets here)."""
        if self._closed:
            return
        if self._native_mux is not None:
            norm = self._peer_address(addr)
            self._native_mux.raw_send(norm[0], norm[1], data)
            return
        if not self._reader_mode:
            if self.transport is not None and not self.transport.is_closing():
                try:
                    self.transport.sendto(data, self._socket_address(addr))
                except OSError:
                    pass
            return
        if self._sendq:
            if len(self._sendq) < MAX_SEND_QUEUE:
                self._sendq.append((bytes(data), addr))
            return
        try:
            self._sock.sendto(data, self._socket_address(addr))
        except (BlockingIOError, InterruptedError):
            self._sendq.append((bytes(data), addr))
            self._loop.add_writer(self._sock.fileno(), self._write_ready)
        except OSError:
            pass

    def _write_ready(self) -> None:
        q = self._sendq
        sock = self._sock
        while q:
            data, addr = q[0]
            try:
                sock.sendto(data, self._socket_address(addr))
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                pass
            q.popleft()
        self._loop.remove_writer(sock.fileno())

    def _send_datagram(self, data, addr: tuple) -> None:
        if self._drop_hook is not None and self._drop_hook(bytes(data), addr):
            return
        self._raw_send(data, addr)

    def _on_datagram(self, data: bytes, addr: tuple) -> None:
        if self._closed:
            return
        n = len(data)
        if n < HEADER_LEN or n > MAX_PACKET_SIZE:
            return
        type_ver, ext, conn_id, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr = _unpack_from(data, 0)
        pkt_type = type_ver >> 4
        if type_ver & 0x0F != UTP_VERSION or pkt_type > ST_SYN:
            return
        if ext == EXT_NONE:
            sack = b""
            payload = data[HEADER_LEN:] if n > HEADER_LEN else b""
        else:
            try:
                sack, pos = _parse_extensions(data, ext)
            except ValueError:
                return
            payload = data[pos:]
        norm_addr = self._peer_address(addr)
        conn = self._conns.get((norm_addr, conn_id))
        if conn is not None:
            conn.on_packet(pkt_type, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, payload,
                           deferred=True)
            self._batch[conn] = None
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
            conn.remote_wnd = wnd_size
            conn.last_remote_ts_diff_us = (timestamp_us(self.clock()) - ts_us) & 0xFFFFFFFF
            self._conns[accept_key] = conn
            self._has_conns.set()
            conn.send_state()
            self.on_accept(conn.reader, conn.writer)

    def _unregister(self, conn: UtpConnection) -> None:
        key = (conn.remote, conn.recv_id)
        if self._conns.get(key) is conn:
            del self._conns[key]
        self._batch.pop(conn, None)

    async def connect(self, addr: tuple, *, timeout: float = 10.0) -> tuple[UtpReader, UtpWriter]:
        if self._closed or (self._sock is None and self.transport is None):
            raise OSError("uTP endpoint is not running")
        if len(self._conns) >= self.max_connections:
            raise OSError("uTP connection limit reached")
        if self._family == socket.AF_INET and ":" in addr[0]:
            raise OSError("uTP address family mismatch")
        norm_addr = self._peer_address(addr)
        # Pick an unused random 16-bit recv_id for this remote peer.
        for _ in range(16):
            recv_id = int.from_bytes(os.urandom(2), "big")
            if (norm_addr, recv_id) not in self._conns:
                break
        else:
            raise OSError("could not allocate uTP connection id")

        if self._native_mux is not None:
            stream_id = self._native_mux.connect(norm_addr[0], norm_addr[1], recv_id)
            if not stream_id:
                raise OSError("could not start native uTP connection")
            conn = _NativeUtpConn(self, self._native_mux, stream_id, norm_addr)
            self._native_streams[stream_id] = conn
            self._conns[(norm_addr, recv_id)] = conn
            try:
                async with asyncio.timeout(timeout):
                    await conn._connected_fut
            except BaseException:
                conn.send_reset_and_close()
                self._native_mux.drop_stream(stream_id)
                raise
            return conn.reader, conn.writer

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
        self._native_streams.clear()
        self._batch.clear()
        if self._native_mux is not None:
            self._native_mux.close()
            self._native_mux = None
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
        elif self._sock is not None:
            if self._reader_mode:
                self._loop.remove_reader(self._sock.fileno())
                if self._sendq:
                    self._loop.remove_writer(self._sock.fileno())
                    self._sendq.clear()
            self._sock.close()
        self._sock = None
