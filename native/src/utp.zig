//! Native BEP 29 uTP (Micro Transport Protocol v1) multiplexed UDP engine.
//!
//! Runs a dedicated Zig I/O thread per UDP socket (epoll + recvmmsg/sendmmsg on
//! Linux, poll on other POSIX, WSAPoll on Windows) so all per-datagram framing,
//! SACK bitmasks, RACK fast retransmit, LEDBAT delay-based congestion control,
//! reordering, and deferred ACKs execute completely GIL-free.
//!
//! Python interacts only at stream boundaries (connect, write, read, close) and
//! wakes over a coalesced self-pipe (`store.notifyPair`) when streams become
//! accepted, connected, readable, writable, EOF, or errored.
const std = @import("std");
const builtin = @import("builtin");
const conn_mod = @import("conn.zig");
const store = @import("store.zig");

const posix = std.posix;
const sys = posix.system;
const linux = std.os.linux;
const windows = std.os.windows;
const ws2 = windows.ws2_32;
const alloc = std.heap.c_allocator;

const is_windows = builtin.os.tag == .windows;
const is_linux = builtin.os.tag == .linux;
const Socket = conn_mod.Socket;
const NotifyFd = store.NotifyFd;
const INVALID_NOTIFY = store.INVALID_NOTIFY;

// ------------------------------------------------------------------ constants

pub const UTP_VERSION: u8 = 1;
pub const ST_DATA: u8 = 0;
pub const ST_FIN: u8 = 1;
pub const ST_STATE: u8 = 2;
pub const ST_RESET: u8 = 3;
pub const ST_SYN: u8 = 4;

pub const EXT_NONE: u8 = 0;
pub const EXT_SACK: u8 = 1;

pub const HEADER_LEN: usize = 20;
pub const MSS: usize = 1380;
pub const MAX_PACKET_SIZE: usize = 1500;
pub const MAX_EXT_BYTES: usize = 128;

pub const TARGET_DELAY_US: i64 = 100_000;
pub const MAX_CWND_INCREASE_PER_RTT: f64 = 3000.0;
pub const INIT_CWND: f64 = 4.0 * @as(f64, MSS);
pub const MIN_CWND: f64 = @as(f64, MSS);
pub const MAX_CWND: f64 = 1024.0 * 1024.0;
pub const LOSS_FACTOR: f64 = 0.5;

pub const MAX_SEND_BUF: usize = 2 * 1024 * 1024;
pub const MAX_RECV_BUF: usize = 2 * 1024 * 1024;
pub const MAX_REORDER_PACKETS: usize = 512;
pub const MAX_INFLIGHT_PACKETS: usize = 512;
pub const MAX_RETRANSMITS: u32 = 6;
pub const MAX_FAST_RESENDS_PER_ACK: u32 = 4;
pub const MAX_REO_MULT: u32 = 4;
pub const REO_DECAY_RECOVERIES: u32 = 16;
pub const MIN_RTO: f64 = 0.08;
pub const DEFAULT_MAX_RTO: f64 = 4.0;
pub const TICK_MS: i32 = 20;
pub const IO_BATCH: usize = 64;
pub const MAX_EVENTS: usize = 256;

// Event flags returned to Python in UtpEvent.flags.
pub const EV_ACCEPT: u32 = 1 << 0;
pub const EV_CONNECTED: u32 = 1 << 1;
pub const EV_READABLE: u32 = 1 << 2;
pub const EV_WRITABLE: u32 = 1 << 3;
pub const EV_EOF: u32 = 1 << 4;
pub const EV_ERROR: u32 = 1 << 5;
pub const EV_CLOSED: u32 = 1 << 6;

// Stream error codes.
pub const ERR_NONE: i32 = 0;
pub const ERR_RESET: i32 = 1;
pub const ERR_TIMEOUT: i32 = 2;
pub const ERR_CLOSED: i32 = 3;

// Stream lifecycle states.
pub const STATE_SYN_SENT: u32 = 0;
pub const STATE_CONNECTED: u32 = 1;
pub const STATE_CLOSING: u32 = 2;
pub const STATE_CLOSED: u32 = 3;

pub const UtpEvent = extern struct {
    stream_id: u64,
    flags: u32,
    err: i32,
    remote_port: u16,
    is_v6: u8,
    _pad: u8,
    remote_ip: [16]u8,
};

pub const UtpStreamInfo = extern struct {
    recv_buffered: u64,
    send_buffered: u64,
    inflight_bytes: u64,
    advertised_wnd: u32,
    state: u32,
    cwnd: f64,
    srtt: f64,
    fast_retransmits: u32,
    timeout_retransmits: u32,
    timeouts: u32,
    sacked_packets: u32,
    seq_nr: u16,
    recv_id: u16,
    send_id: u16,
    err: i16,
    reorder_count: u32,
    _pad: u32,
};

// ------------------------------------------------------------------ helpers

inline fn seqDiff(a: u16, b: u16) i32 {
    const d: i16 = @bitCast(a -% b);
    return @intCast(d);
}

inline fn seqLt(a: u16, b: u16) bool {
    return seqDiff(a, b) < 0;
}

inline fn seqLe(a: u16, b: u16) bool {
    return seqDiff(a, b) <= 0;
}

inline fn wrap32(x: u32) i32 {
    return @bitCast(x);
}

const Clock = struct {
    base: std.time.Instant,

    fn init() Clock {
        return .{ .base = std.time.Instant.now() catch std.mem.zeroes(std.time.Instant) };
    }

    fn nowSec(self: *const Clock) f64 {
        const cur = std.time.Instant.now() catch return 0.0;
        return @as(f64, @floatFromInt(cur.since(self.base))) / 1e9;
    }

    fn nowUs(self: *const Clock) u32 {
        const cur = std.time.Instant.now() catch return 0;
        return @truncate(cur.since(self.base) / 1000);
    }
};

// --------------------------------------------------------------- addressing

pub const PeerAddr = struct {
    is_v6: bool = false,
    port: u16 = 0,
    ip: [16]u8 = @splat(0),

    fn fromRaw(ip_ptr: [*]const u8, is_v6: bool, port: u16) PeerAddr {
        var out = PeerAddr{ .is_v6 = is_v6, .port = port, .ip = @splat(0) };
        if (is_v6) {
            @memcpy(&out.ip, ip_ptr[0..16]);
            out.normalize();
        } else {
            @memcpy(out.ip[0..4], ip_ptr[0..4]);
        }
        return out;
    }

    fn normalize(self: *PeerAddr) void {
        if (!self.is_v6) return;
        const prefix = [12]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff };
        if (std.mem.eql(u8, self.ip[0..12], &prefix)) {
            var v4: [4]u8 = undefined;
            @memcpy(&v4, self.ip[12..16]);
            self.ip = @splat(0);
            @memcpy(self.ip[0..4], &v4);
            self.is_v6 = false;
        }
    }
};

const ConnKey = struct {
    addr: PeerAddr,
    recv_id: u16,
};

const RawSockAddr = if (is_windows) ws2.sockaddr.storage else posix.sockaddr.storage;

fn toSockAddr(addr: PeerAddr, sock_is_v6: bool, out: *RawSockAddr) u32 {
    out.* = std.mem.zeroes(RawSockAddr);
    if (sock_is_v6) {
        const sin6: *if (is_windows) ws2.sockaddr.in6 else posix.sockaddr.in6 = @ptrCast(@alignCast(out));
        sin6.family = if (is_windows) ws2.AF.INET6 else posix.AF.INET6;
        sin6.port = std.mem.nativeToBig(u16, addr.port);
        sin6.flowinfo = 0;
        sin6.scope_id = 0;
        if (addr.is_v6) {
            @memcpy(&sin6.addr, &addr.ip);
        } else {
            sin6.addr = .{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, addr.ip[0], addr.ip[1], addr.ip[2], addr.ip[3] };
        }
        return @sizeOf(@TypeOf(sin6.*));
    } else {
        const sin: *if (is_windows) ws2.sockaddr.in else posix.sockaddr.in = @ptrCast(@alignCast(out));
        sin.family = if (is_windows) ws2.AF.INET else posix.AF.INET;
        sin.port = std.mem.nativeToBig(u16, addr.port);
        const bytes: *[4]u8 = @ptrCast(&sin.addr);
        @memcpy(bytes, addr.ip[0..4]);
        return @sizeOf(@TypeOf(sin.*));
    }
}

fn fromSockAddr(raw: *const RawSockAddr) ?PeerAddr {
    const family: u16 = raw.family;
    const af_inet: u16 = if (is_windows) ws2.AF.INET else posix.AF.INET;
    const af_inet6: u16 = if (is_windows) ws2.AF.INET6 else posix.AF.INET6;
    if (family == af_inet) {
        const sin: *const if (is_windows) ws2.sockaddr.in else posix.sockaddr.in = @ptrCast(@alignCast(raw));
        var addr = PeerAddr{ .is_v6 = false, .port = std.mem.bigToNative(u16, sin.port), .ip = @splat(0) };
        const bytes: *const [4]u8 = @ptrCast(&sin.addr);
        @memcpy(addr.ip[0..4], bytes);
        return addr;
    } else if (family == af_inet6) {
        const sin6: *const if (is_windows) ws2.sockaddr.in6 else posix.sockaddr.in6 = @ptrCast(@alignCast(raw));
        var addr = PeerAddr{ .is_v6 = true, .port = std.mem.bigToNative(u16, sin6.port), .ip = @splat(0) };
        @memcpy(&addr.ip, &sin6.addr);
        addr.normalize();
        return addr;
    }
    return null;
}

// ----------------------------------------------------------------- RingBuf

const RingBuf = struct {
    buf: []u8 = &.{},
    head: usize = 0,
    len: usize = 0,
    cap_limit: usize,

    fn init(limit: usize) RingBuf {
        return .{ .cap_limit = limit };
    }

    fn deinit(self: *RingBuf) void {
        if (self.buf.len > 0) alloc.free(self.buf);
        self.buf = &.{};
        self.head = 0;
        self.len = 0;
    }

    fn ensureRoom(self: *RingBuf, extra: usize) bool {
        const needed = self.len + extra;
        if (needed > self.cap_limit) return false;
        if (needed <= self.buf.len) return true;
        var new_cap: usize = if (self.buf.len == 0) 65536 else self.buf.len;
        while (new_cap < needed) new_cap = @min(self.cap_limit, new_cap * 2);
        const nb = alloc.alloc(u8, new_cap) catch return false;
        if (self.len > 0) {
            const first = @min(self.len, self.buf.len - self.head);
            @memcpy(nb[0..first], self.buf[self.head .. self.head + first]);
            if (first < self.len) {
                @memcpy(nb[first..self.len], self.buf[0 .. self.len - first]);
            }
        }
        if (self.buf.len > 0) alloc.free(self.buf);
        self.buf = nb;
        self.head = 0;
        return true;
    }

    fn push(self: *RingBuf, data: []const u8) usize {
        if (data.len == 0) return 0;
        const avail = self.cap_limit -| self.len;
        const take = @min(data.len, avail);
        if (take == 0) return 0;
        if (!self.ensureRoom(take)) return 0;
        const tail = (self.head + self.len) % self.buf.len;
        const first = @min(take, self.buf.len - tail);
        @memcpy(self.buf[tail .. tail + first], data[0..first]);
        if (first < take) {
            @memcpy(self.buf[0 .. take - first], data[first..take]);
        }
        self.len += take;
        return take;
    }

    fn popInto(self: *RingBuf, out: []u8) usize {
        const take = @min(out.len, self.len);
        if (take == 0) return 0;
        const first = @min(take, self.buf.len - self.head);
        @memcpy(out[0..first], self.buf[self.head .. self.head + first]);
        if (first < take) {
            @memcpy(out[first..take], self.buf[0 .. take - first]);
        }
        self.head = (self.head + take) % self.buf.len;
        self.len -= take;
        if (self.len == 0) self.head = 0;
        return take;
    }
};

// ------------------------------------------------------------------ LEDBAT

const BaseBucket = struct {
    start: f64,
    min_us: u32,
};

pub const Ledbat = struct {
    cwnd: f64 = INIT_CWND,
    ssthresh: f64 = MAX_CWND,
    slow_start: bool = true,
    has_base: bool = false,
    base_delay_us: u32 = 0,
    buckets: [32]BaseBucket = undefined,
    b_head: usize = 0,
    b_len: usize = 0,
    last_queuing_us: i64 = 0,
    has_srtt: bool = false,
    srtt: f64 = 0.0,
    rttvar: f64 = 0.05,
    rto: f64 = 0.4,

    pub fn observeRtt(self: *Ledbat, rtt: f64, max_rto: f64) void {
        if (rtt <= 0.0 or rtt > 30.0) return;
        if (!self.has_srtt) {
            self.has_srtt = true;
            self.srtt = rtt;
            self.rttvar = rtt * 0.5;
        } else {
            self.rttvar = 0.75 * self.rttvar + 0.25 * @abs(self.srtt - rtt);
            self.srtt = 0.875 * self.srtt + 0.125 * rtt;
        }
        const raw = self.srtt + @max(0.05, 4.0 * self.rttvar);
        self.rto = @max(MIN_RTO, @min(max_rto, raw));
    }

    fn updateBase(self: *Ledbat, ts_diff_us: u32, now: f64) void {
        if (!self.has_base) {
            self.has_base = true;
            self.base_delay_us = ts_diff_us;
            self.buckets[0] = .{ .start = now, .min_us = ts_diff_us };
            self.b_head = 0;
            self.b_len = 1;
            return;
        }
        const last_idx = (self.b_head + self.b_len - 1) % self.buckets.len;
        if (now - self.buckets[last_idx].start >= 5.0) {
            if (self.b_len == self.buckets.len) {
                self.b_head = (self.b_head + 1) % self.buckets.len;
                self.b_len -= 1;
            }
            const next_idx = (self.b_head + self.b_len) % self.buckets.len;
            self.buckets[next_idx] = .{ .start = now, .min_us = ts_diff_us };
            self.b_len += 1;
        } else if (wrap32(ts_diff_us -% self.buckets[last_idx].min_us) < 0) {
            self.buckets[last_idx].min_us = ts_diff_us;
        }
        var expired = false;
        const cutoff = now - 120.0;
        while (self.b_len > 1 and self.buckets[self.b_head].start < cutoff) {
            self.b_head = (self.b_head + 1) % self.buckets.len;
            self.b_len -= 1;
            expired = true;
        }
        if (expired) {
            var best = self.buckets[self.b_head].min_us;
            var i: usize = 1;
            while (i < self.b_len) : (i += 1) {
                const v = self.buckets[(self.b_head + i) % self.buckets.len].min_us;
                if (wrap32(v -% best) < 0) best = v;
            }
            self.base_delay_us = best;
        } else if (wrap32(ts_diff_us -% self.base_delay_us) < 0) {
            self.base_delay_us = ts_diff_us;
        }
    }

    pub fn observeDelay(self: *Ledbat, ts_diff_us: u32, acked_bytes: usize, now: f64) void {
        if (ts_diff_us == 0 or acked_bytes == 0) return;
        self.updateBase(ts_diff_us, now);
        const queuing: i64 = @max(@as(i64, 0), @as(i64, wrap32(ts_diff_us -% self.base_delay_us)));
        self.last_queuing_us = queuing;

        const off_target = @as(f64, @floatFromInt(TARGET_DELAY_US - queuing)) / @as(f64, @floatFromInt(TARGET_DELAY_US));
        const delay_factor = @max(-1.0, @min(1.0, off_target));
        if (queuing > @divTrunc(TARGET_DELAY_US, 2)) {
            self.slow_start = false;
        }
        const acked = @as(f64, @floatFromInt(acked_bytes));
        var gain: f64 = undefined;
        if (self.slow_start and delay_factor > 0.0) {
            gain = acked * delay_factor;
        } else {
            const window_factor = @min(1.0, acked / @max(MIN_CWND, self.cwnd));
            gain = MAX_CWND_INCREASE_PER_RTT * delay_factor * window_factor;
        }
        self.cwnd = @max(MIN_CWND, @min(MAX_CWND, self.cwnd + gain));
        if (self.slow_start and self.cwnd >= self.ssthresh) {
            self.slow_start = false;
        }
    }

    pub fn onLoss(self: *Ledbat) void {
        self.cwnd = @max(MIN_CWND, self.cwnd * LOSS_FACTOR);
        self.ssthresh = self.cwnd;
        self.slow_start = false;
    }

    pub fn onTimeout(self: *Ledbat) void {
        self.ssthresh = @max(2.0 * MIN_CWND, self.cwnd * LOSS_FACTOR);
        self.cwnd = MIN_CWND;
        self.slow_start = true;
    }
};

// ----------------------------------------------------------------- packets

const InflightPkt = struct {
    seq_nr: u16,
    pkt_type: u8,
    sacked: bool = false,
    resends: u16 = 0,
    transmissions: u16 = 1,
    len: u16 = 0,
    sent_at: f64 = 0.0,
    first_sent: f64 = 0.0,
    data: [MSS]u8 = undefined,
};

const ReorderPkt = struct {
    len: u16,
    data: [MSS]u8,
};

const TxDatagram = struct {
    addr: PeerAddr,
    len: u16,
    buf: [MAX_PACKET_SIZE]u8,
};

fn packHeader(
    buf: []u8,
    pkt_type: u8,
    ext: u8,
    conn_id: u16,
    ts_us: u32,
    ts_diff_us: u32,
    wnd_size: u32,
    seq_nr: u16,
    ack_nr: u16,
) void {
    buf[0] = ((pkt_type & 0x0F) << 4) | UTP_VERSION;
    buf[1] = ext;
    std.mem.writeInt(u16, buf[2..4], conn_id, .big);
    std.mem.writeInt(u32, buf[4..8], ts_us, .big);
    std.mem.writeInt(u32, buf[8..12], ts_diff_us, .big);
    std.mem.writeInt(u32, buf[12..16], wnd_size, .big);
    std.mem.writeInt(u16, buf[16..18], seq_nr, .big);
    std.mem.writeInt(u16, buf[18..20], ack_nr, .big);
}

// --------------------------------------------------------------- UtpStream

const UtpStream = struct {
    id: u64,
    remote: PeerAddr,
    recv_id: u16,
    send_id: u16,
    state: u32,
    err: i32 = ERR_NONE,

    seq_nr: u16,
    ack_nr: u16 = 0,
    remote_wnd: u32 = MAX_RECV_BUF,
    last_remote_ts_diff_us: u32 = 0,

    cc: Ledbat = .{},
    send_buf: RingBuf = RingBuf.init(MAX_SEND_BUF),
    recv_buf: RingBuf = RingBuf.init(MAX_RECV_BUF),
    inflight: std.AutoHashMapUnmanaged(u16, *InflightPkt) = .{},
    inflight_bytes: usize = 0,
    unacked_bytes: usize = 0,
    reorder: std.AutoHashMapUnmanaged(u16, *ReorderPkt) = .{},

    fin_queued: bool = false,
    fin_sent: bool = false,
    fin_seq: u16 = 0,
    has_peer_fin: bool = false,
    peer_fin_seq: u16 = 0,
    eof_received: bool = false,

    // Retransmission & RACK state.
    rto_deadline: f64 = 0.0,
    consecutive_timeouts: u32 = 0,
    has_recovery: bool = false,
    recovery_seq: u16 = 0,
    has_min_rtt: bool = false,
    min_rtt: f64 = 0.0,
    reo_mult: u32 = 1,
    clean_recoveries: u32 = 0,
    rack_xmit_ts: f64 = 0.0,
    has_max_acked: bool = false,
    max_acked_seq: u16 = 0,

    // Deferred ACK & Python event coalescing.
    ack_needed: bool = false,
    zero_wnd_probe_at: f64 = 0.0,
    pending_events: u32 = 0,
    closed_reported: bool = false,
    was_write_full: bool = false,

    // Stats.
    fast_retransmits: u32 = 0,
    timeout_retransmits: u32 = 0,
    timeouts: u32 = 0,
    sacked_packets: u32 = 0,

    fn create(id: u64, remote: PeerAddr, recv_id: u16, send_id: u16, initiator: bool) ?*UtpStream {
        const s = alloc.create(UtpStream) catch return null;
        var init_seq: u16 = 1;
        if (!initiator) {
            var rbytes: [2]u8 = undefined;
            std.crypto.random.bytes(&rbytes);
            init_seq = std.mem.readInt(u16, &rbytes, .big);
            if (init_seq == 0) init_seq = 1;
        }
        s.* = .{
            .id = id,
            .remote = remote,
            .recv_id = recv_id,
            .send_id = send_id,
            .state = if (initiator) STATE_SYN_SENT else STATE_CONNECTED,
            .seq_nr = init_seq,
        };
        return s;
    }

    fn destroy(self: *UtpStream) void {
        var it_in = self.inflight.valueIterator();
        while (it_in.next()) |p| alloc.destroy(p.*);
        self.inflight.deinit(alloc);
        var it_re = self.reorder.valueIterator();
        while (it_re.next()) |p| alloc.destroy(p.*);
        self.reorder.deinit(alloc);
        self.send_buf.deinit();
        self.recv_buf.deinit();
        alloc.destroy(self);
    }

    fn advertisedWnd(self: *const UtpStream) u32 {
        const used = self.recv_buf.len + self.reorder.count() * MSS;
        if (used >= MAX_RECV_BUF) return 0;
        return @intCast(MAX_RECV_BUF - used);
    }

    fn reoWindow(self: *const UtpStream) f64 {
        const base = if (self.has_min_rtt) self.min_rtt else (if (self.cc.has_srtt) self.cc.srtt else 0.02);
        var w = base * 0.25 * @as(f64, @floatFromInt(self.reo_mult));
        if (self.cc.has_srtt) w = @min(w, self.cc.srtt);
        return @max(0.002, w);
    }

    fn buildSack(self: *const UtpStream, out: *[32]u8) usize {
        if (self.reorder.count() == 0) return 0;
        var max_bit: i32 = -1;
        out.* = @splat(0);
        var it = self.reorder.keyIterator();
        while (it.next()) |kp| {
            const offset = seqDiff(kp.*, self.ack_nr) - 2;
            if (offset >= 0 and offset < 256) {
                const idx: usize = @intCast(offset);
                out[idx >> 3] |= @as(u8, 1) << @intCast(idx & 7);
                if (offset > max_bit) max_bit = offset;
            }
        }
        if (max_bit < 0) return 0;
        const nbytes = (@as(usize, @intCast(max_bit)) / 8) + 1;
        return ((nbytes + 3) / 4) * 4;
    }

    fn queuePacket(self: *UtpStream, mux: *UtpMux, pkt_type: u8, seq_nr: u16, payload: []const u8, with_sack: bool) void {
        const conn_id = if (pkt_type == ST_SYN) self.recv_id else self.send_id;
        var sack_buf: [32]u8 = undefined;
        const sack_len: usize = if (with_sack and pkt_type == ST_STATE) self.buildSack(&sack_buf) else 0;
        const total = HEADER_LEN + (if (sack_len > 0) 2 + sack_len else 0) + payload.len;
        if (total > MAX_PACKET_SIZE) return;

        var d: TxDatagram = undefined;
        d.addr = self.remote;
        d.len = @intCast(total);
        packHeader(
            d.buf[0..HEADER_LEN],
            pkt_type,
            if (sack_len > 0) EXT_SACK else EXT_NONE,
            conn_id,
            mux.clock.nowUs(),
            self.last_remote_ts_diff_us,
            self.advertisedWnd(),
            seq_nr,
            self.ack_nr,
        );
        var pos: usize = HEADER_LEN;
        if (sack_len > 0) {
            d.buf[pos] = EXT_NONE;
            d.buf[pos + 1] = @intCast(sack_len);
            pos += 2;
            @memcpy(d.buf[pos .. pos + sack_len], sack_buf[0..sack_len]);
            pos += sack_len;
        }
        if (payload.len > 0) {
            @memcpy(d.buf[pos .. pos + payload.len], payload);
        }
        mux.enqueueTx(&d, pkt_type);
    }

    fn sendSyn(self: *UtpStream, mux: *UtpMux, now: f64) void {
        const pkt = alloc.create(InflightPkt) catch return;
        pkt.* = .{
            .seq_nr = self.seq_nr,
            .pkt_type = ST_SYN,
            .len = 0,
            .sent_at = now,
            .first_sent = now,
        };
        if (self.inflight.put(alloc, pkt.seq_nr, pkt)) |_| {
            self.queuePacket(mux, ST_SYN, pkt.seq_nr, &.{}, false);
            self.seq_nr +%= 1;
            self.rto_deadline = now + self.cc.rto;
        } else |_| {
            alloc.destroy(pkt);
        }
    }

    fn sendState(self: *UtpStream, mux: *UtpMux) void {
        self.ack_needed = false;
        self.queuePacket(mux, ST_STATE, self.seq_nr, &.{}, true);
    }

    fn sendReset(self: *UtpStream, mux: *UtpMux) void {
        self.queuePacket(mux, ST_RESET, self.seq_nr, &.{}, false);
    }

    fn flushSend(self: *UtpStream, mux: *UtpMux, now: f64) void {
        if (self.state != STATE_CONNECTED and self.state != STATE_CLOSING) return;
        const max_wnd: usize = @min(@as(usize, @intFromFloat(self.cc.cwnd)), @as(usize, self.remote_wnd));

        // Zero-window probe when receiver advertised < MSS and nothing is in flight.
        if (self.send_buf.len > 0 and self.remote_wnd < MSS and self.inflight.count() == 0) {
            if (now >= self.zero_wnd_probe_at) {
                self.zero_wnd_probe_at = now + @max(0.1, self.cc.rto);
                const pkt = alloc.create(InflightPkt) catch return;
                const n = self.send_buf.popInto(pkt.data[0..1]);
                if (n == 0) {
                    alloc.destroy(pkt);
                    return;
                }
                pkt.* = .{
                    .seq_nr = self.seq_nr,
                    .pkt_type = ST_DATA,
                    .len = 1,
                    .sent_at = now,
                    .first_sent = now,
                    .data = pkt.data,
                };
                if (self.inflight.put(alloc, pkt.seq_nr, pkt)) |_| {
                    self.inflight_bytes += 1;
                    self.unacked_bytes += 1;
                    self.ack_needed = false;
                    self.queuePacket(mux, ST_DATA, pkt.seq_nr, pkt.data[0..1], false);
                    self.seq_nr +%= 1;
                    self.rto_deadline = now + self.cc.rto;
                } else |_| {
                    alloc.destroy(pkt);
                }
            }
            return;
        }

        var burst: usize = 0;
        while (self.send_buf.len > 0 and self.inflight.count() < MAX_INFLIGHT_PACKETS and burst < 32) {
            if (self.unacked_bytes >= max_wnd) break;
            const room = max_wnd - self.unacked_bytes;
            const take = @min(MSS, @min(self.send_buf.len, room));
            if (take == 0) break;
            // Avoid tinygrams unless draining the tail or filling a small window.
            if (take < MSS and self.send_buf.len >= MSS and self.unacked_bytes > 0) break;

            const pkt = alloc.create(InflightPkt) catch break;
            const n = self.send_buf.popInto(pkt.data[0..take]);
            if (n == 0) {
                alloc.destroy(pkt);
                break;
            }
            pkt.* = .{
                .seq_nr = self.seq_nr,
                .pkt_type = ST_DATA,
                .len = @intCast(n),
                .sent_at = now,
                .first_sent = now,
                .data = pkt.data,
            };
            if (self.inflight.put(alloc, pkt.seq_nr, pkt)) |_| {
                self.inflight_bytes += n;
                self.unacked_bytes += n;
                self.ack_needed = false;
                self.queuePacket(mux, ST_DATA, pkt.seq_nr, pkt.data[0..n], false);
                self.seq_nr +%= 1;
                burst += 1;
                if (self.rto_deadline == 0.0) self.rto_deadline = now + self.cc.rto;
            } else |_| {
                alloc.destroy(pkt);
                break;
            }
        }

        if (self.was_write_full and self.send_buf.len < MAX_SEND_BUF / 2) {
            self.was_write_full = false;
            mux.markEvent(self, EV_WRITABLE);
        }

        if (self.fin_queued and !self.fin_sent and self.send_buf.len == 0 and self.inflight.count() < MAX_INFLIGHT_PACKETS) {
            const pkt = alloc.create(InflightPkt) catch return;
            pkt.* = .{
                .seq_nr = self.seq_nr,
                .pkt_type = ST_FIN,
                .len = 0,
                .sent_at = now,
                .first_sent = now,
            };
            if (self.inflight.put(alloc, pkt.seq_nr, pkt)) |_| {
                self.fin_sent = true;
                self.fin_seq = pkt.seq_nr;
                self.ack_needed = false;
                self.queuePacket(mux, ST_FIN, pkt.seq_nr, &.{}, false);
                self.seq_nr +%= 1;
                if (self.rto_deadline == 0.0) self.rto_deadline = now + self.cc.rto;
            } else |_| {
                alloc.destroy(pkt);
            }
        }
    }

    fn triggerLoss(self: *UtpStream) void {
        if (self.has_recovery and seqLt(self.max_acked_seq, self.recovery_seq)) return;
        self.cc.onLoss();
        self.has_recovery = true;
        self.recovery_seq = self.seq_nr -% 1;
    }

    fn processAck(self: *UtpStream, mux: *UtpMux, ack_nr: u16, ts_diff_us: u32, sack: []const u8, now: f64) void {
        // Ignore ACKs for sequence numbers never sent.
        if (seqDiff(ack_nr, self.seq_nr -% 1) > 0) return;

        var acked_bytes: usize = 0;
        var newly_acked = false;
        var sample_rtt: f64 = 0.0;
        var spurious = false;

        // Collect cumulatively ACKed packets.
        var to_remove: [MAX_INFLIGHT_PACKETS]u16 = undefined;
        var n_rem: usize = 0;
        var it = self.inflight.iterator();
        while (it.next()) |entry| {
            const seq = entry.key_ptr.*;
            if (seqLe(seq, ack_nr)) {
                to_remove[n_rem] = seq;
                n_rem += 1;
            }
        }
        for (to_remove[0..n_rem]) |seq| {
            if (self.inflight.fetchRemove(seq)) |kv| {
                const pkt = kv.value;
                newly_acked = true;
                if (pkt.len > 0) {
                    self.inflight_bytes -|= pkt.len;
                    if (!pkt.sacked) {
                        self.unacked_bytes -|= pkt.len;
                        acked_bytes += pkt.len;
                    }
                }
                if (pkt.transmissions == 1) {
                    const rtt = now - pkt.first_sent;
                    if (rtt > 0.0) {
                        if (sample_rtt == 0.0 or rtt < sample_rtt) sample_rtt = rtt;
                    }
                } else if (now - pkt.sent_at < (if (self.has_min_rtt) self.min_rtt * 0.5 else 0.005)) {
                    spurious = true;
                }
                if (pkt.sent_at > self.rack_xmit_ts) self.rack_xmit_ts = pkt.sent_at;
                if (!self.has_max_acked or seqDiff(seq, self.max_acked_seq) > 0) {
                    self.has_max_acked = true;
                    self.max_acked_seq = seq;
                }
                alloc.destroy(pkt);
            }
        }

        // Process SACK bitmask (bit i corresponds to ack_nr + 2 + i).
        var newly_sacked: usize = 0;
        if (sack.len > 0) {
            const max_bits = @min(sack.len * 8, 256);
            var bit: usize = 0;
            while (bit < max_bits) : (bit += 1) {
                if ((sack[bit >> 3] & (@as(u8, 1) << @intCast(bit & 7))) == 0) continue;
                const seq = ack_nr +% @as(u16, @intCast(bit + 2));
                if (self.inflight.get(seq)) |pkt| {
                    if (!pkt.sacked) {
                        pkt.sacked = true;
                        newly_sacked += 1;
                        self.sacked_packets += 1;
                        if (pkt.len > 0) {
                            self.unacked_bytes -|= pkt.len;
                            acked_bytes += pkt.len;
                        }
                        if (pkt.transmissions == 1) {
                            const rtt = now - pkt.first_sent;
                            if (rtt > 0.0 and (sample_rtt == 0.0 or rtt < sample_rtt)) sample_rtt = rtt;
                        }
                        if (pkt.sent_at > self.rack_xmit_ts) self.rack_xmit_ts = pkt.sent_at;
                        if (!self.has_max_acked or seqDiff(seq, self.max_acked_seq) > 0) {
                            self.has_max_acked = true;
                            self.max_acked_seq = seq;
                        }
                    }
                }
            }
        }

        if (spurious and self.reo_mult < MAX_REO_MULT) {
            self.reo_mult += 1;
            self.clean_recoveries = 0;
        }
        if (sample_rtt > 0.0) {
            if (!self.has_min_rtt or sample_rtt < self.min_rtt) {
                self.has_min_rtt = true;
                self.min_rtt = sample_rtt;
            }
            self.cc.observeRtt(sample_rtt, mux.max_rto);
        }
        if (acked_bytes > 0) {
            self.cc.observeDelay(ts_diff_us, acked_bytes, now);
        }
        if (newly_acked) {
            self.consecutive_timeouts = 0;
            if (self.has_recovery and seqDiff(ack_nr, self.recovery_seq) >= 0) {
                self.has_recovery = false;
                if (!spurious and self.reo_mult > 1) {
                    self.clean_recoveries += 1;
                    if (self.clean_recoveries >= REO_DECAY_RECOVERIES) {
                        self.reo_mult = 1;
                        self.clean_recoveries = 0;
                    }
                }
            }
            self.rto_deadline = if (self.inflight.count() > 0) now + self.cc.rto else 0.0;
        }

        // RACK / 3-SACK fast retransmit.
        if (self.inflight.count() > 0 and (newly_sacked > 0 or newly_acked)) {
            self.checkFastRetransmit(mux, now);
        }

        // Check graceful close completion (FIN ACKed and peer EOF seen or closing).
        if (self.fin_sent and self.inflight.count() == 0 and self.send_buf.len == 0 and
            (self.eof_received or self.state == STATE_CLOSING))
        {
            if (self.eof_received) {
                self.finishClose(mux, ERR_NONE);
            }
        }
    }

    fn checkFastRetransmit(self: *UtpStream, mux: *UtpMux, now: f64) void {
        if (self.rack_xmit_ts == 0.0) return;
        const reo_wnd = self.reoWindow();
        var resent: u32 = 0;
        var it = self.inflight.valueIterator();
        while (it.next()) |pp| {
            if (resent >= MAX_FAST_RESENDS_PER_ACK) break;
            const pkt = pp.*;
            if (pkt.sacked or pkt.pkt_type == ST_SYN) continue;
            if (self.has_max_acked and seqDiff(self.max_acked_seq, pkt.seq_nr) <= 0) continue;

            // Count SACKed packets after pkt.seq_nr.
            var sacked_after: u32 = 0;
            var it2 = self.inflight.valueIterator();
            while (it2.next()) |pp2| {
                const p2 = pp2.*;
                if (p2.sacked and seqDiff(p2.seq_nr, pkt.seq_nr) > 0) sacked_after += 1;
            }
            const rack_expired = self.rack_xmit_ts >= pkt.sent_at + reo_wnd;
            if (sacked_after >= 3 and rack_expired) {
                self.triggerLoss();
                pkt.sent_at = now;
                pkt.resends += 1;
                pkt.transmissions += 1;
                self.fast_retransmits += 1;
                resent += 1;
                self.queuePacket(mux, pkt.pkt_type, pkt.seq_nr, pkt.data[0..pkt.len], false);
            }
        }
    }

    fn deliverPayload(self: *UtpStream, mux: *UtpMux, seq_nr: u16, payload: []const u8) void {
        const expected = self.ack_nr +% 1;
        const diff = seqDiff(seq_nr, expected);
        if (diff < 0) {
            self.ack_needed = true;
            return;
        }
        if (diff == 0) {
            if (payload.len > 0) {
                if (self.recv_buf.len + payload.len > MAX_RECV_BUF) {
                    self.ack_needed = true;
                    return; // drop & re-advertise 0 window; sender will retry
                }
                _ = self.recv_buf.push(payload);
                mux.markEvent(self, EV_READABLE);
            }
            self.ack_nr = seq_nr;
            // Drain contiguous reorder queue.
            while (true) {
                const next_seq = self.ack_nr +% 1;
                const entry = self.reorder.get(next_seq) orelse break;
                if (self.recv_buf.len + entry.len > MAX_RECV_BUF) break;
                _ = self.reorder.remove(next_seq);
                if (entry.len > 0) {
                    _ = self.recv_buf.push(entry.data[0..entry.len]);
                    mux.markEvent(self, EV_READABLE);
                }
                alloc.destroy(entry);
                self.ack_nr = next_seq;
            }
            self.ack_needed = true;
            self.checkPeerFin(mux);
        } else {
            // Out-of-order: buffer if within reorder limit and window.
            if (diff < MAX_REORDER_PACKETS and self.reorder.count() < MAX_REORDER_PACKETS and
                !self.reorder.contains(seq_nr) and payload.len <= MSS)
            {
                const rp = alloc.create(ReorderPkt) catch return;
                rp.len = @intCast(payload.len);
                if (payload.len > 0) @memcpy(rp.data[0..payload.len], payload);
                if (self.reorder.put(alloc, seq_nr, rp)) |_| {} else |_| alloc.destroy(rp);
            }
            self.ack_needed = true;
        }
    }

    fn checkPeerFin(self: *UtpStream, mux: *UtpMux) void {
        if (!self.has_peer_fin or self.eof_received) return;
        // Peer FIN is complete once every sequence number before peer_fin_seq arrived.
        if (seqDiff(self.ack_nr, self.peer_fin_seq -% 1) >= 0) {
            if (self.ack_nr == self.peer_fin_seq -% 1) {
                self.ack_nr = self.peer_fin_seq;
            }
            self.eof_received = true;
            self.ack_needed = true;
            mux.markEvent(self, EV_EOF);
            if (self.fin_sent and self.inflight.count() == 0 and self.send_buf.len == 0) {
                self.sendState(mux);
                self.finishClose(mux, ERR_NONE);
            }
        }
    }

    fn onPacket(
        self: *UtpStream,
        mux: *UtpMux,
        pkt_type: u8,
        ts_us: u32,
        ts_diff_us: u32,
        wnd_size: u32,
        seq_nr: u16,
        ack_nr: u16,
        sack: []const u8,
        payload: []const u8,
        now: f64,
    ) void {
        if (self.state == STATE_CLOSED) return;
        self.last_remote_ts_diff_us = mux.clock.nowUs() -% ts_us;
        self.remote_wnd = wnd_size;

        if (pkt_type == ST_RESET) {
            self.finishClose(mux, ERR_RESET);
            return;
        }

        if (self.state == STATE_SYN_SENT) {
            if (pkt_type == ST_STATE) {
                self.ack_nr = seq_nr -% 1;
                self.state = STATE_CONNECTED;
                self.processAck(mux, ack_nr, ts_diff_us, sack, now);
                mux.markEvent(self, EV_CONNECTED);
                self.flushSend(mux, now);
            }
            return;
        }

        self.processAck(mux, ack_nr, ts_diff_us, sack, now);
        if (self.state == STATE_CLOSED) return;

        switch (pkt_type) {
            ST_DATA => self.deliverPayload(mux, seq_nr, payload),
            ST_FIN => {
                if (payload.len > 0) self.deliverPayload(mux, seq_nr, payload);
                self.has_peer_fin = true;
                self.peer_fin_seq = seq_nr;
                self.checkPeerFin(mux);
            },
            ST_STATE => {},
            ST_SYN => {
                // Duplicate SYN on accepted stream: re-send SYN-ACK.
                self.ack_needed = true;
            },
            else => {},
        }
        self.flushSend(mux, now);
    }

    fn onTick(self: *UtpStream, mux: *UtpMux, now: f64) void {
        if (self.state == STATE_CLOSED) return;

        // RACK tail-loss recovery: if an unsacked packet precedes max_acked_seq and
        // now >= rack_xmit_ts + reo_wnd, resend it without waiting for RTO.
        if (self.inflight.count() > 0 and self.has_max_acked and self.rack_xmit_ts > 0.0) {
            const reo_wnd = self.reoWindow();
            if (now >= self.rack_xmit_ts + reo_wnd) {
                var resent: u32 = 0;
                var it = self.inflight.valueIterator();
                while (it.next()) |pp| {
                    if (resent >= MAX_FAST_RESENDS_PER_ACK) break;
                    const pkt = pp.*;
                    if (pkt.sacked or pkt.pkt_type == ST_SYN) continue;
                    if (seqDiff(self.max_acked_seq, pkt.seq_nr) > 0 and now >= pkt.sent_at + reo_wnd) {
                        self.triggerLoss();
                        pkt.sent_at = now;
                        pkt.resends += 1;
                        pkt.transmissions += 1;
                        self.fast_retransmits += 1;
                        resent += 1;
                        self.queuePacket(mux, pkt.pkt_type, pkt.seq_nr, pkt.data[0..pkt.len], false);
                    }
                }
            }
        }

        // Connection-level RTO timeout.
        if (self.inflight.count() > 0 and self.rto_deadline > 0.0 and now >= self.rto_deadline) {
            self.consecutive_timeouts += 1;
            self.timeouts += 1;
            if (self.consecutive_timeouts > MAX_RETRANSMITS) {
                self.finishClose(mux, ERR_TIMEOUT);
                return;
            }
            self.cc.onTimeout();
            self.has_recovery = false;
            const backoff = @min(mux.max_rto, self.cc.rto * @as(f64, @floatFromInt(@as(u32, 1) << @intCast(@min(self.consecutive_timeouts - 1, 5)))));
            self.rto_deadline = now + backoff;

            // Resend earliest unacked packet (or SYN/FIN) immediately, paced by cwnd.
            var oldest: ?*InflightPkt = null;
            var it = self.inflight.valueIterator();
            while (it.next()) |pp| {
                const pkt = pp.*;
                if (pkt.sacked) continue;
                if (oldest == null or seqLt(pkt.seq_nr, oldest.?.seq_nr)) oldest = pkt;
            }
            if (oldest) |pkt| {
                pkt.sent_at = now;
                pkt.resends += 1;
                pkt.transmissions += 1;
                self.timeout_retransmits += 1;
                self.queuePacket(mux, pkt.pkt_type, pkt.seq_nr, pkt.data[0..pkt.len], false);
            }
        }

        self.flushSend(mux, now);
        if (self.ack_needed) self.sendState(mux);
    }

    fn finishClose(self: *UtpStream, mux: *UtpMux, err_code: i32) void {
        if (self.state == STATE_CLOSED) return;
        self.state = STATE_CLOSED;
        if (err_code != ERR_NONE) self.err = err_code;
        const key = ConnKey{ .addr = self.remote, .recv_id = self.recv_id };
        _ = mux.by_key.remove(key);
        var flags: u32 = EV_CLOSED;
        if (err_code != ERR_NONE) flags |= EV_ERROR;
        mux.markEvent(self, flags);
    }
};

// ------------------------------------------------------------------ UtpMux

const linux_mmsg = if (is_linux) struct {
    const mmsghdr = extern struct {
        msg_hdr: posix.msghdr,
        msg_len: c_uint,
    };
    const mmsghdr_const = extern struct {
        msg_hdr: posix.msghdr_const,
        msg_len: c_uint,
    };
    extern "c" fn recvmmsg(
        sockfd: c_int,
        msgvec: [*]mmsghdr,
        vlen: c_uint,
        flags: c_uint,
        timeout: ?*anyopaque,
    ) c_int;
    extern "c" fn sendmmsg(
        sockfd: c_int,
        msgvec: [*]mmsghdr_const,
        vlen: c_uint,
        flags: c_uint,
    ) c_int;
} else struct {};

pub const UtpMux = struct {
    fd: Socket,
    is_v6: bool,
    max_conns: u32,
    accept_enabled: bool,
    max_rto: f64 = DEFAULT_MAX_RTO,
    drop_type_mask: u8 = 0,
    clock: Clock,

    mutex: std.Thread.Mutex = .{},
    stopping: bool = false,
    next_id: u64 = 1,
    by_id: std.AutoHashMapUnmanaged(u64, *UtpStream) = .{},
    by_key: std.AutoHashMapUnmanaged(ConnKey, *UtpStream) = .{},
    events: std.ArrayListUnmanaged(UtpEvent) = .{},
    wake_pending: bool = false,

    // Pending outgoing datagrams queued during one processing step.
    tx_buf: [IO_BATCH]TxDatagram = undefined,
    tx_len: usize = 0,

    wake: [2]NotifyFd = .{ INVALID_NOTIFY, INVALID_NOTIFY },
    ctrl: [2]NotifyFd = .{ INVALID_NOTIFY, INVALID_NOTIFY },
    epfd: i32 = -1,
    thread: ?std.Thread = null,

    pub fn create(fd: Socket, is_v6: bool, max_conns: u32, accept_enabled: bool) ?*UtpMux {
        const self = alloc.create(UtpMux) catch return null;
        self.* = .{
            .fd = fd,
            .is_v6 = is_v6,
            .max_conns = @max(1, max_conns),
            .accept_enabled = accept_enabled,
            .clock = Clock.init(),
        };
        self.wake = store.notifyPair() catch {
            alloc.destroy(self);
            return null;
        };
        self.ctrl = store.notifyPair() catch {
            store.closeNotify(self.wake[0]);
            store.closeNotify(self.wake[1]);
            alloc.destroy(self);
            return null;
        };
        if (comptime is_linux) {
            self.epfd = @intCast(posix.epoll_create1(@intCast(linux.EPOLL.CLOEXEC)) catch {
                self.closeFds();
                alloc.destroy(self);
                return null;
            });
            var ev_ctrl = sys.epoll_event{ .events = linux.EPOLL.IN, .data = .{ .u64 = 0 } };
            var ev_sock = sys.epoll_event{ .events = linux.EPOLL.IN, .data = .{ .u64 = 1 } };
            posix.epoll_ctl(@intCast(self.epfd), linux.EPOLL.CTL_ADD, self.ctrl[0], &ev_ctrl) catch {
                self.closeFds();
                alloc.destroy(self);
                return null;
            };
            posix.epoll_ctl(@intCast(self.epfd), linux.EPOLL.CTL_ADD, self.fd, &ev_sock) catch {
                self.closeFds();
                alloc.destroy(self);
                return null;
            };
        }
        self.thread = std.Thread.spawn(.{}, runThread, .{self}) catch {
            self.closeFds();
            alloc.destroy(self);
            return null;
        };
        return self;
    }

    pub fn destroy(self: *UtpMux) void {
        self.mutex.lock();
        self.stopping = true;
        self.mutex.unlock();
        store.writeNotify(self.ctrl[1]);
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }
        self.mutex.lock();
        var it = self.by_id.valueIterator();
        while (it.next()) |sp| sp.*.destroy();
        self.by_id.deinit(alloc);
        self.by_key.deinit(alloc);
        self.events.deinit(alloc);
        self.mutex.unlock();
        self.closeFds();
        alloc.destroy(self);
    }

    fn closeFds(self: *UtpMux) void {
        if (self.wake[0] != INVALID_NOTIFY) store.closeNotify(self.wake[0]);
        if (self.wake[1] != INVALID_NOTIFY) store.closeNotify(self.wake[1]);
        if (self.ctrl[0] != INVALID_NOTIFY) store.closeNotify(self.ctrl[0]);
        if (self.ctrl[1] != INVALID_NOTIFY) store.closeNotify(self.ctrl[1]);
        if (comptime is_linux) {
            if (self.epfd >= 0) _ = sys.close(self.epfd);
        }
    }

    pub fn wakeFd(self: *const UtpMux) i64 {
        if (comptime is_windows) {
            return @intCast(@intFromPtr(self.wake[0]));
        }
        return @intCast(self.wake[0]);
    }

    fn markEvent(self: *UtpMux, s: *UtpStream, flags: u32) void {
        if (flags == 0) return;
        const already = s.pending_events;
        s.pending_events |= flags;
        if (already == 0) {
            self.events.append(alloc, .{
                .stream_id = s.id,
                .flags = s.pending_events,
                .err = s.err,
                .remote_port = s.remote.port,
                .is_v6 = @intFromBool(s.remote.is_v6),
                ._pad = 0,
                .remote_ip = s.remote.ip,
            }) catch {};
        } else {
            // Coalesce into existing queued event for this stream.
            for (self.events.items) |*ev| {
                if (ev.stream_id == s.id) {
                    ev.flags |= flags;
                    ev.err = s.err;
                    break;
                }
            }
        }
        if (!self.wake_pending) {
            self.wake_pending = true;
            store.writeNotify(self.wake[1]);
        }
    }

    fn enqueueTx(self: *UtpMux, d: *const TxDatagram, pkt_type: u8) void {
        if (self.drop_type_mask != 0 and pkt_type < 8) {
            if ((self.drop_type_mask & (@as(u8, 1) << @intCast(pkt_type))) != 0) return;
        }
        if (self.tx_len >= IO_BATCH) self.flushTx();
        self.tx_buf[self.tx_len] = d.*;
        self.tx_len += 1;
    }

    fn flushTx(self: *UtpMux) void {
        if (self.tx_len == 0) return;
        const n = self.tx_len;
        self.tx_len = 0;

        if (comptime is_linux) {
            var addrs: [IO_BATCH]RawSockAddr = undefined;
            var iovs: [IO_BATCH]posix.iovec_const = undefined;
            var msgs: [IO_BATCH]linux_mmsg.mmsghdr_const = undefined;
            for (0..n) |i| {
                const d = &self.tx_buf[i];
                const alen = toSockAddr(d.addr, self.is_v6, &addrs[i]);
                iovs[i] = .{ .base = &d.buf, .len = d.len };
                msgs[i] = .{
                    .msg_hdr = .{
                        .name = @ptrCast(&addrs[i]),
                        .namelen = alen,
                        .iov = @ptrCast(&iovs[i]),
                        .iovlen = 1,
                        .control = null,
                        .controllen = 0,
                        .flags = 0,
                    },
                    .msg_len = 0,
                };
            }
            var sent: usize = 0;
            while (sent < n) {
                const rc = linux_mmsg.sendmmsg(self.fd, msgs[sent..].ptr, @intCast(n - sent), linux.MSG.DONTWAIT);
                if (rc <= 0) break;
                sent += @intCast(rc);
            }
        } else {
            var sa: RawSockAddr = undefined;
            for (0..n) |i| {
                const d = &self.tx_buf[i];
                const alen = toSockAddr(d.addr, self.is_v6, &sa);
                if (comptime is_windows) {
                    _ = ws2.sendto(self.fd, @ptrCast(&d.buf), @intCast(d.len), 0, @ptrCast(&sa), @intCast(alen));
                } else {
                    _ = sys.sendto(self.fd, &d.buf, d.len, 0, @ptrCast(&sa), alen);
                }
            }
        }
    }

    fn sendRawDirect(self: *UtpMux, addr: PeerAddr, data: []const u8) i32 {
        var sa: RawSockAddr = undefined;
        const alen = toSockAddr(addr, self.is_v6, &sa);
        if (comptime is_windows) {
            const rc = ws2.sendto(self.fd, @ptrCast(data.ptr), @intCast(data.len), 0, @ptrCast(&sa), @intCast(alen));
            return if (rc == ws2.SOCKET_ERROR) -1 else 0;
        } else {
            const rc = sys.sendto(self.fd, data.ptr, data.len, 0, @ptrCast(&sa), alen);
            return if (posix.errno(rc) == .SUCCESS) 0 else -1;
        }
    }

    // --------------------------------------------------------- Python API

    pub fn pollEvents(self: *UtpMux, out: [*]UtpEvent, max: u32) u32 {
        store.drainNotify(self.wake[0]);
        self.mutex.lock();
        defer self.mutex.unlock();
        self.wake_pending = false;
        const take: usize = @min(self.events.items.len, @as(usize, max));
        if (take == 0) return 0;
        for (0..take) |i| {
            out[i] = self.events.items[i];
            if (self.by_id.get(out[i].stream_id)) |s| {
                s.pending_events = 0;
                if (s.state == STATE_CLOSED and (out[i].flags & EV_CLOSED) != 0) {
                    s.closed_reported = true;
                }
            }
        }
        const rem = self.events.items.len - take;
        if (rem > 0) {
            std.mem.copyForwards(UtpEvent, self.events.items[0..rem], self.events.items[take..]);
            self.events.items.len = rem;
            self.wake_pending = true;
            store.writeNotify(self.wake[1]);
        } else {
            self.events.clearRetainingCapacity();
        }
        return @intCast(take);
    }

    pub fn connect(self: *UtpMux, ip: [*]const u8, is_v6: bool, port: u16, recv_id: u16) u64 {
        self.mutex.lock();
        if (self.stopping or self.by_key.count() >= self.max_conns) {
            self.mutex.unlock();
            return 0;
        }
        const addr = PeerAddr.fromRaw(ip, is_v6, port);
        if (!self.is_v6 and addr.is_v6) {
            self.mutex.unlock();
            return 0;
        }
        const key = ConnKey{ .addr = addr, .recv_id = recv_id };
        if (self.by_key.contains(key)) {
            self.mutex.unlock();
            return 0;
        }
        const id = self.next_id;
        self.next_id += 1;
        const send_id = recv_id +% 1;
        const s = UtpStream.create(id, addr, recv_id, send_id, true) orelse {
            self.mutex.unlock();
            return 0;
        };
        self.by_id.put(alloc, id, s) catch {
            s.destroy();
            self.mutex.unlock();
            return 0;
        };
        self.by_key.put(alloc, key, s) catch {
            _ = self.by_id.remove(id);
            s.destroy();
            self.mutex.unlock();
            return 0;
        };
        const now = self.clock.nowSec();
        s.sendSyn(self, now);
        self.flushTx();
        self.mutex.unlock();
        store.writeNotify(self.ctrl[1]);
        return id;
    }

    pub fn write(self: *UtpMux, stream_id: u64, data: [*]const u8, len: usize) i64 {
        self.mutex.lock();
        const s = self.by_id.get(stream_id) orelse {
            self.mutex.unlock();
            return -ERR_CLOSED;
        };
        if (s.state == STATE_CLOSED or s.fin_queued) {
            const code = if (s.err != ERR_NONE) s.err else ERR_CLOSED;
            self.mutex.unlock();
            return -@as(i64, code);
        }
        const pushed = s.send_buf.push(data[0..len]);
        if (s.send_buf.len >= MAX_SEND_BUF / 2) {
            s.was_write_full = true;
        }
        const now = self.clock.nowSec();
        s.flushSend(self, now);
        self.flushTx();
        self.mutex.unlock();
        store.writeNotify(self.ctrl[1]);
        return @intCast(pushed);
    }

    pub fn read(self: *UtpMux, stream_id: u64, out: [*]u8, max: usize) i64 {
        self.mutex.lock();
        const s = self.by_id.get(stream_id) orelse {
            self.mutex.unlock();
            return -1; // EOF / gone
        };
        const wnd_before = s.advertisedWnd();
        const n = s.recv_buf.popInto(out[0..max]);
        if (n > 0) {
            const wnd_after = s.advertisedWnd();
            if (wnd_before < MSS and wnd_after >= MSS and s.state != STATE_CLOSED) {
                // Receiver window reopened: notify peer immediately!
                s.sendState(self);
                self.flushTx();
            }
            self.mutex.unlock();
            return @intCast(n);
        }
        if (s.err != ERR_NONE) {
            const code = s.err;
            self.mutex.unlock();
            return -1 - @as(i64, code);
        }
        if (s.eof_received or s.state == STATE_CLOSED) {
            self.mutex.unlock();
            return -1; // EOF
        }
        self.mutex.unlock();
        return 0; // EAGAIN
    }

    pub fn closeStream(self: *UtpMux, stream_id: u64, reset: bool) void {
        self.mutex.lock();
        if (self.by_id.get(stream_id)) |s| {
            if (reset) {
                if (s.state != STATE_CLOSED) {
                    s.sendReset(self);
                    self.flushTx();
                    s.finishClose(self, ERR_RESET);
                }
            } else {
                if (s.state != STATE_CLOSED) {
                    s.fin_queued = true;
                    if (s.state == STATE_CONNECTED) s.state = STATE_CLOSING;
                    const now = self.clock.nowSec();
                    s.flushSend(self, now);
                    self.flushTx();
                }
            }
        }
        self.mutex.unlock();
        store.writeNotify(self.ctrl[1]);
    }

    pub fn dropStream(self: *UtpMux, stream_id: u64) void {
        self.mutex.lock();
        if (self.by_id.fetchRemove(stream_id)) |kv| {
            const s = kv.value;
            _ = self.by_key.remove(.{ .addr = s.remote, .recv_id = s.recv_id });
            s.destroy();
        }
        self.mutex.unlock();
    }

    pub fn streamInfo(self: *UtpMux, stream_id: u64, out: *UtpStreamInfo) i32 {
        self.mutex.lock();
        defer self.mutex.unlock();
        const s = self.by_id.get(stream_id) orelse return -1;
        out.* = .{
            .recv_buffered = s.recv_buf.len,
            .send_buffered = s.send_buf.len,
            .inflight_bytes = s.inflight_bytes,
            .advertised_wnd = s.advertisedWnd(),
            .state = s.state,
            .cwnd = s.cc.cwnd,
            .srtt = if (s.cc.has_srtt) s.cc.srtt else -1.0,
            .fast_retransmits = s.fast_retransmits,
            .timeout_retransmits = s.timeout_retransmits,
            .timeouts = s.timeouts,
            .sacked_packets = s.sacked_packets,
            .seq_nr = s.seq_nr,
            .recv_id = s.recv_id,
            .send_id = s.send_id,
            .err = @intCast(s.err),
            .reorder_count = @intCast(s.reorder.count()),
            ._pad = 0,
        };
        return 0;
    }

    pub fn setConfig(self: *UtpMux, max_rto_ms: u32, drop_type_mask: i32, accept_enabled: i32) void {
        self.mutex.lock();
        if (max_rto_ms > 0) {
            self.max_rto = @max(MIN_RTO, @as(f64, @floatFromInt(max_rto_ms)) / 1000.0);
        }
        if (drop_type_mask >= 0) self.drop_type_mask = @intCast(drop_type_mask & 0xFF);
        if (accept_enabled >= 0) self.accept_enabled = accept_enabled != 0;
        self.mutex.unlock();
        store.writeNotify(self.ctrl[1]);
    }

    pub fn rawSend(self: *UtpMux, ip: [*]const u8, is_v6: bool, port: u16, data: [*]const u8, len: usize) i32 {
        const addr = PeerAddr.fromRaw(ip, is_v6, port);
        return self.sendRawDirect(addr, data[0..len]);
    }

    // -------------------------------------------------------- I/O thread

    fn onDatagramLocked(self: *UtpMux, data: []const u8, remote: PeerAddr, now: f64, touched: *std.ArrayListUnmanaged(*UtpStream)) void {
        if (data.len < HEADER_LEN or data.len > MAX_PACKET_SIZE) return;
        const type_ver = data[0];
        const version = type_ver & 0x0F;
        const pkt_type = type_ver >> 4;
        if (version != UTP_VERSION or pkt_type > ST_SYN) return;
        var ext = data[1];
        const conn_id = std.mem.readInt(u16, data[2..4], .big);
        const ts_us = std.mem.readInt(u32, data[4..8], .big);
        const ts_diff_us = std.mem.readInt(u32, data[8..12], .big);
        const wnd_size = std.mem.readInt(u32, data[12..16], .big);
        const seq_nr = std.mem.readInt(u16, data[16..18], .big);
        const ack_nr = std.mem.readInt(u16, data[18..20], .big);

        var pos: usize = HEADER_LEN;
        var ext_bytes: usize = 0;
        var sack: []const u8 = &.{};
        while (ext != EXT_NONE) {
            if (pos + 2 > data.len) return;
            const next_ext = data[pos];
            const ext_len: usize = data[pos + 1];
            pos += 2;
            ext_bytes += 2 + ext_len;
            if (ext_bytes > MAX_EXT_BYTES or pos + ext_len > data.len) return;
            if (ext == EXT_SACK) sack = data[pos .. pos + ext_len];
            pos += ext_len;
            ext = next_ext;
        }
        const payload = data[pos..];

        const key = ConnKey{ .addr = remote, .recv_id = conn_id };
        if (self.by_key.get(key)) |s| {
            s.onPacket(self, pkt_type, ts_us, ts_diff_us, wnd_size, seq_nr, ack_nr, sack, payload, now);
            touched.append(alloc, s) catch {};
            return;
        }

        if (pkt_type == ST_SYN and self.accept_enabled) {
            const recv_id = conn_id +% 1;
            const accept_key = ConnKey{ .addr = remote, .recv_id = recv_id };
            if (self.by_key.get(accept_key)) |existing| {
                existing.sendState(self);
                return;
            }
            if (self.by_key.count() >= self.max_conns) {
                var rst: TxDatagram = undefined;
                rst.addr = remote;
                rst.len = HEADER_LEN;
                packHeader(rst.buf[0..HEADER_LEN], ST_RESET, EXT_NONE, conn_id, self.clock.nowUs(), 0, 0, 0, seq_nr);
                self.enqueueTx(&rst, ST_RESET);
                return;
            }
            const id = self.next_id;
            self.next_id += 1;
            const s = UtpStream.create(id, remote, recv_id, conn_id, false) orelse return;
            s.ack_nr = seq_nr;
            s.remote_wnd = wnd_size;
            s.last_remote_ts_diff_us = self.clock.nowUs() -% ts_us;
            self.by_id.put(alloc, id, s) catch {
                s.destroy();
                return;
            };
            self.by_key.put(alloc, accept_key, s) catch {
                _ = self.by_id.remove(id);
                s.destroy();
                return;
            };
            s.sendState(self);
            self.markEvent(s, EV_ACCEPT);
        }
    }

    fn drainSocketLocked(self: *UtpMux, now: f64, touched: *std.ArrayListUnmanaged(*UtpStream)) void {
        touched.clearRetainingCapacity();
        if (comptime is_linux) {
            var bufs: [IO_BATCH][MAX_PACKET_SIZE + 1]u8 = undefined;
            var addrs: [IO_BATCH]RawSockAddr = undefined;
            var iovs: [IO_BATCH]posix.iovec = undefined;
            var msgs: [IO_BATCH]linux_mmsg.mmsghdr = undefined;
            var rounds: usize = 0;
            while (rounds < 16) : (rounds += 1) {
                for (0..IO_BATCH) |i| {
                    iovs[i] = .{ .base = &bufs[i], .len = MAX_PACKET_SIZE + 1 };
                    msgs[i] = .{
                        .msg_hdr = .{
                            .name = @ptrCast(&addrs[i]),
                            .namelen = @sizeOf(RawSockAddr),
                            .iov = @ptrCast(&iovs[i]),
                            .iovlen = 1,
                            .control = null,
                            .controllen = 0,
                            .flags = 0,
                        },
                        .msg_len = 0,
                    };
                }
                const rc = linux_mmsg.recvmmsg(self.fd, &msgs, IO_BATCH, linux.MSG.DONTWAIT, null);
                if (rc <= 0) break;
                const count: usize = @intCast(rc);
                for (0..count) |i| {
                    const n: usize = msgs[i].msg_len;
                    if (fromSockAddr(&addrs[i])) |remote| {
                        self.onDatagramLocked(bufs[i][0..n], remote, now, touched);
                    }
                }
                if (count < IO_BATCH) break;
            }
        } else {
            var buf: [MAX_PACKET_SIZE + 1]u8 = undefined;
            var sa: RawSockAddr = undefined;
            var i: usize = 0;
            while (i < 256) : (i += 1) {
                if (comptime is_windows) {
                    var salen: c_int = @sizeOf(RawSockAddr);
                    const rc = ws2.recvfrom(self.fd, @ptrCast(&buf), @intCast(buf.len), 0, @ptrCast(&sa), &salen);
                    if (rc == ws2.SOCKET_ERROR) {
                        const err = ws2.WSAGetLastError();
                        if (err == .WSAEWOULDBLOCK or err == .WSAEINTR) break;
                        continue; // e.g., WSAECONNRESET from ICMP unreachable
                    }
                    const n: usize = @intCast(rc);
                    if (fromSockAddr(&sa)) |remote| {
                        self.onDatagramLocked(buf[0..n], remote, now, touched);
                    }
                } else {
                    var salen: posix.socklen_t = @sizeOf(RawSockAddr);
                    const rc = sys.recvfrom(self.fd, &buf, buf.len, 0, @ptrCast(&sa), &salen);
                    switch (posix.errno(rc)) {
                        .SUCCESS => {
                            const n: usize = @intCast(rc);
                            if (fromSockAddr(&sa)) |remote| {
                                self.onDatagramLocked(buf[0..n], remote, now, touched);
                            }
                        },
                        .AGAIN, .INTR => break,
                        else => continue,
                    }
                }
            }
        }
        // Deferred ACKs: emit one ST_STATE per touched stream that still needs an ACK.
        for (touched.items) |s| {
            if (s.state != STATE_CLOSED and s.ack_needed) {
                s.sendState(self);
            }
        }
        self.flushTx();
    }

    fn tickAllLocked(self: *UtpMux, now: f64) void {
        var ids: [256]u64 = undefined;
        var n: usize = 0;
        var it = self.by_id.keyIterator();
        while (it.next()) |kp| {
            if (n < ids.len) {
                ids[n] = kp.*;
                n += 1;
            }
        }
        for (ids[0..n]) |id| {
            if (self.by_id.get(id)) |s| {
                s.onTick(self, now);
            }
        }
        self.flushTx();
    }

    fn runThread(self: *UtpMux) void {
        var touched: std.ArrayListUnmanaged(*UtpStream) = .{};
        defer touched.deinit(alloc);
        var last_tick = self.clock.nowSec();

        while (true) {
            self.mutex.lock();
            const stop = self.stopping;
            const has_conns = self.by_key.count() > 0;
            self.mutex.unlock();
            if (stop) return;

            const timeout_ms: i32 = if (has_conns) TICK_MS else 250;
            var sock_ready = false;
            var ctrl_ready = false;

            if (comptime is_linux) {
                var evs: [4]sys.epoll_event = undefined;
                const n = posix.epoll_wait(@intCast(self.epfd), &evs, timeout_ms);
                for (evs[0..n]) |ev| {
                    if (ev.data.u64 == 0) ctrl_ready = true else sock_ready = true;
                }
            } else if (comptime is_windows) {
                var pfds = [2]ws2.WSAPOLLFD{
                    .{ .fd = self.ctrl[0], .events = ws2.POLL.IN, .revents = 0 },
                    .{ .fd = self.fd, .events = ws2.POLL.IN, .revents = 0 },
                };
                const n = ws2.WSAPoll(&pfds, 2, timeout_ms);
                if (n > 0) {
                    if (pfds[0].revents != 0) ctrl_ready = true;
                    if (pfds[1].revents != 0) sock_ready = true;
                }
            } else {
                var pfds = [2]posix.pollfd{
                    .{ .fd = self.ctrl[0], .events = posix.POLL.IN, .revents = 0 },
                    .{ .fd = self.fd, .events = posix.POLL.IN, .revents = 0 },
                };
                const n = posix.poll(&pfds, timeout_ms) catch 0;
                if (n > 0) {
                    if (pfds[0].revents != 0) ctrl_ready = true;
                    if (pfds[1].revents != 0) sock_ready = true;
                }
            }

            if (ctrl_ready) store.drainNotify(self.ctrl[0]);

            const now = self.clock.nowSec();
            self.mutex.lock();
            if (self.stopping) {
                self.mutex.unlock();
                return;
            }
            if (ctrl_ready) {
                var it = self.by_id.valueIterator();
                while (it.next()) |sp| {
                    if (sp.*.send_buf.len > 0) sp.*.flushSend(self, now);
                }
                self.flushTx();
            }
            if (sock_ready) self.drainSocketLocked(now, &touched);
            if (now - last_tick >= @as(f64, @floatFromInt(TICK_MS)) / 1000.0) {
                last_tick = now;
                self.tickAllLocked(now);
            }
            self.mutex.unlock();
        }
    }
};

// ------------------------------------------------------------------ tests

const testing = std.testing;

test "utp ledbat slow start, backoff, and loss" {
    var cc = Ledbat{};
    var i: usize = 0;
    while (i < 6) : (i += 1) {
        cc.observeDelay(5_000, MSS, @as(f64, @floatFromInt(i)) * 0.01);
    }
    try testing.expect(cc.slow_start);
    const grown = cc.cwnd;
    try testing.expect(grown > INIT_CWND);
    i = 0;
    while (i < 12) : (i += 1) {
        cc.observeDelay(180_000, MSS, 0.2 + @as(f64, @floatFromInt(i)) * 0.02);
    }
    try testing.expect(!cc.slow_start);
    try testing.expect(cc.cwnd < grown);

    cc.cwnd = 40.0 * @as(f64, MSS);
    cc.onLoss();
    try testing.expectEqual(@as(f64, 20.0 * @as(f64, MSS)), cc.cwnd);
    cc.onTimeout();
    try testing.expectEqual(MIN_CWND, cc.cwnd);
    try testing.expect(cc.slow_start);
}

test "utp ringbuf wraparound" {
    var rb = RingBuf.init(1024);
    defer rb.deinit();
    var a: [400]u8 = undefined;
    for (&a, 0..) |*b, idx| b.* = @truncate(idx);
    try testing.expectEqual(@as(usize, 400), rb.push(&a));
    var out: [300]u8 = undefined;
    try testing.expectEqual(@as(usize, 300), rb.popInto(&out));
    try testing.expectEqualSlices(u8, a[0..300], &out);
    try testing.expectEqual(@as(usize, 400), rb.push(&a));
    var out2: [500]u8 = undefined;
    try testing.expectEqual(@as(usize, 500), rb.popInto(&out2));
    try testing.expectEqualSlices(u8, a[300..400], out2[0..100]);
    try testing.expectEqualSlices(u8, a[0..400], out2[100..500]);
}

fn makeUdpLoopback() !struct { fd: Socket, port: u16 } {
    if (comptime is_windows) {
        var wsa: ws2.WSADATA = undefined;
        _ = ws2.WSAStartup(0x0202, &wsa);
        const s = ws2.socket(ws2.AF.INET, ws2.SOCK.DGRAM, ws2.IPPROTO.UDP);
        if (s == ws2.INVALID_SOCKET) return error.SocketFailed;
        errdefer _ = ws2.closesocket(s);
        var nb: c_ulong = 1;
        _ = ws2.ioctlsocket(s, ws2.FIONBIO, &nb);
        var sa = std.mem.zeroes(ws2.sockaddr.in);
        sa.family = ws2.AF.INET;
        sa.addr = std.mem.nativeToBig(u32, 0x7f000001);
        if (ws2.bind(s, @ptrCast(&sa), @sizeOf(ws2.sockaddr.in)) == ws2.SOCKET_ERROR) return error.BindFailed;
        var bound = std.mem.zeroes(ws2.sockaddr.in);
        var blen: c_int = @sizeOf(ws2.sockaddr.in);
        if (ws2.getsockname(s, @ptrCast(&bound), &blen) == ws2.SOCKET_ERROR) return error.GetsocknameFailed;
        return .{ .fd = s, .port = std.mem.bigToNative(u16, bound.port) };
    }
    const fd = try posix.socket(posix.AF.INET, posix.SOCK.DGRAM | posix.SOCK.NONBLOCK, 0);
    errdefer posix.close(fd);
    var sa = std.mem.zeroes(posix.sockaddr.in);
    sa.family = posix.AF.INET;
    sa.addr = std.mem.nativeToBig(u32, 0x7f000001);
    try posix.bind(fd, @ptrCast(&sa), @sizeOf(posix.sockaddr.in));
    var bound = std.mem.zeroes(posix.sockaddr.in);
    var blen: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    try posix.getsockname(fd, @ptrCast(&bound), &blen);
    return .{ .fd = fd, .port = std.mem.bigToNative(u16, bound.port) };
}

test "utp loopback bidirectional transfer and graceful fin" {
    const srv_sock = try makeUdpLoopback();
    defer conn_mod.testClose(srv_sock.fd);
    const cli_sock = try makeUdpLoopback();
    defer conn_mod.testClose(cli_sock.fd);

    const srv = UtpMux.create(srv_sock.fd, false, 16, true) orelse return error.MuxCreateFailed;
    defer srv.destroy();
    const cli = UtpMux.create(cli_sock.fd, false, 16, false) orelse return error.MuxCreateFailed;
    defer cli.destroy();

    const lo = [4]u8{ 127, 0, 0, 1 };
    const cid = cli.connect(&lo, false, srv_sock.port, 4242);
    try testing.expect(cid != 0);

    var connected = false;
    var sid: u64 = 0;
    var evs: [16]UtpEvent = undefined;
    var spins: usize = 0;
    while ((!connected or sid == 0) and spins < 500) : (spins += 1) {
        const nc = cli.pollEvents(&evs, 16);
        for (evs[0..nc]) |ev| {
            if ((ev.flags & EV_CONNECTED) != 0) connected = true;
        }
        const ns = srv.pollEvents(&evs, 16);
        for (evs[0..ns]) |ev| {
            if ((ev.flags & EV_ACCEPT) != 0) sid = ev.stream_id;
        }
        std.Thread.sleep(2 * std.time.ns_per_ms);
    }
    try testing.expect(connected);
    try testing.expect(sid != 0);

    const payload = try alloc.alloc(u8, 256 * 1024);
    defer alloc.free(payload);
    for (payload, 0..) |*b, idx| b.* = @truncate(idx *% 37 +% 11);

    var sent: usize = 0;
    var got = try alloc.alloc(u8, payload.len);
    defer alloc.free(got);
    var recvd: usize = 0;
    spins = 0;
    while (recvd < payload.len and spins < 2000) : (spins += 1) {
        if (sent < payload.len) {
            const w = cli.write(cid, payload[sent..].ptr, @min(32768, payload.len - sent));
            if (w > 0) sent += @intCast(w);
        }
        const r = srv.read(sid, got[recvd..].ptr, got.len - recvd);
        if (r > 0) recvd += @intCast(r) else std.Thread.sleep(std.time.ns_per_ms);
    }
    try testing.expectEqual(payload.len, recvd);
    try testing.expectEqualSlices(u8, payload, got);

    cli.closeStream(cid, false);
    var saw_eof = false;
    spins = 0;
    while (!saw_eof and spins < 500) : (spins += 1) {
        var tmp: [64]u8 = undefined;
        if (srv.read(sid, &tmp, tmp.len) == -1) saw_eof = true else std.Thread.sleep(2 * std.time.ns_per_ms);
    }
    try testing.expect(saw_eof);
}
