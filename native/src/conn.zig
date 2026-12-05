//! One peer TCP connection's data plane: buffered non-blocking reads and
//! writes, BEP 3 framing, the outstanding-request table, request refill over a
//! "hand" of claimed pieces, PIECE assembly, cancels, and block uploads.
//!
//! Every function runs on the asyncio event-loop thread. Python keeps the
//! scheduling decisions (claims, policy callbacks, choke handling); this file
//! moves bytes and enforces the per-frame protocol checks of wire.py.
//!
//! After an MSE/PE handshake Python may attach RC4 states (setCiphers). The
//! receive buffer then only ever holds plaintext: bytes already buffered are
//! decrypted once at attachment and every later chunk is decrypted in pump()
//! before it becomes visible, so framing and assembly are unchanged. Every
//! byte appended to the write queue after attachment is encrypted exactly
//! once, in stream order, by appendW / sendBlock; bytes queued earlier were
//! already encrypted by Python and are left alone.
const std = @import("std");
const builtin = @import("builtin");
const store_mod = @import("store.zig");
const rc4 = @import("rc4.zig");
const sha1 = @import("sha1.zig");

const is_windows = builtin.os.tag == .windows;
const posix = std.posix;
const sys = posix.system;
const ws2 = std.os.windows.ws2_32;
const alloc = std.heap.c_allocator;

pub const Socket = if (is_windows) ws2.SOCKET else posix.fd_t;

pub fn socketFromInt(fd: i64) Socket {
    if (comptime is_windows) {
        return @ptrFromInt(@as(usize, @bitCast(@as(isize, @intCast(fd)))));
    } else {
        return @intCast(fd);
    }
}

const E_NOMEM: i64 = if (is_windows) -14 else -@as(i64, @intFromEnum(posix.E.NOMEM));
const E_NOBUFS: i64 = if (is_windows) -10055 else -@as(i64, @intFromEnum(posix.E.NOBUFS));
const E_ALREADY: i64 = if (is_windows) -10037 else -@as(i64, @intFromEnum(posix.E.ALREADY));

pub const BLOCK: u32 = 16 * 1024;
pub const MAX_SLOTS = 32;
const MIN_RBUF: usize = 512 * 1024;
const RECV_CHUNK: usize = 512 * 1024;
/// Stop reading (and let TCP push back) once this much is unparsed.
pub const READ_HIGH_WATER: usize = 4 * 1024 * 1024;
/// Hard bound on queued outbound bytes before writes fail with ENOBUFS.
pub const MAX_WBUF: usize = 64 * 1024 * 1024;

pub const E_OVERSIZED: i64 = -200_000;
pub const E_TRUNCATED: i64 = -200_001;
pub const E_UNSOLICITED: i64 = -200_002;
pub const E_CLOSED: i64 = -200_003;
pub const E_SLOTS: i64 = -200_004;

pub const DRAIN_NEED_DATA: i64 = 0;
pub const DRAIN_NON_PIECE: i64 = 1;
pub const DRAIN_COMPLETE: i64 = 2;
pub const DRAIN_BUDGET: i64 = 3;

pub const EV_ACCEPTED: u32 = 1;
pub const EV_NO_ENTRY: u32 = 2;
pub const EV_COMPLETE: u32 = 4;
pub const EV_RACED: u32 = 8;

pub const SERVE_NEED_DATA: i64 = 0;
pub const SERVE_STOP: i64 = 1;
pub const SERVE_FULL: i64 = 2;
pub const SERVE_BUDGET: i64 = 3;
pub const SERVE_UNKNOWN_PIECE: i64 = 4;
/// `serveAllow` index meaning "every piece of the store".
pub const SERVE_ALL: u32 = 0xFFFF_FFFF;

/// Shared with Python (ctypes) — layout must match native.py ServeResult.
pub const ServeResult = extern struct {
    consumed: u64,
    blocks: u64,
    payload: u64,
    /// Bytes still queued after the final flush, or a negative errno.
    queued: i64,
    /// With SERVE_UNKNOWN_PIECE: the piece Python must check first.
    index: u32,
    _pad: u32,
};

/// Shared with Python (ctypes) — layout must match native.py PieceState.
pub const PieceState = extern struct {
    data: [*]u8,
    recv_bits: [*]u8,
    inflight_bits: [*]u8,
    received_bytes: u64,
    last_progress: f64,
    size: u32,
    nblocks: u32,
    recv_count: u32,
    inflight_count: u32,
    raced: u32,
    hashed_blocks: u32,
    sha_done: u32,
    sha_state: [5]u32,
    digest: [20]u8,
    _pad: u32,

    inline fn bit(bits: [*]u8, i: u32) bool {
        return (bits[i >> 3] >> @intCast(i & 7)) & 1 == 1;
    }
    inline fn setBit(bits: [*]u8, i: u32) void {
        bits[i >> 3] |= @as(u8, 1) << @intCast(i & 7);
    }
    inline fn clearBit(bits: [*]u8, i: u32) void {
        bits[i >> 3] &= ~(@as(u8, 1) << @intCast(i & 7));
    }

    pub fn discardInflight(self: *PieceState, offset: u32) void {
        const bi = offset / BLOCK;
        if (bi < self.nblocks and bit(self.inflight_bits, bi)) {
            clearBit(self.inflight_bits, bi);
            self.inflight_count -= 1;
        }
    }

    fn addInflight(self: *PieceState, bi: u32) void {
        if (!bit(self.inflight_bits, bi)) {
            setBit(self.inflight_bits, bi);
            self.inflight_count += 1;
        }
    }

    /// PieceBuffer.accept: false for a block already received.
    /// Streams SHA-1 incrementally over contiguous received blocks while hot in cache.
    pub fn accept(self: *PieceState, offset: u32, block: []const u8) bool {
        self.discardInflight(offset);
        const bi = offset / BLOCK;
        if (bit(self.recv_bits, bi)) return false;
        @memcpy(self.data[offset..][0..block.len], block);
        setBit(self.recv_bits, bi);
        self.recv_count += 1;
        self.received_bytes += block.len;
        if (self.sha_done == 0 and self.raced == 0 and self.nblocks > 0) {
            if (self.hashed_blocks == 0) {
                self.sha_state = sha1.IV;
            }
            while (self.hashed_blocks < self.nblocks and bit(self.recv_bits, self.hashed_blocks)) {
                const hb = self.hashed_blocks;
                const bstart = hb * BLOCK;
                const blen = self.blockLen(hb);
                const bslice = self.data[bstart..][0..blen];
                if (hb + 1 < self.nblocks) {
                    sha1.updateBlocks(&self.sha_state, bslice);
                } else {
                    sha1.finish(&self.sha_state, bslice, self.size, &self.digest);
                    self.sha_done = 1;
                }
                self.hashed_blocks += 1;
            }
        }
        return true;
    }

    pub fn blockLen(self: *const PieceState, bi: u32) u32 {
        return @min(BLOCK, self.size - bi * BLOCK);
    }
};

pub const Event = extern struct {
    index: u32,
    offset: u32,
    length: u32,
    flags: u32,
    sent: f64,
};

/// Set on every event emitted in drain-summary mode: the block's bytes and
/// RTT are already folded into LinkStats, so Python must not replay them.
pub const EV_SUMMARIZED: u32 = 16;

/// Shared with Python (ctypes) — layout must match native.py LinkStats.
/// All multi-byte fields are 8 bytes, so the struct has no hidden padding.
/// Unknown rates and RTTs are NaN.
pub const LinkStats = extern struct {
    // This drain's accepted blocks.
    blocks: u64,
    bytes: u64,
    rtt_min: f64,
    rtt_last: f64,
    raced_bytes: u64,
    no_entry_bytes: u64,
    // Lifetime request-table counters.
    requests: u64,
    payload: u64,
    // Arrival-window estimators (PeerTelemetry.record_block in Python).
    min_rtt: f64,
    ewma_rtt: f64,
    drain_rate: f64,
    short_rate: f64,
    jitter: f64,
    oldest_ms: f64,
    blocks_seen: u64,
    // Instantaneous request-table state.
    pending: u32,
    snubbed: u32,
    choke_events: u32,
    unchoke_events: u32,
    max_pending: u32,
    arrivals: u32,
};

/// Shared with Python (ctypes) — layout must match native.py StepResult.
pub const StepResult = extern struct {
    stats: LinkStats,
    consumed_bytes: u64,
    sent_bytes: u64,
    queued_bytes: i64,
    need_bytes: u64,
    drain_status: i32,
    refill_status: i32,
    n_events: u32,
    _pad: u32,
};

const LINK_WINDOW = 16;
const Arrival = struct { t: f64, size: u32 };

/// Per-connection link estimator: the same rolling arrival window and
/// RTT/rate EWMAs as PeerTelemetry.record_block, updated per block in Zig so
/// Python only absorbs one aggregate per drain.
const LinkState = struct {
    arrivals: [LINK_WINDOW]Arrival = undefined,
    first: u8 = 0,
    len: u8 = 0,
    arrivals_bytes: u64 = 0,
    blocks_seen: u64 = 0,
    stream_bytes: u64 = 0,
    last_rate_update: f64 = 0,
    min_rtt: f64 = std.math.nan(f64),
    ewma_rtt: f64 = std.math.nan(f64),
    drain_rate: f64 = std.math.nan(f64),
    short_rate: f64 = std.math.nan(f64),
    jitter: f64 = 0,
    ewma_dt: f64 = std.math.nan(f64),
    // Aggregates since Python last took the stats.
    batch_blocks: u64 = 0,
    batch_bytes: u64 = 0,
    batch_rtt_min: f64 = std.math.nan(f64),
    batch_rtt_last: f64 = std.math.nan(f64),
    batch_raced: u64 = 0,
    batch_no_entry: u64 = 0,
    // Lifetime counters.
    requests: u64 = 0,
    payload: u64 = 0,
    choke_events: u32 = 0,
    unchoke_events: u32 = 0,
    max_pending: u32 = 0,
    was_choked: bool = false,

    fn arrivalAt(self: *const LinkState, i: u8) Arrival {
        return self.arrivals[(@as(usize, self.first) + @as(usize, i)) % LINK_WINDOW];
    }

    fn pushArrival(self: *LinkState, t: f64, size: u32) void {
        if (self.len == LINK_WINDOW) {
            self.arrivals_bytes -= @as(u64, self.arrivalAt(0).size);
            self.first = (self.first + 1) % LINK_WINDOW;
            self.len -= 1;
        }
        self.arrivals[(@as(usize, self.first) + @as(usize, self.len)) % LINK_WINDOW] = .{ .t = t, .size = size };
        self.len += 1;
        self.arrivals_bytes += @as(u64, size);
    }

    fn recordBlock(self: *LinkState, size: u32, rtt: ?f64, inflight: u32, now: f64) void {
        self.blocks_seen += 1;
        self.stream_bytes += @as(u64, size);
        if (rtt) |r| {
            if (std.math.isFinite(r) and r > 0.0) {
                if (std.math.isNan(self.min_rtt)) {
                    self.min_rtt = r;
                    self.ewma_rtt = r;
                } else {
                    if (r < self.min_rtt) self.min_rtt = r else self.min_rtt += 0.002 * (r - self.min_rtt);
                    self.ewma_rtt = 0.75 * self.ewma_rtt + 0.25 * r;
                }
            }
        }
        if (self.len > 0) {
            const prev_t = self.arrivalAt(self.len - 1).t;
            const dt = now - prev_t;
            if (dt > 1e-5) {
                if (std.math.isNan(self.ewma_dt)) {
                    self.ewma_dt = dt;
                } else {
                    const ratio = @abs(@log(@max(dt, 1e-5) / @max(self.ewma_dt, 1e-5)));
                    self.jitter = 0.8 * self.jitter + 0.2 * @min(ratio, 3.0);
                    self.ewma_dt = 0.75 * self.ewma_dt + 0.25 * dt;
                }
            }
        }
        self.pushArrival(now, size);
        if (self.len >= 2 and (self.blocks_seen <= 4 or (self.blocks_seen & 3) == 0
                or now - self.last_rate_update >= 0.015)) {
            const t0 = self.arrivalAt(0).t;
            const b0 = self.arrivalAt(0).size;
            const span = now - t0;
            if (span >= 0.002) {
                self.last_rate_update = now;
                const window_bytes = self.arrivals_bytes - @as(u64, b0);
                const raw = @min(2000.0 * 1024 * 1024, @as(f64, @floatFromInt(window_bytes)) / span);
                if (std.math.isNan(self.drain_rate)) {
                    self.drain_rate = raw;
                } else {
                    const alpha: f64 = if (inflight >= 1) 0.35 else 0.15;
                    self.drain_rate = @exp((1.0 - alpha) * @log(self.drain_rate) + alpha * @log(raw));
                }
                if (std.math.isNan(self.short_rate)) {
                    self.short_rate = raw;
                } else {
                    self.short_rate = @exp(0.55 * @log(self.short_rate) + 0.45 * @log(raw));
                }
            }
        }
    }

    /// Per-stream reset, matching PeerTelemetry.start_stream: the arrival
    /// window restarts but the RTT/rate estimators survive a reconnect.
    fn startStream(self: *LinkState) void {
        self.first = 0;
        self.len = 0;
        self.arrivals_bytes = 0;
        self.stream_bytes = 0;
        self.last_rate_update = 0;
        self.batch_blocks = 0;
        self.batch_bytes = 0;
        self.batch_rtt_min = std.math.nan(f64);
        self.batch_rtt_last = std.math.nan(f64);
        self.batch_raced = 0;
        self.batch_no_entry = 0;
    }

    fn takeStats(self: *LinkState, out: *LinkStats, pending: u32, snubbed: u32, oldest: f64) void {
        out.* = .{
            .blocks = self.batch_blocks,
            .bytes = self.batch_bytes,
            .rtt_min = self.batch_rtt_min,
            .rtt_last = self.batch_rtt_last,
            .raced_bytes = self.batch_raced,
            .no_entry_bytes = self.batch_no_entry,
            .requests = self.requests,
            .payload = self.payload,
            .min_rtt = self.min_rtt,
            .ewma_rtt = self.ewma_rtt,
            .drain_rate = self.drain_rate,
            .short_rate = self.short_rate,
            .jitter = self.jitter,
            .oldest_ms = oldest,
            .blocks_seen = self.blocks_seen,
            .pending = pending,
            .snubbed = snubbed,
            .choke_events = self.choke_events,
            .unchoke_events = self.unchoke_events,
            .max_pending = self.max_pending,
            .arrivals = self.len,
        };
        self.batch_blocks = 0;
        self.batch_bytes = 0;
        self.batch_rtt_min = std.math.nan(f64);
        self.batch_rtt_last = std.math.nan(f64);
        self.batch_raced = 0;
        self.batch_no_entry = 0;
    }
};

const Pending = struct { len: u32, sent: f64 };

const Slot = struct {
    active: bool = false,
    index: u32 = 0,
    st: ?*PieceState = null,
    pos: u32 = 0,
    steal: bool = false,
    allowed: bool = true,
    seq: u64 = 0,
};

inline fn key(index: u32, offset: u32) u64 {
    return (@as(u64, index) << 32) | offset;
}

fn errnoOf(rc: anytype) i64 {
    return -@as(i64, @intCast(@intFromEnum(posix.errno(rc))));
}

pub const Conn = struct {
    fd: Socket,
    closed: bool = false,
    /// Guards the receive buffer and rx cipher: a reactor thread may pump
    /// bytes in while Python parses them out. Everything else (write queue,
    /// request table, slots, link stats) stays owned by the Python thread.
    lock: std.Thread.Mutex = .{},
    rbuf: []u8,
    rstart: usize = 0,
    rend: usize = 0,
    wbuf: []u8 = &.{},
    wstart: usize = 0,
    wend: usize = 0,
    frame_limit: u32,
    pending: std.AutoHashMapUnmanaged(u64, Pending) = .{},
    slots: [MAX_SLOTS]Slot = @splat(.{}),
    seq: u64 = 0,
    /// MSE/PE ciphers (owned copies), null for plaintext connections.
    rx: ?rc4.Rc4 = null,
    tx: ?rc4.Rc4 = null,
    /// Pieces Python has confirmed are verified, so serve() may upload them.
    /// Bits are only ever set: verified pieces are never un-verified.
    serve_bits: []u8 = &.{},
    /// Per-block link telemetry and request-table counters for FlowNet.
    link: LinkState = .{},
    /// Reactor steady-state auto-step config and accumulated results (under `lock`).
    auto_enabled: bool = false,
    auto_limit: u32 = 0,
    auto_choked: bool = false,
    auto_telemetry: bool = false,
    auto_py_base: f64 = 0.0,
    auto_instant: ?std.time.Instant = null,
    auto_consumed: u64 = 0,
    auto_sent: u64 = 0,
    auto_blocks: u64 = 0,
    auto_error: i64 = 0,
    auto_events: [32]Event = undefined,
    auto_n_events: u32 = 0,
    auto_any_complete: bool = false,
    /// Reactor steady-state GIL-free upload auto-serve config and stats (under `lock`).
    serve_auto_enabled: bool = false,
    serve_auto_store: ?*store_mod.Store = null,
    serve_auto_write_limit: u64 = 0,
    serve_auto_consumed: u64 = 0,
    serve_auto_blocks: u64 = 0,
    serve_auto_payload: u64 = 0,
    serve_auto_error: i64 = 0,

    pub fn create(fd: Socket, frame_limit: u32) ?*Conn {
        const self = alloc.create(Conn) catch return null;
        const rbuf = alloc.alloc(u8, MIN_RBUF) catch {
            alloc.destroy(self);
            return null;
        };
        self.* = .{ .fd = fd, .rbuf = rbuf, .frame_limit = frame_limit };
        return self;
    }

    pub fn destroy(self: *Conn) void {
        alloc.free(self.rbuf);
        if (self.wbuf.len > 0) alloc.free(self.wbuf);
        if (self.serve_bits.len > 0) alloc.free(self.serve_bits);
        self.pending.deinit(alloc);
        alloc.destroy(self);
    }

    pub fn buffered(self: *Conn) usize {
        self.lock.lock();
        defer self.lock.unlock();
        return self.bufferedLocked();
    }

    inline fn bufferedLocked(self: *const Conn) usize {
        return self.rend - self.rstart;
    }

    pub inline fn queued(self: *const Conn) usize {
        return self.wend - self.wstart;
    }

    pub fn markClosed(self: *Conn) void {
        self.lock.lock();
        defer self.lock.unlock();
        self.closed = true;
        self.auto_enabled = false;
        self.serve_auto_enabled = false;
        self.serve_auto_store = null;
    }

    pub fn setFrameLimit(self: *Conn, limit: u32) void {
        self.lock.lock();
        defer self.lock.unlock();
        self.frame_limit = limit;
    }

    /// Bytes needed before the next frame can be parsed, read atomically
    /// with respect to a reactor pump.
    pub fn need(self: *Conn) u64 {
        self.lock.lock();
        defer self.lock.unlock();
        return self.needLocked();
    }

    fn needLocked(self: *const Conn) u64 {
        const avail = self.bufferedLocked();
        if (avail < 4) return 4;
        return 4 + @as(u64, std.mem.readInt(u32, self.rbuf[self.rstart..][0..4], .big));
    }

    fn makeRoomLocked(self: *Conn, want: usize) bool {
        if (self.rbuf.len - self.rend >= want) return true;
        if (self.rstart > 0) {
            const n = self.bufferedLocked();
            std.mem.copyForwards(u8, self.rbuf[0..n], self.rbuf[self.rstart..self.rend]);
            self.rstart = 0;
            self.rend = n;
            if (self.rbuf.len - self.rend >= want) return true;
        }
        const cap_limit = READ_HIGH_WATER + @as(usize, self.frame_limit) + 4 + RECV_CHUNK;
        var new_len = self.rbuf.len;
        while (new_len - self.rend < want and new_len < cap_limit) new_len = @min(new_len * 2, cap_limit);
        if (new_len == self.rbuf.len) return self.rbuf.len > self.rend;
        const nb = alloc.realloc(self.rbuf, new_len) catch return self.rbuf.len > self.rend;
        self.rbuf = nb;
        return true;
    }

    /// Read until EAGAIN, a short read, EOF, or the high-water mark.
    /// Returns (bytes << 2) | eof_bit | full_bit, or a negative errno.
    ///
    /// Safe to call from the reactor thread while Python parses the buffer.
    /// The lock is dropped between recv chunks so a waiting parser can consume
    /// what is already buffered instead of starving behind a full read loop.
    pub fn pump(self: *Conn) i64 {
        var total: usize = 0;
        var eof = false;
        while (true) {
            self.lock.lock();
            if (self.closed) {
                self.lock.unlock();
                if (total > 0) break;
                return E_CLOSED;
            }
            if (self.bufferedLocked() >= READ_HIGH_WATER) {
                self.lock.unlock();
                break;
            }
            if (!self.makeRoomLocked(RECV_CHUNK)) {
                self.lock.unlock();
                break;
            }
            const room = self.rbuf[self.rend..];
            const want = @min(room.len, RECV_CHUNK);
            const n: usize = if (comptime is_windows) blk: {
                const rc = ws2.recv(self.fd, @ptrCast(room.ptr), @intCast(want), 0);
                if (rc == ws2.SOCKET_ERROR) {
                    const e = ws2.WSAGetLastError();
                    if (e == .WSAEINTR) {
                        self.lock.unlock();
                        continue;
                    }
                    if (e == .WSAEWOULDBLOCK) {
                        self.lock.unlock();
                        break;
                    }
                    self.lock.unlock();
                    if (total > 0) break; // report data first; the error recurs next pump
                    return -@as(i64, @intCast(@intFromEnum(e)));
                }
                break :blk @intCast(rc);
            } else blk: {
                const rc = sys.recvfrom(self.fd, room.ptr, want, 0, null, null);
                switch (posix.errno(rc)) {
                    .SUCCESS => {},
                    .INTR => {
                        self.lock.unlock();
                        continue;
                    },
                    .AGAIN => {
                        self.lock.unlock();
                        break;
                    },
                    else => |e| {
                        self.lock.unlock();
                        if (total > 0) break; // report data first; the error recurs next pump
                        return -@as(i64, @intCast(@intFromEnum(e)));
                    },
                }
                break :blk @intCast(rc);
            };
            if (n == 0) {
                self.lock.unlock();
                eof = true;
                break;
            }
            if (self.rx) |*r| r.crypt(self.rbuf[self.rend..][0..n], self.rbuf[self.rend..][0..n]);
            self.rend += n;
            total += n;
            // A short read drained the socket; the (level-triggered) selector
            // reports any later data, so skip the recv that would hit EAGAIN.
            const short = n < want;
            self.lock.unlock();
            if (short) break;
        }
        const full = self.buffered() >= READ_HIGH_WATER;
        return (@as(i64, @intCast(total)) << 2) | @as(i64, @intFromBool(eof)) | (@as(i64, @intFromBool(full)) << 1);
    }

    /// Payload length of the next complete frame, -1 if incomplete.
    pub fn frameLen(self: *Conn) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        const avail = self.bufferedLocked();
        if (avail < 4) return -1;
        const size = std.mem.readInt(u32, self.rbuf[self.rstart..][0..4], .big);
        if (size > self.frame_limit) return E_OVERSIZED;
        if (avail < 4 + @as(usize, size)) return -1;
        return size;
    }

    pub fn consume(self: *Conn, n: usize) void {
        self.lock.lock();
        defer self.lock.unlock();
        self.consumeLocked(n);
    }

    fn consumeLocked(self: *Conn, n: usize) void {
        const take = @min(n, self.bufferedLocked());
        self.rstart += take;
        if (self.rstart == self.rend) {
            self.rstart = 0;
            self.rend = 0;
        }
    }

    /// Copy up to out.len buffered bytes out and consume them, atomically.
    pub fn takeOut(self: *Conn, out: []u8) usize {
        self.lock.lock();
        defer self.lock.unlock();
        const take = @min(out.len, self.bufferedLocked());
        @memcpy(out[0..take], self.rbuf[self.rstart..][0..take]);
        self.consumeLocked(take);
        return take;
    }

    fn reserveW(self: *Conn, n: usize) bool {
        if (self.queued() + n > MAX_WBUF) return false;
        if (self.wbuf.len - self.wend >= n) return true;
        if (self.wstart > 0) {
            const q = self.queued();
            std.mem.copyForwards(u8, self.wbuf[0..q], self.wbuf[self.wstart..self.wend]);
            self.wstart = 0;
            self.wend = q;
            if (self.wbuf.len - self.wend >= n) return true;
        }
        var new_len = @max(self.wbuf.len, 64 * 1024);
        while (new_len - self.wend < n) new_len *= 2;
        const nb = if (self.wbuf.len == 0) alloc.alloc(u8, new_len) else alloc.realloc(self.wbuf, new_len);
        self.wbuf = nb catch return false;
        return true;
    }

    /// Queue `data`, encrypting it on the way in when a tx cipher is set.
    /// On failure nothing is queued and the cipher has not advanced.
    fn appendW(self: *Conn, data: []const u8) bool {
        if (!self.reserveW(data.len)) return false;
        const dst = self.wbuf[self.wend..][0..data.len];
        if (self.tx) |*t| t.crypt(data, dst) else @memcpy(dst, data);
        self.wend += data.len;
        return true;
    }

    /// Copy MSE/PE cipher states into the connection (either may be null).
    /// Bytes still buffered are the ciphertext that continues the rx stream
    /// and are decrypted now; nothing already queued for sending is touched.
    pub fn setCiphers(self: *Conn, rx: ?*const rc4.Rc4, tx: ?*const rc4.Rc4) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        if ((rx != null and self.rx != null) or (tx != null and self.tx != null))
            return E_ALREADY;
        if (rx) |r| {
            self.rx = r.*;
            const buf = self.rbuf[self.rstart..self.rend];
            self.rx.?.crypt(buf, buf);
        }
        if (tx) |t| self.tx = t.*;
        return 0;
    }

    /// Put plaintext bytes back in front of the unread receive buffer (bytes
    /// a handshake read ahead). They are never passed through the rx cipher.
    pub fn unread(self: *Conn, data: []const u8) bool {
        self.lock.lock();
        defer self.lock.unlock();
        if (data.len == 0) return true;
        if (self.rstart >= data.len) {
            self.rstart -= data.len;
            @memcpy(self.rbuf[self.rstart..][0..data.len], data);
            return true;
        }
        const have = self.bufferedLocked();
        const needed = have + data.len;
        if (self.rbuf.len < needed) {
            var new_len = self.rbuf.len;
            while (new_len < needed) new_len *= 2;
            self.rbuf = alloc.realloc(self.rbuf, new_len) catch return false;
        }
        // The destination starts after the source (rstart < data.len).
        std.mem.copyBackwards(u8, self.rbuf[data.len..][0..have], self.rbuf[self.rstart..self.rend]);
        @memcpy(self.rbuf[0..data.len], data);
        self.rstart = 0;
        self.rend = needed;
        return true;
    }

    fn sendSome(self: *Conn, data: []const u8) i64 {
        while (true) {
            if (comptime is_windows) {
                const chunk: c_int = @intCast(@min(data.len, 0x4000_0000));
                const rc = ws2.send(self.fd, @ptrCast(data.ptr), chunk, 0);
                if (rc == ws2.SOCKET_ERROR) {
                    const e = ws2.WSAGetLastError();
                    if (e == .WSAEINTR) continue;
                    if (e == .WSAEWOULDBLOCK) return 0;
                    return -@as(i64, @intCast(@intFromEnum(e)));
                }
                return @intCast(rc);
            } else {
                const flags: u32 = if (@hasDecl(posix.MSG, "NOSIGNAL")) posix.MSG.NOSIGNAL else 0;
                const rc = sys.sendto(self.fd, data.ptr, data.len, flags, null, 0);
                switch (posix.errno(rc)) {
                    .SUCCESS => return @intCast(rc),
                    .INTR => continue,
                    .AGAIN => return 0,
                    else => |e| return -@as(i64, @intCast(@intFromEnum(e))),
                }
            }
        }
    }

    /// Send queued bytes until EAGAIN. Returns bytes still queued, or -errno.
    pub fn flush(self: *Conn) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        return self.flushLocked();
    }

    fn flushLocked(self: *Conn) i64 {
        if (self.closed) return E_CLOSED;
        while (self.queued() > 0) {
            const n = self.sendSome(self.wbuf[self.wstart..self.wend]);
            if (n < 0) return n;
            if (n == 0) break;
            self.wstart += @intCast(n);
        }
        if (self.wstart == self.wend) {
            self.wstart = 0;
            self.wend = 0;
        }
        return @intCast(self.queued());
    }

    /// Write directly when nothing is queued; queue the remainder.
    /// With a tx cipher the bytes are encrypted into the queue first (never
    /// sent as plaintext) and then flushed if the queue was empty.
    pub fn write(self: *Conn, data: []const u8) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        if (self.closed) return E_CLOSED;
        if (self.tx != null) {
            const was_empty = self.queued() == 0;
            if (!self.appendW(data)) return E_NOBUFS;
            return if (was_empty) self.flushLocked() else @intCast(self.queued());
        }
        var rest = data;
        if (self.queued() == 0) {
            const n = self.sendSome(rest);
            if (n < 0) return n;
            rest = rest[@intCast(n)..];
        }
        if (rest.len > 0 and !self.appendW(rest)) return E_NOBUFS;
        return @intCast(self.queued());
    }

    /// Queue a PIECE message whose payload is read straight from storage.
    pub fn sendBlock(self: *Conn, st: *store_mod.Store, index: u32, offset: u32, length: u32, abs: u64) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        return self.queueBlock(st, index, offset, length, abs, false);
    }

    /// queueBlock reads through the store's window cache when `cached`
    /// (serve(): the piece is known to be verified), else with one pread.
    fn queueBlock(self: *Conn, st: *store_mod.Store, index: u32, offset: u32, length: u32, abs: u64, comptime cached: bool) i64 {
        if (self.closed) return E_CLOSED;
        const frame = 13 + @as(usize, length);
        if (!self.reserveW(frame)) return E_NOBUFS;
        const hdr = self.wbuf[self.wend..][0..13];
        std.mem.writeInt(u32, hdr[0..4], 9 + length, .big);
        hdr[4] = 7;
        std.mem.writeInt(u32, hdr[5..9], index, .big);
        std.mem.writeInt(u32, hdr[9..13], offset, .big);
        const dst = self.wbuf[self.wend + 13 ..][0..length];
        const rc = if (cached) st.readVerified(index, offset, dst) else st.io(abs, dst, false);
        if (rc != 0) return rc;
        if (self.tx) |*t| {
            const out = self.wbuf[self.wend..][0..frame];
            t.crypt(out, out);
        }
        self.wend += frame;
        // No send here: blocks queued in one event-loop pass leave together
        // when the writer callback flushes (one syscall instead of one each).
        return @intCast(self.queued());
    }

    /// Mark `index` (or every piece, with SERVE_ALL) as servable. False when
    /// the bitmap cannot be allocated or the index is out of range.
    pub fn serveAllow(self: *Conn, index: u32, npieces: u32) bool {
        const nbytes = (@as(usize, npieces) + 7) / 8;
        if (nbytes == 0) return false;
        if (self.serve_bits.len != nbytes) {
            if (self.serve_bits.len != 0) return false; // one store per connection
            self.serve_bits = alloc.alloc(u8, nbytes) catch return false;
            @memset(self.serve_bits, 0);
        }
        if (index == SERVE_ALL) {
            @memset(self.serve_bits, 0xFF);
            return true;
        }
        if (index >= npieces) return false;
        PieceState.setBit(self.serve_bits.ptr, index);
        return true;
    }

    /// Answer the REQUEST frames at the front of the receive buffer with
    /// PIECE messages read from `st`, then flush once.
    ///
    /// Only well-formed, in-bounds requests for pieces allowed by serveAllow
    /// are answered here; any other frame (control messages, CANCEL,
    /// keep-alives, malformed or out-of-range requests) is left unconsumed
    /// for Python with SERVE_STOP, and a request for a piece not yet allowed
    /// with SERVE_UNKNOWN_PIECE. The caller only calls this while the peer is
    /// unchoked and interested. No block is queued once more than
    /// `write_limit` bytes are waiting (SERVE_FULL): unread requests then
    /// stay in the bounded receive buffer and TCP pushes back on the peer.
    pub fn serve(self: *Conn, st: *store_mod.Store, max_frames: u32, write_limit: u64, out: *ServeResult) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        out.* = .{ .consumed = 0, .blocks = 0, .payload = 0, .queued = 0, .index = 0, ._pad = 0 };
        if (self.closed) return E_CLOSED;
        if (self.serve_auto_error < 0) {
            const err = self.serve_auto_error;
            self.serve_auto_error = 0;
            return err;
        }
        const pre_consumed = self.serve_auto_consumed;
        const pre_blocks = self.serve_auto_blocks;
        const pre_payload = self.serve_auto_payload;
        self.serve_auto_consumed = 0;
        self.serve_auto_blocks = 0;
        self.serve_auto_payload = 0;
        const status = self.serveLocked(st, max_frames, write_limit, out);
        out.consumed += pre_consumed;
        out.blocks += pre_blocks;
        out.payload += pre_payload;
        return status;
    }

    /// Enable or disable GIL-free steady-state upload serving on the reactor thread.
    /// Caller must call setServeAuto(false, null, 0) before closing `st` or `self`.
    pub fn setServeAuto(self: *Conn, enabled: bool, st: ?*store_mod.Store, write_limit: u64) void {
        self.lock.lock();
        defer self.lock.unlock();
        const active = enabled and st != null and !self.closed and self.tx == null;
        self.serve_auto_enabled = active;
        self.serve_auto_store = if (active) st else null;
        self.serve_auto_write_limit = write_limit;
    }

    pub fn serveAutoEnabled(self: *Conn) bool {
        self.lock.lock();
        defer self.lock.unlock();
        return self.serve_auto_enabled;
    }

    pub fn hasPendingServe(self: *Conn) bool {
        self.lock.lock();
        defer self.lock.unlock();
        return self.serve_auto_blocks > 0;
    }

    /// Harvest metrics accumulated by reactorAutoServe() without running serve().
    pub fn drainAutoServe(self: *Conn, out: *ServeResult) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        out.* = .{
            .consumed = self.serve_auto_consumed,
            .blocks = self.serve_auto_blocks,
            .payload = self.serve_auto_payload,
            .queued = @intCast(self.queued()),
            .index = 0,
            ._pad = 0,
        };
        self.serve_auto_consumed = 0;
        self.serve_auto_blocks = 0;
        self.serve_auto_payload = 0;
        const err = self.serve_auto_error;
        self.serve_auto_error = 0;
        return err;
    }

    /// Steady-state REQUEST -> Store LRU cache -> PIECE -> kernel flush on the
    /// Zig reactor thread with zero GIL. Returns true when Python must be woken.
    pub fn reactorAutoServe(self: *Conn) bool {
        self.lock.lock();
        defer self.lock.unlock();
        if (!self.serve_auto_enabled or self.closed or self.tx != null or self.serve_auto_error < 0) return true;
        const st = self.serve_auto_store orelse return true;
        var res: ServeResult = undefined;
        const rc = self.serveLocked(st, 64, self.serve_auto_write_limit, &res);
        if (rc < 0) {
            self.serve_auto_error = rc;
            self.serve_auto_enabled = false;
            return true;
        }
        self.serve_auto_consumed += res.consumed;
        self.serve_auto_blocks += res.blocks;
        self.serve_auto_payload += res.payload;
        if (rc == SERVE_STOP or rc == SERVE_UNKNOWN_PIECE or rc == SERVE_FULL or
            res.queued != 0 or self.serve_auto_blocks >= 64)
        {
            return true;
        }
        return false;
    }

    fn serveLocked(self: *Conn, st: *store_mod.Store, max_frames: u32, write_limit: u64, out: *ServeResult) i64 {
        out.* = .{ .consumed = 0, .blocks = 0, .payload = 0, .queued = 0, .index = 0, ._pad = 0 };
        if (self.closed) return E_CLOSED;
        var status: i64 = SERVE_BUDGET;
        var n: u32 = 0;
        while (n < max_frames) : (n += 1) {
            if (self.queued() > write_limit) {
                status = SERVE_FULL;
                break;
            }
            const avail = self.bufferedLocked();
            if (avail < 4) {
                status = SERVE_NEED_DATA;
                break;
            }
            const head = self.rbuf[self.rstart..self.rend];
            const size = std.mem.readInt(u32, head[0..4], .big);
            if (size > self.frame_limit) return E_OVERSIZED;
            if (avail < 4 + @as(usize, size)) {
                status = SERVE_NEED_DATA;
                break;
            }
            if (size != 13 or head[4] != 6) {
                status = SERVE_STOP;
                break;
            }
            const index = std.mem.readInt(u32, head[5..9], .big);
            const offset = std.mem.readInt(u32, head[9..13], .big);
            const length = std.mem.readInt(u32, head[13..17], .big);
            const span = st.pieceSpan(index) orelse {
                status = SERVE_STOP;
                break;
            };
            if (length == 0 or length > BLOCK or @as(u64, offset) + length > span.size) {
                status = SERVE_STOP;
                break;
            }
            if (self.serve_bits.len * 8 <= index or !PieceState.bit(self.serve_bits.ptr, index)) {
                out.index = index;
                status = SERVE_UNKNOWN_PIECE;
                break;
            }
            const rc = self.queueBlock(st, index, offset, length, span.start + offset, true);
            if (rc < 0) return rc;
            self.consumeLocked(17);
            out.consumed += 17;
            out.blocks += 1;
            out.payload += length;
        }
        out.queued = if (out.blocks > 0) self.flushLocked() else @intCast(self.queued());
        return status;
    }

    fn appendReq(self: *Conn, kind: u8, index: u32, offset: u32, length: u32) bool {
        var f: [17]u8 = undefined;
        std.mem.writeInt(u32, f[0..4], 13, .big);
        f[4] = kind;
        std.mem.writeInt(u32, f[5..9], index, .big);
        std.mem.writeInt(u32, f[9..13], offset, .big);
        std.mem.writeInt(u32, f[13..17], length, .big);
        return self.appendW(&f);
    }

    fn slotFor(self: *Conn, index: u32) ?*Slot {
        for (&self.slots) |*s| {
            if (s.active and s.index == index) return s;
        }
        return null;
    }

    pub fn slotAdd(self: *Conn, index: u32, st: *PieceState, steal: bool) i64 {
        for (&self.slots, 0..) |*s, i| {
            if (!s.active) {
                self.seq += 1;
                s.* = .{ .active = true, .index = index, .st = st, .steal = steal, .seq = self.seq };
                return @intCast(i);
            }
        }
        return E_SLOTS;
    }

    /// Queue a CANCEL for one outstanding request (pending is kept, as in
    /// Peer.cancel_block). Returns bytes queued for it (0 when not pending).
    pub fn cancel(self: *Conn, index: u32, offset: u32) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        return self.cancelLocked(index, offset);
    }

    fn cancelLocked(self: *Conn, index: u32, offset: u32) i64 {
        if (self.closed) return 0;
        const p = self.pending.get(key(index, offset)) orelse return 0;
        if (!self.appendReq(8, index, offset, p.len)) return E_NOBUFS;
        return 17;
    }

    /// Cancel and forget every request for `index` (or all when all=true),
    /// clearing the in-flight marks on registered pieces.
    /// Returns (bytes << 16) | count.
    pub fn cancelMany(self: *Conn, index: u32, all: bool) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        var count: i64 = 0;
        var bytes: i64 = 0;
        var it = self.pending.iterator();
        var doomed: [512]u64 = undefined;
        while (true) {
            var nd: usize = 0;
            it = self.pending.iterator();
            while (it.next()) |e| {
                const k = e.key_ptr.*;
                const idx: u32 = @intCast(k >> 32);
                if (!all and idx != index) continue;
                doomed[nd] = k;
                nd += 1;
                if (nd == doomed.len) break;
            }
            if (nd == 0) break;
            for (doomed[0..nd]) |k| {
                const idx: u32 = @intCast(k >> 32);
                const off: u32 = @truncate(k);
                if (self.slotFor(idx)) |s| s.st.?.discardInflight(off);
                const c = self.cancelLocked(idx, off);
                if (c < 0) return c;
                if (c > 0) count += 1;
                bytes += c;
                _ = self.pending.remove(k);
            }
        }
        return (bytes << 16) | count;
    }

    /// Queue REQUESTs from the hand until `limit` are outstanding.
    /// Returns (bytes << 8) | status, status 0 = limit reached, 1 = no slot
    /// can supply another block (Python decides whether to claim).
    pub fn refill(self: *Conn, limit: u32, choked: bool, now: f64, telemetry: bool) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        return self.refillLocked(limit, choked, now, telemetry);
    }

    fn refillLocked(self: *Conn, limit: u32, choked: bool, now: f64, telemetry: bool) i64 {
        if (self.closed) return E_CLOSED;
        if (choked != self.link.was_choked) {
            if (choked) self.link.choke_events += 1 else self.link.unchoke_events += 1;
            self.link.was_choked = choked;
        }
        var bytes: i64 = 0;
        const sent = if (telemetry) now else std.math.nan(f64);
        while (self.pending.count() < limit) {
            var best: ?*Slot = null;
            for (&self.slots) |*s| {
                if (!s.active or s.pos >= s.st.?.nblocks or (choked and !s.allowed)) continue;
                if (best == null or s.seq < best.?.seq) best = s;
            }
            const slot = best orelse return (bytes << 8) | 1;
            const st = slot.st.?;
            const bi = if (slot.steal) st.nblocks - 1 - slot.pos else slot.pos;
            slot.pos += 1;
            if (PieceState.bit(st.recv_bits, bi)) continue;
            if ((slot.steal or st.raced != 0) and PieceState.bit(st.inflight_bits, bi)) continue;
            const offset = bi * BLOCK;
            const len = st.blockLen(bi);
            self.pending.put(alloc, key(slot.index, offset), .{ .len = len, .sent = sent }) catch
                return E_NOMEM;
            st.addInflight(bi);
            self.link.requests += 1;
            const depth: u32 = @intCast(self.pending.count());
            if (depth > self.link.max_pending) self.link.max_pending = depth;
            if (!self.appendReq(6, slot.index, offset, len)) return E_NOBUFS;
            bytes += 17;
        }
        return bytes << 8;
    }

    /// Parse buffered PIECE frames into the registered pieces.
    /// Returns (consumed_bytes << 24) | (status << 16) | n_events, or an error.
    pub fn drain(self: *Conn, max_frames: u32, events: [*]Event, max_events: u32,
                 now: f64, stats: ?*LinkStats, summary: bool) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        return self.drainLocked(max_frames, events, max_events, now, stats, summary);
    }

    fn drainLocked(self: *Conn, max_frames: u32, events: [*]Event, max_events: u32,
                   now: f64, stats: ?*LinkStats, summary: bool) i64 {
        var n: u32 = 0;
        var parsed: u32 = 0;
        var consumed: usize = 0;
        var any_complete = false;
        const budget = @min(max_frames, max_events);
        var status: i64 = DRAIN_BUDGET;
        while (parsed < budget) : (parsed += 1) {
            const avail = self.bufferedLocked();
            if (avail < 4) {
                status = DRAIN_NEED_DATA;
                break;
            }
            const head = self.rbuf[self.rstart..self.rend];
            const size = std.mem.readInt(u32, head[0..4], .big);
            if (size > self.frame_limit) return E_OVERSIZED;
            if (size == 0) {
                self.consumeLocked(4);
                consumed += 4;
                if (parsed > 0) break;
                continue;
            }
            const frame_len = 4 + @as(usize, size);
            if (avail < frame_len) {
                status = DRAIN_NEED_DATA;
                break;
            }
            if (head[4] != 7) {
                status = DRAIN_NON_PIECE;
                break;
            }
            if (size < 9) return E_TRUNCATED;
            const index = std.mem.readInt(u32, head[5..9], .big);
            const offset = std.mem.readInt(u32, head[9..13], .big);
            const blen: u32 = size - 9;
            const k = key(index, offset);
            const p = self.pending.get(k) orelse return E_UNSOLICITED;
            if (p.len != blen) return E_UNSOLICITED;
            _ = self.pending.remove(k);
            const inflight: u32 = @intCast(self.pending.count());
            var flags: u32 = 0;
            var complete = false;
            var raced_piece = false;
            if (self.slotFor(index)) |slot| {
                const st = slot.st.?;
                raced_piece = st.raced != 0;
                if (@as(u64, offset) + blen > st.size or offset % BLOCK != 0) return E_UNSOLICITED;
                if (st.accept(offset, head[13..frame_len])) {
                    flags |= EV_ACCEPTED;
                    if (std.math.isFinite(now) and now > 0.0) st.last_progress = now;
                    const rtt: ?f64 = if (std.math.isFinite(p.sent))
                        @max(1e-5, now - p.sent) else null;
                    self.link.recordBlock(blen, rtt, inflight, now);
                    self.link.batch_blocks += 1;
                    self.link.batch_bytes += @as(u64, blen);
                    self.link.payload += @as(u64, blen);
                    if (rtt) |r| {
                        if (std.math.isNan(self.link.batch_rtt_min) or r < self.link.batch_rtt_min)
                            self.link.batch_rtt_min = r;
                        self.link.batch_rtt_last = r;
                    }
                    if (st.received_bytes == st.size) {
                        flags |= EV_COMPLETE;
                        complete = true;
                        any_complete = true;
                    }
                } else if (raced_piece) {
                    flags |= EV_RACED;
                    self.link.batch_raced += @as(u64, blen);
                }
            } else {
                flags |= EV_NO_ENTRY;
                self.link.batch_no_entry += @as(u64, blen);
            }
            if (!summary or complete or raced_piece) {
                if (summary) flags |= EV_SUMMARIZED;
                events[n] = .{ .index = index, .offset = offset, .length = blen, .flags = flags, .sent = p.sent };
                n += 1;
            }
            self.consumeLocked(frame_len);
            consumed += frame_len;
            if (n == max_events) break;
        }
        if (any_complete and status != DRAIN_NON_PIECE) status = DRAIN_COMPLETE;
        var oldest: f64 = 0;
        var snubbed: u32 = 0;
        const threshold: f64 = if (std.math.isNan(self.link.ewma_rtt))
            0.5 else @max(0.25, 4.0 * self.link.ewma_rtt);
        var it = self.pending.valueIterator();
        while (it.next()) |p| {
            if (!std.math.isFinite(p.sent)) continue;
            const age = now - p.sent;
            if (age > oldest) oldest = age;
            if (age > threshold) snubbed += 1;
        }
        if (stats) |s| self.link.takeStats(s, @intCast(self.pending.count()), snubbed, oldest * 1000.0);
        return (@as(i64, @intCast(consumed)) << 24) | (status << 16) | n;
    }

    /// Restart the arrival window for a new stream on this connection.
    pub fn linkStart(self: *Conn) void {
        self.lock.lock();
        defer self.lock.unlock();
        self.link.startStream();
        self.auto_enabled = false;
        self.auto_consumed = 0;
        self.auto_sent = 0;
        self.auto_blocks = 0;
        self.auto_error = 0;
        self.auto_n_events = 0;
        self.auto_any_complete = false;
    }

    /// Arm or disarm reactor steady-state auto-step (acts as a lock barrier).
    pub fn setAutoStep(self: *Conn, enabled: bool, limit: u32, choked: bool, telemetry: bool, py_now: f64) void {
        self.lock.lock();
        defer self.lock.unlock();
        self.auto_enabled = enabled and !choked and limit > 0;
        self.auto_limit = limit;
        self.auto_choked = choked;
        self.auto_telemetry = telemetry;
        if (self.auto_enabled) {
            self.auto_py_base = py_now;
            self.auto_instant = std.time.Instant.now() catch null;
        }
    }

    pub fn autoEnabled(self: *Conn) bool {
        self.lock.lock();
        defer self.lock.unlock();
        return self.auto_enabled;
    }

    /// Steady-state drain -> incremental SHA-1 -> refill -> flush on the reactor
    /// thread with zero GIL. Returns true when Python must be woken.
    pub fn reactorAutoStep(self: *Conn) bool {
        self.lock.lock();
        defer self.lock.unlock();
        if (!self.auto_enabled or self.closed or self.auto_choked) return true;
        if (self.auto_error < 0 or self.auto_n_events > 0) return true;
        // Raced pieces are shared across connections and need immediate Python CANCELs.
        var has_slot = false;
        for (&self.slots) |*s| {
            if (!s.active) continue;
            has_slot = true;
            if (s.st.?.raced != 0) return true;
        }
        if (!has_slot) return true;

        var now = self.auto_py_base;
        if (self.auto_instant) |base| {
            if (std.time.Instant.now()) |cur| {
                now += @as(f64, @floatFromInt(cur.since(base))) / 1e9;
            } else |_| {}
        }

        const before_blocks = self.link.batch_blocks;
        const dr = self.drainLocked(32, &self.auto_events, @intCast(self.auto_events.len), now, null, true);
        if (dr < 0) {
            self.auto_error = dr;
            self.auto_enabled = false;
            return true;
        }
        const n_ev: u32 = @intCast(dr & 0xFFFF);
        const drain_status: i32 = @intCast((dr >> 16) & 0xFF);
        const consumed: u64 = @intCast(dr >> 24);
        self.auto_consumed += consumed;
        self.auto_blocks += self.link.batch_blocks - before_blocks;
        self.auto_n_events = n_ev;
        if (drain_status == DRAIN_COMPLETE) self.auto_any_complete = true;

        if (drain_status == DRAIN_NON_PIECE or drain_status == DRAIN_COMPLETE or n_ev > 0) {
            return true;
        }

        var sent: u64 = 0;
        var refill_status: i32 = 0;
        const limit = self.auto_limit;
        const outstanding: u32 = @intCast(self.pending.count());
        const need_refill = (outstanding == 0 or limit < 4 or
            outstanding <= limit -| @max(@as(u32, 2), limit / 4));
        if (need_refill and outstanding < limit) {
            const rr = self.refillLocked(limit, false, now, self.auto_telemetry);
            if (rr < 0) {
                self.auto_error = rr;
                self.auto_enabled = false;
                return true;
            }
            sent = @intCast(rr >> 8);
            refill_status = @intCast(rr & 0xFF);
            self.auto_sent += sent;
        }

        const queued_bytes: i64 = if (sent > 0) self.flushLocked() else @intCast(self.queued());
        if (queued_bytes != 0 or refill_status != 0 or self.auto_blocks >= 16) {
            return true;
        }
        return false;
    }

    /// Fused drain -> refill -> flush in a single FFI call.
    /// Returns 0 on success or a negative protocol/allocation error.
    pub fn step(
        self: *Conn,
        limit: u32,
        choked: bool,
        now: f64,
        telemetry: bool,
        max_frames: u32,
        events: [*]Event,
        max_events: u32,
        out: *StepResult,
    ) i64 {
        self.lock.lock();
        defer self.lock.unlock();
        if (self.closed) return E_CLOSED;
        if (self.auto_error < 0) {
            const err = self.auto_error;
            self.auto_error = 0;
            return err;
        }

        var pre_ev: u32 = 0;
        if (self.auto_n_events > 0) {
            pre_ev = @min(self.auto_n_events, max_events);
            @memcpy(events[0..pre_ev], self.auto_events[0..pre_ev]);
            if (pre_ev < self.auto_n_events) {
                const rem = self.auto_n_events - pre_ev;
                std.mem.copyForwards(Event, self.auto_events[0..rem], self.auto_events[pre_ev..self.auto_n_events]);
                self.auto_n_events = rem;
            } else {
                self.auto_n_events = 0;
            }
        }
        const pre_consumed = self.auto_consumed;
        const pre_sent = self.auto_sent;
        const pre_complete = self.auto_any_complete;
        self.auto_consumed = 0;
        self.auto_sent = 0;
        self.auto_blocks = 0;
        self.auto_any_complete = false;

        var dr: i64 = 0;
        var n_events: u32 = pre_ev;
        var drain_status: i32 = if (pre_complete) DRAIN_COMPLETE else DRAIN_NEED_DATA;
        var consumed: u64 = pre_consumed;
        if (pre_ev < max_events) {
            dr = self.drainLocked(max_frames, events + pre_ev, max_events - pre_ev, now, &out.stats, true);
            if (dr < 0) return dr;
            n_events += @as(u32, @intCast(dr & 0xFFFF));
            const ds: i32 = @intCast((dr >> 16) & 0xFF);
            drain_status = if (pre_complete and ds != DRAIN_NON_PIECE) DRAIN_COMPLETE else ds;
            consumed += @as(u64, @intCast(dr >> 24));
        } else {
            self.link.takeStats(&out.stats, @intCast(self.pending.count()), 0, 0.0);
        }

        var sent: u64 = pre_sent;
        var refill_status: i32 = 0;
        if (drain_status != DRAIN_NON_PIECE) {
            const outstanding: u32 = @intCast(self.pending.count());
            const need_refill = (outstanding == 0 or limit < 4 or
                outstanding <= limit -| @max(@as(u32, 2), limit / 4));
            if (need_refill and outstanding < limit) {
                const rr = self.refillLocked(limit, choked, now, telemetry);
                if (rr < 0) return rr;
                const more_sent: u64 = @intCast(rr >> 8);
                sent += more_sent;
                refill_status = @intCast(rr & 0xFF);
                out.stats.pending = @intCast(self.pending.count());
                out.stats.max_pending = self.link.max_pending;
            }
        }

        const queued_bytes: i64 = if (sent > 0 or self.queued() > 0) self.flushLocked() else 0;
        const need_bytes: u64 = if (drain_status == DRAIN_NEED_DATA) self.needLocked() else 0;

        out.consumed_bytes = consumed;
        out.sent_bytes = sent;
        out.queued_bytes = queued_bytes;
        out.need_bytes = need_bytes;
        out.drain_status = drain_status;
        out.refill_status = refill_status;
        out.n_events = n_events;
        out._pad = 0;
        return 0;
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

fn testPiece(size: u32, data: []u8, rb: []u8, fb: []u8) PieceState {
    @memset(rb, 0);
    @memset(fb, 0);
    const nb = (size + BLOCK - 1) / BLOCK;
    return .{
        .data = data.ptr, .recv_bits = rb.ptr, .inflight_bits = fb.ptr,
        .received_bytes = 0, .last_progress = 0, .size = size, .nblocks = nb,
        .recv_count = 0, .inflight_count = 0, .raced = 0,
        .hashed_blocks = 0, .sha_done = 0, .sha_state = sha1.IV,
        .digest = @splat(0), ._pad = 0,
    };
}

pub fn testClose(s: Socket) void {
    if (comptime is_windows) {
        _ = ws2.closesocket(s);
    } else {
        _ = sys.close(s);
    }
}

pub fn testSocketPair() ![2]Socket {
    if (comptime is_windows) {
        var wsa: ws2.WSADATA = undefined;
        _ = ws2.WSAStartup(0x0202, &wsa);
        const listener = ws2.socket(ws2.AF.INET, ws2.SOCK.STREAM, ws2.IPPROTO.TCP);
        if (listener == ws2.INVALID_SOCKET) return error.SocketFailed;
        defer _ = ws2.closesocket(listener);

        var addr = std.mem.zeroes(ws2.sockaddr.in);
        addr.family = ws2.AF.INET;
        addr.port = 0;
        addr.addr = std.mem.nativeToBig(u32, 0x7f000001);
        if (ws2.bind(listener, @ptrCast(&addr), @sizeOf(ws2.sockaddr.in)) == ws2.SOCKET_ERROR)
            return error.BindFailed;
        if (ws2.listen(listener, 1) == ws2.SOCKET_ERROR) return error.ListenFailed;

        var bound = std.mem.zeroes(ws2.sockaddr.in);
        var bound_len: c_int = @sizeOf(ws2.sockaddr.in);
        if (ws2.getsockname(listener, @ptrCast(&bound), &bound_len) == ws2.SOCKET_ERROR)
            return error.GetsocknameFailed;

        const client = ws2.socket(ws2.AF.INET, ws2.SOCK.STREAM, ws2.IPPROTO.TCP);
        if (client == ws2.INVALID_SOCKET) return error.SocketFailed;
        errdefer _ = ws2.closesocket(client);
        if (ws2.connect(client, @ptrCast(&bound), @sizeOf(ws2.sockaddr.in)) == ws2.SOCKET_ERROR)
            return error.ConnectFailed;

        const server = ws2.accept(listener, null, null);
        if (server == ws2.INVALID_SOCKET) return error.AcceptFailed;
        errdefer _ = ws2.closesocket(server);

        var nonblock: c_ulong = 1;
        _ = ws2.ioctlsocket(client, ws2.FIONBIO, &nonblock);
        _ = ws2.ioctlsocket(server, ws2.FIONBIO, &nonblock);
        var nodelay: c_int = 1;
        _ = ws2.setsockopt(client, ws2.IPPROTO.TCP, ws2.TCP.NODELAY, @ptrCast(&nodelay), @sizeOf(c_int));
        _ = ws2.setsockopt(server, ws2.IPPROTO.TCP, ws2.TCP.NODELAY, @ptrCast(&nodelay), @sizeOf(c_int));
        return .{ client, server };
    }
    var fds: [2]i32 = undefined;
    try testing.expect(posix.errno(sys.socketpair(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.NONBLOCK, 0, &fds)) == .SUCCESS);
    return fds;
}

pub fn testWrite(s: Socket, data: []const u8) isize {
    if (comptime is_windows) {
        const rc = ws2.send(s, @ptrCast(data.ptr), @intCast(data.len), 0);
        return if (rc == ws2.SOCKET_ERROR) -1 else @intCast(rc);
    }
    return sys.write(s, data.ptr, data.len);
}

pub fn testWriteAll(s: Socket, data: []const u8) usize {
    var sent: usize = 0;
    var spins: usize = 0;
    while (sent < data.len and spins < 1000) : (spins += 1) {
        const rc = testWrite(s, data[sent..]);
        if (rc > 0) {
            sent += @intCast(rc);
        } else {
            std.Thread.sleep(std.time.ns_per_ms);
        }
    }
    return sent;
}

pub fn testReadExact(s: Socket, out: []u8) usize {
    var got: usize = 0;
    var spins: usize = 0;
    while (got < out.len and spins < 1000) : (spins += 1) {
        const rc: isize = if (comptime is_windows) blk: {
            const r = ws2.recv(s, @ptrCast(out[got..].ptr), @intCast(out.len - got), 0);
            break :blk if (r == ws2.SOCKET_ERROR) -1 else @intCast(r);
        } else sys.read(s, out[got..].ptr, out.len - got);
        if (rc > 0) {
            got += @intCast(rc);
        } else if (rc == 0) {
            break;
        } else {
            std.Thread.sleep(std.time.ns_per_ms);
        }
    }
    return got;
}

fn testPumpAtLeast(c: *Conn, want: usize) i64 {
    var total: i64 = 0;
    var spins: usize = 0;
    while (c.buffered() < want and spins < 1000) : (spins += 1) {
        const pr = c.pump();
        if (pr < 0) return pr;
        const n = pr >> 2;
        total += n;
        if (c.buffered() >= want or (pr & 1) != 0) break;
        if (n == 0) std.Thread.sleep(std.time.ns_per_ms);
    }
    return total;
}

test "refill, drain, complete over a socketpair" {
    const fds = try testSocketPair();
    defer testClose(fds[0]);
    defer testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();

    const size: u32 = 2 * BLOCK + 7232;
    var data: [size]u8 = undefined;
    var rb: [1]u8 = undefined;
    var fb: [1]u8 = undefined;
    var st = testPiece(size, &data, &rb, &fb);
    try testing.expectEqual(@as(i64, 0), c.slotAdd(5, &st, false));

    const r = c.refill(8, false, 1.5, true);
    try testing.expectEqual(@as(i64, 1), r & 0xff);
    try testing.expectEqual(@as(i64, 51), r >> 8);
    try testing.expectEqual(@as(u32, 3), st.inflight_count);
    try testing.expectEqual(@as(i64, 0), c.flush());

    var got: [51]u8 = undefined;
    try testing.expectEqual(@as(usize, 51), testReadExact(fds[1], &got));
    try testing.expectEqual(@as(u32, 13), std.mem.readInt(u32, got[0..4], .big));
    try testing.expectEqual(@as(u8, 6), got[4]);
    try testing.expectEqual(@as(u32, 7232), std.mem.readInt(u32, got[47..51], .big));

    // Peer answers block 2, a keep-alive, then block 0; block 1 stays pending.
    var frames: [2 * (13 + BLOCK) + 4]u8 = undefined;
    var w: usize = 0;
    for ([_]u32{ 2, 0 }) |bi| {
        const len = st.blockLen(bi);
        std.mem.writeInt(u32, frames[w..][0..4], 9 + len, .big);
        frames[w + 4] = 7;
        std.mem.writeInt(u32, frames[w + 5 ..][0..4], 5, .big);
        std.mem.writeInt(u32, frames[w + 9 ..][0..4], bi * BLOCK, .big);
        @memset(frames[w + 13 ..][0..len], @intCast(bi + 1));
        w += 13 + len;
        if (bi == 2) {
            @memset(frames[w..][0..4], 0);
            w += 4;
        }
    }
    try testing.expectEqual(w, testWriteAll(fds[1], frames[0..w]));
    const pumped = testPumpAtLeast(c, w);
    try testing.expectEqual(@as(i64, @intCast(w)), pumped);

    // A keep-alive after a consumed block ends the batch, as in wire.py.
    var evs: [8]Event = undefined;
    const d1 = c.drain(8, &evs, 8, 1.5, null, false);
    try testing.expectEqual(@as(i64, 1), d1 & 0xffff);
    try testing.expectEqual(DRAIN_BUDGET, (d1 >> 16) & 0xff);
    try testing.expectEqual(EV_ACCEPTED, evs[0].flags);
    try testing.expectEqual(@as(f64, 1.5), evs[0].sent);
    const d = c.drain(8, &evs, 8, 1.5, null, false);
    try testing.expectEqual(@as(i64, 1), d & 0xffff);
    try testing.expectEqual(DRAIN_NEED_DATA, (d >> 16) & 0xff);
    try testing.expectEqual(@as(i64, @intCast(w)), (d >> 24) + (d1 >> 24));
    try testing.expectEqual(@as(u32, 1), st.inflight_count);
    try testing.expectEqual(@as(u8, 3), data[2 * BLOCK]);
    try testing.expectEqual(@as(usize, 1), c.pending.count());

    // Cancel the rest: one CANCEL frame, pending and in-flight cleared.
    const cm = c.cancelMany(5, false);
    try testing.expectEqual(@as(i64, 1), cm & 0xffff);
    try testing.expectEqual(@as(i64, 17), cm >> 16);
    try testing.expectEqual(@as(usize, 0), c.pending.count());
    try testing.expectEqual(@as(u32, 0), st.inflight_count);

    // An unsolicited block is a protocol error.
    var bad: [13 + 4]u8 = undefined;
    std.mem.writeInt(u32, bad[0..4], 13, .big);
    bad[4] = 7;
    std.mem.writeInt(u32, bad[5..9], 5, .big);
    std.mem.writeInt(u32, bad[9..13], BLOCK, .big);
    @memset(bad[13..], 0);
    _ = testWrite(fds[1], &bad);
    _ = c.pump();
    try testing.expectEqual(E_UNSOLICITED, c.drain(8, &evs, 8, 1.5, null, false));
}

test "drain summary folds accepted blocks into LinkStats" {
    const fds = try testSocketPair();
    defer testClose(fds[0]);
    defer testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();

    const size: u32 = 2 * BLOCK + 7232;
    var data: [size]u8 = undefined;
    var rb: [1]u8 = undefined;
    var fb: [1]u8 = undefined;
    var st = testPiece(size, &data, &rb, &fb);
    try testing.expectEqual(@as(i64, 0), c.slotAdd(9, &st, false));
    c.linkStart();
    // Choke transitions are sampled at refill; repeats do not double count.
    _ = c.refill(8, true, 1.0, true);
    _ = c.refill(8, true, 1.0, true);
    _ = c.refill(8, false, 1.0, true);
    try testing.expectEqual(@as(u32, 1), c.link.choke_events);
    try testing.expectEqual(@as(u32, 1), c.link.unchoke_events);
    try testing.expectEqual(@as(u64, 3), c.link.requests);
    try testing.expectEqual(@as(u32, 3), c.link.max_pending);
    try testing.expectEqual(@as(i64, 0), c.flush());

    // Answer the first two blocks: summary mode emits no per-block events.
    var frames: [2 * (13 + BLOCK)]u8 = undefined;
    var w: usize = 0;
    for ([_]u32{ 0, 1 }) |bi| {
        const len = st.blockLen(bi);
        std.mem.writeInt(u32, frames[w..][0..4], 9 + len, .big);
        frames[w + 4] = 7;
        std.mem.writeInt(u32, frames[w + 5 ..][0..4], 9, .big);
        std.mem.writeInt(u32, frames[w + 9 ..][0..4], bi * BLOCK, .big);
        @memset(frames[w + 13 ..][0..len], @intCast(bi + 1));
        w += 13 + len;
    }
    try testing.expectEqual(@as(isize, @intCast(w)), testWrite(fds[1], frames[0..w]));
    _ = c.pump();
    var evs: [8]Event = undefined;
    var stats: LinkStats = undefined;
    const d1 = c.drain(8, &evs, 8, 1.5, &stats, true);
    try testing.expectEqual(@as(i64, 0), d1 & 0xffff);
    try testing.expectEqual(@as(u64, 2), stats.blocks);
    try testing.expectEqual(@as(u64, 2 * BLOCK), stats.bytes);
    try testing.expectEqual(@as(u32, 1), stats.pending);
    try testing.expectEqual(@as(f64, 0.5), stats.rtt_min);
    try testing.expectEqual(@as(f64, 0.5), stats.rtt_last);
    try testing.expectEqual(@as(u32, 2), stats.arrivals);

    // The last block completes the piece: exactly one summarized event.
    const len = st.blockLen(2);
    std.mem.writeInt(u32, frames[0..4], 9 + len, .big);
    frames[4] = 7;
    std.mem.writeInt(u32, frames[5..9], 9, .big);
    std.mem.writeInt(u32, frames[9..13], 2 * BLOCK, .big);
    @memset(frames[13..][0..len], 3);
    try testing.expectEqual(@as(isize, @intCast(13 + len)), testWrite(fds[1], frames[0 .. 13 + len]));
    _ = c.pump();
    const d2 = c.drain(8, &evs, 8, 2.0, &stats, true);
    try testing.expectEqual(@as(i64, 1), d2 & 0xffff);
    try testing.expectEqual(DRAIN_COMPLETE, (d2 >> 16) & 0xff);
    try testing.expectEqual(EV_COMPLETE | EV_ACCEPTED | EV_SUMMARIZED, evs[0].flags);
    try testing.expectEqual(@as(u64, 1), stats.blocks);
    try testing.expectEqual(@as(u32, 0), stats.pending);
    try testing.expectEqual(@as(u64, 3), stats.blocks_seen);
    try testing.expect(!std.math.isNan(stats.drain_rate));

    // A new stream restarts the arrival window but keeps the RTT estimate.
    c.linkStart();
    try testing.expectEqual(@as(u32, 0), c.link.len);
    try testing.expectEqual(@as(f64, 0.501), c.link.min_rtt);
}

fn pattern(buf: []u8, seed: u8) void {
    for (buf, 0..) |*x, n| x.* = @truncate(n *% 131 +% seed +% (n >> 9));
}

/// Read every byte currently available on a non-blocking socket.
fn readAll(fd: Socket, out: []u8) usize {
    var got: usize = 0;
    while (got < out.len) {
        if (comptime is_windows) {
            const rc = ws2.recv(fd, @ptrCast(out[got..].ptr), @intCast(out.len - got), 0);
            if (rc <= 0) break;
            got += @intCast(rc);
        } else {
            const rc = sys.read(fd, out[got..].ptr, out.len - got);
            if (posix.errno(rc) != .SUCCESS) break;
            if (rc == 0) break;
            got += @intCast(rc);
        }
    }
    return got;
}

test "rx cipher: attach mid-buffer, unread the read-ahead, then pump through compaction and growth" {
    const fds = try testSocketPair();
    defer testClose(fds[0]);
    defer testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();

    // The peer's stream: 37 plaintext handshake bytes, then RC4 ciphertext.
    const total: usize = 900 * 1024; // > MIN_RBUF: forces growth and compaction
    const plain = try alloc.alloc(u8, total);
    defer alloc.free(plain);
    pattern(plain, 3);
    const wire = try alloc.alloc(u8, total);
    defer alloc.free(wire);
    @memcpy(wire[0..37], plain[0..37]);
    var enc = rc4.Rc4.init("peer key");
    enc.discard(1024);
    enc.crypt(plain[37..], wire[37..]);

    var sent: usize = 0;
    sent += testWriteAll(fds[1], wire[0..5000]);
    try testing.expectEqual(@as(i64, 5000), testPumpAtLeast(c, 5000));

    // The handshake consumes 37 bytes and reads 100 more ahead (ciphertext).
    try testing.expectEqualSlices(u8, plain[0..37], c.rbuf[c.rstart..][0..37]);
    c.consume(37);
    var ahead: [100]u8 = undefined;
    @memcpy(&ahead, c.rbuf[c.rstart..][0..100]);
    c.consume(100);
    var dec = rc4.Rc4.init("peer key");
    dec.discard(1024);
    dec.crypt(&ahead, &ahead);
    try testing.expectEqual(@as(i64, 0), c.setCiphers(&dec, null));
    try testing.expect(c.setCiphers(&dec, null) < 0); // attach once
    try testing.expect(c.unread(&ahead));

    const out = try alloc.alloc(u8, total);
    defer alloc.free(out);
    var got: usize = 37;
    var round: usize = 0;
    while (got < total) : (round += 1) {
        if (sent < total) {
            const want = @min(total - sent, 70_001);
            const rc = testWrite(fds[1], wire[sent..][0..want]);
            if (rc > 0) sent += @intCast(rc);
        }
        _ = c.pump();
        // Consume only part of what is buffered so data straddles compaction.
        const avail = c.buffered();
        if (avail == 0) {
            std.Thread.sleep(std.time.ns_per_ms);
            continue;
        }
        const take = if (round % 3 == 0) avail / 2 else avail;
        @memcpy(out[got..][0..take], c.rbuf[c.rstart..][0..take]);
        c.consume(take);
        got += take;
        try testing.expect(round < 10_000);
    }
    try testing.expectEqualSlices(u8, plain[37..], out[37..]);
}

test "unread grows the buffer and keeps order" {
    const fds = try testSocketPair();
    defer testClose(fds[0]);
    defer testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    _ = testWriteAll(fds[1], "tail");
    _ = testPumpAtLeast(c, 4);
    try testing.expect(c.unread("mid-"));
    try testing.expect(c.unread("head-"));
    try testing.expectEqualSlices(u8, "head-mid-tail", c.rbuf[c.rstart..c.rend]);
    const big = try alloc.alloc(u8, MIN_RBUF + 10);
    defer alloc.free(big);
    pattern(big, 9);
    try testing.expect(c.unread(big));
    try testing.expectEqual(big.len + 13, c.buffered());
    try testing.expectEqualSlices(u8, big, c.rbuf[c.rstart..][0..big.len]);
    try testing.expectEqualSlices(u8, "head-mid-tail", c.rbuf[c.rstart + big.len .. c.rend]);
}

test "tx cipher: queued, direct-send, request, cancel, and block bytes match one RC4 stream" {
    const fds = try testSocketPair();
    defer testClose(fds[0]);
    defer testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();

    // A one-piece store to upload from.
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var payload: [3 * 1000]u8 = undefined;
    pattern(&payload, 77);
    try tmp.dir.writeFile(.{ .sub_path = "p.bin", .data = &payload });
    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try tmp.dir.realpath(".", &root_buf);
    root_buf[root.len] = 0;
    const root_z: [*:0]const u8 = @ptrCast(&root_buf);
    const rels = [_][*:0]const u8{"p.bin"};
    const lens = [_]u64{payload.len};
    const hashes: [20]u8 = @splat(0);
    var err: i32 = 0;
    const st = store_mod.open(root_z, 1, &rels, &lens, payload.len, 1, &hashes, false, false, 4, &err) orelse return error.StoreOpen;
    defer st.destroy();

    // Bytes queued before attachment were encrypted by the handshake already.
    try testing.expect(c.appendW("PRE-ATTACHED"));
    var enc = rc4.Rc4.init("send key");
    enc.discard(1024);
    try testing.expectEqual(@as(i64, 0), c.setCiphers(null, &enc));

    var expect: [4096]u8 = undefined;
    var e: usize = 0;
    const put = struct {
        fn f(buf: []u8, at: *usize, bytes: []const u8) void {
            @memcpy(buf[at.*..][0..bytes.len], bytes);
            at.* += bytes.len;
        }
    }.f;
    put(&expect, &e, "PRE-ATTACHED");
    const plain_start = e;

    // Queue is non-empty: the write is queued (encrypted).
    try testing.expect(c.write("\x00\x00\x00\x01\x02") > 0);
    put(&expect, &e, "\x00\x00\x00\x01\x02");
    try testing.expectEqual(@as(i64, 0), c.flush());
    var wire: [4096]u8 = undefined;
    var w: usize = readAll(fds[1], &wire);
    // Queue is empty: the direct-send path.
    try testing.expectEqual(@as(i64, 0), c.write("\x00\x00\x00\x01\x01"));
    put(&expect, &e, "\x00\x00\x00\x01\x01");

    // REQUESTs from refill and a CANCEL.
    var data: [3 * BLOCK]u8 = undefined;
    var rb: [1]u8 = undefined;
    var fb: [1]u8 = undefined;
    var ps = testPiece(2 * BLOCK, &data, &rb, &fb);
    _ = c.slotAdd(4, &ps, false);
    try testing.expectEqual(@as(i64, 34), c.refill(8, false, 0, false) >> 8);
    try testing.expectEqual(@as(i64, 17), c.cancel(4, BLOCK));
    for ([_][3]u32{ .{ 6, 0, BLOCK }, .{ 6, BLOCK, BLOCK }, .{ 8, BLOCK, BLOCK } }) |r| {
        var f: [17]u8 = undefined;
        std.mem.writeInt(u32, f[0..4], 13, .big);
        f[4] = @intCast(r[0]);
        std.mem.writeInt(u32, f[5..9], 4, .big);
        std.mem.writeInt(u32, f[9..13], r[1], .big);
        std.mem.writeInt(u32, f[13..17], r[2], .big);
        put(&expect, &e, &f);
    }
    // A PIECE read from storage.
    try testing.expect(c.sendBlock(st, 0, 1000, 1500, 1000) > 0);
    var hdr: [13]u8 = undefined;
    std.mem.writeInt(u32, hdr[0..4], 9 + 1500, .big);
    hdr[4] = 7;
    std.mem.writeInt(u32, hdr[5..9], 0, .big);
    std.mem.writeInt(u32, hdr[9..13], 1000, .big);
    put(&expect, &e, &hdr);
    put(&expect, &e, payload[1000..2500]);
    try testing.expectEqual(@as(i64, 0), c.flush());
    w += testReadExact(fds[1], wire[w..e]);

    try testing.expectEqual(e, w);
    try testing.expectEqualSlices(u8, "PRE-ATTACHED", wire[0..plain_start]);
    var ref = rc4.Rc4.init("send key");
    ref.discard(1024);
    ref.crypt(wire[plain_start..w], wire[plain_start..w]);
    try testing.expectEqualSlices(u8, expect[plain_start..e], wire[plain_start..w]);
}

fn reqFrame(buf: []u8, kind: u8, index: u32, offset: u32, length: u32) void {
    std.mem.writeInt(u32, buf[0..4], 13, .big);
    buf[4] = kind;
    std.mem.writeInt(u32, buf[5..9], index, .big);
    std.mem.writeInt(u32, buf[9..13], offset, .big);
    std.mem.writeInt(u32, buf[13..17], length, .big);
}

test "serve answers allowed requests and stops on everything else" {
    const fds = try testSocketPair();
    defer testClose(fds[0]);
    defer testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();

    // Three pieces of 2 blocks; the last is short (BLOCK + 100 bytes).
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const plen: u64 = 2 * BLOCK;
    var payload: [2 * 2 * BLOCK + BLOCK + 100]u8 = undefined;
    pattern(&payload, 5);
    try tmp.dir.writeFile(.{ .sub_path = "p.bin", .data = &payload });
    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try tmp.dir.realpath(".", &root_buf);
    root_buf[root.len] = 0;
    const root_z: [*:0]const u8 = @ptrCast(&root_buf);
    const rels = [_][*:0]const u8{"p.bin"};
    const lens = [_]u64{payload.len};
    const hashes: [60]u8 = @splat(0);
    var err: i32 = 0;
    const st = store_mod.open(root_z, 1, &rels, &lens, plen, 3, &hashes, false, false, 4, &err) orelse return error.StoreOpen;
    defer st.destroy();

    var res: ServeResult = undefined;
    // Nothing buffered.
    try testing.expectEqual(SERVE_NEED_DATA, c.serve(st, 64, 1 << 20, &res));

    // Two requests for piece 2 (not yet allowed), a CANCEL, an oversized request.
    var frames: [17 * 4]u8 = undefined;
    reqFrame(frames[0..17], 6, 2, BLOCK, 100);
    reqFrame(frames[17..34], 6, 2, 0, BLOCK);
    reqFrame(frames[34..51], 8, 2, 0, BLOCK);
    reqFrame(frames[51..68], 6, 0, BLOCK, BLOCK + 1);
    _ = testWrite(fds[1], &frames);
    _ = c.pump();
    try testing.expectEqual(SERVE_UNKNOWN_PIECE, c.serve(st, 64, 1 << 20, &res));
    try testing.expectEqual(@as(u32, 2), res.index);
    try testing.expectEqual(@as(u64, 0), res.consumed);
    try testing.expect(c.serveAllow(2, 3));
    try testing.expect(!c.serveAllow(3, 3));
    try testing.expectEqual(SERVE_STOP, c.serve(st, 64, 1 << 20, &res));
    try testing.expectEqual(@as(u64, 2), res.blocks);
    try testing.expectEqual(@as(u64, 34), res.consumed);
    try testing.expectEqual(@as(u64, BLOCK + 100), res.payload);
    try testing.expectEqual(@as(i64, 0), res.queued);
    try testing.expectEqual(@as(u8, 8), c.rbuf[c.rstart + 4]); // the CANCEL is left for Python

    var wire: [2 * (13 + BLOCK)]u8 = undefined;
    const got = readAll(fds[1], &wire);
    try testing.expectEqual(@as(usize, 2 * 13 + BLOCK + 100), got);
    try testing.expectEqual(@as(u32, 9 + 100), std.mem.readInt(u32, wire[0..4], .big));
    try testing.expectEqual(@as(u8, 7), wire[4]);
    try testing.expectEqualSlices(u8, payload[4 * BLOCK + BLOCK ..][0..100], wire[13..113]);
    try testing.expectEqualSlices(u8, payload[4 * BLOCK ..][0..BLOCK], wire[113 + 13 ..][0..BLOCK]);

    // Python consumes the CANCEL; the oversized request also stops.
    c.consume(17);
    try testing.expectEqual(SERVE_STOP, c.serve(st, 64, 1 << 20, &res));
    c.consume(17);

    // A request past the last piece's end, and an out-of-range index, stop.
    reqFrame(frames[0..17], 6, 2, BLOCK, 101);
    reqFrame(frames[17..34], 6, 3, 0, BLOCK);
    _ = testWrite(fds[1], frames[0..34]);
    _ = c.pump();
    try testing.expectEqual(SERVE_STOP, c.serve(st, 64, 1 << 20, &res));
    c.consume(17);
    try testing.expectEqual(SERVE_STOP, c.serve(st, 64, 1 << 20, &res));
    c.consume(17);

    // The write limit bounds queued output: with the peer not reading,
    // serve stops once the queue passes the limit and leaves the rest.
    try testing.expect(c.serveAllow(SERVE_ALL, 3));
    var many: [17 * 64]u8 = undefined;
    for (0..64) |i| reqFrame(many[i * 17 ..][0..17], 6, @intCast(i % 2), @intCast((i / 2 % 2) * BLOCK), BLOCK);
    _ = testWrite(fds[1], &many);
    _ = c.pump();
    var served: u64 = 0;
    var full = false;
    var rounds: usize = 0;
    while (served < 64 and rounds < 1000) : (rounds += 1) {
        const status = c.serve(st, 8, 256 * 1024, &res);
        served += res.blocks;
        try testing.expect(c.queued() <= 256 * 1024 + 13 + BLOCK);
        if (status == SERVE_FULL) {
            full = true;
            var sink: [64 * 1024]u8 = undefined;
            _ = readAll(fds[1], &sink);
            _ = c.flush();
        }
    }
    try testing.expect(full);
    try testing.expectEqual(@as(u64, 64), served);
}

test "store window cache returns the same bytes as direct reads, across pieces and evictions" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    // Two files; pieces of 640 KiB (windows of 256 + 256 + 128 KiB), 11 pieces, last short.
    const plen: u64 = 640 * 1024;
    const total: usize = 10 * 640 * 1024 + 70_001;
    const payload = try alloc.alloc(u8, total);
    defer alloc.free(payload);
    pattern(payload, 21);
    const split: usize = 3 * 640 * 1024 + 12345;
    try tmp.dir.writeFile(.{ .sub_path = "a.bin", .data = payload[0..split] });
    try tmp.dir.writeFile(.{ .sub_path = "b.bin", .data = payload[split..] });
    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try tmp.dir.realpath(".", &root_buf);
    root_buf[root.len] = 0;
    const root_z: [*:0]const u8 = @ptrCast(&root_buf);
    const rels = [_][*:0]const u8{ "a.bin", "b.bin" };
    const lens = [_]u64{ split, total - split };
    const hashes: [11 * 20]u8 = @splat(0);
    var err: i32 = 0;
    const st = store_mod.open(root_z, 2, &rels, &lens, plen, 11, &hashes, false, false, 4, &err) orelse return error.StoreOpen;
    defer st.destroy();

    var out: [BLOCK]u8 = undefined;
    var rng = std.Random.DefaultPrng.init(42);
    const r = rng.random();
    for (0..4000) |_| {
        const index = r.uintLessThan(u32, 11);
        const size: u32 = @intCast(st.pieceSpan(index).?.size);
        const offset = r.uintLessThan(u32, size);
        const length = @min(r.intRangeAtMost(u32, 1, BLOCK), size - offset);
        try testing.expectEqual(@as(i32, 0), st.readVerified(index, offset, out[0..length]));
        const abs = @as(usize, index) * plen + offset;
        try testing.expectEqualSlices(u8, payload[abs..][0..length], out[0..length]);
    }
    try testing.expectEqual(store_mod.E_BOUNDS, st.readVerified(10, 70_000, out[0..2]));
    try testing.expectEqual(store_mod.E_BOUNDS, st.readVerified(11, 0, out[0..1]));
    _ = st.syncClose(false);
    try testing.expectEqual(store_mod.E_CLOSED, st.readVerified(0, 0, out[0..1]));
}
