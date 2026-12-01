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
const store_mod = @import("store.zig");
const rc4 = @import("rc4.zig");

const posix = std.posix;
const sys = posix.system;
const alloc = std.heap.c_allocator;

pub const BLOCK: u32 = 16 * 1024;
pub const MAX_SLOTS = 32;
const MIN_RBUF: usize = 256 * 1024;
const RECV_CHUNK: usize = 256 * 1024;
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

/// Shared with Python (ctypes) — layout must match native.py.
pub const PieceState = extern struct {
    data: [*]u8,
    recv_bits: [*]u8,
    inflight_bits: [*]u8,
    received_bytes: u64,
    size: u32,
    nblocks: u32,
    recv_count: u32,
    inflight_count: u32,
    raced: u32,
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
    pub fn accept(self: *PieceState, offset: u32, block: []const u8) bool {
        self.discardInflight(offset);
        const bi = offset / BLOCK;
        if (bit(self.recv_bits, bi)) return false;
        @memcpy(self.data[offset..][0..block.len], block);
        setBit(self.recv_bits, bi);
        self.recv_count += 1;
        self.received_bytes += block.len;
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
    fd: posix.fd_t,
    closed: bool = false,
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

    pub fn create(fd: posix.fd_t, frame_limit: u32) ?*Conn {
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
        self.pending.deinit(alloc);
        alloc.destroy(self);
    }

    pub inline fn buffered(self: *const Conn) usize {
        return self.rend - self.rstart;
    }

    pub inline fn queued(self: *const Conn) usize {
        return self.wend - self.wstart;
    }

    fn makeRoom(self: *Conn, want: usize) bool {
        if (self.rbuf.len - self.rend >= want) return true;
        if (self.rstart > 0) {
            const n = self.buffered();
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

    /// Read until EAGAIN, EOF, or the high-water mark.
    /// Returns (bytes << 2) | eof_bit | full_bit, or a negative errno.
    pub fn pump(self: *Conn) i64 {
        if (self.closed) return E_CLOSED;
        var total: usize = 0;
        var eof = false;
        while (self.buffered() < READ_HIGH_WATER) {
            if (!self.makeRoom(RECV_CHUNK)) break;
            const room = self.rbuf[self.rend..];
            const rc = sys.recvfrom(self.fd, room.ptr, @min(room.len, RECV_CHUNK), 0, null, null);
            switch (posix.errno(rc)) {
                .SUCCESS => {},
                .INTR => continue,
                .AGAIN => break,
                else => |e| {
                    if (total > 0) break; // report data first; the error recurs next pump
                    return -@as(i64, @intCast(@intFromEnum(e)));
                },
            }
            const n: usize = @intCast(rc);
            if (n == 0) {
                eof = true;
                break;
            }
            if (self.rx) |*r| r.crypt(self.rbuf[self.rend..][0..n], self.rbuf[self.rend..][0..n]);
            self.rend += n;
            total += n;
        }
        const full = self.buffered() >= READ_HIGH_WATER;
        return (@as(i64, @intCast(total)) << 2) | @as(i64, @intFromBool(eof)) | (@as(i64, @intFromBool(full)) << 1);
    }

    /// Payload length of the next complete frame, -1 if incomplete.
    pub fn frameLen(self: *const Conn) i64 {
        const avail = self.buffered();
        if (avail < 4) return -1;
        const size = std.mem.readInt(u32, self.rbuf[self.rstart..][0..4], .big);
        if (size > self.frame_limit) return E_OVERSIZED;
        if (avail < 4 + @as(usize, size)) return -1;
        return size;
    }

    pub fn consume(self: *Conn, n: usize) void {
        const take = @min(n, self.buffered());
        self.rstart += take;
        if (self.rstart == self.rend) {
            self.rstart = 0;
            self.rend = 0;
        }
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
        if ((rx != null and self.rx != null) or (tx != null and self.tx != null))
            return -@as(i64, @intFromEnum(posix.E.ALREADY));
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
        if (data.len == 0) return true;
        if (self.rstart >= data.len) {
            self.rstart -= data.len;
            @memcpy(self.rbuf[self.rstart..][0..data.len], data);
            return true;
        }
        const have = self.buffered();
        const need = have + data.len;
        if (self.rbuf.len < need) {
            var new_len = self.rbuf.len;
            while (new_len < need) new_len *= 2;
            self.rbuf = alloc.realloc(self.rbuf, new_len) catch return false;
        }
        // The destination starts after the source (rstart < data.len).
        std.mem.copyBackwards(u8, self.rbuf[data.len..][0..have], self.rbuf[self.rstart..self.rend]);
        @memcpy(self.rbuf[0..data.len], data);
        self.rstart = 0;
        self.rend = need;
        return true;
    }

    fn sendSome(self: *Conn, data: []const u8) i64 {
        while (true) {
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

    /// Send queued bytes until EAGAIN. Returns bytes still queued, or -errno.
    pub fn flush(self: *Conn) i64 {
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
        if (self.closed) return E_CLOSED;
        if (self.tx != null) {
            const was_empty = self.queued() == 0;
            if (!self.appendW(data)) return -@as(i64, @intFromEnum(posix.E.NOBUFS));
            return if (was_empty) self.flush() else @intCast(self.queued());
        }
        var rest = data;
        if (self.queued() == 0) {
            const n = self.sendSome(rest);
            if (n < 0) return n;
            rest = rest[@intCast(n)..];
        }
        if (rest.len > 0 and !self.appendW(rest)) return -@as(i64, @intFromEnum(posix.E.NOBUFS));
        return @intCast(self.queued());
    }

    /// Queue a PIECE message whose payload is read straight from storage.
    pub fn sendBlock(self: *Conn, st: *store_mod.Store, index: u32, offset: u32, length: u32, abs: u64) i64 {
        if (self.closed) return E_CLOSED;
        const frame = 13 + @as(usize, length);
        if (!self.reserveW(frame)) return -@as(i64, @intFromEnum(posix.E.NOBUFS));
        const hdr = self.wbuf[self.wend..][0..13];
        std.mem.writeInt(u32, hdr[0..4], 9 + length, .big);
        hdr[4] = 7;
        std.mem.writeInt(u32, hdr[5..9], index, .big);
        std.mem.writeInt(u32, hdr[9..13], offset, .big);
        const rc = st.io(abs, self.wbuf[self.wend + 13 ..][0..length], false);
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
        if (self.closed) return 0;
        const p = self.pending.get(key(index, offset)) orelse return 0;
        if (!self.appendReq(8, index, offset, p.len)) return -@as(i64, @intFromEnum(posix.E.NOBUFS));
        return 17;
    }

    /// Cancel and forget every request for `index` (or all when all=true),
    /// clearing the in-flight marks on registered pieces.
    /// Returns (bytes << 16) | count.
    pub fn cancelMany(self: *Conn, index: u32, all: bool) i64 {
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
                const c = self.cancel(idx, off);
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
        if (self.closed) return E_CLOSED;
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
                return -@as(i64, @intFromEnum(posix.E.NOMEM));
            st.addInflight(bi);
            if (!self.appendReq(6, slot.index, offset, len)) return -@as(i64, @intFromEnum(posix.E.NOBUFS));
            bytes += 17;
        }
        return bytes << 8;
    }

    /// Parse buffered PIECE frames into the registered pieces.
    /// Returns (consumed_bytes << 24) | (status << 16) | n_events, or an error.
    pub fn drain(self: *Conn, max_frames: u32, events: [*]Event, max_events: u32) i64 {
        var n: u32 = 0;
        var consumed: usize = 0;
        const budget = @min(max_frames, max_events);
        var status: i64 = DRAIN_BUDGET;
        while (n < budget) {
            const avail = self.buffered();
            if (avail < 4) {
                status = DRAIN_NEED_DATA;
                break;
            }
            const head = self.rbuf[self.rstart..self.rend];
            const size = std.mem.readInt(u32, head[0..4], .big);
            if (size > self.frame_limit) return E_OVERSIZED;
            if (size == 0) {
                self.consume(4);
                consumed += 4;
                if (n > 0) break;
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
            var flags: u32 = 0;
            var complete = false;
            if (self.slotFor(index)) |slot| {
                const st = slot.st.?;
                if (@as(u64, offset) + blen > st.size or offset % BLOCK != 0) return E_UNSOLICITED;
                if (st.accept(offset, head[13..frame_len])) {
                    flags |= EV_ACCEPTED;
                } else if (st.raced != 0) {
                    flags |= EV_RACED;
                }
                if (st.received_bytes == st.size) {
                    flags |= EV_COMPLETE;
                    complete = true;
                }
            } else {
                flags |= EV_NO_ENTRY;
            }
            events[n] = .{ .index = index, .offset = offset, .length = blen, .flags = flags, .sent = p.sent };
            n += 1;
            self.consume(frame_len);
            consumed += frame_len;
            if (complete) {
                status = DRAIN_COMPLETE;
                break;
            }
        }
        return (@as(i64, @intCast(consumed)) << 24) | (status << 16) | n;
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

fn testPiece(size: u32, data: []u8, rb: []u8, fb: []u8) PieceState {
    @memset(rb, 0);
    @memset(fb, 0);
    const nb = (size + BLOCK - 1) / BLOCK;
    return .{ .data = data.ptr, .recv_bits = rb.ptr, .inflight_bits = fb.ptr, .received_bytes = 0, .size = size, .nblocks = nb, .recv_count = 0, .inflight_count = 0, .raced = 0, ._pad = 0 };
}

test "refill, drain, complete over a socketpair" {
    var fds: [2]i32 = undefined;
    try testing.expect(posix.errno(sys.socketpair(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.NONBLOCK, 0, &fds)) == .SUCCESS);
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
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
    try testing.expectEqual(@as(isize, 51), sys.read(fds[1], &got, got.len));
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
    try testing.expectEqual(@as(isize, @intCast(w)), sys.write(fds[1], &frames, w));
    const pr = c.pump();
    try testing.expectEqual(@as(i64, @intCast(w)), pr >> 2);

    // A keep-alive after a consumed block ends the batch, as in wire.py.
    var evs: [8]Event = undefined;
    const d1 = c.drain(8, &evs, 8);
    try testing.expectEqual(@as(i64, 1), d1 & 0xffff);
    try testing.expectEqual(DRAIN_BUDGET, (d1 >> 16) & 0xff);
    try testing.expectEqual(EV_ACCEPTED, evs[0].flags);
    try testing.expectEqual(@as(f64, 1.5), evs[0].sent);
    const d = c.drain(8, &evs, 8);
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
    _ = sys.write(fds[1], &bad, bad.len);
    _ = c.pump();
    try testing.expectEqual(E_UNSOLICITED, c.drain(8, &evs, 8));
}

fn pattern(buf: []u8, seed: u8) void {
    for (buf, 0..) |*x, n| x.* = @truncate(n *% 131 +% seed +% (n >> 9));
}

/// Read every byte currently available on a non-blocking fd.
fn readAll(fd: posix.fd_t, out: []u8) usize {
    var got: usize = 0;
    while (got < out.len) {
        const rc = sys.read(fd, out[got..].ptr, out.len - got);
        if (posix.errno(rc) != .SUCCESS) break;
        if (rc == 0) break;
        got += @intCast(rc);
    }
    return got;
}

test "rx cipher: attach mid-buffer, unread the read-ahead, then pump through compaction and growth" {
    var fds: [2]i32 = undefined;
    try testing.expect(posix.errno(sys.socketpair(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.NONBLOCK, 0, &fds)) == .SUCCESS);
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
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
    sent += @intCast(sys.write(fds[1], wire.ptr, 5000));
    try testing.expectEqual(@as(i64, 5000), c.pump() >> 2);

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
            const rc = sys.write(fds[1], wire[sent..].ptr, want);
            if (posix.errno(rc) == .SUCCESS) sent += @intCast(rc);
        }
        _ = c.pump();
        // Consume only part of what is buffered so data straddles compaction.
        const avail = c.buffered();
        const take = if (round % 3 == 0) avail / 2 else avail;
        @memcpy(out[got..][0..take], c.rbuf[c.rstart..][0..take]);
        c.consume(take);
        got += take;
        try testing.expect(round < 10_000);
    }
    try testing.expectEqualSlices(u8, plain[37..], out[37..]);
}

test "unread grows the buffer and keeps order" {
    var fds: [2]i32 = undefined;
    try testing.expect(posix.errno(sys.socketpair(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.NONBLOCK, 0, &fds)) == .SUCCESS);
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    _ = sys.write(fds[1], "tail", 4);
    _ = c.pump();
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
    var fds: [2]i32 = undefined;
    try testing.expect(posix.errno(sys.socketpair(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.NONBLOCK, 0, &fds)) == .SUCCESS);
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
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
    w += readAll(fds[1], wire[w..]);

    try testing.expectEqual(e, w);
    try testing.expectEqualSlices(u8, "PRE-ATTACHED", wire[0..plain_start]);
    var ref = rc4.Rc4.init("send key");
    ref.discard(1024);
    ref.crypt(wire[plain_start..w], wire[plain_start..w]);
    try testing.expectEqualSlices(u8, expect[plain_start..e], wire[plain_start..w]);
}
