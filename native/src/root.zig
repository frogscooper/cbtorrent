//! C ABI of libcbcore. Python binds these through ctypes in cbtorrent/native.py.
//! Bump ABI_VERSION whenever a signature or a shared struct layout changes.
const std = @import("std");
const builtin = @import("builtin");
const sha1 = @import("sha1.zig");
const store = @import("store.zig");
const conn = @import("conn.zig");
const rc4 = @import("rc4.zig");
const flownet = @import("flownet.zig");

const is_windows = builtin.os.tag == .windows;
const E_NOT_SUPPORTED: i32 = if (is_windows) -50 else -@as(i32, @intFromEnum(std.posix.E.OPNOTSUPP));

/// Create hashing walks files with POSIX openat/fstat. Windows keeps the
/// pure-Python hasher (metainfo.py) until that path grows a Win32 backend.
const create = if (is_windows) struct {
    pub fn hashFilesAt(
        _: [*:0]const u8,
        _: u32,
        _: [*]const [*:0]const u8,
        _: [*]const u64,
        _: u64,
        _: u32,
        _: [*]u8,
    ) i64 {
        return E_NOT_SUPPORTED;
    }
} else @import("create.zig");

/// The reactor thread uses self-pipes and poll/epoll. On Windows, Python uses
/// the per-socket `_SocketPoller` bridge instead, so these exports are stubs.
const reactor = if (is_windows) struct {
    pub const Reactor = struct {
        pub const Event = extern struct {
            id: u64,
            result: i64,
        };

        wake: [2]i32 = .{ -1, -1 },

        pub fn create() ?*Reactor {
            return null;
        }

        pub fn destroy(_: *Reactor) void {}

        pub fn add(_: *Reactor, _: *Conn, _: usize) i64 {
            return -1;
        }

        pub fn remove(_: *Reactor, _: *Conn) void {}

        pub fn setWant(_: *Reactor, _: *Conn, _: usize) void {}

        pub fn poll(_: *Reactor, _: []Reactor.Event) usize {
            return 0;
        }
    };

    pub const Event = Reactor.Event;
} else @import("reactor.zig");

const Store = store.Store;
const Conn = conn.Conn;
const PieceState = conn.PieceState;
const Event = conn.Event;

pub const ABI_VERSION: u32 = 12;

const E_NOMEM: i32 = if (builtin.os.tag == .windows) -14 else -@as(i32, @intFromEnum(std.posix.E.NOMEM));

export fn cb_abi_version() u32 {
    return ABI_VERSION;
}

export fn cb_sha1_accelerated() i32 {
    return @intFromBool(sha1.accelerated());
}

export fn cb_sha1_force_portable(on: i32) void {
    sha1.forcePortable(on != 0);
}

export fn cb_sha1(data: [*]const u8, len: usize, out: *[20]u8) void {
    sha1.hash(data[0..len], out);
}

// -------------------------------------------------------------------- rc4

export fn cb_rc4_new(key: [*]const u8, len: usize, discard: usize) ?*rc4.Rc4 {
    return rc4.create(key[0..len], discard);
}

export fn cb_rc4_clone(r: *rc4.Rc4) ?*rc4.Rc4 {
    return rc4.clone(r);
}

export fn cb_rc4_free(r: *rc4.Rc4) void {
    rc4.destroy(r);
}

export fn cb_rc4_crypt(r: *rc4.Rc4, in: [*]const u8, out: [*]u8, n: usize) void {
    r.crypt(in[0..n], out[0..n]);
}

// ----------------------------------------------------------------- create

/// Hash the pieces of `nfiles` files below `root` (torrent creation) into
/// out[0 .. npieces*20] on `threads` workers. Returns npieces or a negative code.
export fn cb_create_hash(
    root: [*:0]const u8,
    nfiles: u32,
    rels: [*]const [*:0]const u8,
    lengths: [*]const u64,
    piece_length: u64,
    threads: u32,
    out: [*]u8,
) i64 {
    return create.hashFilesAt(root, nfiles, rels, lengths, piece_length, threads, out);
}

// ------------------------------------------------------------------ store

export fn cb_store_open(
    root: [*:0]const u8,
    nfiles: u32,
    rels: [*]const [*:0]const u8,
    lengths: [*]const u64,
    piece_length: u64,
    npieces: u32,
    hashes: [*]const u8,
    writable: i32,
    check_size: i32,
    max_open: u32,
    err: *i32,
) ?*Store {
    return store.open(root, nfiles, rels, lengths, piece_length, npieces, hashes, writable != 0, check_size != 0, max_open, err);
}

export fn cb_store_free(s: *Store) void {
    s.destroy();
}

/// 0 = verified, 1 = hash or size mismatch.
export fn cb_store_verify(s: *Store, index: u32, data: [*]const u8, len: usize) i32 {
    return if (s.verify(index, data[0..len])) 0 else 1;
}

/// 0 = verified and written, 1 = mismatch (nothing written), <0 = error.
export fn cb_store_verify_write(s: *Store, index: u32, data: [*]const u8, len: usize) i32 {
    if (!s.verify(index, data[0..len])) return 1;
    return s.writePiece(index, data[0..len]);
}

export fn cb_store_read(s: *Store, start: u64, out: [*]u8, len: usize) i32 {
    return s.io(start, out[0..len], false);
}

export fn cb_store_rehash(s: *Store, threads: u32, out: [*]u8, stop_on_mismatch: i32, first_bad: *u32) i64 {
    return store.rehash(s, threads, out, stop_on_mismatch != 0, first_bad);
}

export fn cb_store_close(s: *Store, sync: i32) i32 {
    return s.syncClose(sync != 0);
}

export fn cb_store_async_start(s: *Store, threads: u32) i32 {
    return s.asyncStart(threads);
}

export fn cb_store_submit_write(s: *Store, index: u32, data: [*]const u8, len: usize, tag: u64) i32 {
    return s.asyncSubmit(index, data, len, tag);
}

export fn cb_store_poll_writes(s: *Store, out: [*]store.WriteCompletion, max: u32) u32 {
    return s.asyncPoll(out, max);
}

export fn cb_write_completion_size() u32 {
    return @sizeOf(store.WriteCompletion);
}

// ------------------------------------------------------------------- conn

export fn cb_conn_new(fd: i64, frame_limit: u32) ?*Conn {
    return Conn.create(conn.socketFromInt(fd), frame_limit);
}

export fn cb_conn_free(c: *Conn) void {
    c.destroy();
}

export fn cb_conn_mark_closed(c: *Conn) void {
    c.markClosed();
}

export fn cb_conn_set_frame_limit(c: *Conn, limit: u32) void {
    c.setFrameLimit(limit);
}

export fn cb_conn_pump(c: *Conn) i64 {
    return c.pump();
}

export fn cb_conn_buffered(c: *Conn) u64 {
    return c.buffered();
}

/// Bytes that must be buffered before the next frame can be parsed.
export fn cb_conn_need(c: *Conn) u64 {
    return c.need();
}

export fn cb_conn_frame_len(c: *Conn) i64 {
    return c.frameLen();
}

/// Legacy pointer access for the single-threaded (no reactor) mode.
export fn cb_conn_rptr(c: *Conn) [*]u8 {
    return c.rbuf[c.rstart..].ptr;
}

export fn cb_conn_consume(c: *Conn, n: u64) void {
    c.consume(@intCast(n));
}

/// Copy up to `n` buffered bytes into `out` and consume them atomically,
/// safe against a concurrent reactor pump that may grow the buffer.
export fn cb_conn_take(c: *Conn, out: [*]u8, n: usize) u64 {
    return c.takeOut(out[0..n]);
}

/// Copy MSE/PE RC4 states into the connection (null = leave unset).
/// 0, or -EALREADY when a direction already has a cipher.
export fn cb_conn_set_ciphers(c: *Conn, rx: ?*const rc4.Rc4, tx: ?*const rc4.Rc4) i64 {
    return c.setCiphers(rx, tx);
}

/// Prepend plaintext in front of the unread receive buffer. 0 or -ENOMEM.
export fn cb_conn_unread(c: *Conn, data: [*]const u8, len: usize) i32 {
    return if (c.unread(data[0..len])) 0 else E_NOMEM;
}

export fn cb_conn_write(c: *Conn, data: [*]const u8, len: usize) i64 {
    return c.write(data[0..len]);
}

export fn cb_conn_flush(c: *Conn) i64 {
    return c.flush();
}

export fn cb_conn_queued(c: *Conn) u64 {
    return c.queued();
}

export fn cb_conn_send_block(c: *Conn, s: *Store, index: u32, offset: u32, length: u32, abs: u64) i64 {
    return c.sendBlock(s, index, offset, length, abs);
}

/// Allow serve() to upload piece `index` (0xFFFFFFFF = all). 0, or -1.
export fn cb_conn_serve_allow(c: *Conn, s: *const Store, index: u32) i32 {
    return if (c.serveAllow(index, s.npieces)) 0 else -1;
}

/// Answer buffered REQUESTs from the store; see Conn.serve. Status or error.
export fn cb_conn_serve(c: *Conn, s: *Store, max_frames: u32, write_limit: u64, out: *conn.ServeResult) i64 {
    return c.serve(s, max_frames, write_limit, out);
}

export fn cb_conn_pending_len(c: *Conn) u32 {
    return c.pending.count();
}

export fn cb_conn_pending_get(c: *Conn, index: u32, offset: u32) i64 {
    const p = c.pending.get((@as(u64, index) << 32) | offset) orelse return -1;
    return p.len;
}

export fn cb_conn_pending_put(c: *Conn, index: u32, offset: u32, len: u32, sent: f64) i32 {
    c.pending.put(std.heap.c_allocator, (@as(u64, index) << 32) | offset, .{ .len = len, .sent = sent }) catch return E_NOMEM;
    return 0;
}

export fn cb_conn_pending_del(c: *Conn, index: u32, offset: u32) i32 {
    return @intFromBool(c.pending.remove((@as(u64, index) << 32) | offset));
}

export fn cb_conn_pending_clear(c: *Conn) void {
    c.pending.clearRetainingCapacity();
}

export fn cb_conn_pending_count_for(c: *Conn, index: u32) u32 {
    var n: u32 = 0;
    var it = c.pending.keyIterator();
    while (it.next()) |k| {
        if (@as(u32, @intCast(k.* >> 32)) == index) n += 1;
    }
    return n;
}

/// Writes up to `max` keys, ordered by (index, offset).
export fn cb_conn_pending_keys(c: *Conn, out: [*]u64, max: u32) u32 {
    var n: u32 = 0;
    var it = c.pending.keyIterator();
    while (it.next()) |k| {
        if (n == max) break;
        out[n] = k.*;
        n += 1;
    }
    std.mem.sort(u64, out[0..n], {}, std.sort.asc(u64));
    return n;
}

export fn cb_conn_cancel(c: *Conn, index: u32, offset: u32) i64 {
    return c.cancel(index, offset);
}

export fn cb_conn_cancel_piece(c: *Conn, index: u32) i64 {
    return c.cancelMany(index, false);
}

export fn cb_conn_cancel_all(c: *Conn) i64 {
    return c.cancelMany(0, true);
}

export fn cb_conn_slot_add(c: *Conn, index: u32, st: *PieceState, steal: i32) i64 {
    return c.slotAdd(index, st, steal != 0);
}

export fn cb_conn_slot_remove(c: *Conn, slot: u32) void {
    if (slot < conn.MAX_SLOTS) c.slots[slot] = .{};
}

export fn cb_conn_slot_clear_all(c: *Conn) void {
    c.slots = @splat(.{});
}

export fn cb_conn_slot_pos(c: *Conn, slot: u32) u32 {
    return if (slot < conn.MAX_SLOTS) c.slots[slot].pos else 0;
}

export fn cb_conn_slot_set_pos(c: *Conn, slot: u32, pos: u32) void {
    if (slot < conn.MAX_SLOTS) c.slots[slot].pos = pos;
}

export fn cb_conn_slot_set_allowed(c: *Conn, slot: u32, allowed: i32) void {
    if (slot < conn.MAX_SLOTS) c.slots[slot].allowed = allowed != 0;
}

export fn cb_conn_refill(c: *Conn, limit: u32, choked: i32, now: f64, telemetry: i32) i64 {
    return c.refill(limit, choked != 0, now, telemetry != 0);
}

export fn cb_conn_drain(c: *Conn, max_frames: u32, events: [*]Event, max_events: u32,
                        now: f64, stats: ?*conn.LinkStats, summary: i32) i64 {
    return c.drain(max_frames, events, max_events, now, stats, summary != 0);
}

export fn cb_conn_step(
    c: *Conn,
    limit: u32,
    choked: i32,
    now: f64,
    telemetry: i32,
    max_frames: u32,
    events: [*]Event,
    max_events: u32,
    out: *conn.StepResult,
) i64 {
    return c.step(limit, choked != 0, now, telemetry != 0, max_frames, events, max_events, out);
}

export fn cb_conn_link_start(c: *Conn) void {
    c.linkStart();
}

/// sizeof(conn.LinkStats) so Python can check its ctypes mirror at load time.
export fn cb_link_stats_size() u32 {
    return @sizeOf(conn.LinkStats);
}

/// sizeof(conn.PieceState) so Python can check its ctypes mirror at load time.
export fn cb_piece_state_size() u32 {
    return @sizeOf(conn.PieceState);
}

/// sizeof(conn.StepResult) so Python can check its ctypes mirror at load time.
export fn cb_step_result_size() u32 {
    return @sizeOf(conn.StepResult);
}

export fn cb_piece_accept(st: *PieceState, offset: u32, data: [*]const u8, len: u32) i32 {
    if (@as(u64, offset) + len > st.size or offset % conn.BLOCK != 0) return -1;
    return @intFromBool(st.accept(offset, data[0..len]));
}

// ---------------------------------------------------------------- flownet

export fn cb_flownet_new(
    w1_init: [*]const f64,
    prior_lambda: f64,
    noise_var: f64,
    forgetting: f64,
    lr: f64,
    weight_decay: f64,
) ?*flownet.FlowNet {
    return flownet.FlowNet.create(w1_init, prior_lambda, noise_var, forgetting, lr, weight_decay);
}

export fn cb_flownet_free(f: *flownet.FlowNet) void {
    f.destroy();
}

export fn cb_flownet_encode(f: *const flownet.FlowNet, x: *const [flownet.INPUT_DIM]f64, phi_out: *[flownet.PHI_DIM]f64) void {
    f.encode(x, phi_out);
}

export fn cb_flownet_predict_fast(f: *const flownet.FlowNet, x: *const [flownet.INPUT_DIM]f64, phi_out: *[flownet.PHI_DIM]f64) f64 {
    return f.predictFast(x, phi_out);
}

export fn cb_flownet_predict_full(
    f: *const flownet.FlowNet,
    x: *const [flownet.INPUT_DIM]f64,
    phi_out: *[flownet.PHI_DIM]f64,
    sigma_out: *f64,
) f64 {
    return f.predictFull(x, phi_out, sigma_out);
}

export fn cb_flownet_predict_window(f: *const flownet.FlowNet, phi: *const [flownet.PHI_DIM]f64) f64 {
    return f.predictWindow(phi);
}

export fn cb_flownet_predict_hazard(f: *const flownet.FlowNet, phi: *const [flownet.PHI_DIM]f64) f64 {
    return f.predictHazard(phi);
}

export fn cb_flownet_update_rate(f: *flownet.FlowNet, x: *const [flownet.INPUT_DIM]f64, residual_target: f64) f64 {
    return f.updateRate(x, residual_target);
}

export fn cb_flownet_update_window(
    f: *flownet.FlowNet,
    phi: *const [flownet.PHI_DIM]f64,
    queue_inflation: f64,
    utilization: f64,
    rate_gain: f64,
) i32 {
    return f.updateWindow(phi, queue_inflation, utilization, rate_gain);
}

export fn cb_flownet_update_hazard(f: *flownet.FlowNet, phi: *const [flownet.PHI_DIM]f64, stalled: i32) f64 {
    return f.updateHazard(phi, stalled != 0);
}

// ---------------------------------------------------------------- reactor

/// Start the I/O reactor thread (epoll on Linux, poll elsewhere).
export fn cb_reactor_new() ?*reactor.Reactor {
    return reactor.Reactor.create();
}

export fn cb_reactor_free(r: *reactor.Reactor) void {
    r.destroy();
}

/// Read end of the self-pipe Python registers with its event loop.
export fn cb_reactor_fd(r: *reactor.Reactor) i32 {
    return r.wake[0];
}

export fn cb_reactor_add(r: *reactor.Reactor, c: *Conn, want: u64) i64 {
    return r.add(c, @intCast(want));
}

/// Synchronous deregistration: returns only after no pump for `c` is running.
export fn cb_reactor_del(r: *reactor.Reactor, c: *Conn) void {
    r.remove(c);
}

export fn cb_reactor_set_want(r: *reactor.Reactor, c: *Conn, want: u64) void {
    r.setWant(c, @intCast(want));
}

/// Drain ready connections into `out`; returns how many were written.
export fn cb_reactor_poll(r: *reactor.Reactor, out: [*]reactor.Event, max: u32) u32 {
    return @intCast(r.poll(out[0..max]));
}

test {
    _ = sha1;
    _ = store;
    _ = conn;
    _ = rc4;
    _ = create;
    _ = flownet;
    _ = reactor;
}
