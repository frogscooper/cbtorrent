//! Dedicated I/O reactor thread for native TCP connections.
//!
//! Python registers a connection's socket fd and `Conn*` here. This thread
//! waits for readability (epoll on Linux, poll on other POSIX systems), calls
//! `Conn.pump()` without the GIL, and only writes one byte to a shared
//! self-pipe when a connection has at least `want` bytes buffered, is full, or
//! reached EOF/error. Python registers just that pipe fd with asyncio, drains
//! the ready connections in one batch, and wakes their reader futures.
//!
//! `Conn` owns a mutex around its receive buffer, so pumping here and parsing
//! on the Python thread cannot race. Deregistration is a synchronous barrier:
//! after `remove` returns the reactor holds no pointer to that connection and
//! no pump for it is still running, so the fd may be closed and `Conn` freed.
const std = @import("std");
const builtin = @import("builtin");
const conn_mod = @import("conn.zig");
const store = @import("store.zig");

const Conn = conn_mod.Conn;
const posix = std.posix;
const sys = posix.system;
const linux = std.os.linux;
const windows = std.os.windows;
const ws2 = windows.ws2_32;
const alloc = std.heap.c_allocator;

const is_windows = builtin.os.tag == .windows;
const has_epoll = builtin.os.tag == .linux;
const NotifyFd = store.NotifyFd;
const INVALID_NOTIFY = store.INVALID_NOTIFY;

/// Returned to Python by `poll`: the connection handle (its `Conn*`) and the
/// accumulated pump result, with the same bits as `Conn.pump`.
pub const Event = extern struct {
    id: u64,
    result: i64,
};

const Entry = struct {
    id: u64,
    conn: *Conn,
    fd: conn_mod.Socket,
    want: usize,
    ready: bool = false,
    result: i64 = 0,
    in_flight: bool = false,
    removed: bool = false,
};

pub const Reactor = struct {
    mutex: std.Thread.Mutex = .{},
    cond: std.Thread.Condition = .{},
    entries: std.AutoHashMapUnmanaged(u64, *Entry) = .{},
    next_id: u64 = 1,
    /// [0] read by Python, [1] written by this thread (coalesced wakeups).
    wake: [2]NotifyFd = .{ INVALID_NOTIFY, INVALID_NOTIFY },
    /// [0] read by this thread, [1] written on add/remove/stop.
    ctrl: [2]NotifyFd = .{ INVALID_NOTIFY, INVALID_NOTIFY },
    /// Only used where has_epoll; plain i32 keeps the struct valid on Windows.
    epfd: i32 = -1,
    thread: ?std.Thread = null,
    stopping: bool = false,

    pub fn create() ?*Reactor {
        const self = alloc.create(Reactor) catch return null;
        self.* = .{};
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
        if (comptime has_epoll) {
            self.epfd = @intCast(posix.epoll_create1(@intCast(linux.EPOLL.CLOEXEC)) catch {
                self.closeFds();
                alloc.destroy(self);
                return null;
            });
            var ev = sys.epoll_event{ .events = linux.EPOLL.IN, .data = .{ .u64 = 0 } };
            posix.epoll_ctl(@intCast(self.epfd), linux.EPOLL.CTL_ADD, self.ctrl[0], &ev) catch {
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

    pub fn destroy(self: *Reactor) void {
        self.mutex.lock();
        self.stopping = true;
        self.mutex.unlock();
        self.writeCtrl();
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }
        self.mutex.lock();
        var it = self.entries.valueIterator();
        while (it.next()) |e| alloc.destroy(e.*);
        self.entries.deinit(alloc);
        self.mutex.unlock();
        self.closeFds();
        alloc.destroy(self);
    }

    fn closeFds(self: *Reactor) void {
        if (self.wake[0] != INVALID_NOTIFY) store.closeNotify(self.wake[0]);
        if (self.wake[1] != INVALID_NOTIFY) store.closeNotify(self.wake[1]);
        if (self.ctrl[0] != INVALID_NOTIFY) store.closeNotify(self.ctrl[0]);
        if (self.ctrl[1] != INVALID_NOTIFY) store.closeNotify(self.ctrl[1]);
        if (comptime has_epoll) {
            if (self.epfd >= 0) posix.close(@intCast(self.epfd));
        }
        self.wake = .{ INVALID_NOTIFY, INVALID_NOTIFY };
        self.ctrl = .{ INVALID_NOTIFY, INVALID_NOTIFY };
        self.epfd = -1;
    }

    /// Register `c`; wake Python as soon as `want` bytes are buffered.
    /// Returns a positive registration id, or a negative errno.
    pub fn add(self: *Reactor, c: *Conn, want: usize) i64 {
        const e = alloc.create(Entry) catch return -@as(i64, @intFromEnum(posix.E.NOMEM));
        self.mutex.lock();
        const id = self.next_id;
        self.next_id += 1;
        e.* = .{ .id = id, .conn = c, .fd = c.fd, .want = want };
        self.entries.put(alloc, id, e) catch {
            self.mutex.unlock();
            alloc.destroy(e);
            return -@as(i64, @intFromEnum(posix.E.NOMEM));
        };
        if (comptime has_epoll) {
            var ev = sys.epoll_event{ .events = linux.EPOLL.IN, .data = .{ .u64 = id } };
            posix.epoll_ctl(@intCast(self.epfd), linux.EPOLL.CTL_ADD, e.fd, &ev) catch {
                _ = self.entries.remove(id);
                self.mutex.unlock();
                alloc.destroy(e);
                return -@as(i64, @intFromEnum(posix.E.INVAL));
            };
        }
        // Data may already be buffered (e.g. resume after back-pressure).
        if (c.buffered() >= want) {
            e.ready = true;
            self.writeWake();
        }
        self.mutex.unlock();
        self.writeCtrl();
        return @intCast(id);
    }

    /// Deregister `c` and wait for any in-flight pump to finish. After this
    /// returns the reactor no longer references `c`.
    pub fn remove(self: *Reactor, c: *Conn) void {
        var key: ?u64 = null;
        self.mutex.lock();
        var it = self.entries.valueIterator();
        while (it.next()) |e| {
            if (e.*.conn == c) {
                key = e.*.id;
                break;
            }
        }
        if (key) |k| {
            const e = self.entries.get(k).?;
            _ = self.entries.remove(k);
            e.removed = true;
            if (comptime has_epoll) {
                posix.epoll_ctl(@intCast(self.epfd), linux.EPOLL.CTL_DEL, e.fd, null) catch {};
            }
            while (e.in_flight) self.cond.wait(&self.mutex);
            self.mutex.unlock();
            alloc.destroy(e);
            self.writeCtrl();
        } else {
            self.mutex.unlock();
        }
    }

    /// Change the wake threshold (a reader waiting for a bigger frame).
    pub fn setWant(self: *Reactor, c: *Conn, want: usize) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var it = self.entries.valueIterator();
        while (it.next()) |e| {
            if (e.*.conn != c) continue;
            e.*.want = want;
            if (!e.*.ready and e.*.conn.buffered() >= want) {
                e.*.ready = true;
                self.writeWake();
            }
            return;
        }
    }

    /// The wake channel's readable end as an int Python can register.
    pub fn wakeFd(self: *Reactor) i64 {
        return store.notifyToInt(self.wake[0]);
    }

    /// Discard pending wake bytes (Python after it drains ready events).
    pub fn drainWake(self: *Reactor) void {
        store.drainNotify(self.wake[0]);
    }

    /// Copy ready events out and clear them. Python loops until this returns 0.
    pub fn poll(self: *Reactor, out: []Event) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        var n: usize = 0;
        var it = self.entries.valueIterator();
        while (it.next()) |e| {
            if (!e.*.ready) continue;
            if (n == out.len) break;
            out[n] = .{ .id = e.*.id, .result = e.*.result };
            n += 1;
            e.*.ready = false;
            e.*.result = 0;
        }
        return n;
    }

    fn runThread(self: *Reactor) void {
        if (comptime has_epoll) self.runEpoll() else self.runPoll();
    }

    fn pollTimeoutLocked(self: *Reactor) i32 {
        var it = self.entries.valueIterator();
        while (it.next()) |e| {
            if (!e.*.ready and e.*.conn.hasPendingServe()) return 20;
        }
        return -1;
    }

    fn flushPendingServe(self: *Reactor) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var woke = false;
        var it = self.entries.valueIterator();
        while (it.next()) |e| {
            if (!e.*.ready and e.*.conn.hasPendingServe()) {
                e.*.ready = true;
                woke = true;
            }
        }
        if (woke) self.writeWake();
    }

    fn runEpoll(self: *Reactor) void {
        var events: [64]sys.epoll_event = undefined;
        while (true) {
            self.mutex.lock();
            const stop = self.stopping;
            const timeout_ms = if (stop) -1 else self.pollTimeoutLocked();
            self.mutex.unlock();
            if (stop) return;
            const n = posix.epoll_wait(@intCast(self.epfd), events[0..], timeout_ms);
            if (n == 0) {
                self.flushPendingServe();
                continue;
            }
            for (events[0..n]) |ev| {
                const id = ev.data.u64;
                if (id == 0) {
                    drainFd(self.ctrl[0]);
                    continue;
                }
                self.handleReady(id);
            }
        }
    }

    fn runPoll(self: *Reactor) void {
        if (comptime is_windows) return self.runWSAPoll();
        var fds: std.ArrayListUnmanaged(posix.pollfd) = .{};
        defer fds.deinit(alloc);
        var ids: std.ArrayListUnmanaged(u64) = .{};
        defer ids.deinit(alloc);
        while (true) {
            fds.clearRetainingCapacity();
            ids.clearRetainingCapacity();
            self.mutex.lock();
            if (self.stopping) {
                self.mutex.unlock();
                return;
            }
            const timeout_ms = self.pollTimeoutLocked();
            fds.append(alloc, .{ .fd = self.ctrl[0], .events = posix.POLL.IN, .revents = 0 }) catch {
                self.mutex.unlock();
                std.Thread.sleep(10 * std.time.ns_per_ms);
                continue;
            };
            ids.append(alloc, 0) catch {};
            var it = self.entries.valueIterator();
            while (it.next()) |e| {
                fds.append(alloc, .{ .fd = e.*.fd, .events = posix.POLL.IN, .revents = 0 }) catch break;
                ids.append(alloc, e.*.id) catch break;
            }
            self.mutex.unlock();
            const n = posix.poll(fds.items, timeout_ms) catch continue;
            if (n == 0) {
                self.flushPendingServe();
                continue;
            }
            for (ids.items, 0..) |id, i| {
                if (i >= fds.items.len) break;
                if (fds.items[i].revents == 0) continue;
                if (id == 0) {
                    drainFd(self.ctrl[0]);
                    continue;
                }
                self.handleReady(id);
            }
        }
    }

    /// Windows has no poll(); WSAPoll takes the same shape over SOCKETs. All
    /// sockets fit (no fd_set limit), so one call watches every entry.
    fn runWSAPoll(self: *Reactor) void {
        var fds: std.ArrayListUnmanaged(ws2.WSAPOLLFD) = .{};
        defer fds.deinit(alloc);
        var ids: std.ArrayListUnmanaged(u64) = .{};
        defer ids.deinit(alloc);
        while (true) {
            fds.clearRetainingCapacity();
            ids.clearRetainingCapacity();
            self.mutex.lock();
            if (self.stopping) {
                self.mutex.unlock();
                return;
            }
            const timeout_ms = self.pollTimeoutLocked();
            fds.append(alloc, .{ .fd = self.ctrl[0], .events = ws2.POLL.IN, .revents = 0 }) catch {
                self.mutex.unlock();
                std.Thread.sleep(10 * std.time.ns_per_ms);
                continue;
            };
            ids.append(alloc, 0) catch {};
            var it = self.entries.valueIterator();
            while (it.next()) |e| {
                fds.append(alloc, .{ .fd = e.*.fd, .events = ws2.POLL.IN, .revents = 0 }) catch break;
                ids.append(alloc, e.*.id) catch break;
            }
            self.mutex.unlock();
            const n = ws2.WSAPoll(fds.items.ptr, @intCast(fds.items.len), timeout_ms);
            if (n == ws2.SOCKET_ERROR) {
                if (ws2.WSAGetLastError() == .WSAEINTR) continue;
                std.Thread.sleep(10 * std.time.ns_per_ms);
                continue;
            }
            if (n == 0) {
                self.flushPendingServe();
                continue;
            }
            for (ids.items, 0..) |id, i| {
                if (i >= fds.items.len) break;
                if (fds.items[i].revents == 0) continue;
                if (id == 0) {
                    store.drainNotify(self.ctrl[0]);
                    continue;
                }
                self.handleReady(id);
            }
        }
    }

    fn handleReady(self: *Reactor, id: u64) void {
        self.mutex.lock();
        const maybe = self.entries.get(id);
        if (maybe) |e| {
            if (e.ready) {
                self.mutex.unlock();
                return;
            }
            e.in_flight = true;
        }
        self.mutex.unlock();
        const e = maybe orelse return;
        const r = e.conn.pump();
        var auto_handled = false;
        var force_wake = false;
        if (r >= 0 and (r & 1) == 0 and e.conn.autoEnabled()) {
            auto_handled = true;
            force_wake = e.conn.reactorAutoStep();
        } else if (r >= 0 and (r & 1) == 0 and e.conn.serveAutoEnabled()) {
            auto_handled = true;
            force_wake = e.conn.reactorAutoServe();
        }
        self.mutex.lock();
        e.in_flight = false;
        if (e.removed) {
            self.cond.broadcast();
            self.mutex.unlock();
            return;
        }
        self.accumulate(e, r);
        if (auto_handled and !force_wake) {
            e.want = e.conn.need();
        }
        const enough = !auto_handled and e.conn.buffered() >= e.want;
        const ready = r < 0 or (r >= 0 and (r & 3) != 0) or enough or force_wake;
        if (ready and !e.ready) {
            e.ready = true;
            self.writeWake();
        }
        self.mutex.unlock();
    }

    fn accumulate(self: *Reactor, e: *Entry, r: i64) void {
        _ = self;
        if (e.result < 0) return;
        if (r < 0) {
            e.result = r;
            return;
        }
        const old = e.result;
        const bytes = (old >> 2) + (r >> 2);
        e.result = (bytes << 2) | ((old | r) & 3);
    }

    fn writeWake(self: *Reactor) void {
        store.writeNotify(self.wake[1]);
    }

    fn writeCtrl(self: *Reactor) void {
        store.writeNotify(self.ctrl[1]);
    }

    fn drainFd(fd: NotifyFd) void {
        store.drainNotify(fd);
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

fn waitEvent(r: *Reactor, out: []Event, timeout_ms: u32) usize {
    var waited: u32 = 0;
    while (waited < timeout_ms) : (waited += 1) {
        const n = r.poll(out);
        if (n > 0) return n;
        std.Thread.sleep(std.time.ns_per_ms);
    }
    return 0;
}

fn pair() ![2]conn_mod.Socket {
    return conn_mod.testSocketPair();
}

test "reactor wakes on read_want and reports EOF" {
    const fds = try pair();
    defer conn_mod.testClose(fds[0]);
    var remote_open = true;
    defer if (remote_open) conn_mod.testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    const r = Reactor.create().?;
    defer r.destroy();

    try testing.expect(r.add(c, 16) > 0);
    try testing.expectEqual(@as(isize, 8), conn_mod.testWrite(fds[1], "12345678"));
    var evs: [8]Event = undefined;
    std.Thread.sleep(20 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 0), r.poll(&evs)); // below want
    r.setWant(c, 8);
    try testing.expectEqual(@as(usize, 1), waitEvent(r, &evs, 500));
    try testing.expectEqual(@as(i64, 8), evs[0].result >> 2);

    conn_mod.testClose(fds[1]);
    remote_open = false;
    try testing.expectEqual(@as(usize, 1), waitEvent(r, &evs, 500));
    try testing.expectEqual(@as(i64, 1), evs[0].result & 1);
}

test "reactor remove is a barrier and leaves no stale events" {
    const fds = try pair();
    defer conn_mod.testClose(fds[0]);
    defer conn_mod.testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    const r = Reactor.create().?;
    defer r.destroy();

    for (0..50) |_| {
        try testing.expect(r.add(c, 1 << 20) > 0);
        _ = conn_mod.testWrite(fds[1], "x");
        r.remove(c);
    }
    var evs: [8]Event = undefined;
    std.Thread.sleep(20 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 0), r.poll(&evs));
}

test "reactor reports the high-water back-pressure bit" {
    const fds = try pair();
    defer conn_mod.testClose(fds[0]);
    defer conn_mod.testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    const r = Reactor.create().?;
    defer r.destroy();
    try testing.expect(r.add(c, 1 << 30) > 0);

    const chunk = [_]u8{'z'} ** 65536;
    var spins: usize = 0;
    while (c.buffered() < conn_mod.READ_HIGH_WATER and spins < 200_000) : (spins += 1) {
        const rc = conn_mod.testWrite(fds[1], &chunk);
        if (rc <= 0) std.Thread.sleep(100 * std.time.ns_per_us);
    }
    try testing.expect(c.buffered() >= conn_mod.READ_HIGH_WATER);
    var evs: [8]Event = undefined;
    try testing.expectEqual(@as(usize, 1), waitEvent(r, &evs, 1000));
    try testing.expectEqual(@as(i64, 2), evs[0].result & 2);

    // The parser consumes; a re-added entry sees the remaining buffer.
    c.consume(c.buffered());
    r.remove(c);
}

test "concurrent reactor pump and takeOut preserve the byte stream" {
    const fds = try pair();
    defer conn_mod.testClose(fds[0]);
    defer conn_mod.testClose(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    const r = Reactor.create().?;
    defer r.destroy();
    try testing.expect(r.add(c, 1 << 30) > 0);

    const total = 512 * 1024;
    const src = try alloc.alloc(u8, total);
    defer alloc.free(src);
    const got = try alloc.alloc(u8, total);
    defer alloc.free(got);
    for (src, 0..) |*b, i| b.* = @truncate(i *% 131 +% (i >> 8));

    var sent: usize = 0;
    var taken: usize = 0;
    var scratch: [64 * 1024]u8 = undefined;
    while (taken < total) {
        if (sent < total) {
            const rc = conn_mod.testWrite(fds[1], src[sent..]);
            if (rc > 0) sent += @intCast(rc);
        }
        const n = c.takeOut(&scratch);
        if (n > 0) {
            @memcpy(got[taken..][0..n], scratch[0..n]);
            taken += n;
        } else {
            std.Thread.sleep(100 * std.time.ns_per_us);
        }
    }
    try testing.expectEqualSlices(u8, src, got);
}
