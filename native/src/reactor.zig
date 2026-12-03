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

const Conn = conn_mod.Conn;
const posix = std.posix;
const sys = posix.system;
const linux = std.os.linux;
const alloc = std.heap.c_allocator;

const has_epoll = builtin.os.tag == .linux;

/// Returned to Python by `poll`: the connection handle (its `Conn*`) and the
/// accumulated pump result, with the same bits as `Conn.pump`.
pub const Event = extern struct {
    id: u64,
    result: i64,
};

const Entry = struct {
    id: u64,
    conn: *Conn,
    fd: posix.fd_t,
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
    wake: [2]posix.fd_t = .{ -1, -1 },
    /// [0] read by this thread, [1] written on add/remove/stop.
    ctrl: [2]posix.fd_t = .{ -1, -1 },
    epfd: posix.fd_t = -1,
    thread: ?std.Thread = null,
    stopping: bool = false,

    pub fn create() ?*Reactor {
        const self = alloc.create(Reactor) catch return null;
        self.* = .{};
        self.wake = posix.pipe2(.{ .NONBLOCK = true, .CLOEXEC = true }) catch {
            alloc.destroy(self);
            return null;
        };
        self.ctrl = posix.pipe2(.{ .NONBLOCK = true, .CLOEXEC = true }) catch {
            posix.close(self.wake[0]);
            posix.close(self.wake[1]);
            alloc.destroy(self);
            return null;
        };
        if (comptime has_epoll) {
            self.epfd = posix.epoll_create1(@intCast(linux.EPOLL.CLOEXEC)) catch {
                self.closeFds();
                alloc.destroy(self);
                return null;
            };
            var ev = sys.epoll_event{ .events = linux.EPOLL.IN, .data = .{ .u64 = 0 } };
            posix.epoll_ctl(self.epfd, linux.EPOLL.CTL_ADD, self.ctrl[0], &ev) catch {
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
        if (self.wake[0] >= 0) posix.close(self.wake[0]);
        if (self.wake[1] >= 0) posix.close(self.wake[1]);
        if (self.ctrl[0] >= 0) posix.close(self.ctrl[0]);
        if (self.ctrl[1] >= 0) posix.close(self.ctrl[1]);
        if (self.epfd >= 0) posix.close(self.epfd);
        self.wake = .{ -1, -1 };
        self.ctrl = .{ -1, -1 };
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
            posix.epoll_ctl(self.epfd, linux.EPOLL.CTL_ADD, e.fd, &ev) catch {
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
                posix.epoll_ctl(self.epfd, linux.EPOLL.CTL_DEL, e.fd, null) catch {};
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

    fn runEpoll(self: *Reactor) void {
        var events: [64]sys.epoll_event = undefined;
        while (true) {
            self.mutex.lock();
            const stop = self.stopping;
            self.mutex.unlock();
            if (stop) return;
            const n = posix.epoll_wait(self.epfd, events[0..], -1);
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
            _ = posix.poll(fds.items, -1) catch continue;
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
        self.mutex.lock();
        e.in_flight = false;
        if (e.removed) {
            self.cond.broadcast();
            self.mutex.unlock();
            return;
        }
        self.accumulate(e, r);
        const enough = e.conn.buffered() >= e.want;
        const ready = r < 0 or (r >= 0 and (r & 3) != 0) or enough;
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
        const byte = [_]u8{1};
        _ = posix.write(self.wake[1], &byte) catch {};
    }

    fn writeCtrl(self: *Reactor) void {
        const byte = [_]u8{1};
        _ = posix.write(self.ctrl[1], &byte) catch {};
    }

    fn drainFd(fd: posix.fd_t) void {
        var buf: [256]u8 = undefined;
        while (true) {
            const n = posix.read(fd, &buf) catch return;
            if (n == 0) return;
        }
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

fn pair() ![2]posix.fd_t {
    var fds: [2]i32 = undefined;
    try testing.expect(posix.errno(sys.socketpair(posix.AF.UNIX, posix.SOCK.STREAM | posix.SOCK.NONBLOCK, 0, &fds)) == .SUCCESS);
    return fds;
}

test "reactor wakes on read_want and reports EOF" {
    var fds = try pair();
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    const r = Reactor.create().?;
    defer r.destroy();

    try testing.expect(r.add(c, 16) > 0);
    try testing.expectEqual(@as(isize, 8), sys.write(fds[1], "12345678", 8));
    var evs: [8]Event = undefined;
    std.Thread.sleep(20 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 0), r.poll(&evs)); // below want
    r.setWant(c, 8);
    try testing.expectEqual(@as(usize, 1), waitEvent(r, &evs, 500));
    try testing.expectEqual(@as(i64, 8), evs[0].result >> 2);

    _ = sys.close(fds[1]);
    fds[1] = -1;
    try testing.expectEqual(@as(usize, 1), waitEvent(r, &evs, 500));
    try testing.expectEqual(@as(i64, 1), evs[0].result & 1);
}

test "reactor remove is a barrier and leaves no stale events" {
    const fds = try pair();
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    const r = Reactor.create().?;
    defer r.destroy();

    for (0..50) |_| {
        try testing.expect(r.add(c, 1 << 20) > 0);
        _ = sys.write(fds[1], "x", 1);
        r.remove(c);
    }
    var evs: [8]Event = undefined;
    std.Thread.sleep(20 * std.time.ns_per_ms);
    try testing.expectEqual(@as(usize, 0), r.poll(&evs));
}

test "reactor reports the high-water back-pressure bit" {
    const fds = try pair();
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
    const c = Conn.create(fds[0], 1 << 20).?;
    defer c.destroy();
    const r = Reactor.create().?;
    defer r.destroy();
    try testing.expect(r.add(c, 1 << 30) > 0);

    const chunk = [_]u8{'z'} ** 65536;
    var spins: usize = 0;
    while (c.buffered() < conn_mod.READ_HIGH_WATER and spins < 200_000) : (spins += 1) {
        const rc = sys.write(fds[1], &chunk, chunk.len);
        if (posix.errno(rc) != .SUCCESS) std.Thread.sleep(100 * std.time.ns_per_us);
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
    defer _ = sys.close(fds[0]);
    defer _ = sys.close(fds[1]);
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
            const rc = sys.write(fds[1], src[sent..].ptr, total - sent);
            if (posix.errno(rc) == .SUCCESS) sent += @intCast(rc);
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
