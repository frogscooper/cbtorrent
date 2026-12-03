//! Hash-verified piece storage over a single file or a multi-file layout.
//!
//! Safety rules mirror storage.py: nothing is written before its SHA-1 matches,
//! every path component below the root is opened with O_NOFOLLOW (directories
//! through O_DIRECTORY), files must be regular, and writable files must have a
//! single link. Python still owns creation, exclusive publication, and the
//! verified set; this module only performs I/O on files Python prepared.
const std = @import("std");
const sha1 = @import("sha1.zig");

const posix = std.posix;
const sys = posix.system;
const alloc = std.heap.c_allocator;

/// Custom negative codes outside the errno range.
pub const E_SHORT: i32 = -100_000; // short read / file changed under us
pub const E_CLOSED: i32 = -100_001;
pub const E_BOUNDS: i32 = -100_002;
pub const E_NOTREG: i32 = -100_003;
pub const E_LINKS: i32 = -100_004;

fn errnoOf(rc: anytype) i32 {
    return -@as(i32, @intCast(@intFromEnum(posix.errno(rc))));
}

const File = struct {
    rel: [:0]u8,
    offset: u64,
    length: u64,
    fd: posix.fd_t = -1,
    stamp: u64 = 0,
    dirty: bool = false,
};

/// Uploads read verified pieces through a few cached windows of this size
/// (clipped to the piece), so a peer fetching a piece block by block costs one
/// disk read per window instead of one per 16 KiB block.
pub const SERVE_WINDOW: usize = 256 * 1024;
pub const SERVE_SLOTS = 8;

const CacheSlot = struct { start: u64 = 0, len: usize = 0, stamp: u64 = 0 };

/// Shared with Python (ctypes) — layout must match native.py WriteCompletion.
pub const WriteCompletion = extern struct {
    tag: u64,
    index: u32,
    rc: i32,
};

const WriteJob = struct {
    index: u32,
    data: [*]const u8,
    len: usize,
    tag: u64,
};

fn setNonblockCloexec(fd: posix.fd_t) i32 {
    const fd_rc = sys.fcntl(fd, posix.F.SETFD, @as(usize, posix.FD_CLOEXEC));
    if (posix.errno(fd_rc) != .SUCCESS) return errnoOf(fd_rc);
    const fl = sys.fcntl(fd, posix.F.GETFL, @as(usize, 0));
    if (posix.errno(fl) != .SUCCESS) return errnoOf(fl);
    var flags: posix.O = @bitCast(@as(u32, @intCast(fl)));
    flags.NONBLOCK = true;
    const set_rc = sys.fcntl(fd, posix.F.SETFL, @as(usize, @as(u32, @bitCast(flags))));
    if (posix.errno(set_rc) != .SUCCESS) return errnoOf(set_rc);
    return 0;
}

const AsyncWriter = struct {
    store: *Store,
    notify_r: posix.fd_t,
    notify_w: posix.fd_t,
    mutex: std.Thread.Mutex = .{},
    cond: std.Thread.Condition = .{},
    jobs: std.ArrayListUnmanaged(WriteJob) = .{},
    job_head: usize = 0,
    done: std.ArrayListUnmanaged(WriteCompletion) = .{},
    done_head: usize = 0,
    notified: bool = false,
    stop: bool = false,
    threads: []std.Thread = &.{},

    fn create(store: *Store, nthreads: u32) !*AsyncWriter {
        const fds = try posix.pipe();
        errdefer {
            _ = sys.close(fds[0]);
            _ = sys.close(fds[1]);
        }
        if (setNonblockCloexec(fds[0]) != 0 or setNonblockCloexec(fds[1]) != 0)
            return error.Unexpected;
        const self = try alloc.create(AsyncWriter);
        errdefer alloc.destroy(self);
        self.* = .{
            .store = store,
            .notify_r = fds[0],
            .notify_w = fds[1],
        };
        const count: usize = @max(1, @min(nthreads, 8));
        const threads = try alloc.alloc(std.Thread, count);
        var spawned: usize = 0;
        errdefer {
            self.mutex.lock();
            self.stop = true;
            self.cond.broadcast();
            self.mutex.unlock();
            for (threads[0..spawned]) |t| t.join();
            alloc.free(threads);
        }
        for (0..count) |i| {
            threads[i] = try std.Thread.spawn(.{}, worker, .{self});
            spawned += 1;
        }
        self.threads = threads;
        return self;
    }

    fn worker(self: *AsyncWriter) void {
        while (true) {
            self.mutex.lock();
            while (self.job_head == self.jobs.items.len and !self.stop) {
                self.cond.wait(&self.mutex);
            }
            if (self.job_head == self.jobs.items.len and self.stop) {
                self.mutex.unlock();
                return;
            }
            const job = self.jobs.items[self.job_head];
            self.job_head += 1;
            if (self.job_head == self.jobs.items.len) {
                self.jobs.clearRetainingCapacity();
                self.job_head = 0;
            } else if (self.job_head >= 64) {
                const rem = self.jobs.items.len - self.job_head;
                std.mem.copyForwards(WriteJob, self.jobs.items[0..rem], self.jobs.items[self.job_head..]);
                self.jobs.items.len = rem;
                self.job_head = 0;
            }
            self.mutex.unlock();

            const slice = job.data[0..job.len];
            const rc: i32 = if (!self.store.verify(job.index, slice))
                1
            else
                self.store.writePiece(job.index, slice);

            self.mutex.lock();
            self.done.append(alloc, .{ .tag = job.tag, .index = job.index, .rc = rc }) catch {};
            const wake = !self.notified;
            if (wake) self.notified = true;
            self.mutex.unlock();
            if (wake) {
                const b = [_]u8{1};
                _ = sys.write(self.notify_w, &b, 1);
            }
        }
    }

    fn submit(self: *AsyncWriter, index: u32, data: [*]const u8, len: usize, tag: u64) i32 {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (self.stop) return E_CLOSED;
        self.jobs.append(alloc, .{ .index = index, .data = data, .len = len, .tag = tag }) catch
            return -@as(i32, @intFromEnum(posix.E.NOMEM));
        self.cond.signal();
        return 0;
    }

    fn poll(self: *AsyncWriter, out: [*]WriteCompletion, max: u32) u32 {
        var drain_buf: [64]u8 = undefined;
        while (true) {
            const r = sys.read(self.notify_r, &drain_buf, drain_buf.len);
            if (r <= 0) break;
        }
        self.mutex.lock();
        const avail = self.done.items.len - self.done_head;
        const take: usize = @min(avail, @as(usize, max));
        if (take > 0) {
            @memcpy(out[0..take], self.done.items[self.done_head..][0..take]);
            self.done_head += take;
        }
        var rewoke = false;
        if (self.done_head == self.done.items.len) {
            self.done.clearRetainingCapacity();
            self.done_head = 0;
            self.notified = false;
        } else {
            self.notified = true;
            rewoke = true;
        }
        self.mutex.unlock();
        if (rewoke) {
            const b = [_]u8{1};
            _ = sys.write(self.notify_w, &b, 1);
        }
        return @intCast(take);
    }

    fn shutdown(self: *AsyncWriter) void {
        self.mutex.lock();
        self.stop = true;
        self.cond.broadcast();
        self.mutex.unlock();
        for (self.threads) |t| t.join();
        alloc.free(self.threads);
        self.jobs.deinit(alloc);
        self.done.deinit(alloc);
        _ = sys.close(self.notify_r);
        _ = sys.close(self.notify_w);
        alloc.destroy(self);
    }
};

pub const Store = struct {
    root_fd: posix.fd_t,
    writable: bool,
    check_size: bool,
    piece_length: u64,
    total: u64,
    npieces: u32,
    hashes: []u8,
    files: []File,
    ends: []u64,
    max_open: u32,
    open_count: u32 = 0,
    clock: u64 = 0,
    mutex: std.Thread.Mutex = .{},
    /// With more files than descriptors an fd can be evicted mid-I/O, so the
    /// whole operation runs under the mutex; otherwise only lookup does.
    locked_io: bool,
    closed: bool = false,
    /// readVerified cache (SERVE_SLOTS windows, allocated on first use).
    cache_buf: []u8 = &.{},
    cache_slots: [SERVE_SLOTS]CacheSlot = @splat(.{}),
    cache_clock: u64 = 0,
    cache_mutex: std.Thread.Mutex = .{},
    async_writer: ?*AsyncWriter = null,

    pub fn pieceSpan(self: *const Store, index: u32) ?struct { start: u64, size: u64 } {
        if (index >= self.npieces) return null;
        const start = @as(u64, index) * self.piece_length;
        return .{ .start = start, .size = @min(self.piece_length, self.total - start) };
    }

    fn openRel(self: *Store, rel: [:0]const u8) i32 {
        // Walk components with O_NOFOLLOW so no link below the root is followed.
        var dir = self.root_fd;
        var owned_dir = false;
        defer if (owned_dir) {
            _ = sys.close(dir);
        };
        var it = std.mem.splitScalar(u8, rel, '/');
        var comp_buf: [256]u8 = undefined;
        while (it.next()) |comp| {
            if (comp.len == 0 or comp.len >= comp_buf.len) return -@as(i32, @intFromEnum(posix.E.INVAL));
            @memcpy(comp_buf[0..comp.len], comp);
            comp_buf[comp.len] = 0;
            const name: [*:0]const u8 = @ptrCast(&comp_buf);
            const last = it.peek() == null;
            if (!last) {
                const flags: posix.O = .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true };
                const rc = sys.openat(dir, name, flags, @as(posix.mode_t, 0));
                if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
                if (owned_dir) _ = sys.close(dir);
                dir = @intCast(rc);
                owned_dir = true;
            } else {
                const flags: posix.O = .{
                    .ACCMODE = if (self.writable) .RDWR else .RDONLY,
                    .NOFOLLOW = true,
                    .CLOEXEC = true,
                };
                const rc = sys.openat(dir, name, flags, @as(posix.mode_t, 0));
                if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
                return @intCast(rc);
            }
        }
        return -@as(i32, @intFromEnum(posix.E.INVAL));
    }

    fn checkFd(self: *Store, fd: posix.fd_t, file: *const File) i32 {
        var st: posix.Stat = undefined;
        const rc = sys.fstat(fd, &st);
        if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
        if (!posix.S.ISREG(@intCast(st.mode))) return E_NOTREG;
        if (self.writable and st.nlink != 1) return E_LINKS;
        if (self.check_size and @as(u64, @intCast(st.size)) != file.length) return E_SHORT;
        return 0;
    }

    /// Caller holds the mutex.
    fn getFdLocked(self: *Store, idx: usize, for_write: bool) i32 {
        if (self.closed) return E_CLOSED;
        const file = &self.files[idx];
        self.clock += 1;
        if (file.fd >= 0) {
            file.stamp = self.clock;
            if (for_write) file.dirty = true;
            return file.fd;
        }
        if (self.open_count >= self.max_open) {
            var victim: ?usize = null;
            for (self.files, 0..) |f, i| {
                if (f.fd >= 0 and (victim == null or f.stamp < self.files[victim.?].stamp)) victim = i;
            }
            if (victim) |v| {
                const old = &self.files[v];
                if (old.dirty) {
                    const rc = sys.fsync(old.fd);
                    if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
                    old.dirty = false;
                }
                _ = sys.close(old.fd);
                old.fd = -1;
                self.open_count -= 1;
            }
        }
        const fd = self.openRel(file.rel);
        if (fd < 0) return fd;
        const chk = self.checkFd(fd, file);
        if (chk != 0) {
            _ = sys.close(fd);
            return chk;
        }
        file.fd = fd;
        file.stamp = self.clock;
        file.dirty = for_write;
        self.open_count += 1;
        return fd;
    }

    fn getFd(self: *Store, idx: usize, for_write: bool) i32 {
        if (self.locked_io) return self.getFdLocked(idx, for_write);
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.getFdLocked(idx, for_write);
    }

    fn firstFile(self: *const Store, start: u64) usize {
        // bisect_right(ends, start): zero-length files share an end and are skipped.
        var lo: usize = 0;
        var hi: usize = self.ends.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            if (self.ends[mid] <= start) lo = mid + 1 else hi = mid;
        }
        return lo;
    }

    /// Positional I/O across file boundaries. Reads report E_SHORT on EOF.
    pub fn io(self: *Store, start_in: u64, buf: []u8, comptime write: bool) i32 {
        if (start_in > self.total or buf.len > self.total - start_in) return E_BOUNDS;
        if (self.locked_io) self.mutex.lock();
        defer if (self.locked_io) self.mutex.unlock();
        if (self.closed) return E_CLOSED;
        var start = start_in;
        var pos: usize = 0;
        var idx = self.firstFile(start);
        while (pos < buf.len and idx < self.files.len) : (idx += 1) {
            const file = &self.files[idx];
            const take: usize = @intCast(@min(@as(u64, buf.len - pos), file.offset + file.length - start));
            if (take == 0) continue;
            const fd = self.getFd(idx, write);
            if (fd < 0) return fd;
            var done: usize = 0;
            while (done < take) {
                const off: i64 = @intCast(start - file.offset + done);
                const rc = if (write)
                    sys.pwrite(fd, buf[pos + done ..].ptr, take - done, off)
                else
                    sys.pread(fd, buf[pos + done ..].ptr, take - done, off);
                switch (posix.errno(rc)) {
                    .SUCCESS => {},
                    .INTR => continue,
                    else => return errnoOf(rc),
                }
                const n: usize = @intCast(rc);
                if (n == 0) return E_SHORT;
                done += n;
            }
            pos += take;
            start += take;
        }
        return if (pos == buf.len) 0 else E_BOUNDS;
    }

    /// Read `dst` from piece `index` at `offset` through the window cache.
    ///
    /// Only for pieces the caller knows are verified: their bytes never
    /// change afterwards, so a cached window cannot go stale. A window never
    /// spans two pieces, so no bytes of an unverified piece are cached.
    /// Reads that cross a window edge, or a failed allocation, go to io().
    pub fn readVerified(self: *Store, index: u32, offset: u32, dst: []u8) i32 {
        const span = self.pieceSpan(index) orelse return E_BOUNDS;
        if (@as(u64, offset) + dst.len > span.size) return E_BOUNDS;
        const win_off = (@as(u64, offset) / SERVE_WINDOW) * SERVE_WINDOW;
        const win_len: usize = @intCast(@min(SERVE_WINDOW, span.size - win_off));
        const rel: usize = @intCast(offset - win_off);
        if (rel + dst.len > win_len) return self.io(span.start + offset, dst, false);
        self.cache_mutex.lock();
        defer self.cache_mutex.unlock();
        if (self.closed) return E_CLOSED;
        if (self.cache_buf.len == 0) {
            self.cache_buf = alloc.alloc(u8, SERVE_SLOTS * SERVE_WINDOW) catch
                return self.io(span.start + offset, dst, false);
        }
        const win_start = span.start + win_off;
        self.cache_clock += 1;
        var victim: usize = 0;
        for (&self.cache_slots, 0..) |*slot, i| {
            if (slot.len == win_len and slot.start == win_start) {
                slot.stamp = self.cache_clock;
                @memcpy(dst, self.cache_buf[i * SERVE_WINDOW + rel ..][0..dst.len]);
                return 0;
            }
            if (slot.stamp < self.cache_slots[victim].stamp) victim = i;
        }
        const slot = &self.cache_slots[victim];
        slot.len = 0;
        const window = self.cache_buf[victim * SERVE_WINDOW ..][0..win_len];
        const rc = self.io(win_start, window, false);
        if (rc != 0) return rc;
        slot.* = .{ .start = win_start, .len = win_len, .stamp = self.cache_clock };
        @memcpy(dst, window[rel..][0..dst.len]);
        return 0;
    }

    pub fn verify(self: *const Store, index: u32, data: []const u8) bool {
        const span = self.pieceSpan(index) orelse return false;
        if (data.len != span.size) return false;
        var digest: [20]u8 = undefined;
        sha1.hash(data, &digest);
        return std.mem.eql(u8, &digest, self.hashes[@as(usize, index) * 20 ..][0..20]);
    }

    pub fn writePiece(self: *Store, index: u32, data: []const u8) i32 {
        const span = self.pieceSpan(index) orelse return E_BOUNDS;
        if (data.len != span.size) return E_BOUNDS;
        if (!self.writable) return -@as(i32, @intFromEnum(posix.E.BADF));
        return self.io(span.start, @constCast(data), true);
    }

    pub fn asyncStart(self: *Store, threads: u32) i32 {
        if (self.closed) return E_CLOSED;
        if (self.async_writer) |w| return w.notify_r;
        const w = AsyncWriter.create(self, threads) catch
            return -@as(i32, @intFromEnum(posix.E.NOMEM));
        self.async_writer = w;
        return w.notify_r;
    }

    pub fn asyncSubmit(self: *Store, index: u32, data: [*]const u8, len: usize, tag: u64) i32 {
        if (self.closed) return E_CLOSED;
        const w = self.async_writer orelse return E_CLOSED;
        return w.submit(index, data, len, tag);
    }

    pub fn asyncPoll(self: *Store, out: [*]WriteCompletion, max: u32) u32 {
        const w = self.async_writer orelse return 0;
        return w.poll(out, max);
    }

    pub fn syncClose(self: *Store, sync: bool) i32 {
        if (self.async_writer) |w| {
            self.async_writer = null;
            w.shutdown();
        }
        self.mutex.lock();
        defer self.mutex.unlock();
        var first: i32 = 0;
        for (self.files) |*f| {
            if (f.fd < 0) continue;
            if (sync and f.dirty) {
                const rc = sys.fsync(f.fd);
                if (posix.errno(rc) != .SUCCESS and first == 0) first = errnoOf(rc);
            }
            _ = sys.close(f.fd);
            f.fd = -1;
            f.dirty = false;
        }
        self.open_count = 0;
        if (self.root_fd >= 0) {
            _ = sys.close(self.root_fd);
            self.root_fd = -1;
        }
        self.closed = true;
        return first;
    }

    pub fn destroy(self: *Store) void {
        _ = self.syncClose(false);
        for (self.files) |f| alloc.free(f.rel);
        alloc.free(self.files);
        alloc.free(self.ends);
        alloc.free(self.hashes);
        if (self.cache_buf.len > 0) alloc.free(self.cache_buf);
        alloc.destroy(self);
    }
};

pub fn open(
    root: [*:0]const u8,
    nfiles: u32,
    rels: [*]const [*:0]const u8,
    lengths: [*]const u64,
    piece_length: u64,
    npieces: u32,
    hashes: [*]const u8,
    writable: bool,
    check_size: bool,
    max_open: u32,
    err: *i32,
) ?*Store {
    err.* = 0;
    if (nfiles == 0 or piece_length == 0 or max_open == 0) {
        err.* = E_BOUNDS;
        return null;
    }
    const dflags: posix.O = .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true };
    const rc = sys.openat(posix.AT.FDCWD, root, dflags, @as(posix.mode_t, 0));
    if (posix.errno(rc) != .SUCCESS) {
        err.* = errnoOf(rc);
        return null;
    }
    const root_fd: posix.fd_t = @intCast(rc);
    const self = alloc.create(Store) catch {
        _ = sys.close(root_fd);
        err.* = -@as(i32, @intFromEnum(posix.E.NOMEM));
        return null;
    };
    const files = alloc.alloc(File, nfiles) catch null;
    const ends = alloc.alloc(u64, nfiles) catch null;
    const hcopy = alloc.alloc(u8, @as(usize, npieces) * 20) catch null;
    if (files == null or ends == null or hcopy == null) {
        if (files) |f| alloc.free(f);
        if (ends) |e| alloc.free(e);
        if (hcopy) |h| alloc.free(h);
        alloc.destroy(self);
        _ = sys.close(root_fd);
        err.* = -@as(i32, @intFromEnum(posix.E.NOMEM));
        return null;
    }
    @memcpy(hcopy.?, hashes[0 .. @as(usize, npieces) * 20]);
    var offset: u64 = 0;
    var built: usize = 0;
    for (0..nfiles) |i| {
        const rel = alloc.dupeZ(u8, std.mem.span(rels[i])) catch {
            for (files.?[0..built]) |f| alloc.free(f.rel);
            alloc.free(files.?);
            alloc.free(ends.?);
            alloc.free(hcopy.?);
            alloc.destroy(self);
            _ = sys.close(root_fd);
            err.* = -@as(i32, @intFromEnum(posix.E.NOMEM));
            return null;
        };
        files.?[i] = .{ .rel = rel, .offset = offset, .length = lengths[i] };
        offset += lengths[i];
        ends.?[i] = offset;
        built += 1;
    }
    self.* = .{
        .root_fd = root_fd,
        .writable = writable,
        .check_size = check_size,
        .piece_length = piece_length,
        .total = offset,
        .npieces = npieces,
        .hashes = hcopy.?,
        .files = files.?,
        .ends = ends.?,
        .max_open = max_open,
        .locked_io = nfiles > max_open,
    };
    return self;
}

const RehashCtx = struct {
    store: *Store,
    next: std.atomic.Value(u32) = .init(0),
    verified: std.atomic.Value(u32) = .init(0),
    first_bad: std.atomic.Value(u32) = .init(std.math.maxInt(u32)),
    error_code: std.atomic.Value(i32) = .init(0),
    stop_on_mismatch: bool,
    out: [*]u8,
};

fn rehashWorker(ctx: *RehashCtx) void {
    const buf = alloc.alloc(u8, @intCast(ctx.store.piece_length)) catch {
        ctx.error_code.store(-@as(i32, @intFromEnum(posix.E.NOMEM)), .monotonic);
        return;
    };
    defer alloc.free(buf);
    while (ctx.error_code.load(.monotonic) == 0) {
        if (ctx.stop_on_mismatch and ctx.first_bad.load(.monotonic) != std.math.maxInt(u32)) return;
        const index = ctx.next.fetchAdd(1, .monotonic);
        const span = ctx.store.pieceSpan(index) orelse return;
        const data = buf[0..@intCast(span.size)];
        const rc = ctx.store.io(span.start, data, false);
        var ok = false;
        if (rc == 0) {
            ok = ctx.store.verify(index, data);
        } else if (rc != E_SHORT) {
            _ = ctx.error_code.cmpxchgStrong(0, rc, .monotonic, .monotonic);
            return;
        }
        ctx.out[index] = @intFromBool(ok);
        if (ok) {
            _ = ctx.verified.fetchAdd(1, .monotonic);
        } else {
            var cur = ctx.first_bad.load(.monotonic);
            while (index < cur) {
                cur = ctx.first_bad.cmpxchgWeak(cur, index, .monotonic, .monotonic) orelse break;
            }
        }
    }
}

/// Hash every piece on `threads` workers; out[i] = 1 when piece i verifies.
/// Returns the verified count, or a negative error. Short reads (missing
/// data) are unverified, not errors. With stop_on_mismatch, *first_bad gets
/// the lowest mismatching index (or maxInt when every piece verified).
pub fn rehash(self: *Store, threads_in: u32, out: [*]u8, stop_on_mismatch: bool, first_bad: *u32) i64 {
    @memset(out[0..self.npieces], 0);
    var ctx = RehashCtx{ .store = self, .stop_on_mismatch = stop_on_mismatch, .out = out };
    const threads = @max(1, @min(threads_in, 64, self.npieces));
    var handles: [64]?std.Thread = @splat(null);
    var spawned: usize = 0;
    for (1..threads) |i| {
        handles[i] = std.Thread.spawn(.{}, rehashWorker, .{&ctx}) catch null;
        if (handles[i] != null) spawned += 1;
    }
    rehashWorker(&ctx);
    for (handles[1..threads]) |h| if (h) |t| t.join();
    first_bad.* = ctx.first_bad.load(.monotonic);
    const ec = ctx.error_code.load(.monotonic);
    if (ec != 0) return ec;
    return ctx.verified.load(.monotonic);
}
