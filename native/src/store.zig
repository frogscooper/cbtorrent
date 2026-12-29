//! Hash-verified piece storage over a single file or a multi-file layout.
//!
//! Safety rules mirror storage.py: nothing is written before its SHA-1 matches,
//! every path component below the root is opened with O_NOFOLLOW (directories
//! through O_DIRECTORY), files must be regular, and writable files must have a
//! single link. Python still owns creation, exclusive publication, and the
//! verified set; this module only performs I/O on files Python prepared.
const std = @import("std");
const builtin = @import("builtin");
const sha1 = @import("sha1.zig");
const merkle = @import("merkle.zig");

const is_windows = builtin.os.tag == .windows;
const posix = std.posix;
const sys = posix.system;
const windows = std.os.windows;
const alloc = std.heap.c_allocator;

const Fd = if (is_windows) windows.HANDLE else posix.fd_t;
const INVALID_FD: Fd = if (is_windows) windows.INVALID_HANDLE_VALUE else -1;

/// Custom negative codes outside the errno / Win32 range.
pub const E_SHORT: i32 = -100_000; // short read / file changed under us
pub const E_CLOSED: i32 = -100_001;
pub const E_BOUNDS: i32 = -100_002;
pub const E_NOTREG: i32 = -100_003;
pub const E_LINKS: i32 = -100_004;

const E_NOMEM: i32 = if (is_windows) -14 else -@as(i32, @intFromEnum(posix.E.NOMEM));
const E_INVAL: i32 = if (is_windows) -87 else -@as(i32, @intFromEnum(posix.E.INVAL));
const E_BADF: i32 = if (is_windows) -6 else -@as(i32, @intFromEnum(posix.E.BADF));

const FILE_TYPE_DISK: u32 = 0x0001;

const win_api = if (is_windows) struct {
    extern "kernel32" fn GetFileInformationByHandle(
        hFile: windows.HANDLE,
        lpFileInformation: *windows.BY_HANDLE_FILE_INFORMATION,
    ) callconv(.winapi) windows.BOOL;

    extern "kernel32" fn GetFileType(
        hFile: windows.HANDLE,
    ) callconv(.winapi) windows.DWORD;

    extern "kernel32" fn SetFileInformationByHandle(
        hFile: windows.HANDLE,
        FileInformationClass: windows.DWORD,
        lpFileInformation: *const anyopaque,
        dwBufferSize: windows.DWORD,
    ) callconv(.winapi) windows.BOOL;
} else struct {};

const FILE_INFO_ALLOCATION: u32 = 5; // FileAllocationInfo
const FILE_INFO_END_OF_FILE: u32 = 6; // FileEndOfFileInfo

/// Reserve contiguous extents and set EOF for an already-open file handle/fd.
/// On Windows, calls SetFileInformationByHandle(FileAllocationInfo + FileEndOfFileInfo)
/// so NTFS allocates contiguous clusters (parity with Linux posix_fallocate).
pub fn preallocateFile(handle_or_fd: i64, length: u64) i32 {
    if (length == 0) return 0;
    if (length > std.math.maxInt(i64)) return E_INVAL;
    if (comptime is_windows) {
        if (handle_or_fd == -1 or handle_or_fd == 0) return E_BADF;
        const h: windows.HANDLE = @ptrFromInt(@as(usize, @bitCast(@as(isize, @intCast(handle_or_fd)))));
        if (h == windows.INVALID_HANDLE_VALUE) return E_BADF;
        const SizeInfo = extern struct { val: i64 };
        var info = SizeInfo{ .val = @intCast(length) };
        if (win_api.SetFileInformationByHandle(h, FILE_INFO_ALLOCATION, &info, @sizeOf(SizeInfo)) == 0) {
            return winErr();
        }
        if (win_api.SetFileInformationByHandle(h, FILE_INFO_END_OF_FILE, &info, @sizeOf(SizeInfo)) == 0) {
            return winErr();
        }
        return 0;
    } else if (comptime builtin.os.tag == .linux) {
        if (handle_or_fd < 0 or handle_or_fd > std.math.maxInt(i32)) return E_BADF;
        const rc = std.os.linux.fallocate(@intCast(handle_or_fd), 0, 0, @intCast(length));
        const err = posix.errno(rc);
        return if (err == .SUCCESS) 0 else -@as(i32, @intCast(@intFromEnum(err)));
    } else {
        return -@as(i32, @intFromEnum(posix.E.NOSYS));
    }
}

inline fn isOpen(fd: Fd) bool {
    return fd != INVALID_FD;
}

fn closeFd(fd: Fd) void {
    if (comptime is_windows) {
        windows.CloseHandle(fd);
    } else {
        _ = sys.close(fd);
    }
}

fn winErr() i32 {
    const code = @intFromEnum(windows.GetLastError());
    return if (code == 0) -5 else -@as(i32, @intCast(code));
}

fn fsyncFd(fd: Fd) i32 {
    if (comptime is_windows) {
        return if (windows.kernel32.FlushFileBuffers(fd) != 0) 0 else winErr();
    } else {
        const rc = sys.fsync(fd);
        return if (posix.errno(rc) == .SUCCESS) 0 else errnoOf(rc);
    }
}

fn errnoOf(rc: anytype) i32 {
    return -@as(i32, @intCast(@intFromEnum(posix.errno(rc))));
}

const File = struct {
    rel: [:0]u8,
    offset: u64,
    length: u64,
    fd: Fd = INVALID_FD,
    stamp: u64 = 0,
    dirty: bool = false,
};

/// Uploads read verified pieces through a bounded LRU window cache (16 MiB,
/// lazily allocated on the first upload read), so concurrent leechers hit RAM
/// instead of thrashing disk reads.
pub const SERVE_WINDOW: usize = 256 * 1024;
pub const SERVE_SLOTS = 64;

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
    has_digest: bool = false,
    digest: [20]u8 = @splat(0),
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

/// The async writer wakes Python through a readable fd registered with the
/// event loop: a pipe on POSIX and a loopback UDP socket pair on Windows (the
/// Proactor loop only watches sockets).
pub const NotifyFd = if (is_windows) std.os.windows.ws2_32.SOCKET else posix.fd_t;
pub const INVALID_NOTIFY: NotifyFd = if (is_windows) std.os.windows.ws2_32.INVALID_SOCKET else -1;

pub fn notifyToInt(fd: NotifyFd) i64 {
    if (comptime is_windows) return @intCast(@intFromPtr(fd));
    return @intCast(fd);
}

pub fn closeNotify(fd: NotifyFd) void {
    if (comptime is_windows) {
        _ = std.os.windows.ws2_32.closesocket(fd);
    } else {
        _ = sys.close(fd);
    }
}

pub fn writeNotify(fd: NotifyFd) void {
    const b = [_]u8{1};
    if (comptime is_windows) {
        _ = std.os.windows.ws2_32.send(fd, &b, 1, 0);
    } else {
        _ = sys.write(fd, &b, 1);
    }
}

pub fn drainNotify(fd: NotifyFd) void {
    var buf: [64]u8 = undefined;
    while (true) {
        const r: isize = if (comptime is_windows)
            std.os.windows.ws2_32.recv(fd, &buf, buf.len, 0)
        else
            sys.read(fd, &buf, buf.len);
        if (r <= 0) break;
    }
}

/// A reliable, non-blocking loopback pair on Windows: a TCP listener with
/// one connect/accept, the same shape as Python's socket.socketpair().
fn winSocketPair() ![2]std.os.windows.ws2_32.SOCKET {
    const ws2 = std.os.windows.ws2_32;
    var wsa: ws2.WSADATA = undefined;
    if (ws2.WSAStartup(0x0202, &wsa) != 0) return error.SocketFailed;

    const listener = ws2.socket(ws2.AF.INET, ws2.SOCK.STREAM, ws2.IPPROTO.TCP);
    if (listener == ws2.INVALID_SOCKET) return error.SocketFailed;
    defer _ = ws2.closesocket(listener);

    var addr = std.mem.zeroes(ws2.sockaddr.in);
    addr.family = ws2.AF.INET;
    addr.addr = std.mem.nativeToBig(u32, 0x7f000001);
    if (ws2.bind(listener, @ptrCast(&addr), @sizeOf(ws2.sockaddr.in)) == ws2.SOCKET_ERROR)
        return error.BindFailed;
    if (ws2.listen(listener, 1) == ws2.SOCKET_ERROR) return error.ListenFailed;
    var bound_len: c_int = @sizeOf(ws2.sockaddr.in);
    if (ws2.getsockname(listener, @ptrCast(&addr), &bound_len) == ws2.SOCKET_ERROR)
        return error.GetsocknameFailed;

    const client = ws2.socket(ws2.AF.INET, ws2.SOCK.STREAM, ws2.IPPROTO.TCP);
    if (client == ws2.INVALID_SOCKET) return error.SocketFailed;
    errdefer _ = ws2.closesocket(client);
    if (ws2.connect(client, @ptrCast(&addr), @sizeOf(ws2.sockaddr.in)) == ws2.SOCKET_ERROR)
        return error.ConnectFailed;
    const server = ws2.accept(listener, null, null);
    if (server == ws2.INVALID_SOCKET) return error.AcceptFailed;
    errdefer _ = ws2.closesocket(server);

    var nonblock: c_ulong = 1;
    if (ws2.ioctlsocket(client, ws2.FIONBIO, &nonblock) == ws2.SOCKET_ERROR)
        return error.Unexpected;
    if (ws2.ioctlsocket(server, ws2.FIONBIO, &nonblock) == ws2.SOCKET_ERROR)
        return error.Unexpected;
    var nodelay: c_int = 1;
    _ = ws2.setsockopt(client, ws2.IPPROTO.TCP, ws2.TCP.NODELAY, @ptrCast(&nodelay), @sizeOf(c_int));
    _ = ws2.setsockopt(server, ws2.IPPROTO.TCP, ws2.TCP.NODELAY, @ptrCast(&nodelay), @sizeOf(c_int));
    return .{ server, client };
}

pub fn notifyPair() ![2]NotifyFd {
    if (comptime is_windows) return winSocketPair();
    const fds = try posix.pipe();
    errdefer {
        _ = sys.close(fds[0]);
        _ = sys.close(fds[1]);
    }
    if (setNonblockCloexec(fds[0]) != 0 or setNonblockCloexec(fds[1]) != 0)
        return error.Unexpected;
    return fds;
}

const AsyncWriter = struct {
    store: *Store,
    notify_r: NotifyFd,
    notify_w: NotifyFd,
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
        const fds = try notifyPair();
        errdefer {
            closeNotify(fds[0]);
            closeNotify(fds[1]);
        }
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
            const verified = if (job.has_digest)
                self.store.verifyDigest(job.index, job.len, &job.digest)
            else
                self.store.verify(job.index, slice);
            const rc: i32 = if (!verified)
                1
            else
                self.store.writePiece(job.index, slice);

            self.mutex.lock();
            self.done.append(alloc, .{ .tag = job.tag, .index = job.index, .rc = rc }) catch {};
            const wake = !self.notified;
            if (wake) self.notified = true;
            self.mutex.unlock();
            if (wake) writeNotify(self.notify_w);
        }
    }

    fn submit(self: *AsyncWriter, index: u32, data: [*]const u8, len: usize, tag: u64, prehashed: ?*const [20]u8) i32 {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (self.stop) return E_CLOSED;
        var job: WriteJob = .{ .index = index, .data = data, .len = len, .tag = tag };
        if (!self.store.v2) {
            if (prehashed) |d| {
                job.has_digest = true;
                job.digest = d.*;
            }
        }
        self.jobs.append(alloc, job) catch
            return -@as(i32, @intFromEnum(posix.E.NOMEM));
        self.cond.signal();
        return 0;
    }

    fn poll(self: *AsyncWriter, out: [*]WriteCompletion, max: u32) u32 {
        drainNotify(self.notify_r);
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
        if (rewoke) writeNotify(self.notify_w);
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
        closeNotify(self.notify_r);
        closeNotify(self.notify_w);
        alloc.destroy(self);
    }
};

pub const Store = struct {
    root_fd: Fd,
    writable: bool,
    check_size: bool,
    v2: bool = false,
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
        if (self.v2) {
            const idx = self.firstFile(start);
            if (idx >= self.files.len) return null;
            const f = &self.files[idx];
            if (start < f.offset or start >= f.offset + f.length) return null;
            return .{ .start = start, .size = @min(self.piece_length, f.offset + f.length - start) };
        }
        return .{ .start = start, .size = @min(self.piece_length, self.total - start) };
    }

    fn openRel(self: *Store, rel: [:0]const u8, out_fd: *Fd) i32 {
        if (comptime is_windows) {
            return self.openRelWindows(rel, out_fd);
        }
        // Walk components with O_NOFOLLOW so no link below the root is followed.
        var dir = self.root_fd;
        var owned_dir = false;
        defer if (owned_dir) {
            closeFd(dir);
        };
        var it = std.mem.splitScalar(u8, rel, '/');
        var comp_buf: [256]u8 = undefined;
        while (it.next()) |comp| {
            if (comp.len == 0 or comp.len >= comp_buf.len) return E_INVAL;
            @memcpy(comp_buf[0..comp.len], comp);
            comp_buf[comp.len] = 0;
            const name: [*:0]const u8 = @ptrCast(&comp_buf);
            const last = it.peek() == null;
            if (!last) {
                const flags: posix.O = .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true };
                const rc = sys.openat(dir, name, flags, @as(posix.mode_t, 0));
                if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
                if (owned_dir) closeFd(dir);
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
                out_fd.* = @intCast(rc);
                return 0;
            }
        }
        return E_INVAL;
    }

    fn openRelWindows(self: *Store, rel: [:0]const u8, out_fd: *Fd) i32 {
        var dir = self.root_fd;
        var owned_dir = false;
        defer if (owned_dir) closeFd(dir);

        const share = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE;
        var it = std.mem.splitScalar(u8, rel, '/');
        var wbuf: [260]u16 = undefined;
        while (it.next()) |comp| {
            if (comp.len == 0 or std.mem.eql(u8, comp, ".") or std.mem.eql(u8, comp, "..")) return E_INVAL;
            if (std.mem.indexOfAny(u8, comp, "\\:") != null) return E_INVAL;
            const wlen = std.unicode.utf8ToUtf16Le(&wbuf, comp) catch return E_INVAL;
            const last = it.peek() == null;
            const access: windows.ULONG = if (!last)
                windows.FILE_LIST_DIRECTORY | windows.FILE_READ_ATTRIBUTES
            else if (self.writable)
                windows.FILE_READ_DATA | windows.FILE_WRITE_DATA | windows.FILE_READ_ATTRIBUTES
            else
                windows.FILE_READ_DATA | windows.FILE_READ_ATTRIBUTES;

            const h = windows.OpenFile(wbuf[0..wlen], .{
                .dir = dir,
                .access_mask = access,
                .creation = windows.FILE_OPEN,
                .share_access = share,
                .filter = if (last) .file_only else .dir_only,
                .follow_symlinks = false,
            }) catch |e| return switch (e) {
                error.FileNotFound => -2,
                error.AccessDenied => -5,
                error.IsDir => -5,
                error.NotDir => -267,
                error.BadPathName, error.NameTooLong => E_INVAL,
                else => -5,
            };

            if (!last) {
                var info: windows.BY_HANDLE_FILE_INFORMATION = undefined;
                if (win_api.GetFileInformationByHandle(h, &info) == 0) {
                    const ec = winErr();
                    closeFd(h);
                    return ec;
                }
                if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
                    closeFd(h);
                    return -1920; // ERROR_CANT_ACCESS_FILE
                }
                if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_DIRECTORY) == 0) {
                    closeFd(h);
                    return -267; // ERROR_DIRECTORY
                }
                if (owned_dir) closeFd(dir);
                dir = h;
                owned_dir = true;
            } else {
                out_fd.* = h;
                return 0;
            }
        }
        return E_INVAL;
    }

    fn checkFd(self: *Store, fd: Fd, file: *const File) i32 {
        if (comptime is_windows) {
            if (win_api.GetFileType(fd) != FILE_TYPE_DISK) return E_NOTREG;
            var info: windows.BY_HANDLE_FILE_INFORMATION = undefined;
            if (win_api.GetFileInformationByHandle(fd, &info) == 0) return winErr();
            if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_REPARSE_POINT) != 0) return -1920;
            if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_DIRECTORY) != 0) return E_NOTREG;
            if (self.writable and info.nNumberOfLinks != 1) return E_LINKS;
            const size: u64 = (@as(u64, info.nFileSizeHigh) << 32) | info.nFileSizeLow;
            if (self.check_size and size != file.length) return E_SHORT;
            return 0;
        }
        var st: posix.Stat = undefined;
        const rc = sys.fstat(fd, &st);
        if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
        if (!posix.S.ISREG(@intCast(st.mode))) return E_NOTREG;
        if (self.writable and st.nlink != 1) return E_LINKS;
        if (self.check_size and @as(u64, @intCast(st.size)) != file.length) return E_SHORT;
        return 0;
    }

    /// Caller holds the mutex.
    fn getFdLocked(self: *Store, idx: usize, for_write: bool, out_fd: *Fd) i32 {
        if (self.closed) return E_CLOSED;
        const file = &self.files[idx];
        self.clock += 1;
        if (isOpen(file.fd)) {
            file.stamp = self.clock;
            if (for_write) file.dirty = true;
            out_fd.* = file.fd;
            return 0;
        }
        if (self.open_count >= self.max_open) {
            var victim: ?usize = null;
            for (self.files, 0..) |f, i| {
                if (isOpen(f.fd) and (victim == null or f.stamp < self.files[victim.?].stamp)) victim = i;
            }
            if (victim) |v| {
                const old = &self.files[v];
                if (old.dirty) {
                    const rc = fsyncFd(old.fd);
                    if (rc != 0) return rc;
                    old.dirty = false;
                }
                closeFd(old.fd);
                old.fd = INVALID_FD;
                self.open_count -= 1;
            }
        }
        var fd: Fd = INVALID_FD;
        const open_rc = self.openRel(file.rel, &fd);
        if (open_rc != 0) return open_rc;
        const chk = self.checkFd(fd, file);
        if (chk != 0) {
            closeFd(fd);
            return chk;
        }
        file.fd = fd;
        file.stamp = self.clock;
        file.dirty = for_write;
        self.open_count += 1;
        out_fd.* = fd;
        return 0;
    }

    fn getFd(self: *Store, idx: usize, for_write: bool, out_fd: *Fd) i32 {
        if (self.locked_io) return self.getFdLocked(idx, for_write, out_fd);
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.getFdLocked(idx, for_write, out_fd);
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
        if (buf.len == 0) return 0;

        const ev: if (is_windows) windows.HANDLE else void = if (comptime is_windows)
            windows.kernel32.CreateEventExW(null, null, windows.CREATE_EVENT_MANUAL_RESET, windows.EVENT_ALL_ACCESS) orelse return winErr()
        else {};
        defer if (comptime is_windows) windows.CloseHandle(ev);

        var start = start_in;
        var pos: usize = 0;
        var idx = self.firstFile(start);
        while (pos < buf.len and idx < self.files.len) : (idx += 1) {
            const file = &self.files[idx];
            const take: usize = @intCast(@min(@as(u64, buf.len - pos), file.offset + file.length - start));
            if (take == 0) continue;
            var fd: Fd = INVALID_FD;
            const fd_rc = self.getFd(idx, write, &fd);
            if (fd_rc != 0) return fd_rc;
            var done: usize = 0;
            while (done < take) {
                if (comptime is_windows) {
                    const off: u64 = start - file.offset + done;
                    const chunk: windows.DWORD = @intCast(@min(take - done, 0x4000_0000));
                    var ov = std.mem.zeroes(windows.OVERLAPPED);
                    ov.DUMMYUNIONNAME.DUMMYSTRUCTNAME.Offset = @truncate(off);
                    ov.DUMMYUNIONNAME.DUMMYSTRUCTNAME.OffsetHigh = @truncate(off >> 32);
                    ov.hEvent = ev;
                    const ok = if (write)
                        windows.kernel32.WriteFile(fd, buf[pos + done ..].ptr, chunk, null, &ov)
                    else
                        windows.kernel32.ReadFile(fd, buf[pos + done ..].ptr, chunk, null, &ov);
                    if (ok == 0) {
                        const err = windows.GetLastError();
                        if (err == .HANDLE_EOF) return E_SHORT;
                        if (err != .IO_PENDING) return -@as(i32, @intCast(@intFromEnum(err)));
                    }
                    var transferred: windows.DWORD = 0;
                    if (windows.kernel32.GetOverlappedResult(fd, &ov, &transferred, windows.TRUE) == 0) {
                        const err = windows.GetLastError();
                        if (err == .HANDLE_EOF) return E_SHORT;
                        return -@as(i32, @intCast(@intFromEnum(err)));
                    }
                    if (transferred == 0) return E_SHORT;
                    done += transferred;
                } else {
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
        if (self.v2) {
            if (index >= self.npieces) return false;
            const start = @as(u64, index) * self.piece_length;
            const idx = self.firstFile(start);
            if (idx >= self.files.len) return false;
            const f = &self.files[idx];
            if (start < f.offset or start >= f.offset + f.length) return false;
            const expected_size = @min(self.piece_length, f.offset + f.length - start);
            if (data.len != expected_size) return false;
            const expected: *const [merkle.HASH_SIZE]u8 = @ptrCast(
                self.hashes[@as(usize, index) * merkle.HASH_SIZE ..][0..merkle.HASH_SIZE],
            );
            return merkle.verifyPiece(data, self.piece_length, f.length <= self.piece_length, expected);
        }
        const span = self.pieceSpan(index) orelse return false;
        if (data.len != span.size) return false;
        var digest: [20]u8 = undefined;
        sha1.hash(data, &digest);
        return std.mem.eql(u8, &digest, self.hashes[@as(usize, index) * 20 ..][0..20]);
    }

    pub fn verifyDigest(self: *const Store, index: u32, len: usize, digest: *const [20]u8) bool {
        if (self.v2) return false;
        const span = self.pieceSpan(index) orelse return false;
        if (len != span.size) return false;
        return std.mem.eql(u8, digest, self.hashes[@as(usize, index) * 20 ..][0..20]);
    }

    /// Populate already-allocated upload cache windows from a freshly verified piece
    /// so immediate HAVE->REQUEST uploads hit RAM with zero disk reads.
    fn cacheWriteThrough(self: *Store, span_start: u64, data: []const u8) void {
        self.cache_mutex.lock();
        defer self.cache_mutex.unlock();
        if (self.closed or self.cache_buf.len == 0) return;
        var off: usize = 0;
        while (off < data.len) : (off += SERVE_WINDOW) {
            const win_len: usize = @min(SERVE_WINDOW, data.len - off);
            const win_start = span_start + off;
            self.cache_clock += 1;
            var victim: usize = 0;
            var hit: ?usize = null;
            for (&self.cache_slots, 0..) |*slot, i| {
                if (slot.len == win_len and slot.start == win_start) {
                    hit = i;
                    break;
                }
                if (slot.stamp < self.cache_slots[victim].stamp) victim = i;
            }
            const idx = hit orelse victim;
            @memcpy(self.cache_buf[idx * SERVE_WINDOW ..][0..win_len], data[off..][0..win_len]);
            self.cache_slots[idx] = .{ .start = win_start, .len = win_len, .stamp = self.cache_clock };
        }
    }

    pub fn writePiece(self: *Store, index: u32, data: []const u8) i32 {
        const span = self.pieceSpan(index) orelse return E_BOUNDS;
        if (data.len != span.size) return E_BOUNDS;
        if (!self.writable) return E_BADF;
        const rc = self.io(span.start, @constCast(data), true);
        if (rc == 0) self.cacheWriteThrough(span.start, data);
        return rc;
    }

    pub fn asyncStart(self: *Store, threads: u32) i64 {
        if (self.closed) return @as(i64, E_CLOSED);
        if (self.async_writer) |w| return notifyToInt(w.notify_r);
        const w = AsyncWriter.create(self, threads) catch
            return @as(i64, E_NOMEM);
        self.async_writer = w;
        return notifyToInt(w.notify_r);
    }

    pub fn asyncSubmit(self: *Store, index: u32, data: [*]const u8, len: usize, tag: u64, prehashed: ?*const [20]u8) i32 {
        if (self.closed) return E_CLOSED;
        const w = self.async_writer orelse return E_CLOSED;
        return w.submit(index, data, len, tag, prehashed);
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
            if (!isOpen(f.fd)) continue;
            if (sync and f.dirty) {
                const rc = fsyncFd(f.fd);
                if (rc != 0 and first == 0) first = rc;
            }
            closeFd(f.fd);
            f.fd = INVALID_FD;
            f.dirty = false;
        }
        self.open_count = 0;
        if (isOpen(self.root_fd)) {
            closeFd(self.root_fd);
            self.root_fd = INVALID_FD;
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

fn openRootDir(root: [*:0]const u8, err: *i32) ?Fd {
    if (comptime is_windows) {
        const root_w = std.unicode.utf8ToUtf16LeAllocZ(alloc, std.mem.span(root)) catch {
            err.* = E_INVAL;
            return null;
        };
        defer alloc.free(root_w);
        const share = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE;
        const h = windows.kernel32.CreateFileW(
            root_w.ptr,
            windows.FILE_LIST_DIRECTORY | windows.FILE_READ_ATTRIBUTES,
            share,
            null,
            windows.OPEN_EXISTING,
            windows.FILE_FLAG_BACKUP_SEMANTICS | windows.FILE_FLAG_OPEN_REPARSE_POINT,
            null,
        );
        if (h == windows.INVALID_HANDLE_VALUE) {
            err.* = winErr();
            return null;
        }
        var info: windows.BY_HANDLE_FILE_INFORMATION = undefined;
        if (win_api.GetFileInformationByHandle(h, &info) == 0) {
            err.* = winErr();
            closeFd(h);
            return null;
        }
        if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
            closeFd(h);
            err.* = -1920; // ERROR_CANT_ACCESS_FILE
            return null;
        }
        if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_DIRECTORY) == 0) {
            closeFd(h);
            err.* = -267; // ERROR_DIRECTORY
            return null;
        }
        return h;
    }
    const dflags: posix.O = .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true };
    const rc = sys.openat(posix.AT.FDCWD, root, dflags, @as(posix.mode_t, 0));
    if (posix.errno(rc) != .SUCCESS) {
        err.* = errnoOf(rc);
        return null;
    }
    return @intCast(rc);
}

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
    return openMode(root, nfiles, rels, lengths, piece_length, npieces, hashes, writable, check_size, max_open, false, err);
}

pub fn openMode(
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
    v2: bool,
    err: *i32,
) ?*Store {
    err.* = 0;
    if (nfiles == 0 or piece_length == 0 or max_open == 0) {
        err.* = E_BOUNDS;
        return null;
    }
    if (v2 and !merkle.validPieceLength(piece_length)) {
        err.* = E_BOUNDS;
        return null;
    }
    const hash_size: usize = if (v2) merkle.HASH_SIZE else 20;
    const root_fd = openRootDir(root, err) orelse return null;
    const self = alloc.create(Store) catch {
        closeFd(root_fd);
        err.* = E_NOMEM;
        return null;
    };
    const files = alloc.alloc(File, nfiles) catch null;
    const ends = alloc.alloc(u64, nfiles) catch null;
    const hcopy = alloc.alloc(u8, @as(usize, npieces) * hash_size) catch null;
    if (files == null or ends == null or hcopy == null) {
        if (files) |f| alloc.free(f);
        if (ends) |e| alloc.free(e);
        if (hcopy) |h| alloc.free(h);
        alloc.destroy(self);
        closeFd(root_fd);
        err.* = E_NOMEM;
        return null;
    }
    @memcpy(hcopy.?, hashes[0 .. @as(usize, npieces) * hash_size]);
    var offset: u64 = 0;
    var built: usize = 0;
    for (0..nfiles) |i| {
        const rel = alloc.dupeZ(u8, std.mem.span(rels[i])) catch {
            for (files.?[0..built]) |f| alloc.free(f.rel);
            alloc.free(files.?);
            alloc.free(ends.?);
            alloc.free(hcopy.?);
            alloc.destroy(self);
            closeFd(root_fd);
            err.* = E_NOMEM;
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
        .v2 = v2,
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
        ctx.error_code.store(E_NOMEM, .monotonic);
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

test "v2 store verifies single-piece, multi-piece, padding gaps, and rehash" {
    const testing = std.testing;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    // Multi-file v2 layout with piece_length = 32 KiB:
    //   file 0: a.bin (50_000 bytes -> 2 pieces: 32768, 17232; multi-piece file)
    //   file 1: .pad/1 (15_536 bytes -> virtual alignment gap, never created on disk)
    //   file 2: small.bin (5_000 bytes -> 1 piece: 5000; single-piece file)
    //   file 3: .pad/3 (27_768 bytes -> virtual alignment gap, never created on disk)
    const plen: u64 = 32 * 1024;
    var a_data: [50_000]u8 = undefined;
    for (&a_data, 0..) |*b, i| b.* = @truncate(i * 131 + 7);
    var small_data: [5_000]u8 = undefined;
    for (&small_data, 0..) |*b, i| b.* = @truncate(i * 73 + 19);

    {
        const fa = try tmp.dir.createFile("a.bin", .{});
        defer fa.close();
        try fa.setEndPos(a_data.len);
        const fs = try tmp.dir.createFile("small.bin", .{});
        defer fs.close();
        try fs.setEndPos(small_data.len);
    }

    var hashes: [3 * merkle.HASH_SIZE]u8 = undefined;
    try testing.expect(merkle.pieceRoot(a_data[0..plen], plen, false, @ptrCast(hashes[0..32])));
    try testing.expect(merkle.pieceRoot(a_data[plen..], plen, false, @ptrCast(hashes[32..64])));
    try testing.expect(merkle.pieceRoot(&small_data, plen, true, @ptrCast(hashes[64..96])));

    const root_path = try tmp.dir.realpathAlloc(testing.allocator, ".");
    defer testing.allocator.free(root_path);
    const root_z = try testing.allocator.dupeZ(u8, root_path);
    defer testing.allocator.free(root_z);

    const rels = [_][*:0]const u8{ "a.bin", ".pad/1", "small.bin", ".pad/3" };
    const lens = [_]u64{ a_data.len, 2 * plen - a_data.len, small_data.len, plen - small_data.len };
    var err: i32 = 0;
    const st = openMode(root_z, rels.len, &rels, &lens, plen, 3, &hashes, true, false, 8, true, &err) orelse
        return error.StoreOpen;
    defer st.destroy();

    // Piece spans exclude padding files.
    try testing.expectEqual(@as(u64, 0), st.pieceSpan(0).?.start);
    try testing.expectEqual(@as(u64, plen), st.pieceSpan(0).?.size);
    try testing.expectEqual(@as(u64, plen), st.pieceSpan(1).?.start);
    try testing.expectEqual(@as(u64, a_data.len - plen), st.pieceSpan(1).?.size);
    try testing.expectEqual(@as(u64, 2 * plen), st.pieceSpan(2).?.start);
    try testing.expectEqual(@as(u64, small_data.len), st.pieceSpan(2).?.size);
    try testing.expect(st.pieceSpan(3) == null);

    // Valid pieces verify and write; SHA-1 verifyDigest is always false for v2.
    const dummy_sha1: [20]u8 = @splat(0);
    try testing.expect(!st.verifyDigest(0, plen, &dummy_sha1));
    try testing.expect(st.verify(0, a_data[0..plen]));
    try testing.expect(st.verify(1, a_data[plen..]));
    try testing.expect(st.verify(2, &small_data));

    // Corrupt byte fails verification.
    var bad_small = small_data;
    bad_small[123] ^= 1;
    try testing.expect(!st.verify(2, &bad_small));

    // Write pieces 0 and 2, leave piece 1 zeroed on disk.
    try testing.expectEqual(@as(i32, 0), st.writePiece(0, a_data[0..plen]));
    try testing.expectEqual(@as(i32, 0), st.writePiece(2, &small_data));

    // Rehash verifies pieces 0 and 2 and marks piece 1 bad without touching .pad files.
    var out: [3]u8 = undefined;
    var first_bad: u32 = std.math.maxInt(u32);
    const verified = rehash(st, 2, &out, false, &first_bad);
    try testing.expectEqual(@as(i64, 2), verified);
    try testing.expectEqualSlices(u8, &.{ 1, 0, 1 }, &out);
    try testing.expectEqual(@as(u32, 1), first_bad);

    // Write piece 1 and confirm full rehash succeeds.
    try testing.expectEqual(@as(i32, 0), st.writePiece(1, a_data[plen..]));
    const verified_all = rehash(st, 2, &out, true, &first_bad);
    try testing.expectEqual(@as(i64, 3), verified_all);
    try testing.expectEqualSlices(u8, &.{ 1, 1, 1 }, &out);
    try testing.expectEqual(std.math.maxInt(u32), first_bad);
}
