//! Piece hashing for torrent creation (`python -m cbtorrent create`).
//!
//! The payload is a list of files under one root directory, laid end to end.
//! Workers claim chunks of whole pieces (about CHUNK bytes) from an atomic
//! counter, read each chunk with large positional reads that cross file
//! boundaries, and write one SHA-1 per piece into the caller's buffer. Every
//! path component below the root is opened with O_NOFOLLOW (directories with
//! O_DIRECTORY), files must be regular, and each file's size must still match
//! the manifest, as in store.zig; a short read means the source changed.
const std = @import("std");
const builtin = @import("builtin");
const sha1 = @import("sha1.zig");
const store = @import("store.zig");

const posix = std.posix;
const sys = posix.system;
const alloc = std.heap.c_allocator;

const is_windows = builtin.os.tag == .windows;
const windows = std.os.windows;

const Fd = if (is_windows) windows.HANDLE else posix.fd_t;
const INVALID_FD: Fd = if (is_windows) windows.INVALID_HANDLE_VALUE else -1;

pub const E_SHORT = store.E_SHORT;
pub const E_NOTREG = store.E_NOTREG;
pub const E_BOUNDS = store.E_BOUNDS;

const E_INVAL: i32 = if (is_windows) -87 else -@as(i32, @intFromEnum(posix.E.INVAL));
const E_NOMEM: i32 = if (is_windows) -14 else -@as(i32, @intFromEnum(posix.E.NOMEM));

const win_api = if (is_windows) struct {
    extern "kernel32" fn GetFileInformationByHandle(
        hFile: windows.HANDLE,
        lpFileInformation: *windows.BY_HANDLE_FILE_INFORMATION,
    ) callconv(.winapi) windows.BOOL;
} else struct {};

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

/// Target bytes per work unit; a unit always holds at least one whole piece.
pub const CHUNK: u64 = 8 * 1024 * 1024;
pub const MAX_THREADS = 64;

fn errnoOf(rc: anytype) i32 {
    return -@as(i32, @intCast(@intFromEnum(posix.errno(rc))));
}

fn einval() i32 {
    return E_INVAL;
}

/// Open `rel` ('/'-separated) below `root` without following any link.
fn openRel(root: Fd, rel: []const u8, out: *Fd) i32 {
    if (comptime is_windows) return openRelWindows(root, rel, out);
    return openRelPosix(root, rel, out);
}

fn openRelPosix(root: posix.fd_t, rel: []const u8, out: *Fd) i32 {
    var dir = root;
    var owned = false;
    defer if (owned) {
        _ = sys.close(dir);
    };
    var it = std.mem.splitScalar(u8, rel, '/');
    var name_buf: [256]u8 = undefined;
    while (it.next()) |comp| {
        if (comp.len == 0 or comp.len >= name_buf.len) return einval();
        @memcpy(name_buf[0..comp.len], comp);
        name_buf[comp.len] = 0;
        const name: [*:0]const u8 = @ptrCast(&name_buf);
        const last = it.peek() == null;
        const flags: posix.O = if (last)
            .{ .ACCMODE = .RDONLY, .NOFOLLOW = true, .CLOEXEC = true, .NONBLOCK = true }
        else
            .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true };
        const rc = sys.openat(dir, name, flags, @as(posix.mode_t, 0));
        if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
        if (last) {
            out.* = @intCast(rc);
            return 0;
        }
        if (owned) _ = sys.close(dir);
        dir = @intCast(rc);
        owned = true;
    }
    return einval();
}

/// Win32 counterpart of openRelPosix: every component is opened without
/// following reparse points and checked to be a directory (or a regular file
/// for the last one), like the storage backend.
fn openRelWindows(root: Fd, rel: []const u8, out: *Fd) i32 {
    var dir = root;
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
            error.IsDir => if (last) E_NOTREG else -5,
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
            out.* = h;
            return 0;
        }
    }
    return E_INVAL;
}

const Job = struct {
    root: Fd,
    rels: []const []const u8,
    offsets: []const u64, // start of each file in the payload
    lengths: []const u64,
    total: u64,
    piece_length: u64,
    pieces_per_chunk: u64,
    nchunks: u64,
    out: [*]u8,
    next: std.atomic.Value(u64) = .init(0),
    error_code: std.atomic.Value(i32) = .init(0),

    fn fail(self: *Job, code: i32) void {
        _ = self.error_code.cmpxchgStrong(0, code, .monotonic, .monotonic);
    }

    /// bisect_right(ends, start): zero-length files are skipped.
    fn firstFile(self: *const Job, start: u64) usize {
        var lo: usize = 0;
        var hi: usize = self.offsets.len;
        while (lo < hi) {
            const mid = (lo + hi) / 2;
            if (self.offsets[mid] + self.lengths[mid] <= start) lo = mid + 1 else hi = mid;
        }
        return lo;
    }
};

/// One open file per worker: chunks are claimed in order, so the next chunk
/// usually continues the same file.
const Cursor = struct {
    idx: usize = std.math.maxInt(usize),
    fd: Fd = INVALID_FD,

    fn get(self: *Cursor, job: *const Job, idx: usize) i32 {
        if (self.idx == idx) return checkSize(self.fd, job.lengths[idx]);
        self.close();
        var fd: Fd = INVALID_FD;
        const rc = openRel(job.root, job.rels[idx], &fd);
        if (rc != 0) return rc;
        const code = checkSize(fd, job.lengths[idx]);
        if (code != 0) {
            closeFd(fd);
            return code;
        }
        self.idx = idx;
        self.fd = fd;
        return 0;
    }

    fn close(self: *Cursor) void {
        if (isOpen(self.fd)) closeFd(self.fd);
        self.* = .{};
    }
};

fn isOpen(fd: Fd) bool {
    return fd != INVALID_FD;
}

/// The opened file must still be a regular file of the manifest's size.
fn checkSize(fd: Fd, want: u64) i32 {
    if (comptime is_windows) {
        var info: windows.BY_HANDLE_FILE_INFORMATION = undefined;
        if (win_api.GetFileInformationByHandle(fd, &info) == 0) return winErr();
        if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_REPARSE_POINT) != 0) return -1920;
        if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_DIRECTORY) != 0) return E_NOTREG;
        const size: u64 = (@as(u64, info.nFileSizeHigh) << 32) | info.nFileSizeLow;
        if (size != want) return E_SHORT;
        return 0;
    }
    var st: posix.Stat = undefined;
    const rc = sys.fstat(fd, &st);
    if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
    if (!posix.S.ISREG(@intCast(st.mode))) return E_NOTREG;
    if (@as(u64, @intCast(st.size)) != want) return E_SHORT;
    return 0;
}

/// Positional read; returns bytes read, 0 on EOF, or a negative error code.
fn readAt(fd: Fd, ptr: [*]u8, len: usize, off: i64) isize {
    if (comptime is_windows) {
        const ev = windows.kernel32.CreateEventExW(
            null, null, windows.CREATE_EVENT_MANUAL_RESET, windows.EVENT_ALL_ACCESS,
        ) orelse return winErr();
        defer windows.CloseHandle(ev);
        var ov = std.mem.zeroes(windows.OVERLAPPED);
        ov.DUMMYUNIONNAME.DUMMYSTRUCTNAME.Offset = @truncate(@as(u64, @intCast(off)));
        ov.DUMMYUNIONNAME.DUMMYSTRUCTNAME.OffsetHigh = @truncate(@as(u64, @intCast(off)) >> 32);
        ov.hEvent = ev;
        const chunk: windows.DWORD = @intCast(@min(len, 0x4000_0000));
        if (windows.kernel32.ReadFile(fd, ptr, chunk, null, &ov) == 0) {
            const err = windows.GetLastError();
            if (err == .HANDLE_EOF) return 0;
            if (err != .IO_PENDING) return -@as(isize, @intCast(@intFromEnum(err)));
        }
        var transferred: windows.DWORD = 0;
        if (windows.kernel32.GetOverlappedResult(fd, &ov, &transferred, windows.TRUE) == 0) {
            const err = windows.GetLastError();
            if (err == .HANDLE_EOF) return 0;
            return -@as(isize, @intCast(@intFromEnum(err)));
        }
        return @intCast(transferred);
    }
    while (true) {
        const rc = sys.pread(fd, ptr, len, off);
        switch (posix.errno(rc)) {
            .SUCCESS => return @intCast(rc),
            .INTR => continue,
            else => |e| return -@as(isize, @intCast(@intFromEnum(e))),
        }
    }
}

fn readSpan(job: *const Job, cur: *Cursor, start_in: u64, buf: []u8) i32 {
    var start = start_in;
    var pos: usize = 0;
    var idx = job.firstFile(start);
    while (pos < buf.len and idx < job.rels.len) : (idx += 1) {
        const end = job.offsets[idx] + job.lengths[idx];
        const take: usize = @intCast(@min(@as(u64, buf.len - pos), end - start));
        if (take == 0) continue;
        const rc = cur.get(job, idx);
        if (rc != 0) return rc;
        var done: usize = 0;
        while (done < take) {
            const off: i64 = @intCast(start - job.offsets[idx] + done);
            const n = readAt(cur.fd, buf[pos + done ..].ptr, take - done, off);
            if (n < 0) return @intCast(n);
            if (n == 0) return E_SHORT;
            done += @intCast(n);
        }
        pos += take;
        start += take;
    }
    return if (pos == buf.len) 0 else E_BOUNDS;
}

fn worker(job: *Job) void {
    const chunk_bytes = job.pieces_per_chunk * job.piece_length;
    const buf = alloc.alloc(u8, @intCast(@min(chunk_bytes, job.total))) catch {
        job.fail(E_NOMEM);
        return;
    };
    defer alloc.free(buf);
    var cur = Cursor{};
    defer cur.close();
    while (job.error_code.load(.monotonic) == 0) {
        const chunk = job.next.fetchAdd(1, .monotonic);
        if (chunk >= job.nchunks) return;
        const start = chunk * chunk_bytes;
        const size: usize = @intCast(@min(chunk_bytes, job.total - start));
        const rc = readSpan(job, &cur, start, buf[0..size]);
        if (rc != 0) return job.fail(rc);
        var piece = chunk * job.pieces_per_chunk;
        var at: usize = 0;
        while (at < size) : (piece += 1) {
            const n: usize = @intCast(@min(job.piece_length, size - at));
            sha1.hash(buf[at..][0..n], job.out[@intCast(piece * 20)..][0..20]);
            at += n;
        }
    }
}

/// Hash every piece of the files `rels[i]` (lengths[i] bytes each, in order)
/// below the directory `root` into out[0 .. npieces*20]. Returns the piece
/// count, or a negative errno / E_* code. `out` must hold ceil(total/piece_length)*20 bytes.
pub fn hashFiles(
    root: Fd,
    rels: []const []const u8,
    lengths: []const u64,
    piece_length: u64,
    threads_in: u32,
    out: [*]u8,
) i64 {
    if (rels.len == 0 or rels.len != lengths.len or piece_length == 0) return E_BOUNDS;
    const offsets = alloc.alloc(u64, rels.len) catch return E_NOMEM;
    defer alloc.free(offsets);
    var total: u64 = 0;
    for (lengths, 0..) |len, i| {
        offsets[i] = total;
        total = std.math.add(u64, total, len) catch return E_BOUNDS;
    }
    const npieces = std.math.divCeil(u64, total, piece_length) catch unreachable;
    if (npieces == 0) return 0;
    const ppc = @max(1, CHUNK / piece_length);
    var job = Job{
        .root = root,
        .rels = rels,
        .offsets = offsets,
        .lengths = lengths,
        .total = total,
        .piece_length = piece_length,
        .pieces_per_chunk = ppc,
        .nchunks = std.math.divCeil(u64, npieces, ppc) catch unreachable,
        .out = out,
    };
    const threads: usize = @intCast(@max(1, @min(threads_in, MAX_THREADS, job.nchunks)));
    var handles: [MAX_THREADS]?std.Thread = @splat(null);
    for (1..threads) |i| handles[i] = std.Thread.spawn(.{}, worker, .{&job}) catch null;
    worker(&job);
    for (handles[1..threads]) |h| if (h) |t| t.join();
    const ec = job.error_code.load(.monotonic);
    if (ec != 0) return ec;
    return @intCast(npieces);
}

/// C entry: opens `root` (O_DIRECTORY | O_NOFOLLOW) and hashes below it.
pub fn hashFilesAt(
    root: [*:0]const u8,
    nfiles: u32,
    rels: [*]const [*:0]const u8,
    lengths: [*]const u64,
    piece_length: u64,
    threads: u32,
    out: [*]u8,
) i64 {
    var root_fd: Fd = INVALID_FD;
    if (comptime is_windows) {
        const root_w = std.unicode.utf8ToUtf16LeAllocZ(alloc, std.mem.span(root)) catch return E_INVAL;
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
        if (h == windows.INVALID_HANDLE_VALUE) return winErr();
        var info: windows.BY_HANDLE_FILE_INFORMATION = undefined;
        if (win_api.GetFileInformationByHandle(h, &info) == 0) {
            const ec = winErr();
            closeFd(h);
            return ec;
        }
        if ((info.dwFileAttributes & windows.FILE_ATTRIBUTE_REPARSE_POINT) != 0 or
            (info.dwFileAttributes & windows.FILE_ATTRIBUTE_DIRECTORY) == 0)
        {
            closeFd(h);
            return -1920; // ERROR_CANT_ACCESS_FILE
        }
        root_fd = h;
    } else {
        const dflags: posix.O = .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true };
        const rc = sys.openat(posix.AT.FDCWD, root, dflags, @as(posix.mode_t, 0));
        if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
        root_fd = @intCast(rc);
    }
    defer closeFd(root_fd);
    const slices = alloc.alloc([]const u8, nfiles) catch return E_NOMEM;
    defer alloc.free(slices);
    for (slices, 0..) |*s, i| s.* = std.mem.span(rels[i]);
    return hashFiles(root_fd, slices, lengths[0..nfiles], piece_length, threads, out);
}

// ------------------------------------------------------------------ tests

const testing = std.testing;

/// Reference: concatenate the payload and hash it piece by piece.
fn expectMatchesReference(dir: std.fs.Dir, rels: []const []const u8, payloads: []const []const u8, piece_length: u64, threads: u32) !void {
    var whole: std.ArrayList(u8) = .empty;
    defer whole.deinit(testing.allocator);
    var lengths: [16]u64 = undefined;
    for (payloads, 0..) |p, i| {
        try whole.appendSlice(testing.allocator, p);
        lengths[i] = p.len;
    }
    const npieces: usize = @intCast(std.math.divCeil(u64, whole.items.len, piece_length) catch unreachable);
    const want = try testing.allocator.alloc(u8, npieces * 20 + 1);
    defer testing.allocator.free(want);
    const got = try testing.allocator.alloc(u8, npieces * 20 + 1);
    defer testing.allocator.free(got);
    @memset(got, 0xAA);
    for (0..npieces) |i| {
        const start = i * piece_length;
        const end = @min(whole.items.len, start + piece_length);
        std.crypto.hash.Sha1.hash(whole.items[start..end], want[i * 20 ..][0..20], .{});
    }
    const n = hashFiles(dir.fd, rels, lengths[0..rels.len], piece_length, threads, got.ptr);
    try testing.expectEqual(@as(i64, @intCast(npieces)), n);
    try testing.expectEqualSlices(u8, want[0 .. npieces * 20], got[0 .. npieces * 20]);
    try testing.expectEqual(@as(u8, 0xAA), got[npieces * 20]); // nothing written past the end
}

test "create hashes straddling pieces, empty files, short tails, many threads" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("a/b");
    var payloads: [6][]u8 = undefined;
    const sizes = [_]usize{ 0, 1, 70_001, 0, 33, 300_000 };
    const rels = [_][]const u8{ "empty", "a/one", "a/b/mid", "a/zero", "small", "big" };
    var prng = std.Random.DefaultPrng.init(7);
    for (sizes, 0..) |n, i| {
        payloads[i] = try testing.allocator.alloc(u8, n);
        prng.random().bytes(payloads[i]);
        try tmp.dir.writeFile(.{ .sub_path = rels[i], .data = payloads[i] });
    }
    defer for (payloads) |p| testing.allocator.free(p);
    const cps: []const []const u8 = &.{ payloads[0], payloads[1], payloads[2], payloads[3], payloads[4], payloads[5] };
    for ([_]u64{ 1, 7, 16384, 32768, 65536, 370_035, 1 << 20 }) |plen| {
        for ([_]u32{ 1, 3, 8 }) |threads| {
            if (plen == 1 and threads != 1) continue;
            try expectMatchesReference(tmp.dir, &rels, cps, plen, threads);
        }
    }
    // Chunk boundaries: pieces smaller than CHUNK with a payload over one chunk.
    const large = try testing.allocator.alloc(u8, CHUNK * 2 + 12345);
    defer testing.allocator.free(large);
    prng.random().bytes(large);
    try tmp.dir.writeFile(.{ .sub_path = "large", .data = large });
    try expectMatchesReference(tmp.dir, &.{ "small", "large" }, &.{ payloads[4], large }, 1 << 18, 4);
}

test "create refuses links, special files, size changes and zero-length payloads" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("real");
    try tmp.dir.writeFile(.{ .sub_path = "real/file", .data = "hello world" });
    try tmp.dir.symLink("real/file", "link", .{});
    try tmp.dir.symLink("real", "dirlink", .{ .is_directory = true });
    var out: [40]u8 = undefined;
    try testing.expectEqual(@as(i64, 1), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{11}, 16, 2, &out));
    // A link is refused: ELOOP on POSIX, ERROR_CANT_ACCESS_FILE on Windows.
    const link_err: i32 = if (is_windows) -1920 else -@as(i32, @intFromEnum(posix.E.LOOP));
    try testing.expectEqual(@as(i64, link_err), hashFiles(tmp.dir.fd, &.{"link"}, &.{11}, 16, 1, &out));
    const via_dir = hashFiles(tmp.dir.fd, &.{"dirlink/file"}, &.{11}, 16, 1, &out);
    try testing.expect(via_dir == -@as(i32, @intFromEnum(posix.E.NOTDIR)) or
        via_dir == -@as(i32, @intFromEnum(posix.E.LOOP)) or via_dir == -1920);
    try testing.expectEqual(@as(i64, E_NOTREG), hashFiles(tmp.dir.fd, &.{"real"}, &.{11}, 16, 1, &out));
    try testing.expectEqual(@as(i64, E_SHORT), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{12}, 16, 1, &out));
    try testing.expectEqual(@as(i64, E_SHORT), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{10}, 16, 1, &out));
    try testing.expectEqual(@as(i64, -@as(i32, @intFromEnum(posix.E.NOENT))), hashFiles(tmp.dir.fd, &.{ "real/file", "missing" }, &.{ 11, 1 }, 16, 1, &out));
    try testing.expectEqual(@as(i64, E_BOUNDS), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{11}, 0, 1, &out));
    try testing.expectEqual(@as(i64, 0), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{0}, 16, 1, &out));
    const huge = std.math.maxInt(u64);
    try testing.expectEqual(@as(i64, E_BOUNDS), hashFiles(tmp.dir.fd, &.{ "real/file", "real/file" }, &.{ huge, 2 }, 16, 1, &out));
}
