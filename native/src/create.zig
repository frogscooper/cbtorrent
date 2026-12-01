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
const sha1 = @import("sha1.zig");
const store = @import("store.zig");

const posix = std.posix;
const sys = posix.system;
const alloc = std.heap.c_allocator;

pub const E_SHORT = store.E_SHORT;
pub const E_NOTREG = store.E_NOTREG;
pub const E_BOUNDS = store.E_BOUNDS;

/// Target bytes per work unit; a unit always holds at least one whole piece.
pub const CHUNK: u64 = 8 * 1024 * 1024;
pub const MAX_THREADS = 64;

fn errnoOf(rc: anytype) i32 {
    return -@as(i32, @intCast(@intFromEnum(posix.errno(rc))));
}

fn einval() i32 {
    return -@as(i32, @intFromEnum(posix.E.INVAL));
}

/// Open `rel` ('/'-separated) below `root` without following any link.
fn openRel(root: posix.fd_t, rel: []const u8) i32 {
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
        if (last) return @intCast(rc);
        if (owned) _ = sys.close(dir);
        dir = @intCast(rc);
        owned = true;
    }
    return einval();
}

const Job = struct {
    root: posix.fd_t,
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
    fd: posix.fd_t = -1,

    fn get(self: *Cursor, job: *const Job, idx: usize) i32 {
        if (self.idx == idx) return self.fd;
        self.close();
        const fd = openRel(job.root, job.rels[idx]);
        if (fd < 0) return fd;
        var st: posix.Stat = undefined;
        const rc = sys.fstat(fd, &st);
        const code: i32 = if (posix.errno(rc) != .SUCCESS)
            errnoOf(rc)
        else if (!posix.S.ISREG(@intCast(st.mode)))
            E_NOTREG
        else if (@as(u64, @intCast(st.size)) != job.lengths[idx])
            E_SHORT
        else
            0;
        if (code != 0) {
            _ = sys.close(fd);
            return code;
        }
        self.idx = idx;
        self.fd = fd;
        return fd;
    }

    fn close(self: *Cursor) void {
        if (self.fd >= 0) _ = sys.close(self.fd);
        self.* = .{};
    }
};

fn readSpan(job: *const Job, cur: *Cursor, start_in: u64, buf: []u8) i32 {
    var start = start_in;
    var pos: usize = 0;
    var idx = job.firstFile(start);
    while (pos < buf.len and idx < job.rels.len) : (idx += 1) {
        const end = job.offsets[idx] + job.lengths[idx];
        const take: usize = @intCast(@min(@as(u64, buf.len - pos), end - start));
        if (take == 0) continue;
        const fd = cur.get(job, idx);
        if (fd < 0) return fd;
        var done: usize = 0;
        while (done < take) {
            const off: i64 = @intCast(start - job.offsets[idx] + done);
            const rc = sys.pread(fd, buf[pos + done ..].ptr, take - done, off);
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

fn worker(job: *Job) void {
    const chunk_bytes = job.pieces_per_chunk * job.piece_length;
    const buf = alloc.alloc(u8, @intCast(@min(chunk_bytes, job.total))) catch {
        job.fail(-@as(i32, @intFromEnum(posix.E.NOMEM)));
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
    root: posix.fd_t,
    rels: []const []const u8,
    lengths: []const u64,
    piece_length: u64,
    threads_in: u32,
    out: [*]u8,
) i64 {
    if (rels.len == 0 or rels.len != lengths.len or piece_length == 0) return E_BOUNDS;
    const offsets = alloc.alloc(u64, rels.len) catch return -@as(i32, @intFromEnum(posix.E.NOMEM));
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
    const dflags: posix.O = .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .NOFOLLOW = true, .CLOEXEC = true };
    const rc = sys.openat(posix.AT.FDCWD, root, dflags, @as(posix.mode_t, 0));
    if (posix.errno(rc) != .SUCCESS) return errnoOf(rc);
    const root_fd: posix.fd_t = @intCast(rc);
    defer _ = sys.close(root_fd);
    const slices = alloc.alloc([]const u8, nfiles) catch return -@as(i32, @intFromEnum(posix.E.NOMEM));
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
    try testing.expectEqual(@as(i64, -@as(i32, @intFromEnum(posix.E.LOOP))), hashFiles(tmp.dir.fd, &.{"link"}, &.{11}, 16, 1, &out));
    const via_dir = hashFiles(tmp.dir.fd, &.{"dirlink/file"}, &.{11}, 16, 1, &out);
    try testing.expect(via_dir == -@as(i32, @intFromEnum(posix.E.NOTDIR)) or via_dir == -@as(i32, @intFromEnum(posix.E.LOOP)));
    try testing.expectEqual(@as(i64, E_NOTREG), hashFiles(tmp.dir.fd, &.{"real"}, &.{11}, 16, 1, &out));
    try testing.expectEqual(@as(i64, E_SHORT), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{12}, 16, 1, &out));
    try testing.expectEqual(@as(i64, E_SHORT), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{10}, 16, 1, &out));
    try testing.expectEqual(@as(i64, -@as(i32, @intFromEnum(posix.E.NOENT))), hashFiles(tmp.dir.fd, &.{ "real/file", "missing" }, &.{ 11, 1 }, 16, 1, &out));
    try testing.expectEqual(@as(i64, E_BOUNDS), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{11}, 0, 1, &out));
    try testing.expectEqual(@as(i64, 0), hashFiles(tmp.dir.fd, &.{"real/file"}, &.{0}, 16, 1, &out));
    const huge = std.math.maxInt(u64);
    try testing.expectEqual(@as(i64, E_BOUNDS), hashFiles(tmp.dir.fd, &.{ "real/file", "real/file" }, &.{ huge, 2 }, 16, 1, &out));
}
