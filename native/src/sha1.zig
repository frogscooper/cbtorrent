//! SHA-1 with a runtime-selected SHA-NI kernel, portable fallback, and
//! zero-copy streaming helpers (updateBlocks + finish) for incremental
//! piece verification as 16 KiB blocks arrive.
const std = @import("std");
const builtin = @import("builtin");

const has_ni_object = builtin.cpu.arch == .x86_64;

extern fn cb_sha1_ni_blocks(state: *[5]u32, data: [*]const u8, nblocks: usize) callconv(.c) void;

pub const IV: [5]u32 = .{ 0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0 };

/// 0 = undetected, 1 = SHA-NI, 2 = portable.
var mode = std.atomic.Value(u8).init(0);

fn cpuid(leaf: u32, sub: u32) [4]u32 {
    var a: u32 = undefined;
    var b: u32 = undefined;
    var c: u32 = undefined;
    var d: u32 = undefined;
    asm volatile ("cpuid"
        : [a] "={eax}" (a),
          [b] "={ebx}" (b),
          [c] "={ecx}" (c),
          [d] "={edx}" (d),
        : [leaf] "{eax}" (leaf),
          [sub] "{ecx}" (sub),
    );
    return .{ a, b, c, d };
}

fn detect() bool {
    if (comptime !has_ni_object) return false;
    if (cpuid(0, 0)[0] < 7) return false;
    const ecx1 = cpuid(1, 0)[2];
    const ebx7 = cpuid(7, 0)[1];
    const ssse3 = (ecx1 >> 9) & 1 == 1;
    const sse41 = (ecx1 >> 19) & 1 == 1;
    const sha = (ebx7 >> 29) & 1 == 1;
    return ssse3 and sse41 and sha;
}

pub fn accelerated() bool {
    var m = mode.load(.monotonic);
    if (m == 0) {
        m = if (detect()) 1 else 2;
        mode.store(m, .monotonic);
    }
    return m == 1;
}

/// Force the portable path (tests), or re-enable detection.
pub fn forcePortable(on: bool) void {
    mode.store(if (on) 2 else 0, .monotonic);
}

fn compressPortableBlocks(st: *[5]u32, data: [*]const u8, nblocks: usize) void {
    var w: [80]u32 = undefined;
    for (0..nblocks) |blk| {
        const chunk = data[blk * 64 ..][0..64];
        for (0..16) |i| {
            w[i] = std.mem.readInt(u32, chunk[i * 4 ..][0..4], .big);
        }
        for (16..80) |i| {
            w[i] = std.math.rotl(u32, w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
        }
        var a = st[0];
        var b = st[1];
        var c = st[2];
        var d = st[3];
        var e = st[4];
        for (0..80) |i| {
            var f: u32 = undefined;
            var k: u32 = undefined;
            if (i < 20) {
                f = (b & c) | ((~b) & d);
                k = 0x5A827999;
            } else if (i < 40) {
                f = b ^ c ^ d;
                k = 0x6ED9EBA1;
            } else if (i < 60) {
                f = (b & c) | (b & d) | (c & d);
                k = 0x8F1BBCDC;
            } else {
                f = b ^ c ^ d;
                k = 0xCA62C1D6;
            }
            const temp = std.math.rotl(u32, a, 5) +% f +% e +% k +% w[i];
            e = d;
            d = c;
            c = std.math.rotl(u32, b, 30);
            b = a;
            a = temp;
        }
        st[0] +%= a;
        st[1] +%= b;
        st[2] +%= c;
        st[3] +%= d;
        st[4] +%= e;
    }
}

/// Hash `data` whose length is an exact multiple of 64 bytes into `st`.
pub fn updateBlocks(st: *[5]u32, data: []const u8) void {
    const full = data.len / 64;
    if (full == 0) return;
    if (comptime has_ni_object) {
        if (accelerated()) {
            cb_sha1_ni_blocks(st, data.ptr, full);
            return;
        }
    }
    compressPortableBlocks(st, data.ptr, full);
}

/// Hash the final chunk `last` (any length) and finalize SHA-1 for `total_len` bytes.
pub fn finish(st_in: *const [5]u32, last: []const u8, total_len: u64, out: *[20]u8) void {
    var st = st_in.*;
    const full = last.len / 64;
    if (full > 0) updateBlocks(&st, last[0 .. full * 64]);
    var tail: [128]u8 = @splat(0);
    const rem = last.len - full * 64;
    @memcpy(tail[0..rem], last[full * 64 ..]);
    tail[rem] = 0x80;
    const tail_len: usize = if (rem < 56) 64 else 128;
    std.mem.writeInt(u64, tail[tail_len - 8 ..][0..8], total_len *% 8, .big);
    updateBlocks(&st, tail[0..tail_len]);
    for (0..5) |i| std.mem.writeInt(u32, out[i * 4 ..][0..4], st[i], .big);
}

pub fn hash(data: []const u8, out: *[20]u8) void {
    if (comptime has_ni_object) {
        if (accelerated()) return hashNi(data, out);
    }
    std.crypto.hash.Sha1.hash(data, out, .{});
}

fn hashNi(data: []const u8, out: *[20]u8) void {
    var st = IV;
    const full = data.len / 64;
    if (full > 0) cb_sha1_ni_blocks(&st, data.ptr, full);
    var tail: [128]u8 = @splat(0);
    const rem = data.len - full * 64;
    @memcpy(tail[0..rem], data[full * 64 ..]);
    tail[rem] = 0x80;
    const tail_len: usize = if (rem < 56) 64 else 128;
    std.mem.writeInt(u64, tail[tail_len - 8 ..][0..8], @as(u64, data.len) *% 8, .big);
    cb_sha1_ni_blocks(&st, &tail, tail_len / 64);
    for (0..5) |i| std.mem.writeInt(u32, out[i * 4 ..][0..4], st[i], .big);
}

test "sha1 matches std for all tail lengths, both kernels" {
    var buf: [1200]u8 = undefined;
    for (&buf, 0..) |*b, i| b.* = @truncate(i *% 131 +% 7);
    for ([_]bool{ false, true }) |portable| {
        forcePortable(portable);
        for (0..buf.len) |n| {
            var want: [20]u8 = undefined;
            var got: [20]u8 = undefined;
            std.crypto.hash.Sha1.hash(buf[0..n], &want, .{});
            hash(buf[0..n], &got);
            try std.testing.expectEqualSlices(u8, &want, &got);
        }
    }
    forcePortable(false);
}

test "streaming sha1 matches one-shot across block boundaries, both kernels" {
    var buf: [3 * 16384 + 317]u8 = undefined;
    for (&buf, 0..) |*b, i| b.* = @truncate(i *% 73 +% 19);
    var want: [20]u8 = undefined;
    std.crypto.hash.Sha1.hash(&buf, &want, .{});
    for ([_]bool{ false, true }) |portable| {
        forcePortable(portable);
        var st = IV;
        updateBlocks(&st, buf[0..16384]);
        updateBlocks(&st, buf[16384 .. 2 * 16384]);
        updateBlocks(&st, buf[2 * 16384 .. 3 * 16384]);
        var got: [20]u8 = undefined;
        finish(&st, buf[3 * 16384 ..], buf.len, &got);
        try std.testing.expectEqualSlices(u8, &want, &got);
    }
    forcePortable(false);
}
