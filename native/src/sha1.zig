//! SHA-1 with a runtime-selected SHA-NI kernel and a portable fallback.
const std = @import("std");
const builtin = @import("builtin");

const has_ni_object = builtin.cpu.arch == .x86_64;

extern fn cb_sha1_ni_blocks(state: *[5]u32, data: [*]const u8, nblocks: usize) callconv(.c) void;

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

pub fn hash(data: []const u8, out: *[20]u8) void {
    if (comptime has_ni_object) {
        if (accelerated()) return hashNi(data, out);
    }
    std.crypto.hash.Sha1.hash(data, out, .{});
}

fn hashNi(data: []const u8, out: *[20]u8) void {
    var st = [5]u32{ 0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0 };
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
