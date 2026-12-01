//! RC4 for BitTorrent MSE/PE (BEP 8-era "Message Stream Encryption").
//!
//! MSE is the only user; it discards the first 1024 keystream bytes. RC4 is
//! obsolete as cryptography. MSE uses it for obfuscation, so this must match
//! peers byte for byte rather than be "secure".
const std = @import("std");

const alloc = std.heap.c_allocator;

/// State words are u32 (as OpenSSL's RC4_INT on x86): byte-wide state
/// stores stall the next load on the critical path. Indices are kept as
/// masked usize values (no 8-bit partial registers).
pub const Rc4 = struct {
    s: [256]u32,
    i: usize = 0,
    j: usize = 0,

    pub fn init(key: []const u8) Rc4 {
        var self = Rc4{ .s = undefined };
        for (&self.s, 0..) |*b, n| b.* = @intCast(n);
        var j: usize = 0;
        for (0..256) |n| {
            j = (j + self.s[n] + key[n % key.len]) & 0xff;
            std.mem.swap(u32, &self.s[n], &self.s[j]);
        }
        return self;
    }

    inline fn next(self: *Rc4, i: *usize, j: *usize) u64 {
        const s = &self.s;
        i.* = (i.* + 1) & 0xff;
        const si = s[i.*];
        j.* = (j.* + si) & 0xff;
        const sj = s[j.*];
        s[i.*] = sj;
        s[j.*] = si;
        return s[(si + sj) & 0xff] & 0xff;
    }

    /// out[k] = in[k] ^ keystream; `in` and `out` may be the same buffer.
    /// Eight keystream bytes are gathered into one word, so input and output
    /// take one 8-byte load and store instead of eight byte-wide ones.
    pub fn crypt(self: *Rc4, in: []const u8, out: []u8) void {
        std.debug.assert(out.len >= in.len);
        var i = self.i;
        var j = self.j;
        var k: usize = 0;
        while (k + 8 <= in.len) : (k += 8) {
            var ks: u64 = 0;
            inline for (0..8) |b| ks |= self.next(&i, &j) << (8 * b);
            const w: u64 = @bitCast(in[k..][0..8].*);
            out[k..][0..8].* = @bitCast(w ^ ks);
        }
        while (k < in.len) : (k += 1) out[k] = in[k] ^ @as(u8, @truncate(self.next(&i, &j)));
        self.i = i;
        self.j = j;
    }

    pub fn discard(self: *Rc4, n: usize) void {
        var scratch: [256]u8 = @splat(0);
        var left = n;
        while (left > 0) {
            const take = @min(left, scratch.len);
            self.crypt(scratch[0..take], scratch[0..take]);
            left -= take;
        }
    }
};

pub fn create(key: []const u8, drop: usize) ?*Rc4 {
    if (key.len == 0) return null;
    const self = alloc.create(Rc4) catch return null;
    self.* = Rc4.init(key);
    self.discard(drop);
    return self;
}

pub fn clone(self: *const Rc4) ?*Rc4 {
    const copy = alloc.create(Rc4) catch return null;
    copy.* = self.*;
    return copy;
}

pub fn destroy(self: *Rc4) void {
    alloc.destroy(self);
}

test "RFC 6229 vectors (40-bit key 0102030405)" {
    var r = Rc4.init(&.{ 1, 2, 3, 4, 5 });
    var buf: [16]u8 = @splat(0);
    r.crypt(&buf, &buf);
    try std.testing.expectEqualSlices(u8, &.{ 0xb2, 0x39, 0x63, 0x05, 0xf0, 0x3d, 0xc0, 0x27, 0xcc, 0xc3, 0x52, 0x4a, 0x0a, 0x11, 0x18, 0xa8 }, &buf);
    var r2 = Rc4.init(&.{ 1, 2, 3, 4, 5 });
    r2.discard(1536);
    buf = @splat(0);
    r2.crypt(&buf, &buf);
    try std.testing.expectEqualSlices(u8, &.{ 0xd8, 0x72, 0x9d, 0xb4, 0x18, 0x82, 0x25, 0x9b, 0xee, 0x4f, 0x82, 0x53, 0x25, 0xf5, 0xa1, 0x30 }, &buf);
}

test "kernel matches a byte-at-a-time reference at every length" {
    var data: [300]u8 = undefined;
    for (&data, 0..) |*x, n| x.* = @truncate(n *% 31 +% 5);
    for (0..data.len) |len| {
        var fast = Rc4.init("reference key");
        var ref = Rc4.init("reference key");
        var got: [300]u8 = undefined;
        fast.crypt(data[0..len], got[0..len]);
        // Plain RC4 (RFC 6229 algorithm), one byte at a time.
        var i: usize = 0;
        var j: usize = 0;
        for (data[0..len], 0..) |x, n| {
            i = (i + 1) & 0xff;
            j = (j + ref.s[i]) & 0xff;
            std.mem.swap(u32, &ref.s[i], &ref.s[j]);
            try std.testing.expectEqual(x ^ @as(u8, @truncate(ref.s[(ref.s[i] + ref.s[j]) & 0xff])), got[n]);
        }
        try std.testing.expectEqual(i, fast.i);
        try std.testing.expectEqual(j, fast.j);
    }
}

test "chunking and clone do not change the stream" {
    var a = Rc4.init("mse key");
    var b = Rc4.init("mse key");
    var whole: [1000]u8 = undefined;
    for (&whole, 0..) |*x, n| x.* = @truncate(n * 7);
    var split = whole;
    a.crypt(&whole, &whole);
    b.crypt(split[0..3], split[0..3]);
    var c = b; // clone mid-stream
    b.crypt(split[3..], split[3..]);
    try std.testing.expectEqualSlices(u8, &whole, &split);
    var tail: [997]u8 = undefined;
    for (&tail, 3..) |*x, n| x.* = @truncate(n * 7);
    c.crypt(&tail, &tail);
    try std.testing.expectEqualSlices(u8, whole[3..], &tail);
}
