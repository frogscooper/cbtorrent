//! SHA-1 block compression with Intel SHA extensions.
//!
//! Compiled as its own object with `+sha,+ssse3,+sse4_1`. Callers must check
//! CPUID first (see sha1.zig); nothing else in the library uses these features.
const std = @import("std");

const V = @Vector(4, u32);

inline fn rnds4(abcd: V, e: V, comptime f: u2) V {
    return asm ("sha1rnds4 $" ++ ([_][]const u8{ "0", "1", "2", "3" })[f] ++ ", %[e], %[abcd]"
        : [abcd] "=x" (-> V),
        : [_] "0" (abcd),
          [e] "x" (e),
    );
}

inline fn nexte(e: V, m: V) V {
    return asm ("sha1nexte %[m], %[e]"
        : [e] "=x" (-> V),
        : [_] "0" (e),
          [m] "x" (m),
    );
}

inline fn msg1(a: V, b: V) V {
    return asm ("sha1msg1 %[b], %[a]"
        : [a] "=x" (-> V),
        : [_] "0" (a),
          [b] "x" (b),
    );
}

inline fn msg2(a: V, b: V) V {
    return asm ("sha1msg2 %[b], %[a]"
        : [a] "=x" (-> V),
        : [_] "0" (a),
          [b] "x" (b),
    );
}

/// Four big-endian message words with lane order reversed (lane 3 = W0).
inline fn load(p: [*]const u8) V {
    return V{
        std.mem.readInt(u32, p[12..16], .big),
        std.mem.readInt(u32, p[8..12], .big),
        std.mem.readInt(u32, p[4..8], .big),
        std.mem.readInt(u32, p[0..4], .big),
    };
}

/// Compress `nblocks` 64-byte blocks into `state` (a, b, c, d, e).
export fn cb_sha1_ni_blocks(state: *[5]u32, data: [*]const u8, nblocks: usize) callconv(.c) void {
    var abcd = V{ state[3], state[2], state[1], state[0] };
    var e0 = V{ 0, 0, 0, state[4] };
    var p = data;
    var n = nblocks;
    while (n > 0) : ({
        n -= 1;
        p += 64;
    }) {
        const abcd_save = abcd;
        const e0_save = e0;
        var m = [4]V{ load(p), load(p + 16), load(p + 32), load(p + 48) };
        var e1: V = abcd;

        // Rounds 0-3 add W0..W3 to E directly.
        e0 +%= m[0];
        abcd = rnds4(abcd, e0, 0);

        // Rounds 4-79: msg1 at group g feeds group g+3, the xor feeds g+2,
        // and msg2 finalises group g+1.
        inline for (1..20) |g| {
            const cur = m[g % 4];
            if (g % 2 == 1) {
                e1 = nexte(e1, cur);
                e0 = abcd;
            } else {
                e0 = nexte(e0, cur);
                e1 = abcd;
            }
            if (g >= 3 and g <= 18) m[(g + 1) % 4] = msg2(m[(g + 1) % 4], cur);
            abcd = if (g % 2 == 1) rnds4(abcd, e1, g / 5) else rnds4(abcd, e0, g / 5);
            if (g >= 1 and g <= 16) m[(g + 3) % 4] = msg1(m[(g + 3) % 4], cur);
            if (g >= 2 and g <= 17) m[(g + 2) % 4] ^= cur;
        }

        e0 = nexte(e0, e0_save);
        abcd +%= abcd_save;
    }
    state.* = .{ abcd[3], abcd[2], abcd[1], abcd[0], e0[3] };
}
