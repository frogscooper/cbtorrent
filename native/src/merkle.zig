//! BEP 52 SHA-256 Merkle hashing and piece verification for v2-only torrents.
//!
//! Matches `cbtorrent/metainfo.py` (`_file_root`, `_piece_root`, and
//! `Torrent.matches_piece`) bit-for-bit:
//! - Leaf blocks are 16 KiB (`BLOCK_SIZE`) SHA-256 digests.
//! - Single-piece files (`file_length <= piece_length`) pad leaf hashes with
//!   all-zero 32-byte hashes only to the next power of two >= chunk count
//!   (an empty slice produces 32 zero bytes).
//! - Multi-piece files (`file_length > piece_length`) always form a tree of
//!   `piece_length / BLOCK_SIZE` leaves, zero-padding leaves past `data.len`.
//! - Zero-hash sibling pairs are still hashed with SHA-256 at every internal
//!   level, exactly matching `merkle_levels` / `_merkle_root`.
const std = @import("std");
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const BLOCK_SIZE: usize = 16 * 1024;
pub const HASH_SIZE: usize = 32;

/// Supports piece lengths up to 2^32 * 16 KiB (64 TiB) with zero heap allocation.
const MAX_HEIGHT: usize = 32;
const ZERO_LEAF: [HASH_SIZE]u8 = @splat(0);

inline fn hashPair(left: *const [HASH_SIZE]u8, right: *const [HASH_SIZE]u8, out: *[HASH_SIZE]u8) void {
    var h = Sha256.init(.{});
    h.update(left);
    h.update(right);
    h.final(out);
}

pub fn validPieceLength(piece_length: u64) bool {
    if (piece_length < BLOCK_SIZE) return false;
    if ((piece_length & (piece_length - 1)) != 0) return false;
    return (piece_length / BLOCK_SIZE) <= (@as(u64, 1) << MAX_HEIGHT);
}

/// Compute the BEP 52 SHA-256 Merkle root for one piece into `out`.
///
/// Returns `false` when `piece_length` is not a power of two >= 16 KiB (or
/// exceeds the supported height) or when `data.len > piece_length`.
pub fn pieceRoot(
    data: []const u8,
    piece_length: u64,
    single_piece_file: bool,
    out: *[HASH_SIZE]u8,
) bool {
    if (!validPieceLength(piece_length)) return false;
    if (data.len > piece_length) return false;

    if (data.len == 0) {
        if (single_piece_file) {
            out.* = ZERO_LEAF;
            return true;
        }
        const n_leaves = piece_length / BLOCK_SIZE;
        const height: usize = @ctz(n_leaves);
        var z = ZERO_LEAF;
        for (0..height) |_| hashPair(&z, &z, &z);
        out.* = z;
        return true;
    }

    const n_chunks: u64 = (@as(u64, data.len) + BLOCK_SIZE - 1) / BLOCK_SIZE;
    const n_leaves: u64 = if (single_piece_file)
        std.math.ceilPowerOfTwoAssert(u64, n_chunks)
    else
        piece_length / BLOCK_SIZE;
    const height: usize = @ctz(n_leaves);

    // Binary carry-stack folds complete subtrees on the fly in O(height) space.
    var stack: [MAX_HEIGHT + 1][HASH_SIZE]u8 = undefined;
    var off: usize = 0;
    var idx: u64 = 0;
    while (off < data.len) {
        const end = @min(off + BLOCK_SIZE, data.len);
        var cur: [HASH_SIZE]u8 = undefined;
        Sha256.hash(data[off..end], &cur, .{});
        var lvl: usize = 0;
        var c = idx;
        while ((c & 1) == 1) : (lvl += 1) {
            hashPair(&stack[lvl], &cur, &cur);
            c >>= 1;
        }
        stack[lvl] = cur;
        idx += 1;
        off = end;
    }

    const start_lvl: usize = @ctz(n_chunks);
    var cur = stack[start_lvl];
    if (start_lvl < height) {
        var z = ZERO_LEAF;
        for (0..start_lvl) |_| hashPair(&z, &z, &z);
        // At start_lvl, cur is always a left child; pair with the zero subtree.
        hashPair(&cur, &z, &cur);
        if (start_lvl + 1 < height) hashPair(&z, &z, &z);
        var lvl: usize = start_lvl + 1;
        while (lvl < height) : (lvl += 1) {
            if (((n_chunks >> @intCast(lvl)) & 1) == 1) {
                hashPair(&stack[lvl], &cur, &cur);
            } else {
                hashPair(&cur, &z, &cur);
            }
            if (lvl + 1 < height) hashPair(&z, &z, &z);
        }
    }
    out.* = cur;
    return true;
}

/// True when `data` hashes to the expected 32-byte BEP 52 Merkle root.
pub fn verifyPiece(
    data: []const u8,
    piece_length: u64,
    single_piece_file: bool,
    expected: *const [HASH_SIZE]u8,
) bool {
    var root: [HASH_SIZE]u8 = undefined;
    if (!pieceRoot(data, piece_length, single_piece_file, &root)) return false;
    return std.mem.eql(u8, &root, expected);
}

// ------------------------------------------------------------------ tests

const testing = std.testing;

/// Straightforward level-by-level reference implementation matching metainfo.py.
fn refPieceRoot(
    allocator: std.mem.Allocator,
    data: []const u8,
    piece_length: usize,
    single_piece_file: bool,
) ![HASH_SIZE]u8 {
    if (data.len == 0 and single_piece_file) return ZERO_LEAF;
    const n_chunks = (data.len + BLOCK_SIZE - 1) / BLOCK_SIZE;
    const n_leaves: usize = if (single_piece_file)
        std.math.ceilPowerOfTwoAssert(usize, @max(1, n_chunks))
    else
        piece_length / BLOCK_SIZE;

    var level = try allocator.alloc([HASH_SIZE]u8, n_leaves);
    defer allocator.free(level);
    for (0..n_leaves) |i| {
        const start = i * BLOCK_SIZE;
        if (start < data.len) {
            const end = @min(start + BLOCK_SIZE, data.len);
            Sha256.hash(data[start..end], &level[i], .{});
        } else {
            level[i] = ZERO_LEAF;
        }
    }
    var n = n_leaves;
    while (n > 1) {
        const half = n / 2;
        for (0..half) |i| {
            hashPair(&level[2 * i], &level[2 * i + 1], &level[i]);
        }
        n = half;
    }
    return level[0];
}

test "merkle rejects invalid piece lengths and oversized slices" {
    var out: [HASH_SIZE]u8 = undefined;
    var buf: [BLOCK_SIZE + 1]u8 = @splat(0x42);
    try testing.expect(!pieceRoot(buf[0..1], 0, false, &out));
    try testing.expect(!pieceRoot(buf[0..1], 8192, false, &out));
    try testing.expect(!pieceRoot(buf[0..1], 24576, false, &out));
    try testing.expect(!pieceRoot(&buf, BLOCK_SIZE, false, &out));
    try testing.expect(!pieceRoot(&buf, BLOCK_SIZE, true, &out));
}

test "merkle matches reference for single-piece and multi-piece files across sizes" {
    const allocator = testing.allocator;
    const max_piece = 256 * 1024;
    const data = try allocator.alloc(u8, max_piece);
    defer allocator.free(data);
    for (data, 0..) |*b, i| {
        b.* = @truncate((i * 131 + 17) ^ (i >> 7));
    }

    const piece_lengths = [_]usize{ 16 * 1024, 32 * 1024, 64 * 1024, 128 * 1024, 256 * 1024 };
    const sample_lens = [_]usize{
        0,
        1,
        100,
        BLOCK_SIZE - 1,
        BLOCK_SIZE,
        BLOCK_SIZE + 1,
        2 * BLOCK_SIZE - 13,
        2 * BLOCK_SIZE,
        2 * BLOCK_SIZE + 1,
        3 * BLOCK_SIZE,
        3 * BLOCK_SIZE + 777,
        4 * BLOCK_SIZE,
        5 * BLOCK_SIZE + 19,
        6 * BLOCK_SIZE,
        7 * BLOCK_SIZE + 5,
        8 * BLOCK_SIZE,
        9 * BLOCK_SIZE + 3,
        13 * BLOCK_SIZE + 99,
        16 * BLOCK_SIZE,
    };

    for (piece_lengths) |pl| {
        for (sample_lens) |len| {
            if (len > pl) continue;
            for ([_]bool{ true, false }) |single| {
                const slice = data[0..len];
                const expected = try refPieceRoot(allocator, slice, pl, single);
                var got: [HASH_SIZE]u8 = undefined;
                try testing.expect(pieceRoot(slice, pl, single, &got));
                try testing.expectEqualSlices(u8, &expected, &got);
                try testing.expect(verifyPiece(slice, pl, single, &expected));

                // Corrupt expected root must fail verification.
                var bad_hash = expected;
                bad_hash[len % HASH_SIZE] ^= 0x01;
                try testing.expect(!verifyPiece(slice, pl, single, &bad_hash));
            }
        }
    }
}

test "merkle distinguishes single-piece file root from multi-piece partial root" {
    const allocator = testing.allocator;
    const pl: usize = 64 * 1024; // 4 leaves
    var data: [1000]u8 = undefined;
    for (&data, 0..) |*b, i| b.* = @truncate(i * 29 + 3);

    var single_root: [HASH_SIZE]u8 = undefined;
    var multi_root: [HASH_SIZE]u8 = undefined;
    try testing.expect(pieceRoot(&data, pl, true, &single_root));
    try testing.expect(pieceRoot(&data, pl, false, &multi_root));

    // Single-piece 1000-byte file has 1 leaf -> direct SHA-256 of the data.
    var direct: [HASH_SIZE]u8 = undefined;
    Sha256.hash(&data, &direct, .{});
    try testing.expectEqualSlices(u8, &direct, &single_root);

    // Multi-piece partial trailing piece pads to 4 leaves -> distinct root.
    const ref_multi = try refPieceRoot(allocator, &data, pl, false);
    try testing.expectEqualSlices(u8, &ref_multi, &multi_root);
    try testing.expect(!std.mem.eql(u8, &single_root, &multi_root));
    try testing.expect(!verifyPiece(&data, pl, false, &single_root));
    try testing.expect(!verifyPiece(&data, pl, true, &multi_root));

    // Flipping one byte in data fails verification.
    data[500] ^= 0x80;
    try testing.expect(!verifyPiece(&data, pl, true, &single_root));
    try testing.expect(!verifyPiece(&data, pl, false, &multi_root));
}
