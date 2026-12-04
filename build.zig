//! Builds libcbcore, the native data plane loaded by `cbtorrent/native.py`.
//!
//!   zig build -Doptimize=ReleaseFast   # library in zig-out/lib
//!   zig build test                 # Zig unit tests
//!   python -m cbtorrent.native build   # build and copy into cbtorrent/_native/
//!
//! The SHA-NI SHA-1 kernel is compiled as a separate object with the x86 `sha`
//! feature enabled and is only called after a runtime CPUID check, so the
//! library still runs on CPUs without SHA extensions.
const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const mod = coreModule(b, target, optimize, "native/src/root.zig");
    const lib = b.addLibrary(.{ .linkage = .dynamic, .name = "cbcore", .root_module = mod });
    b.installArtifact(lib);

    // Test executables link crt1.o. On Linux, use Zig's bundled glibc rather
    // than the host's: newer host startup objects carry .sframe relocations
    // that Zig 0.15's linker rejects. The shared library is unaffected.
    var test_target = target;
    if (target.query.isNative() and target.result.os.tag == .linux) {
        test_target = b.resolveTargetQuery(.{
            .cpu_arch = target.result.cpu.arch,
            .os_tag = .linux,
            .abi = .gnu,
        });
    }
    const tests = b.addTest(.{ .root_module = coreModule(b, test_target, optimize, "native/src/root.zig") });
    const run_tests = b.addRunArtifact(tests);
    b.step("test", "Run native unit tests").dependOn(&run_tests.step);
}

fn coreModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    root: []const u8,
) *std.Build.Module {
    const mod = b.createModule(.{
        .root_source_file = b.path(root),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .pic = true,
    });
    if (target.result.os.tag == .windows) {
        mod.linkSystemLibrary("ws2_32", .{});
    }
    if (target.result.cpu.arch == .x86_64) {
        var query = target.query;
        const x86 = std.Target.x86.Feature;
        query.cpu_features_add.addFeature(@intFromEnum(x86.sha));
        query.cpu_features_add.addFeature(@intFromEnum(x86.ssse3));
        query.cpu_features_add.addFeature(@intFromEnum(x86.sse4_1));
        const ni = b.addObject(.{
            .name = "sha1_ni",
            .root_module = b.createModule(.{
                .root_source_file = b.path("native/src/sha1_ni.zig"),
                .target = b.resolveTargetQuery(query),
                .optimize = optimize,
                .pic = true,
            }),
        });
        mod.addObject(ni);
    }
    return mod;
}
