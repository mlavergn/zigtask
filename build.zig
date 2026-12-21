const std = @import("std");
const log = std.log.scoped(.zigtask_build);
const builtin = @import("builtin");

const zon = @import("build.zig.zon");
const zigbuildx = @import("zigbuildx");

/// The oldest macOS the builds run on, and the lowest `-Dmacos-min` accepts;
/// a full semantic version, so `std.SemanticVersion.parse` reads it.
const macos_min = "26.0.0";

/// The names, paths and options every part of the build graph shares.
const Config = struct {
    const Self = @This();

    /// The package name, from `build.zig.zon`: also the library module's
    /// import name and the library's.
    name: []const u8,
    /// The resolved target, with the macOS floor applied.
    target: std.Build.ResolvedTarget,
    /// The optimize mode.
    optimize: std.lang.Optimize,

    /// Fails the build when the target is macOS with a floor below `macos_min`,
    /// whether `-Dmacos-min` or `-Dtarget`'s own version set it.
    ///
    /// - `self`: the build's configuration.
    /// - Returns: nothing when the floor holds; `error.MacosMinTooLow` otherwise.
    fn checkMacosFloor(self: *const Self) !void {
        if (self.target.result.os.tag != .macos) return;
        const floor = try std.SemanticVersion.parse(macos_min);
        const min = self.target.result.os.version_range.semver.min;
        if (min.order(floor) == .lt) {
            log.err("macOS {f} is below the {s} floor; raise -Dmacos-min, or give -Dtarget a version (aarch64-macos.{s})", .{ min, macos_min, macos_min });
            return error.MacosMinTooLow;
        }
    }

    /// Declares the benchmark (`bench`, always ReleaseFast, on its own
    /// optimized copy of the library) and compiles its module's tests into
    /// `test`. The root build alone calls it, so a package taking the library
    /// builds no executable (ZIGSTYLE B.4.e).
    ///
    /// - `self`: the build's configuration.
    /// - `b`: the build graph.
    /// - `module`: the library module, for the benchmark's tests.
    /// - `tests_step`: the `test` step its tests join.
    fn addBench(self: *const Self, b: *std.Build, module: *std.Build.Module, tests_step: *std.Build.Step) void {
        const bench_lib = b.createModule(.{
            .root_source_file = b.path("src/module.zig"),
            .target = self.target,
            .optimize = .ReleaseFast,
        });
        const bench_module = b.createModule(.{
            .root_source_file = b.path("bench/main.zig"),
            .target = self.target,
            .optimize = .ReleaseFast,
            .imports = &.{.{ .name = self.name, .module = bench_lib }},
        });
        const bench = b.addExecutable(.{
            .name = b.fmt("{s}-bench", .{self.name}),
            .root_module = bench_module,
        });
        const bench_run = b.addRunArtifact(bench);
        // Timings are never cached.
        bench_run.has_side_effects = true;
        const bench_step = b.step("bench", "Time the queue: contention, tasks, idle passes, forgets, waits (ReleaseFast)");
        bench_step.dependOn(&bench_run.step);

        const bench_tests_module = b.createModule(.{
            .root_source_file = b.path("bench/module.zig"),
            .target = self.target,
            .optimize = self.optimize,
            .imports = &.{.{ .name = self.name, .module = module }},
        });
        const bench_tests_run = b.addRunArtifact(b.addTest(.{ .root_module = bench_tests_module }));
        bench_tests_run.has_side_effects = true;
        tests_step.dependOn(&bench_tests_run.step);
    }
};

/// Declares the zigtask library: the `zigtask` module, the static library
/// (`lib`), the unit tests (`test`, filtered by `-Dtest-filter`) and the docs
/// (`docs`, `docs-serve`); the root build alone adds the benchmark (`bench`).
/// A package taking it builds no executable and fetches nothing else (ZIGSTYLE B.4.e).
///
/// - `b`: the build graph the steps and options are registered on.
/// - Returns: nothing on success; propagates errors from option parsing, the
///   macOS floor check, and macOS SDK resolution.
pub fn build(b: *std.Build) !void {
    // Pre-flight: ensure any local dependencies are cloned; the root build only.
    if (b.isRoot()) zigbuildx.Deps.cloneMissing(b, zon);

    const cfg = Config{
        .name = @tagName(zon.name),
        // `-Dtarget`, plus `-Dmacos-min`: the floor the library is built for.
        .target = try zigbuildx.Xcode.standardTargetOptions(b, macos_min),
        .optimize = b.standardOptimizeOption(.{}),
    };
    try cfg.checkMacosFloor();

    // Each test binary runs only the tests whose names contain this text.
    const test_filter = b.option([]const u8, "test-filter", "Run unit tests that match filter");
    const test_filters: []const []const u8 = if (test_filter) |filter| b.dupeStrings(&.{filter}) else &.{};

    // -------------------------------------------------------------------------
    // Module

    const module = b.addModule(cfg.name, .{
        .root_source_file = b.path("src/module.zig"),
        .target = cfg.target,
        .optimize = cfg.optimize,
    });

    // -------------------------------------------------------------------------
    // Lib

    const lib = b.addLibrary(.{ .name = cfg.name, .root_module = module, .linkage = .static });

    // The macOS SDK, resolved once for both libraries, for a macOS target only:
    // the module is the one consumers import, so its framework path reaches
    // their link too, where a macOS SDK ahead of a tvOS or iOS one leaves every
    // framework symbol unresolved.
    var xcode: ?zigbuildx.Xcode = if (builtin.os.tag == .macos and cfg.target.result.os.tag == .macos) try zigbuildx.Xcode.init(b) else null;
    if (xcode) |*sdk| {
        try sdk.resolve();
        sdk.addFrameworkPath(lib.root_module);
    }

    const lib_install = b.addInstallArtifact(lib, .{});
    const lib_step = b.step("lib", "Build static library");
    lib_step.dependOn(&lib_install.step);
    b.getInstallStep().dependOn(&lib_install.step);

    // -------------------------------------------------------------------------
    // Tests

    const tests_step = b.step("test", "Run unit tests");
    const tests = b.addTest(.{ .root_module = module, .filters = test_filters });
    const tests_run = b.addRunArtifact(tests);
    // force tests to run on every test run
    tests_run.has_side_effects = true;
    tests_step.dependOn(&tests_run.step);

    // -------------------------------------------------------------------------
    // Bench: the root build only.

    if (b.isRoot()) cfg.addBench(b, module, tests_step);

    // -------------------------------------------------------------------------
    // Docs

    // Autodoc roots a module at `root.zig`; ZIGSTYLE names the barrel
    // `module.zig`, so docs build from a sibling `root.zig` re-exporting it.
    const docs_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = cfg.target,
        .optimize = cfg.optimize,
    });
    const docs_lib = b.addLibrary(.{
        .name = cfg.name,
        .root_module = docs_mod,
        .linkage = .static,
    });
    if (xcode) |*sdk| sdk.addFrameworkPath(docs_lib.root_module);

    const docs = b.addInstallDirectory(.{
        .source_dir = docs_lib.getEmittedDocs(),
        .install_dir = .prefix,
        .install_subdir = "docs",
    });
    const docs_step = b.step("docs", "Generate documentation");
    docs_step.dependOn(&docs.step);

    // Serves the site on a free loopback port and opens the browser; no python3.
    const docs_serve_step = b.step("docs-serve", "Serve the documentation until interrupted");
    docs_serve_step.dependOn(zigbuildx.Docs.addServe(b, docs_lib.getEmittedDocs(), 0));
}
