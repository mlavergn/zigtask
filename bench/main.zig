//! zigtask-bench (`zig build bench`, `make bench`): times zigtask's queue
//! under contention, tasks started and handed back, idle passes, owners
//! forgotten and waits, and prints a line for each. Always built ReleaseFast.

const std = @import("std");
const log = std.log.scoped(.zigtask_bench);
const mod = @import("module.zig");

/// Logs at info and above: the benchmark reports through its output, not debug traces.
pub const std_options: std.Options = .{ .log_level = .info };

/// Runs the benchmark, printing to stdout.
///
/// - `init`: runtime-supplied process state.
/// - Returns: nothing; a thread's spawn error, or the output's.
pub fn main(init: std.process.Init) !void {
    log.debug("{s}:{d} :: {s}", .{ @src().file, @src().line, @src().fn_name });
    var stdout_buffer: [4096]u8 = undefined;
    var stdout_writer = std.Io.File.Writer.init(std.Io.File.stdout(), init.io, &stdout_buffer);
    const out = &stdout_writer.interface;
    defer out.flush() catch |err| log.warn("flushing the output failed [{t}]", .{err});
    var bench = mod.TaskBench.init(init.io, out);
    try bench.run();
}
