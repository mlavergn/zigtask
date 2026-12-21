//! The bench/ barrel: the benchmark `zig build bench` (`make bench`) runs over
//! the zigtask library, built ReleaseFast.

const std = @import("std");
const log = std.log.scoped(.zigtask_bench_module);

/// Times what zigtask costs: contention, tasks, idle passes, forgets, waits.
pub const TaskBench = @import("task_bench.zig").TaskBench;

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
