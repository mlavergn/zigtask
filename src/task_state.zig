//! How far a task in `TaskQueue`'s list has got.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_state);

/// How far a task in the list has got.
pub const TaskState = enum {
    const Self = @This();

    /// The slot holds no task.
    free,
    /// Started, and not yet returned.
    running,
    /// Returned; its `Future` waits to be reaped.
    done,
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
