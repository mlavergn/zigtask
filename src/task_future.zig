//! A task's future taken out of the queue's task list, for whoever ends it.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_future);
const mod = @import("module.zig");

/// A task's future taken out of the list, with the `Io` it runs on: for a
/// canceled task's reaper, or for `Task.wait`.
pub const TaskFuture = struct {
    const Self = @This();

    /// The `Io` the task runs on.
    io: std.Io,
    /// The task's future, which the taker cancels or awaits.
    future: std.Io.Future(void),
    /// The task, to give the future back to (`TaskQueue.restore`) when no
    /// reaper can take it.
    task: mod.Task,
    /// Whether the task had returned, its slot freed: await it; else it
    /// still runs, canceled: a reaper cancels it.
    returned: bool = false,
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
