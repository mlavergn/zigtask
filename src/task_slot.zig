//! One task started, as `TaskQueue` keeps it in its list.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_slot);
const mod = @import("module.zig");

/// One task started through `Task.init` or `Task.detached`.
pub const TaskSlot = struct {
    const Self = @This();

    /// Bumped as each task takes the slot, so an old handle names nothing.
    generation: u32 = 0,
    /// How far the task has got.
    state: mod.TaskState = .free,
    /// Whether the task was canceled: its entries are dropped.
    canceled: bool = false,
    /// Whether its `Future` was stored (`attach`), so `drain` may reap it.
    attached: bool = false,
    /// The owner's address (`Task.init`), 0 for a detached task.
    owner: usize = 0,
    /// The `Io` it runs on, which reaps it.
    io: std.Io = undefined,
    /// Its future; null once handed to a reaper.
    future: ?std.Io.Future(void) = null,

    /// Frees the slot of a task that returned, handing back its future for
    /// the caller to await once the queue's lock is let go (it may not have
    /// resolved yet: the task marks itself returned just before it does).
    ///
    /// - `self`: the slot; the queue's lock is held.
    /// - Returns: its future; null when a waiter or reaper holds it.
    pub fn reap(self: *Self) ?mod.TaskFuture {
        const reaped: ?mod.TaskFuture = if (self.future) |future| .{ .io = self.io, .future = future } else null;
        self.future = null;
        self.state = .free;
        return reaped;
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
