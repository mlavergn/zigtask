//! One piece of work queued for the main thread, as `TaskQueue` keeps it.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_entry);
const mod = @import("module.zig");

/// One piece of work queued for the main thread (`Task.main`).
pub const TaskEntry = struct {
    const Self = @This();

    /// What `run` and `drop` get: the callback's context, or the payload.
    context: ?*anyopaque,
    /// Runs the work on the main thread.
    run: *const fn (?*anyopaque) void,
    /// Frees a payload that will never run (its `deinit`); null for a callback.
    drop: ?*const fn (?*anyopaque) void,
    /// The task that queued it, or no task.
    task: mod.Task,
    /// The owner of the task that queued it (`Task.init`), so `Task.forget`
    /// drops it after the task was reaped; 0 for none.
    owner: usize = 0,
    /// When it is due on the queue's clock (`TaskQueue.now_ms`); 0 for at once.
    due_ms: u64 = 0,
    /// The timer's id (`Task.main` with `.after_ms`), to cancel it by; 0 for none.
    timer: u64 = 0,
    /// Its place in queuing order, so a drain runs only what was queued before it began.
    sequence: u64 = 0,
    /// Dropped (`forget`, `cancel`, `cancelTimer`): it never runs, and the
    /// next drain frees it (`discard`) on the main thread. Atomic: marked
    /// under the queue's lock, read by the drain without it as it runs the
    /// entries it took.
    removed: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    /// Whether `task` queued it, or its context (or its task's owner) is
    /// `context`: what `cancel` and `forget` drop.
    ///
    /// - `self`: the entry.
    /// - `task`: the task, or no task.
    /// - `context`: the address, or 0 for none.
    /// - Returns: true when it matches either.
    pub fn matches(self: *const Self, task: mod.Task, context: usize) bool {
        const by_task = task.generation != 0 and self.task.slot == task.slot and self.task.generation == task.generation;
        const by_context = context != 0 and (@intFromPtr(self.context) == context or self.owner == context);
        return by_task or by_context;
    }

    /// Frees what the entry owns, as it will never run.
    ///
    /// - `self`: the entry.
    pub fn discard(self: *const Self) void {
        if (self.drop) |drop| drop(self.context);
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
