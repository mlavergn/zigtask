//! zigtask barrel: how a main thread asks the scheduler (the app's `std.Io`)
//! to run work on a background thread, cancels it, and has results scheduled
//! back onto the main thread.
//!
//! Over `std` alone. Not a scheduler: it owns no threads and picks none.
//! Generic, for any app whose main thread runs a loop: the loop drains the
//! queue each pass (`Task.drain`), keeps its clock (`Task.setTime`) and, if
//! it sleeps, installs a waker (`Task.setWaker`).

const std = @import("std");
const log = std.log.scoped(.zigtask_module);
const builtin = @import("builtin");

/// Whether this is a debug build.
pub const is_debug = builtin.mode == .debug;

/// A task started from the main thread (`init`, `detached`), and work scheduled back on it (`main`).
pub const Task = @import("task.zig").Task;
/// The work queued for the main thread and the tasks started, behind one lock: `Task`'s state.
pub const TaskQueue = @import("task_queue.zig").TaskQueue;
/// The lock `TaskQueue` keeps its lists behind.
pub const TaskLock = @import("task_lock.zig").TaskLock;
/// What wakes the loop: the waker it installs, and the wakes in flight through it.
pub const TaskWaker = @import("task_waker.zig").TaskWaker;
/// A task's future taken out of the list: for a canceled task's reaper, or `Task.wait`.
pub const TaskFuture = @import("task_future.zig").TaskFuture;
/// One piece of work queued for the main thread, as `TaskQueue` keeps it.
pub const TaskEntry = @import("task_entry.zig").TaskEntry;
/// One task started, as `TaskQueue` keeps it in its list.
pub const TaskSlot = @import("task_slot.zig").TaskSlot;
/// How far a task in `TaskQueue`'s list has got.
pub const TaskState = @import("task_state.zig").TaskState;
/// The wrapper every task's work runs in.
pub const TaskRunner = @import("task_runner.zig").TaskRunner;
/// How a payload handed to `Task.main` is run or freed.
pub const TaskPayload = @import("task_payload.zig").TaskPayload;
/// What `Task`'s unit tests run; `void` outside test builds.
pub const TaskFixture = if (builtin.is_test) @import("task_fixture.zig").TaskFixture else void;

// -----------------------------------------------------------------------------
// Unit Tests

test {
    std.testing.refAllDecls(@This());
    _ = @import("task.zig");
    _ = @import("task_queue.zig");
    _ = @import("task_lock.zig");
    _ = @import("task_waker.zig");
    _ = @import("task_future.zig");
    _ = @import("task_entry.zig");
    _ = @import("task_slot.zig");
    _ = @import("task_state.zig");
    _ = @import("task_runner.zig");
    _ = @import("task_payload.zig");
    _ = @import("task_fixture.zig");
    // Nothing here does I/O to trace.
    _ = log;
}
