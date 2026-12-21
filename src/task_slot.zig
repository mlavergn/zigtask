//! One task started, as `TaskQueue` keeps it in its list.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_slot);
const mod = @import("module.zig");

/// One task started through `Task.init` or `Task.detached`, and its links in
/// the lists `TaskQueue` threads through its slots, so no call scans them all.
pub const TaskSlot = struct {
    const Self = @This();

    /// The task's generation (`TaskQueue.next_generation`), so an old handle names nothing.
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

    // Links

    /// The next free slot, while free (`TaskQueue.free_slot`).
    next_free: ?u32 = null,
    /// The next and previous slots of tasks with an owner, while it holds one
    /// (`TaskQueue.owned_slot`): what `forget` walks.
    next_owned: ?u32 = null,
    /// See `next_owned`.
    prev_owned: ?u32 = null,
    /// The next slot listed as returned (`TaskQueue.done_slot`): what `drain`
    /// reaps from. A slot freed while listed stays listed, and the drain
    /// drops it or, taken again and returned since, reaps it.
    next_done: ?u32 = null,
    /// Whether the slot is in the returned list, so it is listed once.
    listed_done: bool = false,

    /// Takes the free slot for a task about to start, keeping its place in
    /// the returned list (it may still be listed from its last task).
    ///
    /// - `self`: the slot; the queue's lock is held.
    /// - `generation`: the task's generation.
    /// - `owner`: the owner's address, 0 for a detached task.
    /// - `io`: the `Io` it runs on.
    pub fn occupy(self: *Self, generation: u32, owner: usize, io: std.Io) void {
        self.generation = generation;
        self.state = .running;
        self.canceled = false;
        self.attached = false;
        self.owner = owner;
        self.io = io;
        self.future = null;
    }

    /// Frees the slot of a task that returned, handing back its future for
    /// the caller to await once the queue's lock is let go (it may not have
    /// resolved yet: the task marks itself returned just before it does).
    /// The queue unlinks it from its lists.
    ///
    /// - `self`: the slot; the queue's lock is held.
    /// - `task`: the task in it.
    /// - Returns: its future; null when a waiter or reaper holds it.
    pub fn reap(self: *Self, task: mod.Task) ?mod.TaskFuture {
        const reaped: ?mod.TaskFuture = if (self.future) |future| .{ .io = self.io, .future = future, .task = task, .returned = true } else null;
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
