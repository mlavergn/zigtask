//! What `Task`'s unit tests run: the work, the callbacks, the payload and the
//! wakers, and what they record. Exported by the barrel in test builds only.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_fixture);
const mod = @import("module.zig");

/// The tests' fixture: an instance is a payload (`value`, freed by `deinit`)
/// or a callback's context (`ran`, `other`); the counters it records into
/// are shared, read on the test's thread.
pub const TaskFixture = struct {
    const Self = @This();

    /// The value carried, as a payload.
    value: u32 = 0,
    /// How many of its callbacks ran, as a context.
    ran: usize = 0,
    /// The timer `first` cancels, as a context.
    other: mod.Task = .{},

    /// How many times the counting callback ran.
    pub var calls: usize = 0;
    /// The order callbacks ran in, by tag.
    pub var order: [8]u8 = undefined;
    /// How many entries `order` holds.
    pub var order_count: usize = 0;
    /// Steps a sleeping task took before it ended.
    pub var steps: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
    /// Whether a sleeping task saw `error.Canceled`.
    pub var saw_cancel: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
    /// Where a payload was adopted, if one was.
    pub var adopted: ?*Self = null;
    /// How many payloads were freed unrun.
    pub var dropped: usize = 0;
    /// Wakes the counting waker got.
    pub var wakes: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
    /// Whether a wake is inside the slow waker.
    pub var inside: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
    /// Whether `waitOn`'s thread is about to wait.
    pub var waiting: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
    /// Whether `hammer` should stop.
    pub var stop: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
    /// Whether `stubborn` is running.
    pub var stuck: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);
    /// Whether `stubborn` may return.
    pub var release: std.atomic.Value(bool) = std.atomic.Value(bool).init(false);

    /// A payload on the testing allocator, freed by `adopt` or `deinit`.
    ///
    /// - `value`: the value to carry.
    /// - Returns: the payload; `error.OutOfMemory` when it cannot be had.
    pub fn create(value: u32) std.mem.Allocator.Error!*Self {
        const payload = try std.testing.allocator.create(Self);
        payload.* = .{ .value = value };
        return payload;
    }

    /// Frees a payload that never ran. It takes the queue's lock, as a
    /// payload's `deinit` may, so one called under the lock deadlocks.
    ///
    /// - `self`: the payload.
    pub fn deinit(self: *Self) void {
        _ = mod.Task.pending();
        Self.dropped += 1;
        std.testing.allocator.destroy(self);
    }

    /// Resets the counters, and drains what an earlier test left.
    pub fn reset() void {
        mod.Task.drain();
        Self.calls = 0;
        Self.order_count = 0;
        Self.steps.store(0, .release);
        Self.saw_cancel.store(false, .release);
        Self.adopted = null;
        Self.dropped = 0;
        Self.wakes.store(0, .release);
        Self.waiting.store(false, .release);
        Self.stop.store(false, .release);
        Self.stuck.store(false, .release);
        Self.release.store(false, .release);
    }

    /// Drains until nothing is pending, as the loop would.
    ///
    /// - `io`: what the waits sleep on.
    /// - Returns: nothing; `error.Timeout` past five thousand waits, or a canceled wait.
    pub fn settle(io: std.Io) !void {
        var polls: usize = 0;
        while (mod.Task.pending()) : (polls += 1) {
            if (polls > 5000) return error.Timeout;
            mod.Task.drain();
            try io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
        }
    }

    // Callbacks

    /// A callback counting its calls.
    ///
    /// - `context`: unused.
    pub fn count(context: ?*anyopaque) void {
        _ = context;
        Self.calls += 1;
    }

    /// A callback recording its tag.
    ///
    /// - `context`: the tag, as an address.
    pub fn record(context: ?*anyopaque) void {
        Self.order[Self.order_count] = @intCast(@intFromPtr(context));
        Self.order_count += 1;
    }

    /// A callback that queues itself again, with the same context.
    ///
    /// - `context`: its marker.
    pub fn again(context: ?*anyopaque) void {
        Self.calls += 1;
        mod.Task.main(.{ .context = context, .function = Self.again });
    }

    /// Runs, then forgets its context, as a window closing does (the context
    /// is freed next).
    ///
    /// - `context`: the fixture.
    pub fn close(context: ?*anyopaque) void {
        const self = Self.of(context);
        self.ran += 1;
        mod.Task.forget(self);
    }

    /// Counts a run: must not run once its context was forgotten.
    ///
    /// - `context`: the fixture.
    pub fn after(context: ?*anyopaque) void {
        Self.of(context).ran += 1;
    }

    /// Runs, then cancels `other`, due in this same drain.
    ///
    /// - `context`: the fixture.
    pub fn first(context: ?*anyopaque) void {
        const self = Self.of(context);
        self.ran += 1;
        self.other.cancel();
    }

    /// Counts ten: must not run once `first` cancelled it.
    ///
    /// - `context`: the fixture.
    pub fn second(context: ?*anyopaque) void {
        Self.of(context).ran += 10;
    }

    /// Runs, queues `inner`, then calls `drain` from inside the drain.
    ///
    /// - `context`: the fixture.
    pub fn outer(context: ?*anyopaque) void {
        Self.of(context).ran += 1;
        mod.Task.main(.{ .context = context, .function = Self.inner });
        mod.Task.drain();
    }

    /// Counts a hundred: queued by `outer`, it runs at the next drain, not
    /// the one under way.
    ///
    /// - `context`: the fixture.
    pub fn inner(context: ?*anyopaque) void {
        Self.of(context).ran += 100;
    }

    /// Takes a payload on the main thread, keeping its address to check it
    /// was not copied.
    ///
    /// - `self`: the payload.
    pub fn adopt(self: *Self) void {
        Self.adopted = self;
        std.testing.allocator.destroy(self);
    }

    // Wakers

    /// The counting waker.
    pub fn wake() void {
        _ = Self.wakes.fetchAdd(1, .acq_rel);
    }

    /// A waker that dawdles, to catch `setWaker` returning while one is
    /// inside it; it counts its wakes.
    pub fn slowWake() void {
        _ = Self.wakes.fetchAdd(1, .acq_rel);
        Self.inside.store(true, .seq_cst);
        for (0..200) |_| std.atomic.spinLoopHint();
        Self.inside.store(false, .seq_cst);
    }

    /// A waker that uninstalls itself, as one may once the loop has gone.
    pub fn unhook() void {
        _ = Self.wakes.fetchAdd(1, .acq_rel);
        mod.Task.setWaker(null);
    }

    /// Wakes and consumes the wake, as a busy producer and a loop that
    /// drains would, from another thread until `stop`, so every wake calls
    /// the waker.
    ///
    /// - `waker`: the waker.
    pub fn hammer(waker: *mod.TaskWaker) void {
        while (!Self.stop.load(.acquire)) {
            waker.wake();
            waker.consume();
        }
    }

    /// Counts up under the lock many times, from one of several threads,
    /// so they contend and some sleep on it.
    ///
    /// - `lock`: the lock.
    /// - `counter`: what each counts up, under the lock alone.
    pub fn contend(lock: *mod.TaskLock, counter: *usize) void {
        for (0..20_000) |_| {
            lock.lock();
            defer lock.unlock();
            counter.* += 1;
        }
    }

    // Tasks

    /// A task that sleeps in steps until canceled or done, then queues a
    /// count for the main thread.
    ///
    /// - `io`: the scheduler.
    /// - `step_count`: how many steps of a millisecond.
    /// - Returns: nothing; `error.Canceled` when canceled.
    pub fn sleeper(io: std.Io, step_count: usize) !void {
        defer mod.Task.main(.{ .context = null, .function = Self.count });
        for (0..step_count) |_| {
            io.sleep(std.Io.Duration.fromMilliseconds(1), .awake) catch |err| {
                Self.saw_cancel.store(true, .release);
                return err;
            };
            _ = Self.steps.fetchAdd(1, .acq_rel);
        }
    }

    /// A task that sets a counting timer for the main thread 10 ms from the
    /// clock's time, then sleeps in steps until canceled or done.
    ///
    /// - `io`: the scheduler.
    /// - `step_count`: how many steps of a millisecond.
    /// - Returns: nothing; `error.Canceled` when canceled.
    pub fn timed(io: std.Io, step_count: usize) !void {
        _ = mod.Task.main(.{ .callback = .{ .context = null, .function = Self.count }, .after_ms = 10 });
        for (0..step_count) |_| {
            try io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
            _ = Self.steps.fetchAdd(1, .acq_rel);
        }
    }

    /// A task that ignores its cancel (no `Io` call to see it at) until
    /// `release`, as long computing does.
    pub fn stubborn() void {
        Self.stuck.store(true, .release);
        while (!Self.release.load(.acquire)) std.Thread.yield() catch std.atomic.spinLoopHint();
    }

    /// A task taking its own handle: records it, then has another thread,
    /// which runs no task, set a counting timer 10 ms off through it, as a
    /// task's fiber resumed on another thread would.
    ///
    /// - `task`: its own handle.
    /// - `seen`: where the handle is recorded, as slot and generation.
    /// - Returns: nothing; the thread's spawn error.
    pub fn relay(task: mod.Task, seen: *std.atomic.Value(u64)) !void {
        seen.store(@as(u64, task.slot) << 32 | task.generation, .release);
        const thread = try std.Thread.spawn(.{}, Self.relayed, .{task});
        thread.join();
    }

    /// Sets a counting timer 10 ms off through `task`'s handle (`relay`).
    ///
    /// - `task`: the task it is set for.
    pub fn relayed(task: mod.Task) void {
        _ = mod.Task.main(.{ .callback = .{ .context = null, .function = Self.count }, .task = task, .after_ms = 10 });
    }

    /// Waits on `task` from another thread.
    ///
    /// - `task`: the task.
    pub fn waitOn(task: mod.Task) void {
        Self.waiting.store(true, .release);
        task.wait();
    }

    /// A task returning a value, which is discarded.
    ///
    /// - Returns: a number.
    pub fn valued() u32 {
        return 42;
    }

    /// A task returning an error, which is logged.
    ///
    /// - Returns: always `error.Refused`.
    pub fn failing() error{Refused}!void {
        return error.Refused;
    }

    /// A task building a payload and handing it to the main thread.
    ///
    /// - `value`: the value to carry.
    /// - `made`: where the payload's address is recorded.
    /// - Returns: nothing; `error.OutOfMemory` when the payload cannot be had.
    pub fn make(value: u32, made: *std.atomic.Value(usize)) !void {
        const payload = try Self.create(value);
        made.store(@intFromPtr(payload), .release);
        mod.Task.main(.{ .payload = payload, .function = Self.adopt });
    }

    /// A task building a payload and handing it to the main thread 10 ms
    /// from the clock's time.
    ///
    /// - `value`: the value to carry.
    /// - Returns: nothing; `error.OutOfMemory` when the payload cannot be had.
    pub fn makeLater(value: u32) !void {
        _ = mod.Task.main(.{ .payload = try Self.create(value), .function = Self.adopt, .after_ms = 10 });
    }

    /// The fixture a callback's context holds.
    ///
    /// - `context`: the fixture, type-erased.
    /// - Returns: the fixture.
    fn of(context: ?*anyopaque) *Self {
        return @ptrCast(@alignCast(context.?));
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
