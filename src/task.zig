//! How a main thread asks the scheduler (the app's `std.Io`) to run work on
//! a background thread, cancels it, and has results and changes scheduled
//! back onto the main thread.

const std = @import("std");
const log = std.log.scoped(.zigtask_task);
const mod = @import("module.zig");

/// A task started from the main thread, and the calls that start and deliver work,
/// after Swift's `Task`. Not a scheduler: the work runs on the `std.Io` the
/// app passes in, which picks the thread.
///
/// - `Task.init(io, self, function, args)`: on a background thread, canceled
///   when its owner dies (`Task.forget(owner)` in the owner's `deinit`).
/// - `Task.detached(io, function, args)`: on a background thread, kept
///   running when its owner dies.
/// - `Task.main(work)`: on the main thread, at the loop's next drain; with
///   `.after_ms`, that long from now (Swift's main-actor `Task` that sleeps
///   first), returning a handle to cancel it by.
/// - `task.cancel()` asks a task to stop, and `task.wait()`, off the loop
///   only (a `deinit` after the loop ended), blocks until it returns.
///
/// The main thread's loop runs the queue (`Task.drain`, each pass), keeps
/// its clock (`Task.setTime`), and, if it sleeps until something happens,
/// installs a waker (`Task.setWaker`) and sleeps no longer than
/// `Task.nextDue()`.
///
/// A task holds only what it is given (values, or memory it owns), never a
/// pointer into app state, since nothing waits for it: it hands its result
/// to the main thread through `Task.main`. A canceled task's later
/// `Task.main` work is dropped, so a task outliving its owner never calls
/// into freed state.
///
/// Work whose first parameter is a `Task` gets its own handle there (the
/// caller passes the rest of its arguments), and hands back through it:
/// `Task.main(.{ …, .task = task })`. Without it, `Task.main` tags work with
/// the task the thread runs (`current_task`), which is right on a threaded
/// `Io` but not on a fiber one (`Io.Kqueue`, `Uring`, `Dispatch`), where
/// tasks share threads: there, a task takes its handle.
pub const Task = struct {
    const Self = @This();

    /// The task's slot in the queue's task list.
    slot: u32 = 0,
    /// The slot's generation when the task began; 0 for no task.
    generation: u32 = 0,
    /// The timer `Task.main` with `.after_ms` queued; 0 for none.
    timer: u64 = 0,

    /// The task running on this thread, which `main` tags its work with: set
    /// only by `TaskRunner` while it runs a task.
    pub threadlocal var current_task: Self = .{};

    /// How many futures `forget` takes out of the queue at a time (on the
    /// stack, so forgetting allocates nothing).
    const forget_batch = 16;

    /// Starts `function(args)` on a background thread, canceled when `owner`
    /// dies (`Task.forget(owner)`). Swift's `Task { }`, though Swift's is
    /// never canceled with its creator.
    ///
    /// - `io`: the scheduler: concurrently where it can, else inline.
    /// - `owner`: the caller's `self`, a pointer.
    /// - `function`: the work; its return value is discarded, an error logged.
    ///   A first parameter of type `Task` gets the task's own handle.
    /// - `args`: its arguments, as `std.Io.async` takes them, but for that handle.
    /// - Returns: the handle, to cancel by; discard it for fire-and-forget.
    pub fn init(io: std.Io, owner: anytype, comptime function: anytype, args: mod.TaskRunner(function).Arguments) Self {
        log.debug("{s}:{d} :: {s}", .{ @src().file, @src().line, @src().fn_name });
        return Self.start(io, Self.address(owner), function, args);
    }

    /// Starts `function(args)` on a background thread that no owner's death
    /// cancels: work that must outlive whoever started it (a final save).
    ///
    /// - `io`: the scheduler: concurrently where it can, else inline.
    /// - `function`: the work; its return value is discarded, an error logged.
    ///   A first parameter of type `Task` gets the task's own handle.
    /// - `args`: its arguments, as `std.Io.async` takes them, but for that handle.
    /// - Returns: the handle, to cancel by; discard it for fire-and-forget.
    pub fn detached(io: std.Io, comptime function: anytype, args: mod.TaskRunner(function).Arguments) Self {
        log.debug("{s}:{d} :: {s}", .{ @src().file, @src().line, @src().fn_name });
        return Self.start(io, 0, function, args);
    }

    /// Schedules work on the main thread, from any thread, for the start of the
    /// loop's next drain (never inline), and wakes the loop (`setWaker`). Three
    /// shapes, each taking `.after_ms` as well:
    ///
    /// - a callback: any value with `context: ?*anyopaque` and
    ///   `function: *const fn (?*anyopaque) void` (an app's callback type),
    ///   or `.{ .context = ctx, .function = App.run }`;
    /// - a callback labeled: `.{ .callback = cb }`, `cb` such a value;
    /// - a payload handed over: `.{ .payload = result, .function = App.adopt }`,
    ///   `result` a `*T` whose `T` has a `pub fn deinit`, `App.adopt` a
    ///   `fn (*T) void` that takes ownership of it. Never copied; a payload
    ///   that will never run (its task canceled, `forget`) gets `deinit`.
    ///
    /// Work queued from inside a task is dropped once that task is canceled.
    /// It is that task's by `.task = task` (its own handle, which work taking
    /// one gets: right on any `Io`), else by the task this thread runs.
    ///
    /// Later (as Swift's main-actor `Task` sleeping first:
    /// `Task { @MainActor in try await Task.sleep(…); … }`), with
    /// `.after_ms`: `.{ .callback = cb, .after_ms = 5000 }`,
    /// `.{ .context = ctx, .function = App.run, .after_ms = 5000 }`, or
    /// `.{ .payload = result, .function = App.adopt, .after_ms = 5000 }`.
    /// It runs at the first drain at or after that many milliseconds from the
    /// clock's time (`setTime`, as last set); no thread waits, as a sleeping
    /// loop sleeps no longer than the earliest timer (`nextDue`). It returns
    /// a handle: `cancel()` drops it, as does `Task.forget` on its callback's
    /// context or its payload. One set from inside a task is that task's, as
    /// its other work is: dropped when the task is canceled or its owner
    /// forgotten, even once the task has returned.
    ///
    /// - `work`: the callback or the payload, when, and from which task.
    /// - Returns: nothing; with `.after_ms`, the timer's handle.
    pub fn main(work: anytype) Self.MainResult(@TypeOf(work)) {
        const Work = @TypeOf(work);
        const queue = mod.TaskQueue.shared();
        const later = comptime @hasField(Work, "after_ms");
        // Its own handle when the task passes it, as an app's callback type may hold a `task` of its own.
        const from: Self = if (comptime @hasField(Work, "task") and @TypeOf(@field(work, "task")) == Self) work.task else Self.current_task;
        if (@hasField(Work, "payload")) {
            const Pointer = @TypeOf(work.payload);
            if (@typeInfo(Pointer) != .pointer or @typeInfo(Pointer).pointer.size != .one) @compileError("Task.main: a payload is a pointer to one value (`*T`), not " ++ @typeName(Pointer));
            if (!@hasField(Work, "function")) @compileError("Task.main: a `.payload` needs a `.function`, a `fn (*T) void` that takes it over");
            const Payload = mod.TaskPayload(@typeInfo(Pointer).pointer.child, work.function);
            if (later) return .{ .timer = queue.schedule(work.payload, Payload.run, Payload.drop, from, work.after_ms) };
            queue.enqueue(work.payload, Payload.run, Payload.drop, from);
        } else {
            const callback = if (comptime @hasField(Work, "callback")) work.callback else work;
            const Callback = @TypeOf(callback);
            if (!@hasField(Callback, "context") or !@hasField(Callback, "function")) @compileError("Task.main: " ++ @typeName(Work) ++ " is no shape it takes: a callback (`.context`, `.function`), `.callback = cb`, or `.payload` with `.function`, each with an optional `.after_ms` and `.task`");
            if (later) return .{ .timer = queue.schedule(callback.context, callback.function, null, from, work.after_ms) };
            queue.enqueue(callback.context, callback.function, null, from);
        }
    }

    /// Asks the scheduler to cancel the task and returns at once. Blocking
    /// `std.Io` calls in the task get `error.Canceled` (a reaper waits on it
    /// off the main thread); work it queued for the main thread, now or
    /// later, is dropped (the next drain frees it). A task that already
    /// returned is reaped at once; one already reaped still has its queued
    /// work dropped; the empty handle (`.{}`) does nothing. On a timer's
    /// handle (`Task.main` with `.after_ms`), drops the timer.
    ///
    /// - `self`: the task.
    pub fn cancel(self: *const Self) void {
        log.debug("{s}:{d} :: {s}", .{ @src().file, @src().line, @src().fn_name });
        self.stop();
    }

    /// Blocks until the task returns: only off the loop (a `deinit` after the
    /// loop ended, a test), where nothing waits on the main thread; in the
    /// loop it would stall every pass. For work whose end must come before
    /// what follows (a settings save in flight before the last one is
    /// written). A task that returned, or a stale handle, returns at once;
    /// one canceled, before or during the wait, is waited for as its reaper
    /// ends it. A timer's handle, or the empty handle, has no task to wait
    /// for and returns at once. It sleeps on a futex the task's return wakes,
    /// on the task's own `Io`.
    ///
    /// - `self`: the task.
    pub fn wait(self: *const Self) void {
        const queue = mod.TaskQueue.shared();
        const io = queue.ioOf(self.*) orelse return;
        // Its future stays in its slot until it returns, so a `cancel` meanwhile
        // still hands it to a reaper and the task sees `error.Canceled`.
        queue.waitReturned(io, self.*) catch |err| {
            log.warn("stopped waiting for a task: {s}", .{@errorName(err)});
            return;
        };
        // Returned, resolving now: awaited here, unless a reaper or the drain has it.
        const claimed = queue.claim(self.*) orelse return;
        var future = claimed.future;
        future.await(claimed.io);
    }

    /// The owner dies: cancels every task it started (`init`) and drops every
    /// entry queued with it as context or payload, or by one of its tasks
    /// (timers too, after the task returned); the next drain frees them.
    /// Called from the owner's `deinit`; waits for nothing.
    ///
    /// - `owner`: the dying owner, a pointer.
    pub fn forget(owner: anytype) void {
        const queue = mod.TaskQueue.shared();
        // Untraced: `forget` runs in every owner's `deinit`. Most owners hold no
        // task with a future to hand out: one pass under the lock, and done.
        if (!queue.forget(Self.address(owner))) return;
        var batch: [Self.forget_batch]mod.TaskFuture = undefined;
        while (true) {
            const taken = queue.takeForgotten(Self.address(owner), &batch);
            if (taken.len == 0) return;
            // Those returned are awaited here; those running go to the reapers.
            var running: usize = 0;
            for (taken) |claimed| {
                if (claimed.returned) {
                    var future = claimed.future;
                    future.await(claimed.io);
                    continue;
                }
                batch[running] = claimed;
                running += 1;
            }
            // No reaper to be had: the rest are canceled, their work dropped, and the drains reap them.
            if (running != 0 and !Self.startReaper(batch[0..running])) return;
        }
    }

    /// On the main thread, once a pass (the loop, or a test): reaps tasks
    /// that returned, then runs the work queued until now that is due, oldest
    /// first, and frees the work dropped since the last drain. Work queued
    /// meanwhile waits for the next drain.
    pub fn drain() void {
        // The reapers stalled (a task slow to end its cancel): another takes the rest.
        const io = mod.TaskQueue.shared().drain() orelse return;
        _ = Self.spawnReaper(io);
    }

    /// How many pieces of work the last `drain` ran (those dropped not
    /// counted): zero when it ran nothing, so a loop that acts only when
    /// something changed can tell a pass whose drain changed nothing. On the
    /// main thread, after `drain`.
    ///
    /// - Returns: the count.
    pub fn ranInLastDrain() usize {
        return mod.TaskQueue.shared().ranInLastDrain();
    }

    /// Sets the clock timers are due by (`Task.main` with `.after_ms`): the
    /// pass's time, set by the loop each pass before `drain`.
    ///
    /// - `now_ms`: the time, on the loop's clock.
    pub fn setTime(now_ms: u64) void {
        mod.TaskQueue.shared().setTime(now_ms);
    }

    /// The clock timers are due by, as last set (`setTime`).
    ///
    /// - Returns: the time, on the loop's clock.
    pub fn time() u64 {
        return mod.TaskQueue.shared().time();
    }

    /// Drops every piece of work still queued for the main thread, due or not,
    /// freeing payloads (a payload that never runs gets `deinit`): the front
    /// end calls it as its loop ends, where nothing will drain again.
    pub fn discardQueued() void {
        mod.TaskQueue.shared().discardQueued();
    }

    /// When the earliest timer not yet due falls due: the loop sleeps no
    /// longer than that.
    ///
    /// - Returns: the time on the loop's clock, or null when none waits.
    pub fn nextDue() ?u64 {
        return mod.TaskQueue.shared().nextDue();
    }

    /// Installs what wakes the loop when work is queued for the main
    /// thread (a timer too, as it is set) or a task returns, from any thread:
    /// a loop that sleeps until something happens needs one; a loop that
    /// never sleeps does not. A wake stands until the next drain: work
    /// queued meanwhile calls it no more, so a burst wakes the loop once.
    ///
    /// - `waker`: wakes the loop, safe from any thread; null for none.
    pub fn setWaker(waker: ?*const fn () void) void {
        mod.TaskQueue.shared().setWaker(waker);
    }

    /// Reports whether a drain has work: work due for the main thread, a
    /// dropped payload to free, or a task not yet reaped. What tests wait on,
    /// so settling frees what was dropped. Timers not yet due do not count.
    ///
    /// - Returns: true while any.
    pub fn pending() bool {
        return mod.TaskQueue.shared().pending();
    }

    /// What `cancel` does, untraced: drops a timer, or cancels a task (a
    /// reaper for one running, reaped at once for one returned).
    ///
    /// - `self`: the timer's or the task's handle; the empty handle, or a
    ///   task run inline without a slot, does nothing.
    fn stop(self: *const Self) void {
        if (self.timer != 0) return mod.TaskQueue.shared().cancelTimer(self.timer);
        if (self.generation == 0) return;
        const claimed = mod.TaskQueue.shared().cancel(self.*) orelse return;
        _ = Self.startReaper(&.{claimed});
    }

    /// What `main` returns for a shape: a handle with `.after_ms`, else nothing.
    ///
    /// - `Work`: the shape's type.
    /// - Returns: the return type.
    fn MainResult(comptime Work: type) type {
        return if (@hasField(Work, "after_ms")) Self else void;
    }

    /// Starts the task: a slot, then the work on `io` (`launch`).
    ///
    /// - `io`: the scheduler.
    /// - `owner`: the owner's address, 0 for none.
    /// - `function`: the work.
    /// - `args`: its arguments.
    /// - Returns: the handle; no task when no slot could be had, the work run inline.
    fn start(io: std.Io, owner: usize, comptime function: anytype, args: mod.TaskRunner(function).Arguments) Self {
        const task = mod.TaskQueue.shared().begin(io, owner) orelse {
            mod.TaskRunner(function).run(.{}, args);
            return .{};
        };
        Self.launch(io, task, function, args);
        return task;
    }

    /// Runs a begun task's work on `io` (concurrently, else inline) and
    /// stores its future; one canceled since `begin` gets a reaper, as
    /// `cancel` would have given it.
    ///
    /// - `io`: the scheduler.
    /// - `task`: the task, from `TaskQueue.begin`.
    /// - `function`: the work.
    /// - `args`: its arguments.
    fn launch(io: std.Io, task: Self, comptime function: anytype, args: mod.TaskRunner(function).Arguments) void {
        const run = mod.TaskRunner(function).run;
        // Concurrently where the scheduler can (`async` would run inline once
        // a thread pool's async limit is reached, holding the main thread).
        // `ConcurrencyUnavailable` is std's for an `Io` with no concurrency
        // and for one out of threads or memory alike: the work runs inline
        // then, as it must run somewhere.
        const future = io.concurrent(run, .{ task, args }) catch |err| fallback: {
            log.warn("a task runs inline, on the calling thread: {s}", .{@errorName(err)});
            break :fallback io.async(run, .{ task, args });
        };
        const claimed = mod.TaskQueue.shared().attach(task, future) orelse return;
        _ = Self.startReaper(&.{claimed});
    }

    /// Hands canceled tasks' futures to the reapers, never canceled inline:
    /// on the main thread `Future.cancel` would wait for the task. They
    /// queue for the reapers running, or one started for them; with no
    /// thread to be had, each goes back to its task's slot and the drain
    /// after it returns reaps it (its blocking calls then see no
    /// `error.Canceled`; its queued work is dropped all the same).
    ///
    /// - `claimed`: the futures, each with its `Io`.
    /// - Returns: true when the reapers have them; false when they went back.
    fn startReaper(claimed: []const mod.TaskFuture) bool {
        const io = (mod.TaskQueue.shared().queueReaps(claimed) catch return false) orelse return true;
        return Self.spawnReaper(io);
    }

    /// Starts a reaper on a thread of its own, counted as running already
    /// (`TaskQueue.queueReaps`, a drain that found the reapers stalled).
    ///
    /// - `io`: what it runs on: the `Io` of a future it will cancel.
    /// - Returns: true when the futures waiting will be canceled (by it, or
    ///   by reapers running); false when, with none left, they went back.
    fn spawnReaper(io: std.Io) bool {
        const queue = mod.TaskQueue.shared();
        const reaper = queue.begin(io, 0) orelse return !queue.reaperFailed();
        const run = mod.TaskRunner(Self.reap).run;
        const future = io.concurrent(run, .{ reaper, .{} }) catch |err| {
            log.warn("no thread to cancel a task on, reaped once it returns: {s}", .{@errorName(err)});
            queue.abandon(reaper);
            return !queue.reaperFailed();
        };
        // A reaper is never canceled, so its future is always stored.
        _ = queue.attach(reaper, future);
        return true;
    }

    /// A reaper's work: takes the canceled tasks' futures waiting, oldest
    /// first, asks each to cancel and waits for it, off the main thread,
    /// until none waits. Each task's queued work is dropped already; one
    /// that is slow to end its cancel holds up those behind it until a
    /// drain finds the reapers stalled and starts another
    /// (`TaskQueue.reap_stall_ms`).
    fn reap() void {
        const queue = mod.TaskQueue.shared();
        var finished = false;
        while (queue.nextReap(finished)) |claimed| {
            var future = claimed.future;
            future.cancel(claimed.io);
            finished = true;
        }
    }

    /// An owner's address, which its tasks are kept under.
    ///
    /// - `owner`: a pointer.
    /// - Returns: the address.
    fn address(owner: anytype) usize {
        if (@typeInfo(@TypeOf(owner)) != .pointer) @compileError("Task: the owner is a pointer (the caller's self), not " ++ @typeName(@TypeOf(owner)));
        return @intFromPtr(owner);
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    std.testing.refAllDecls(@This());
}

test "task: work queued for the main thread runs at the next drain, oldest first, once" {
    mod.TaskFixture.reset();
    Task.main(.{ .context = @as(?*anyopaque, @ptrFromInt(1)), .function = mod.TaskFixture.record });
    Task.main(.{ .context = @as(?*anyopaque, @ptrFromInt(2)), .function = mod.TaskFixture.record });
    // Never inline: nothing ran yet.
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.order_count);
    try std.testing.expect(Task.pending());
    Task.drain();
    try std.testing.expectEqualSlices(u8, &.{ 1, 2 }, mod.TaskFixture.order[0..mod.TaskFixture.order_count]);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.order_count);
    try std.testing.expect(!Task.pending());
}

test "task: queueing wakes the loop through the waker, and nothing without one" {
    mod.TaskFixture.reset();
    Task.setWaker(mod.TaskFixture.wake);
    defer Task.setWaker(null);
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    Task.drain();
    Task.setWaker(null);
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    Task.drain();
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.calls);
}

test "task: setting a timer wakes the loop, and it runs once due" {
    mod.TaskFixture.reset();
    Task.setWaker(mod.TaskFixture.wake);
    defer Task.setWaker(null);
    Task.setTime(1000);
    defer Task.setTime(0);
    _ = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = 50 });
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    try std.testing.expectEqual(@as(?u64, 1050), Task.nextDue());
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
    Task.setTime(1050);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
}

test "task: work that queues itself runs once a drain" {
    mod.TaskFixture.reset();
    var marker: u8 = 0;
    Task.main(.{ .context = @as(?*anyopaque, &marker), .function = mod.TaskFixture.again });
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.calls);
    // Its context dies: what it queued is dropped.
    Task.forget(&marker);
    try std.testing.expect(!Task.pending());
}

test "task: a payload is handed over whole, and one never run is freed" {
    mod.TaskFixture.reset();
    var made: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);
    _ = Task.detached(std.testing.io, mod.TaskFixture.make, .{ 7, &made });
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(made.load(.acquire), @intFromPtr(mod.TaskFixture.adopted.?));
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.dropped);

    // Queued with an owner as its payload, then the owner dies: freed, not run.
    mod.TaskFixture.adopted = null;
    const result = try mod.TaskFixture.create(1);
    Task.main(.{ .payload = result, .function = mod.TaskFixture.adopt });
    Task.forget(result);
    Task.drain();
    try std.testing.expectEqual(@as(?*mod.TaskFixture, null), mod.TaskFixture.adopted);
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.dropped);
}

test "task: work runs on another thread under a threaded Io, and inline under a single-threaded one" {
    mod.TaskFixture.reset();
    _ = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 3 });
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 3), mod.TaskFixture.steps.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);

    mod.TaskFixture.reset();
    var single: std.Io.Threaded = .init_single_threaded;
    defer single.deinit();
    const io = single.io();
    const owner: u8 = 0;
    _ = Task.init(io, &owner, mod.TaskFixture.sleeper, .{ io, 2 });
    // Inline: done before `init` returned, its callback queued.
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.steps.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    try std.testing.expect(!Task.pending());
}

test "task: a returned value is discarded and an error logged" {
    mod.TaskFixture.reset();
    _ = Task.detached(std.testing.io, mod.TaskFixture.valued, .{});
    _ = Task.detached(std.testing.io, mod.TaskFixture.failing, .{});
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expect(!Task.pending());
}

test "task: cancel returns at once, the task sees error.Canceled, and its work never runs" {
    mod.TaskFixture.reset();
    const task = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 100_000 });
    while (mod.TaskFixture.steps.load(.acquire) == 0) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    task.cancel();
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expect(mod.TaskFixture.saw_cancel.load(.acquire));
    try std.testing.expect(mod.TaskFixture.steps.load(.acquire) < 100_000);
    // Its deferred `Task.main`, queued after the cancel, was dropped.
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
    // A second cancel, or the stale handle, does nothing.
    task.cancel();
    try std.testing.expect(!Task.pending());
}

test "task: a stale handle cancels nothing" {
    mod.TaskFixture.reset();
    const finished = Task.detached(std.testing.io, mod.TaskFixture.valued, .{});
    try mod.TaskFixture.settle(std.testing.io);
    // The slot is free again; a new task takes it under a new generation.
    const running = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 20 });
    finished.cancel();
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 20), mod.TaskFixture.steps.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    _ = running;
}

test "task: an owner's death cancels its tasks and leaves detached ones running" {
    mod.TaskFixture.reset();
    const owner: u8 = 0;
    _ = Task.init(std.testing.io, &owner, mod.TaskFixture.sleeper, .{ std.testing.io, 100_000 });
    _ = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 5 });
    while (mod.TaskFixture.steps.load(.acquire) == 0) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    Task.forget(&owner);
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expect(mod.TaskFixture.saw_cancel.load(.acquire));
    // Only the detached task's callback ran.
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
}

test "task: wait blocks until the task returns, and returns at once for one that has" {
    mod.TaskFixture.reset();
    const task = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 10 });
    task.wait();
    try std.testing.expectEqual(@as(usize, 10), mod.TaskFixture.steps.load(.acquire));
    // Returned: waiting again, or on a stale handle, does not block.
    task.wait();
    try mod.TaskFixture.settle(std.testing.io);
    task.wait();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
}

test "task: wait on a canceled task returns once its reaper has ended it" {
    mod.TaskFixture.reset();
    const task = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 100_000 });
    while (mod.TaskFixture.steps.load(.acquire) == 0) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    task.cancel();
    task.wait();
    try std.testing.expect(mod.TaskFixture.saw_cancel.load(.acquire));
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: forgetting an owner reaps its returned tasks at once, before any drain" {
    mod.TaskFixture.reset();
    var single: std.Io.Threaded = .init_single_threaded;
    defer single.deinit();
    const io = single.io();
    const owner: u8 = 0;
    // Inline: returned before `init` returns, its work queued, its future unreaped.
    _ = Task.init(io, &owner, mod.TaskFixture.sleeper, .{ io, 1 });
    try std.testing.expect(Task.pending());
    Task.forget(&owner);
    // Reaped and its work dropped: nothing is left for a drain.
    try std.testing.expect(!Task.pending());
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: delayed work runs once its time comes, and only then" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(1000);
    var marker: u8 = 0;
    const timer = Task.main(.{ .callback = .{ .context = @as(?*anyopaque, &marker), .function = mod.TaskFixture.count }, .after_ms = 500 });
    try std.testing.expect(timer.timer != 0);
    // Not due: not pending, so a settle does not wait for it, but the loop wakes then.
    try std.testing.expect(!Task.pending());
    try std.testing.expectEqual(@as(?u64, 1500), Task.nextDue());
    Task.setTime(1499);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
    Task.setTime(1500);
    try std.testing.expect(Task.pending());
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    // Ran: cancelling it now does nothing.
    timer.cancel();
}

test "task: delayed work cancelled, or its owner forgotten, never runs, and its payload is freed" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(0);
    var marker: u8 = 0;
    const timer = Task.main(.{ .callback = .{ .context = @as(?*anyopaque, &marker), .function = mod.TaskFixture.count }, .after_ms = 10 });
    timer.cancel();
    const result = try mod.TaskFixture.create(3);
    _ = Task.main(.{ .payload = result, .function = mod.TaskFixture.adopt, .after_ms = 10 });
    Task.forget(result);
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    Task.setTime(100);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
    try std.testing.expectEqual(@as(?*mod.TaskFixture, null), mod.TaskFixture.adopted);
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.dropped);
}

test "task: a timer past the clock's end saturates, never due, rather than overflowing" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(1000);
    const timer = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = std.math.maxInt(u64) });
    try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), Task.nextDue());
    Task.setTime(std.math.maxInt(u64) - 1);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
    timer.cancel();
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
}

test "task: a timer a task sets is dropped when the task is canceled" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(0);
    const task = Task.detached(std.testing.io, mod.TaskFixture.timed, .{ std.testing.io, 100_000 });
    // The timer is set before the first step.
    while (mod.TaskFixture.steps.load(.acquire) == 0) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    try std.testing.expectEqual(@as(?u64, 10), Task.nextDue());
    task.cancel();
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    try mod.TaskFixture.settle(std.testing.io);
    Task.setTime(100);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: a timer a returned task set is dropped, its payload freed, when its owner is forgotten" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(0);
    var single: std.Io.Threaded = .init_single_threaded;
    defer single.deinit();
    const io = single.io();
    const owner: u8 = 0;
    // Inline: returned before `init` returns, its timers set; the drain reaps it.
    _ = Task.init(io, &owner, mod.TaskFixture.timed, .{ io, 0 });
    _ = Task.init(io, &owner, mod.TaskFixture.makeLater, .{5});
    Task.drain();
    try std.testing.expect(!Task.pending());
    try std.testing.expectEqual(@as(?u64, 10), Task.nextDue());
    Task.forget(&owner);
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    Task.setTime(100);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
    try std.testing.expectEqual(@as(?*mod.TaskFixture, null), mod.TaskFixture.adopted);
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.dropped);
}

test "task: a timer a returned task set still runs while its owner lives" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(0);
    var single: std.Io.Threaded = .init_single_threaded;
    defer single.deinit();
    const io = single.io();
    const owner: u8 = 0;
    _ = Task.init(io, &owner, mod.TaskFixture.timed, .{ io, 0 });
    Task.drain();
    Task.setTime(10);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    Task.forget(&owner);
}

test "task: a task canceled between taking its slot and storing its future is still canceled" {
    mod.TaskFixture.reset();
    const owner: u8 = 0;
    const task = mod.TaskQueue.shared().begin(std.testing.io, @intFromPtr(&owner)).?;
    // As `Task.forget` on another thread would, while `Task.init` is between `begin` and `attach`.
    Task.forget(&owner);
    Task.launch(std.testing.io, task, mod.TaskFixture.sleeper, .{ std.testing.io, 100_000 });
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expect(mod.TaskFixture.saw_cancel.load(.acquire));
    try std.testing.expect(mod.TaskFixture.steps.load(.acquire) < 100_000);
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: a callback that forgets its owner drops the owner's later work in the same drain" {
    mod.TaskFixture.reset();
    var closer = mod.TaskFixture{};
    Task.main(.{ .context = @as(?*anyopaque, &closer), .function = mod.TaskFixture.close });
    Task.main(.{ .context = @as(?*anyopaque, &closer), .function = mod.TaskFixture.after });
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), closer.ran);
    try std.testing.expect(!Task.pending());
}

test "task: discarding the queue as the loop ends frees what never ran, timers included" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    const first = try mod.TaskFixture.create(1);
    Task.main(.{ .payload = first, .function = mod.TaskFixture.adopt });
    const later = try mod.TaskFixture.create(2);
    _ = Task.main(.{ .payload = later, .function = mod.TaskFixture.adopt, .after_ms = 5000 });
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    Task.discardQueued();
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.dropped);
    try std.testing.expect(!Task.pending());
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: once the waker is cleared, no wake is still inside it, however busy the wakes" {
    mod.TaskFixture.reset();
    var waker = mod.TaskWaker{};
    waker.install(mod.TaskFixture.slowWake);
    const overlapped = overlapped: {
        const thread = try std.Thread.spawn(.{}, mod.TaskFixture.hammer, .{&waker});
        // Run last to first: the hammering stops, then its thread is joined.
        defer thread.join();
        defer mod.TaskFixture.stop.store(true, .release);
        // Wakes without end: the install still returns.
        while (mod.TaskFixture.wakes.load(.acquire) < 100) std.atomic.spinLoopHint();
        waker.install(null);
        break :overlapped mod.TaskFixture.inside.load(.seq_cst);
    };
    try std.testing.expect(!overlapped);
}

test "task: the queue's lock lets one thread in at a time, however many contend" {
    var lock = mod.TaskLock{};
    var counter: usize = 0;
    {
        var threads: [8]std.Thread = undefined;
        for (&threads) |*thread| thread.* = try std.Thread.spawn(.{}, mod.TaskFixture.contend, .{ &lock, &counter });
        defer for (threads) |thread| thread.join();
    }
    try std.testing.expectEqual(@as(usize, 8 * 20_000), counter);
    try std.testing.expectEqual(@as(u32, 0), lock.state.load(.acquire));
}

test "task: work taking its own handle gets it, and hands back through it from any thread" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(0);
    var single: std.Io.Threaded = .init_single_threaded;
    defer single.deinit();
    const io = single.io();
    const owner: u8 = 0;
    var seen: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);
    // Inline: returned before `init` returns; its args leave the handle out.
    const task = Task.init(io, &owner, mod.TaskFixture.relay, .{&seen});
    try std.testing.expectEqual(@as(u64, task.slot) << 32 | task.generation, seen.load(.acquire));
    Task.drain();
    // Set on a thread running no task, yet the task's: its owner's death drops it.
    try std.testing.expectEqual(@as(?u64, 10), Task.nextDue());
    Task.forget(&owner);
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    Task.setTime(100);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: work handed back through a canceled task's handle is dropped" {
    mod.TaskFixture.reset();
    const task = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 100_000 });
    while (mod.TaskFixture.steps.load(.acquire) == 0) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    task.cancel();
    // From the test's thread, which runs no task: the handle alone ties it to the task.
    Task.main(.{ .context = null, .function = mod.TaskFixture.count, .task = task });
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: a task slow to end its cancel holds up the others only until a drain starts another reaper" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(1000);
    const stubborn = Task.detached(std.testing.io, mod.TaskFixture.stubborn, .{});
    const sleeper = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 100_000 });
    while (!mod.TaskFixture.stuck.load(.acquire) or mod.TaskFixture.steps.load(.acquire) == 0) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    // Its reaper sits in the cancel, which the task ignores; the other waits behind it.
    stubborn.cancel();
    sleeper.cancel();
    // Stalled: the loop learns when to call it one.
    var polls: usize = 0;
    while (Task.nextDue() != 1000 + mod.TaskQueue.reap_stall_ms) : (polls += 1) {
        if (polls > 5000) return error.Timeout;
        try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(!mod.TaskFixture.saw_cancel.load(.acquire));
    // Past the stall, a drain starts another reaper for the one waiting.
    Task.setTime(1000 + mod.TaskQueue.reap_stall_ms);
    Task.drain();
    while (!mod.TaskFixture.saw_cancel.load(.acquire)) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    try std.testing.expect(mod.TaskFixture.stuck.load(.acquire));
    mod.TaskFixture.release.store(true, .release);
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: the queue's lists fit themselves to their use after a burst" {
    mod.TaskFixture.reset();
    const queue = mod.TaskQueue.shared();
    var single: std.Io.Threaded = .init_single_threaded;
    defer single.deinit();
    const io = single.io();
    // A burst: a thousand tasks live at once (inline, unreaped until a drain) and much work.
    for (0..1000) |_| _ = Task.detached(io, mod.TaskFixture.valued, .{});
    for (0..10_000) |_| Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    const stale = Task.detached(io, mod.TaskFixture.valued, .{});
    Task.drain();
    try std.testing.expectEqual(@as(usize, 10_000), mod.TaskFixture.calls);
    try std.testing.expect(queue.slots.items.len >= 1000);
    // Two fittings: the first sees the burst's peak, the second the quiet since.
    for (0..2 * mod.TaskQueue.compact_every) |_| Task.drain();
    try std.testing.expect(queue.slots.items.len < 1000);
    try std.testing.expect(queue.slots.capacity < 1000);
    try std.testing.expect(queue.entries.capacity + queue.draining.capacity < 10_000);
    // A handle to a trimmed slot names nothing, nor a task taking it again.
    stale.cancel();
    const fresh = Task.detached(io, mod.TaskFixture.valued, .{});
    try std.testing.expect(fresh.generation != stale.generation);
    Task.drain();
    try std.testing.expect(!Task.pending());
}

test "task: a burst of work wakes the loop once, and again only after a drain" {
    mod.TaskFixture.reset();
    Task.setWaker(mod.TaskFixture.wake);
    defer Task.setWaker(null);
    for (0..100) |_| Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    Task.drain();
    try std.testing.expectEqual(@as(usize, 100), mod.TaskFixture.calls);
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.wakes.load(.acquire));
    Task.drain();
}

test "task: a future given back after its task was reaped is awaited, not lost" {
    mod.TaskFixture.reset();
    const queue = mod.TaskQueue.shared();
    const task = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 20 });
    // As `Task.cancel` does: the future taken out for a reaper.
    const claimed = queue.cancel(task).?;
    // The task returns and a drain frees its slot before the future comes back.
    while (!queue.hasReturned(task)) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    Task.drain();
    // No reaper to be had: given back, to no slot.
    queue.restore(claimed);
    try std.testing.expect(!Task.pending());
    // Canceled: its deferred `Task.main` was dropped.
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: a timer cancelled by an earlier callback in the same drain does not run" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(1000);
    var actor = mod.TaskFixture{};
    _ = Task.main(.{ .callback = .{ .context = @as(?*anyopaque, &actor), .function = mod.TaskFixture.first }, .after_ms = 0 });
    actor.other = Task.main(.{ .callback = .{ .context = @as(?*anyopaque, &actor), .function = mod.TaskFixture.second }, .after_ms = 0 });
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), actor.ran);
    try std.testing.expect(!Task.pending());
}

test "task: a drain called from a callback returns at once, and what was queued waits for the next" {
    mod.TaskFixture.reset();
    var actor = mod.TaskFixture{};
    Task.main(.{ .context = @as(?*anyopaque, &actor), .function = mod.TaskFixture.outer });
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), actor.ran);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 101), actor.ran);
    try std.testing.expect(!Task.pending());
}

test "task: a long queue drains in one pass, in order, each entry once" {
    mod.TaskFixture.reset();
    // Ten thousand: one pass over them, not one scan per entry.
    for (0..10_000) |_| Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    Task.main(.{ .context = @as(?*anyopaque, @ptrFromInt(7)), .function = mod.TaskFixture.record });
    Task.drain();
    try std.testing.expectEqual(@as(usize, 10_000), mod.TaskFixture.calls);
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.order_count);
    try std.testing.expect(!Task.pending());
}

test "task: a waker that uninstalls itself returns rather than waiting for its own wake" {
    mod.TaskFixture.reset();
    defer Task.setWaker(null);
    Task.setWaker(mod.TaskFixture.unhook);
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    // Uninstalled: the next queuing wakes nothing.
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    Task.drain();
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.calls);
}

test "task: a cancel while another thread waits still cancels the task" {
    mod.TaskFixture.reset();
    const task = Task.detached(std.testing.io, mod.TaskFixture.sleeper, .{ std.testing.io, 100_000 });
    while (mod.TaskFixture.steps.load(.acquire) == 0) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    {
        const waiter = try std.Thread.spawn(.{}, mod.TaskFixture.waitOn, .{task});
        // Run last to first: the cancel ends the wait, then the waiter is joined.
        defer waiter.join();
        defer task.cancel();
        // Its thread is about to wait: give it time to be inside the wait.
        while (!mod.TaskFixture.waiting.load(.acquire)) try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
        try std.testing.io.sleep(std.Io.Duration.fromMilliseconds(5), .awake);
    }
    try std.testing.expect(mod.TaskFixture.saw_cancel.load(.acquire));
    try std.testing.expect(mod.TaskFixture.steps.load(.acquire) < 100_000);
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: work dropped is freed at the next drain, off the lock, and wakes the loop for it once" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    defer Task.setWaker(null);
    const payload = try mod.TaskFixture.create(4);
    _ = Task.main(.{ .payload = payload, .function = mod.TaskFixture.adopt, .after_ms = 1000 });
    const timer = Task.main(.{ .payload = try mod.TaskFixture.create(5), .function = mod.TaskFixture.adopt, .after_ms = 1000 });
    Task.setWaker(mod.TaskFixture.wake);
    Task.forget(payload);
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    // A wake stands until a drain: the loop is not woken twice.
    timer.cancel();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.wakes.load(.acquire));
    // Dropped: no timer due, not yet freed, but pending: a drain has them to free.
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.dropped);
    try std.testing.expect(Task.pending());
    // The drain frees both (their `deinit` takes the lock), before they were due.
    Task.drain();
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.dropped);
    try std.testing.expectEqual(@as(?*mod.TaskFixture, null), mod.TaskFixture.adopted);
    try std.testing.expect(!Task.pending());
}

test "task: settling on pending frees a payload its owner's death dropped" {
    mod.TaskFixture.reset();
    const payload = try mod.TaskFixture.create(6);
    Task.main(.{ .payload = payload, .function = mod.TaskFixture.adopt });
    Task.forget(payload);
    // As an app's test settles; the testing allocator fails the test on a leak.
    try mod.TaskFixture.settle(std.testing.io);
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.dropped);
    // The empty handle cancels nothing.
    const empty: Task = .{};
    empty.cancel();
    try std.testing.expect(!Task.pending());
}

test "task: every shape takes a delay or none, a callback bare or labeled" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(0);
    // Labeled, with no delay: runs at the next drain.
    Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count } });
    // Bare, with a delay: a timer, with a handle.
    const timer = Task.main(.{ .context = null, .function = mod.TaskFixture.count, .after_ms = 10 });
    try std.testing.expect(timer.timer != 0);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    Task.setTime(10);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 2), mod.TaskFixture.calls);
}

test "task: the earliest timer is kept as timers are set, and found again once it is dropped" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(1000);
    const late = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = 300 });
    const soon = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = 100 });
    try std.testing.expectEqual(@as(?u64, 1100), Task.nextDue());
    // The earliest dropped: the next one is reported, not the dropped one.
    soon.cancel();
    try std.testing.expectEqual(@as(?u64, 1300), Task.nextDue());
    // A later one dropped leaves the earliest as it is.
    const later = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = 500 });
    later.cancel();
    try std.testing.expectEqual(@as(?u64, 1300), Task.nextDue());
    late.cancel();
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}

test "task: the earliest timer passed without a drain is not reported, the next one is" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(0);
    _ = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = 10 });
    _ = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = 20 });
    try std.testing.expectEqual(@as(?u64, 10), Task.nextDue());
    // Due and not yet drained: the drain runs it; the loop waits for the next.
    Task.setTime(15);
    try std.testing.expectEqual(@as(?u64, 20), Task.nextDue());
    Task.drain();
    try std.testing.expectEqual(@as(usize, 1), mod.TaskFixture.calls);
    try std.testing.expectEqual(@as(?u64, 20), Task.nextDue());
    Task.setTime(20);
    Task.drain();
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
}

test "task: a drain reports how many pieces of work it ran, dropped ones not counted" {
    mod.TaskFixture.reset();
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), Task.ranInLastDrain());
    var marker: u8 = 0;
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    Task.main(.{ .context = null, .function = mod.TaskFixture.count });
    Task.main(.{ .context = @as(?*anyopaque, &marker), .function = mod.TaskFixture.count });
    Task.forget(&marker);
    Task.drain();
    try std.testing.expectEqual(@as(usize, 2), Task.ranInLastDrain());
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), Task.ranInLastDrain());
}

test "task: a clock set back makes a timer it passed due again, and reported" {
    mod.TaskFixture.reset();
    defer Task.setTime(0);
    Task.setTime(1000);
    const timer = Task.main(.{ .callback = .{ .context = null, .function = mod.TaskFixture.count }, .after_ms = 500 });
    Task.setTime(2000);
    // Passed and not drained: the drain runs it, nothing to wait for.
    try std.testing.expectEqual(@as(?u64, null), Task.nextDue());
    Task.setTime(0);
    try std.testing.expectEqual(@as(?u64, 1500), Task.nextDue());
    timer.cancel();
    Task.drain();
    try std.testing.expectEqual(@as(usize, 0), mod.TaskFixture.calls);
}
