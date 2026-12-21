//! The benchmark `zig build bench` runs: zigtask's queue under contention,
//! tasks started and handed back, idle passes, owners forgotten, and waits.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_bench);
const zigtask = @import("zigtask");

/// Times what zigtask costs where an app feels it, each scenario on the
/// process's queue in turn, and prints a line for each.
pub const TaskBench = struct {
    const Self = @This();

    /// What the tasks run on, and the clocks read.
    io: std.Io,
    /// Where the results go.
    out: *std.Io.Writer,

    /// How many threads queue work at once in the contention scenario, at most.
    const max_producers = 64;
    /// How much work each producer queues.
    const per_producer = 200_000;
    /// How many tasks the task scenarios start.
    const task_count = 20_000;
    /// How many calls the idle scenarios time.
    const idle_calls = 1_000_000;
    /// How many running tasks the dying owner holds.
    const owned_tasks = 64;
    /// How many tasks the wait scenario waits on, one after another.
    const wait_count = 2_000;

    /// How many callbacks ran: the main thread's alone.
    var consumed: usize = 0;
    /// How many times the waker was called.
    var wakes: std.atomic.Value(usize) = std.atomic.Value(usize).init(0);

    /// A benchmark printing to `out`.
    ///
    /// - `io`: what the tasks run on.
    /// - `out`: where the results go.
    /// - Returns: the benchmark.
    pub fn init(io: std.Io, out: *std.Io.Writer) Self {
        log.debug("{s}:{d} :: {s}", .{ @src().file, @src().line, @src().fn_name });
        return .{ .io = io, .out = out };
    }

    /// Runs every scenario in turn, printing each one's result.
    ///
    /// - `self`: the benchmark.
    /// - Returns: nothing; a thread's spawn error, or the output's.
    pub fn run(self: *Self) !void {
        log.debug("{s}:{d} :: {s}", .{ @src().file, @src().line, @src().fn_name });
        try self.contention();
        try self.tasks();
        try self.idleDrain();
        try self.idleForget();
        try self.forgetRunning();
        try self.waits();
    }

    /// Producers queue work from as many threads as there are cores, less
    /// one, while the main thread drains: throughput, and how often the
    /// waker was called.
    ///
    /// - `self`: the benchmark.
    /// - Returns: nothing; a thread's spawn error, or the output's.
    fn contention(self: *Self) !void {
        const producers: usize = @min(Self.max_producers, @max(2, (std.Thread.getCpuCount() catch 2) - 1));
        const total = producers * Self.per_producer;
        Self.consumed = 0;
        Self.wakes.store(0, .monotonic);
        zigtask.Task.setWaker(Self.wake);
        defer zigtask.Task.setWaker(null);
        const start = std.Io.Timestamp.now(self.io, .awake);
        var passes: usize = 0;
        {
            var threads: [Self.max_producers]std.Thread = undefined;
            var spawned: usize = 0;
            defer for (threads[0..spawned]) |thread| thread.join();
            while (spawned < producers) : (spawned += 1) threads[spawned] = try std.Thread.spawn(.{}, Self.produce, .{Self.per_producer});
            while (Self.consumed < total) : (passes += 1) zigtask.Task.drain();
        }
        const ns = self.since(start);
        try self.out.print("contention  {d} producers x {d}: {d:.1} ms, {d:.1} M/s, {d} wakes, {d} passes\n", .{ producers, Self.per_producer, ns / 1e6, @as(f64, @floatFromInt(total)) / ns * 1e3, Self.wakes.load(.monotonic), passes });
    }

    /// Starts tasks that each hand one result back, then drains until all
    /// are handed back and reaped: a task's whole life.
    ///
    /// - `self`: the benchmark.
    /// - Returns: nothing; the output's error.
    fn tasks(self: *Self) !void {
        Self.consumed = 0;
        const start = std.Io.Timestamp.now(self.io, .awake);
        for (0..Self.task_count) |_| _ = zigtask.Task.detached(self.io, Self.handBack, .{});
        while (Self.consumed < Self.task_count or zigtask.Task.pending()) zigtask.Task.drain();
        const ns = self.since(start);
        try self.out.print("tasks       {d} started, returned, handed back: {d:.1} ms, {d:.0} ns/task\n", .{ Self.task_count, ns / 1e6, ns / Self.task_count });
    }

    /// Drains with nothing to do, after the task scenario has used many
    /// slots: what a loop pays each pass for the queue alone.
    ///
    /// - `self`: the benchmark.
    /// - Returns: nothing; the output's error.
    fn idleDrain(self: *Self) !void {
        const start = std.Io.Timestamp.now(self.io, .awake);
        for (0..Self.idle_calls) |_| zigtask.Task.drain();
        try self.out.print("idle drain  {d:.1} ns/pass\n", .{self.since(start) / Self.idle_calls});
    }

    /// Forgets an owner with nothing queued or running: what every owner's
    /// `deinit` pays.
    ///
    /// - `self`: the benchmark.
    /// - Returns: nothing; the output's error.
    fn idleForget(self: *Self) !void {
        var owner: u8 = 0;
        const start = std.Io.Timestamp.now(self.io, .awake);
        for (0..Self.idle_calls) |_| zigtask.Task.forget(&owner);
        try self.out.print("idle forget {d:.1} ns/call\n", .{self.since(start) / Self.idle_calls});
    }

    /// Forgets an owner whose tasks all sleep: how long `forget` takes, and
    /// how long until every task has seen its cancel and been reaped.
    ///
    /// - `self`: the benchmark.
    /// - Returns: nothing; the output's error.
    fn forgetRunning(self: *Self) !void {
        var owner: u8 = 0;
        for (0..Self.owned_tasks) |_| _ = zigtask.Task.init(self.io, &owner, Self.sleep, .{self.io});
        const start = std.Io.Timestamp.now(self.io, .awake);
        zigtask.Task.forget(&owner);
        const forget_ns = self.since(start);
        while (zigtask.Task.pending()) zigtask.Task.drain();
        try self.out.print("forget      {d} running: forget {d:.1} us, all reaped {d:.1} ms\n", .{ Self.owned_tasks, forget_ns / 1e3, self.since(start) / 1e6 });
    }

    /// Starts tasks that return at once and waits on each in turn: what a
    /// wait adds to a task's life.
    ///
    /// - `self`: the benchmark.
    /// - Returns: nothing; the output's error.
    fn waits(self: *Self) !void {
        const start = std.Io.Timestamp.now(self.io, .awake);
        for (0..Self.wait_count) |_| zigtask.Task.detached(self.io, Self.quick, .{}).wait();
        const ns = self.since(start);
        while (zigtask.Task.pending()) zigtask.Task.drain();
        try self.out.print("wait        {d} tasks, each waited on: {d:.1} ms, {d:.0} ns/task\n", .{ Self.wait_count, ns / 1e6, ns / Self.wait_count });
    }

    /// The nanoseconds since `start`.
    ///
    /// - `self`: the benchmark.
    /// - `start`: when the timing began.
    /// - Returns: the time, as a float for rates.
    fn since(self: *const Self, start: std.Io.Timestamp) f64 {
        return @floatFromInt(start.durationTo(std.Io.Timestamp.now(self.io, .awake)).nanoseconds);
    }

    /// The callback the work runs: counts.
    ///
    /// - `context`: unused.
    fn count(context: ?*anyopaque) void {
        _ = context;
        Self.consumed += 1;
    }

    /// The waker: counts.
    fn wake() void {
        _ = Self.wakes.fetchAdd(1, .monotonic);
    }

    /// A producer: queues `n` callbacks for the main thread.
    ///
    /// - `n`: how many.
    fn produce(n: usize) void {
        for (0..n) |_| zigtask.Task.main(.{ .context = null, .function = Self.count });
    }

    /// A task that hands one callback back and returns.
    fn handBack() void {
        zigtask.Task.main(.{ .context = null, .function = Self.count });
    }

    /// A task that returns at once.
    fn quick() void {}

    /// A task that sleeps until canceled.
    ///
    /// - `io`: what it sleeps on.
    /// - Returns: nothing; `error.Canceled` when canceled.
    fn sleep(io: std.Io) !void {
        try io.sleep(std.Io.Duration.fromSeconds(10), .awake);
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    std.testing.refAllDecls(@This());
}
