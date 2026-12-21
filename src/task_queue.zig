//! What `Task` keeps between threads: the work queued for the main thread and
//! the tasks started on the app's `std.Io`, behind one lock.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_queue);
const mod = @import("module.zig");

/// The entries queued for the main thread and the tasks started, behind one
/// lock any thread may take. `Task` is its only caller.
///
/// Its lists use `std.heap.smp_allocator`: thread-safe, as any thread
/// queues, and never freed, as the queue lives as long as the process.
///
/// The lock guards list changes only: nothing allocates, frees, logs, calls
/// a callback, a payload's `deinit` or the waker, or awaits a future under
/// it. Work dropped (`cancel`, `forget`, `cancelTimer`) is marked removed
/// where it sits, and the next drain frees it on the main thread.
///
/// No call scans every slot: the slots are threaded into lists (the free,
/// the owned, the returned), so taking a slot, reaping and forgetting an
/// owner cost what they find, not the most tasks ever started. Every
/// `compact_every` drains the lists are fitted back to their use, so a burst
/// does not hold its memory for the life of the process.
pub const TaskQueue = struct {
    const Self = @This();

    /// Guards everything below but the clock and the wakes; held only to
    /// change the lists. On a cache line of its own, as every thread takes it.
    lock: mod.TaskLock align(std.atomic.cache_line) = .{},
    /// The entries waiting for the main thread, oldest first.
    entries: std.ArrayList(mod.TaskEntry) = .empty,
    /// The tasks started, by slot.
    slots: std.ArrayList(mod.TaskSlot) = .empty,
    /// The first free slot (`TaskSlot.next_free`); null when none is, and a
    /// task takes a new one.
    free_slot: ?u32 = null,
    /// The first slot of a task with an owner (`TaskSlot.next_owned`).
    owned_slot: ?u32 = null,
    /// The slot listed as returned last (`TaskSlot.next_done`).
    done_slot: ?u32 = null,
    /// How many slots hold a task that returned and is not yet reaped.
    done_count: usize = 0,
    /// How many slots hold a task.
    live_count: usize = 0,
    /// How many timers `entries` holds, so `nextDue` and `beginDraining`
    /// pass over a queue with none at once.
    timer_count: usize = 0,
    /// The earliest due time of the timers queued, kept as timers are set,
    /// so `nextDue` answers without a scan; null for none. Those already due
    /// at the last scan are left out; one set due at once may be it, and
    /// `nextDue` scans again once it has passed. A drain recomputes it from
    /// the timers it keeps.
    earliest_due_ms: ?u64 = null,
    /// Set when a timer due at `earliest_due_ms` is dropped, so the next
    /// `nextDue` scans for the earliest again rather than report it.
    earliest_stale: bool = false,
    /// The clock's time `earliest_due_ms` was found at: a clock set back
    /// past it (a test rewinding) makes a passed timer due again, so the
    /// next `nextDue` scans again.
    earliest_found_ms: u64 = 0,
    /// How many entries the last drain ran (dropped ones not counted): the
    /// main thread's alone.
    last_ran: usize = 0,
    /// The last timer id handed out.
    next_timer: u64 = 0,
    /// The queuing order the next entry takes (`TaskEntry.sequence`).
    next_sequence: u64 = 0,
    /// The entries a drain under way runs, oldest first, moved out of
    /// `entries` in one pass as it began.
    draining: std.ArrayList(mod.TaskEntry) = .empty,
    /// The next of `draining` to run: stored by the drain as it takes each
    /// (no lock), read under the lock by what drops work.
    draining_next: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    /// Whether a drain is under way, so a drain called from one of its
    /// callbacks returns at once (what was queued meanwhile waits).
    draining_active: bool = false,
    /// The futures of the returned tasks a drain awaits, kept between
    /// drains (the main thread's alone), so a pass allocates nothing.
    reaping: std.ArrayList(mod.TaskFuture) = .empty,
    /// The canceled tasks' futures waiting for a reaper, taken oldest first
    /// from `reap_next`.
    reap_queue: std.ArrayList(mod.TaskFuture) = .empty,
    /// The next of `reap_queue` a reaper takes.
    reap_next: usize = 0,
    /// How many reapers run.
    reapers: usize = 0,
    /// How many reapers are inside a cancel.
    reapers_busy: usize = 0,
    /// The clock's time a reaper last took a future, to tell a stall by.
    reap_progress_ms: u64 = 0,
    /// The generation the last task took (`Task.generation`): queue-wide, so
    /// a slot trimmed and made again never matches a handle to its last task.
    next_generation: u32 = 0,
    /// The most entries queued or draining, returned tasks reaped in a
    /// drain, futures waiting for a reaper, and tasks live at once since
    /// the lists were last fitted (`compact`).
    peak_queued: usize = 0,
    /// See `peak_queued`.
    peak_reaping: usize = 0,
    /// See `peak_queued`.
    peak_reap_queue: usize = 0,
    /// See `peak_queued`.
    peak_live: usize = 0,
    /// Drains since the lists were last fitted (the main thread's alone).
    passes: usize = 0,
    /// The main thread's clock, the pass's time (the loop sets it each pass,
    /// `Task.setTime`): atomic, as any thread reads it.
    now_ms: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),
    /// What wakes the loop when work is queued or a task returns, on a cache
    /// line of its own, as every thread that queues wakes it.
    wakes: mod.TaskWaker align(std.atomic.cache_line) = .{},
    /// Bumped as each task returns: the futex word `Task.wait` sleeps on.
    ended: std.atomic.Value(u32) align(std.atomic.cache_line) = std.atomic.Value(u32).init(0),
    /// How many threads sleep on `ended`, so a return wakes them only when any do.
    ended_waiters: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),

    /// How many drains pass between fittings of the lists to their use (`compact`).
    pub const compact_every = 1024;
    /// The fewest items a list keeps room for when it is fitted.
    pub const min_capacity = 64;
    /// How long, on the loop's clock, every reaper may sit in one cancel
    /// with canceled tasks waiting before the drain starts another.
    pub const reap_stall_ms = 50;
    /// How many times `waitReturned` looks at the futex word before it
    /// sleeps on it (tens of microseconds): a task about to return is
    /// waited for without the kernel's wake, which an idle core is slow to
    /// answer.
    const wait_spin = 20_000;

    /// The process's queue.
    var shared_queue: Self = .{};

    /// The process's queue.
    ///
    /// - Returns: the singleton.
    pub fn shared() *Self {
        return &shared_queue;
    }

    /// Queues work for the main thread and wakes the loop; a canceled task's
    /// work is dropped instead.
    ///
    /// - `self`: the queue.
    /// - `context`: what `run` and `drop` get.
    /// - `run`: runs the work.
    /// - `drop`: frees a payload that will never run; null for a callback.
    /// - `task`: the task queuing it, or no task.
    pub fn enqueue(self: *Self, context: ?*anyopaque, run: *const fn (?*anyopaque) void, drop: ?*const fn (?*anyopaque) void, task: mod.Task) void {
        _ = self.push(context, run, drop, task, null);
    }

    /// Queues work for the main thread `after_ms` from the clock's now, and
    /// wakes the loop as queued work does, so a loop that runs on its
    /// waker alone hears a timer due at once (`after_ms` 0); a later one it
    /// finds through `nextDue`. A timer a task sets is that task's: dropped
    /// when it is canceled or its owner forgotten.
    ///
    /// - `self`: the queue.
    /// - `context`: what `run` and `drop` get.
    /// - `run`: runs the work.
    /// - `drop`: frees a payload that will never run; null for a callback.
    /// - `task`: the task setting it, or no task.
    /// - `after_ms`: how long from now; past the clock's end, never due.
    /// - Returns: the timer's id, to cancel it by; 0 when it was not queued
    ///   (its task canceled, or no room, logged), the payload freed.
    pub fn schedule(self: *Self, context: ?*anyopaque, run: *const fn (?*anyopaque) void, drop: ?*const fn (?*anyopaque) void, task: mod.Task, after_ms: u64) u64 {
        return self.push(context, run, drop, task, after_ms);
    }

    /// Drops a timer that has not run; the next drain frees its payload, and
    /// the loop is woken for it.
    ///
    /// - `self`: the queue.
    /// - `timer`: the timer's id; one that ran or was dropped does nothing.
    pub fn cancelTimer(self: *Self, timer: u64) void {
        if (timer == 0) return;
        const payload = mark: {
            self.lock.lock();
            defer self.lock.unlock();
            // Queued, or due in the drain under way and not yet run (skipped there).
            for (self.queuedLocked()) |queued| for (queued) |*entry| {
                if (entry.timer != timer or entry.removed.load(.monotonic)) continue;
                entry.removed.store(true, .monotonic);
                self.noteDroppedLocked(entry);
                break :mark entry.drop != null;
            };
            break :mark false;
        };
        if (payload) self.wakes.wake();
    }

    /// Sets the clock timers are due by: the pass's time.
    ///
    /// - `self`: the queue.
    /// - `now_ms`: the time, on the loop's clock.
    pub fn setTime(self: *Self, now_ms: u64) void {
        self.now_ms.store(now_ms, .monotonic);
    }

    /// The clock timers are due by, as last set.
    ///
    /// - `self`: the queue.
    /// - Returns: the time, on the loop's clock.
    pub fn time(self: *Self) u64 {
        return self.now_ms.load(.monotonic);
    }

    /// When the earliest timer not yet due falls due, or the reapers count
    /// as stalled (a drain then starts another): the loop wakes then.
    ///
    /// - `self`: the queue.
    /// - Returns: the time on the clock, or null when none waits.
    pub fn nextDue(self: *Self) ?u64 {
        self.lock.lock();
        defer self.lock.unlock();
        const earliest: ?u64 = if (self.reapStalledLocked()) self.reap_progress_ms +| Self.reap_stall_ms else null;
        if (self.timer_count == 0) return earliest;
        const now_ms = self.now_ms.load(.monotonic);
        // Kept as timers are set: scanned again only when the one it names
        // was dropped or has come due since (a drain not yet run), or the
        // clock was set back past where it was found.
        const passed = self.earliest_due_ms != null and self.earliest_due_ms.? <= now_ms;
        if (self.earliest_stale or passed or now_ms < self.earliest_found_ms) self.rescanEarliestLocked(now_ms);
        const due = self.earliest_due_ms orelse return earliest;
        return Self.earlier(earliest, due);
    }

    /// How many entries the last drain ran, those dropped not counted: zero
    /// when it ran nothing, so a loop can tell a pass that changed nothing.
    /// On the main thread, after `drain`.
    ///
    /// - `self`: the queue.
    /// - Returns: the count.
    pub fn ranInLastDrain(self: *const Self) usize {
        return self.last_ran;
    }

    /// Takes a slot for a task about to start.
    ///
    /// - `self`: the queue.
    /// - `io`: the `Io` it runs on.
    /// - `owner`: the owner's address, 0 for a detached task.
    /// - Returns: its handle; null when no slot could be had (logged).
    pub fn begin(self: *Self, io: std.Io, owner: usize) ?mod.Task {
        return self.occupy(io, owner) catch |err| {
            log.warn("cannot keep a task: {s}", .{@errorName(err)});
            return null;
        };
    }

    /// Stores a started task's future, for `drain` to reap; one canceled
    /// since `begin` (`Task.forget` on another thread) and still running
    /// hands it back instead, as `cancel` found none to give a reaper.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - `future`: its future (already resolved when it ran inline).
    /// - Returns: its future, for a reaper, when the task was canceled
    ///   before it was stored and has not returned; null otherwise.
    pub fn attach(self: *Self, task: mod.Task, future: std.Io.Future(void)) ?mod.TaskFuture {
        self.lock.lock();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return null;
        slot.attached = true;
        // Left null, as `cancel` leaves it: `drain` frees the slot once the task returns.
        if (slot.canceled and slot.state == .running) return .{ .io = slot.io, .future = future, .task = task };
        slot.future = future;
        return null;
    }

    /// Gives a canceled task its future back when no reaper could take it
    /// off the main thread: the drain after it returns reaps it, so the
    /// main thread never waits on it. One whose slot a drain freed
    /// meanwhile has returned: it is awaited here.
    ///
    /// - `self`: the queue.
    /// - `claimed`: its future, as `cancel`, `attach` or `takeForgotten` handed it out.
    pub fn restore(self: *Self, claimed: mod.TaskFuture) void {
        const kept = keep: {
            self.lock.lock();
            defer self.lock.unlock();
            const slot = self.slotOf(claimed.task) orelse break :keep false;
            slot.future = claimed.future;
            break :keep true;
        };
        if (kept) return;
        var future = claimed.future;
        future.await(claimed.io);
    }

    /// Frees a slot `begin` took for a task that never started.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    pub fn abandon(self: *Self, task: mod.Task) void {
        self.lock.lock();
        defer self.lock.unlock();
        if (self.slotOf(task) == null) return;
        _ = self.releaseLocked(task);
    }

    /// Marks a task returned, lists it for the drain to reap, and wakes the loop.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    pub fn finish(self: *Self, task: mod.Task) void {
        self.lock.lock();
        var io: ?std.Io = null;
        if (self.slotOf(task)) |slot| {
            io = slot.io;
            slot.state = .done;
            self.done_count += 1;
            // Listed still when freed and taken again since its last task returned.
            if (!slot.listed_done) {
                slot.listed_done = true;
                slot.next_done = self.done_slot;
                self.done_slot = task.slot;
            }
        }
        self.lock.unlock();
        self.wakes.wake();
        // Counted after the state is set, sequentially consistent with
        // `waitReturned`'s count and read: a waiter that missed the bump sleeps
        // on the word only after it, and is woken.
        _ = self.ended.fetchAdd(1, .seq_cst);
        if (io != null and self.ended_waiters.load(.seq_cst) != 0) io.?.futexWake(u32, &self.ended.raw, std.math.maxInt(u32));
    }

    /// Sleeps until `task` has returned (or names no task: reaped, stale,
    /// none), on a futex its return wakes, after looking a while first
    /// (`wait_spin`): no polling, and on a fiber `Io` the fiber suspends.
    ///
    /// - `self`: the queue.
    /// - `io`: what it sleeps on: the task's own, which its return wakes.
    /// - `task`: the task.
    /// - Returns: nothing once it has; `error.Canceled` when the waiter was.
    pub fn waitReturned(self: *Self, io: std.Io, task: mod.Task) std.Io.Cancelable!void {
        _ = self.ended_waiters.fetchAdd(1, .seq_cst);
        defer _ = self.ended_waiters.fetchSub(1, .release);
        while (true) {
            const seen = self.ended.load(.seq_cst);
            if (self.hasReturned(task)) return;
            var spins: usize = 0;
            while (spins < Self.wait_spin and self.ended.load(.monotonic) == seen) : (spins += 1) std.atomic.spinLoopHint();
            // A task returned meanwhile: look again before sleeping.
            if (self.ended.load(.monotonic) != seen) continue;
            try io.futexWait(u32, &self.ended.raw, seen);
        }
    }

    /// Installs what wakes the loop; null for none. Returns once no other
    /// thread is still inside the waker it replaced (`TaskWaker.install`).
    ///
    /// - `self`: the queue.
    /// - `waker`: wakes the loop from any thread, or null.
    pub fn setWaker(self: *Self, waker: ?*const fn () void) void {
        self.wakes.install(waker);
    }

    /// Marks a task canceled and drops its queued entries (the next drain
    /// frees them, the loop woken when a payload is among them); one that
    /// has returned is reaped at once.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: its future, for a reaper, when it has not returned; null
    ///   when it has, was canceled already, or is no task.
    pub fn cancel(self: *Self, task: mod.Task) ?mod.TaskFuture {
        // Returned already: reaped now, so nothing of it outlives an owner
        // that forgets it before a drain; awaited once the lock is let go.
        var returned: ?mod.TaskFuture = null;
        var payloads = false;
        const cancellation = cancel: {
            self.lock.lock();
            defer self.lock.unlock();
            const slot = self.slotOf(task) orelse {
                // Reaped already (it returned): what it queued still goes.
                payloads = self.removeLocked(task, 0);
                break :cancel null;
            };
            if (!slot.canceled) payloads = self.removeLocked(task, 0);
            slot.canceled = true;
            if (slot.state == .done and slot.attached) {
                returned = self.releaseLocked(task);
                break :cancel null;
            }
            if (slot.state != .running or !slot.attached) break :cancel null;
            const future = slot.future orelse break :cancel null;
            slot.future = null;
            break :cancel mod.TaskFuture{ .io = slot.io, .future = future, .task = task };
        };
        if (returned) |*reaped| reaped.future.await(reaped.io);
        if (payloads) self.wakes.wake();
        return cancellation;
    }

    /// Takes a task's future for `Task.wait` to await; the task is reaped
    /// as it returns, as ever.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: its future; null when it is no task, was reaped, or its
    ///   future is not there (not stored yet, or handed to a reaper).
    pub fn claim(self: *Self, task: mod.Task) ?mod.TaskFuture {
        self.lock.lock();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return null;
        if (!slot.attached) return null;
        const future = slot.future orelse return null;
        slot.future = null;
        return .{ .io = slot.io, .future = future, .task = task };
    }

    /// Reports whether `task` has returned, or names no task (reaped, stale, none).
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: true once it has.
    pub fn hasReturned(self: *Self, task: mod.Task) bool {
        self.lock.lock();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return true;
        return slot.state == .done;
    }

    /// Queues canceled tasks' futures for a reaper to cancel, off the main
    /// thread (`Future.cancel` waits for the task), and wakes the loop when
    /// the reapers are all inside a cancel already, so it can tell a stall.
    /// With no room, each goes back to its task (`restore`), logged.
    ///
    /// - `self`: the queue.
    /// - `claimed`: the futures, as `cancel`, `attach` or `takeForgotten` handed them out.
    /// - Returns: the `Io` to start a reaper on when none runs (counted as
    ///   running already, so no other caller starts one); null when one
    ///   runs; `error.OutOfMemory` when they went back.
    pub fn queueReaps(self: *Self, claimed: []const mod.TaskFuture) std.mem.Allocator.Error!?std.Io {
        self.lock.lock();
        self.reserveLocked(mod.TaskFuture, &self.reap_queue, claimed.len) catch |err| {
            self.lock.unlock();
            log.warn("no room to queue a canceled task for a reaper, reaped once it returns: {s}", .{@errorName(err)});
            for (claimed) |handed| self.restore(handed);
            return err;
        };
        self.reap_queue.appendSliceAssumeCapacity(claimed);
        self.peak_reap_queue = @max(self.peak_reap_queue, self.reap_queue.items.len);
        const start = self.reapers == 0;
        if (start) self.reapers = 1;
        const stalled = self.reapStalledLocked();
        self.lock.unlock();
        if (stalled) self.wakes.wake();
        return if (start) claimed[0].io else null;
    }

    /// A reaper's next future to cancel, oldest first; with none left, the
    /// reaper is counted out and ends.
    ///
    /// - `self`: the queue.
    /// - `finished`: whether the reaper just finished a cancel.
    /// - Returns: the future; null when none waits.
    pub fn nextReap(self: *Self, finished: bool) ?mod.TaskFuture {
        self.lock.lock();
        if (finished) self.reapers_busy -= 1;
        if (self.reap_next == self.reap_queue.items.len) {
            self.reap_queue.clearRetainingCapacity();
            self.reap_next = 0;
            self.reapers -= 1;
            self.lock.unlock();
            return null;
        }
        const claimed = self.reap_queue.items[self.reap_next];
        self.reap_next += 1;
        self.reapers_busy += 1;
        self.reap_progress_ms = self.now_ms.load(.monotonic);
        const stalled = self.reapStalledLocked();
        self.lock.unlock();
        // More wait behind this cancel: the loop learns when to call it a stall.
        if (stalled) self.wakes.wake();
        return claimed;
    }

    /// Counts out a reaper that could not be started; when it was the last,
    /// the futures waiting go back to their tasks (`restore`), as no reaper
    /// is left to cancel them.
    ///
    /// - `self`: the queue.
    /// - Returns: true when they went back.
    pub fn reaperFailed(self: *Self) bool {
        var orphans: std.ArrayList(mod.TaskFuture) = .empty;
        defer orphans.deinit(std.heap.smp_allocator);
        var first: usize = 0;
        {
            self.lock.lock();
            defer self.lock.unlock();
            self.reapers -= 1;
            if (self.reapers != 0) return false;
            std.mem.swap(std.ArrayList(mod.TaskFuture), &orphans, &self.reap_queue);
            first = self.reap_next;
            self.reap_next = 0;
        }
        for (orphans.items[first..]) |handed| self.restore(handed);
        return true;
    }

    /// The `Io` a task runs on.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: its `Io`; null for no task.
    pub fn ioOf(self: *Self, task: mod.Task) ?std.Io {
        self.lock.lock();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return null;
        return slot.io;
    }

    /// The owner dies, in one pass under the lock: marks every task it
    /// started canceled and drops every entry queued with it as context or
    /// payload, or by one of its tasks (the next drain frees them, the loop
    /// woken when a payload is among them). Marking needs no memory, so no
    /// task of the owner's is left uncanceled.
    ///
    /// - `self`: the queue.
    /// - `owner`: the owner's address.
    /// - Returns: whether one of its tasks holds a future to hand out
    ///   (`takeForgotten`): to reap, or to cancel on a reaper.
    pub fn forget(self: *Self, owner: usize) bool {
        var held = false;
        const payloads = mark: {
            self.lock.lock();
            defer self.lock.unlock();
            var next = self.owned_slot;
            while (next) |index| {
                const slot = &self.slots.items[index];
                next = slot.next_owned;
                if (slot.owner != owner) continue;
                slot.canceled = true;
                held = held or (slot.attached and slot.future != null);
            }
            break :mark self.removeLocked(.{}, owner);
        };
        if (payloads) self.wakes.wake();
        return held;
    }

    /// Hands out the futures of a forgotten owner's tasks, as many as
    /// `batch` holds: those returned reaped (their slots freed), to await;
    /// those running, to cancel on a reaper. Called until it hands out none.
    ///
    /// - `self`: the queue.
    /// - `owner`: the owner `forget` was called for.
    /// - `batch`: where the futures go.
    /// - Returns: the futures handed out, the start of `batch`.
    pub fn takeForgotten(self: *Self, owner: usize, batch: []mod.TaskFuture) []mod.TaskFuture {
        self.lock.lock();
        defer self.lock.unlock();
        var count: usize = 0;
        var next = self.owned_slot;
        while (next) |index| {
            if (count == batch.len) break;
            const slot = &self.slots.items[index];
            // Read first: freeing the slot unlinks it.
            next = slot.next_owned;
            if (slot.owner != owner or !slot.canceled or !slot.attached) continue;
            const future = slot.future orelse continue;
            const task = mod.Task{ .slot = index, .generation = slot.generation };
            if (slot.state == .done) {
                batch[count] = self.releaseLocked(task).?;
            } else {
                batch[count] = .{ .io = slot.io, .future = future, .task = task };
                slot.future = null;
            }
            count += 1;
        }
        return batch[0..count];
    }

    /// Drops every entry queued, due or not, freeing payloads: what never
    /// runs once the loop has ended.
    ///
    /// - `self`: the queue.
    pub fn discardQueued(self: *Self) void {
        var dropped: std.ArrayList(mod.TaskEntry) = .empty;
        defer dropped.deinit(std.heap.smp_allocator);
        {
            self.lock.lock();
            defer self.lock.unlock();
            std.mem.swap(std.ArrayList(mod.TaskEntry), &dropped, &self.entries);
            self.timer_count = 0;
            self.setEarliestLocked(null, 0);
            // Called from a callback: the drain under way frees the rest.
            for (self.draining.items[self.draining_next.load(.monotonic)..]) |*entry| entry.removed.store(true, .monotonic);
        }
        for (dropped.items) |*entry| entry.discard();
    }

    /// On the main thread: reaps the tasks that returned, then runs the
    /// entries queued before it began that are due (timers by the clock),
    /// oldest first, each once, and frees what was dropped. Entries queued
    /// while they run wait for the next drain; timers not yet due stay
    /// queued. It consumes the wake standing, so work queued from here on
    /// wakes the loop again. Every `compact_every` drains it fits the lists
    /// to their use.
    ///
    /// - `self`: the queue.
    /// - Returns: the `Io` to start another reaper on when the reapers have
    ///   stalled (counted as running already); null otherwise.
    pub fn drain(self: *Self) ?std.Io {
        var shortfall: ?std.mem.Allocator.Error = null;
        var reaper: ?std.Io = null;
        const end = reap: {
            self.lock.lock();
            defer self.lock.unlock();
            // Called from a callback of the drain under way: that drain goes on,
            // and this one ran nothing.
            if (self.draining_active) {
                self.last_ran = 0;
                return null;
            }
            self.wakes.consume();
            if (self.reapStalledLocked() and self.now_ms.load(.monotonic) -| self.reap_progress_ms >= Self.reap_stall_ms) {
                self.reapers += 1;
                self.reap_progress_ms = self.now_ms.load(.monotonic);
                reaper = self.reap_queue.items[self.reap_next].io;
            }
            self.reapLocked() catch |err| {
                shortfall = err;
            };
            break :reap self.next_sequence;
        };
        if (shortfall) |err| log.warn("a returned task waits a pass to be reaped: {s}", .{@errorName(err)});
        // Off the lock: a task marks itself returned just before its future
        // resolves, so the await may block (or, on an evented `Io`, suspend).
        for (self.reaping.items) |*returned| returned.future.await(returned.io);
        self.reaping.clearRetainingCapacity();
        self.beginDraining(end) catch |err| {
            log.warn("work for the main thread waits a pass: {s}", .{@errorName(err)});
        };
        // Run from `draining` without the lock, the cursor stored before each
        // is read: a callback that forgets its owner or cancels a task marks
        // what the owner or task queued after it removed, so nothing runs on
        // an owner freed earlier in this drain. The list is the drain's
        // alone until it ends: no other thread moves or grows it.
        var index: usize = 0;
        var ran: usize = 0;
        while (index < self.draining.items.len) : (index += 1) {
            const entry = &self.draining.items[index];
            self.draining_next.store(index + 1, .monotonic);
            if (entry.removed.load(.monotonic)) {
                entry.discard();
                continue;
            }
            entry.run(entry.context);
            ran += 1;
        }
        self.last_ran = ran;
        self.endDraining();
        self.passes += 1;
        if (self.passes >= Self.compact_every) self.compact();
        return reaper;
    }

    /// Reports whether a drain has work: work due now, a dropped payload to
    /// free, or a task to reap. Timers not yet due, and dropped callbacks
    /// (nothing to free), do not count.
    ///
    /// - `self`: the queue.
    /// - Returns: true while any.
    pub fn pending(self: *Self) bool {
        self.lock.lock();
        defer self.lock.unlock();
        if (self.live_count != 0) return true;
        const now_ms = self.now_ms.load(.monotonic);
        for (self.entries.items) |*entry| {
            if (if (entry.removed.load(.monotonic)) entry.drop != null else entry.due_ms <= now_ms) return true;
        }
        for (self.draining.items[self.draining_next.load(.monotonic)..]) |*entry| {
            if (!entry.removed.load(.monotonic) or entry.drop != null) return true;
        }
        return false;
    }

    /// Queues an entry for the main thread, now or `after_ms` from the
    /// clock's now, and wakes the loop: `enqueue` and `schedule`. A canceled
    /// task's entry, or one with no room (logged), is freed instead.
    ///
    /// - `self`: the queue.
    /// - `context`: what `run` and `drop` get.
    /// - `run`: runs the work.
    /// - `drop`: frees a payload that will never run; null for a callback.
    /// - `task`: the task queuing it, or no task.
    /// - `after_ms`: how long from now for a timer; null for at once.
    /// - Returns: the timer's id; 0 for none, or when it was not queued.
    fn push(self: *Self, context: ?*anyopaque, run: *const fn (?*anyopaque) void, drop: ?*const fn (?*anyopaque) void, task: mod.Task, after_ms: ?u64) u64 {
        self.lock.lock();
        self.reserveLocked(mod.TaskEntry, &self.entries, 1) catch |err| {
            self.lock.unlock();
            log.warn("work for the main thread dropped: {s}", .{@errorName(err)});
            if (drop) |free| free(context);
            return 0;
        };
        const slot = self.slotOf(task);
        var entry = mod.TaskEntry{ .context = context, .run = run, .drop = drop, .task = task, .owner = if (slot) |held| held.owner else 0, .sequence = self.next_sequence };
        if (slot != null and slot.?.canceled) {
            self.lock.unlock();
            entry.discard();
            return 0;
        }
        self.next_sequence += 1;
        if (after_ms) |delay| {
            self.next_timer += 1;
            entry.timer = self.next_timer;
            // Saturating: a far-off timer (`maxInt`) never comes due rather than wrapping into the past.
            entry.due_ms = self.now_ms.load(.monotonic) +| delay;
            self.timer_count += 1;
            self.earliest_due_ms = Self.earlier(self.earliest_due_ms, entry.due_ms);
        }
        self.entries.appendAssumeCapacity(entry);
        self.peak_queued = @max(self.peak_queued, self.entries.items.len);
        self.lock.unlock();
        self.wakes.wake();
        return entry.timer;
    }

    /// Takes a slot, a free one first, for a task about to start, linking
    /// it into the owned list when it has an owner. The lock is taken.
    ///
    /// - `self`: the queue.
    /// - `io`: the `Io` it runs on.
    /// - `owner`: the owner's address, 0 for a detached task.
    /// - Returns: its handle; `error.OutOfMemory` when there is no room for one.
    fn occupy(self: *Self, io: std.Io, owner: usize) std.mem.Allocator.Error!mod.Task {
        self.lock.lock();
        defer self.lock.unlock();
        const index: u32 = find: while (true) {
            if (self.free_slot) |free| {
                self.free_slot = self.slots.items[free].next_free;
                break :find free;
            }
            if (self.slots.items.len < self.slots.capacity) {
                self.slots.appendAssumeCapacity(.{});
                break :find @intCast(self.slots.items.len - 1);
            }
            // Room is made off the lock: look again once it is back.
            try self.reserveLocked(mod.TaskSlot, &self.slots, 1);
        };
        const slot = &self.slots.items[index];
        // Generation 0 is no task's.
        self.next_generation +%= 1;
        if (self.next_generation == 0) self.next_generation = 1;
        slot.occupy(self.next_generation, owner, io);
        slot.next_free = null;
        self.live_count += 1;
        self.peak_live = @max(self.peak_live, self.live_count);
        if (owner != 0) {
            slot.prev_owned = null;
            slot.next_owned = self.owned_slot;
            if (self.owned_slot) |head| self.slots.items[head].prev_owned = index;
            self.owned_slot = index;
        }
        return .{ .slot = index, .generation = self.next_generation };
    }

    /// Frees the slot `task` holds: unlinks it from the owned list, puts it
    /// on the free list, and hands back its future. The lock is held.
    ///
    /// - `self`: the queue.
    /// - `task`: the task, its slot holding it still.
    /// - Returns: its future, to await off the lock; null when a waiter or
    ///   reaper holds it, or it never started.
    fn releaseLocked(self: *Self, task: mod.Task) ?mod.TaskFuture {
        const slot = &self.slots.items[task.slot];
        if (slot.state == .done) self.done_count -= 1;
        if (slot.owner != 0) {
            if (slot.prev_owned) |prev| self.slots.items[prev].next_owned = slot.next_owned else self.owned_slot = slot.next_owned;
            if (slot.next_owned) |next| self.slots.items[next].prev_owned = slot.prev_owned;
            slot.prev_owned = null;
            slot.next_owned = null;
        }
        self.live_count -= 1;
        const reaped = slot.reap(task);
        slot.next_free = self.free_slot;
        self.free_slot = task.slot;
        return reaped;
    }

    /// Frees the slots of the tasks in the returned list whose futures are
    /// stored, gathering their futures in `reaping` for the drain to await;
    /// those not stored yet (`attach` to come), or with no room for them,
    /// stay listed for the next drain. The lock is held, let go while room
    /// is made.
    ///
    /// - `self`: the queue.
    /// - Returns: nothing; `error.OutOfMemory` when not all could be reaped
    ///   (the rest wait a drain).
    fn reapLocked(self: *Self) std.mem.Allocator.Error!void {
        if (self.done_count == 0) return;
        var shortfall: ?std.mem.Allocator.Error = null;
        // Room for every returned task, made off the lock; more may return meanwhile.
        while (self.reaping.capacity < self.done_count) {
            self.reserveLocked(mod.TaskFuture, &self.reaping, self.done_count) catch |err| {
                shortfall = err;
                break;
            };
        }
        var next = self.done_slot;
        self.done_slot = null;
        while (next) |index| {
            const slot = &self.slots.items[index];
            next = slot.next_done;
            // Freed since (a cancel, a forget), or taken again and running: dropped from the list.
            if (slot.state != .done) {
                slot.listed_done = false;
                continue;
            }
            if (!slot.attached or (slot.future != null and self.reaping.items.len == self.reaping.capacity)) {
                slot.next_done = self.done_slot;
                self.done_slot = index;
                continue;
            }
            slot.listed_done = false;
            if (self.releaseLocked(.{ .slot = index, .generation = slot.generation })) |future| self.reaping.appendAssumeCapacity(future);
        }
        self.peak_reaping = @max(self.peak_reaping, self.reaping.items.len);
        if (shortfall) |err| return err;
    }

    /// Moves the entries dropped, and those due now and queued before `end`,
    /// out of `entries` to `draining`, in order, in one pass; the rest stay
    /// queued. When every entry goes (no timer waits, none queued since
    /// `end`), the two lists trade buffers instead. Marks the drain under way.
    ///
    /// - `self`: the queue.
    /// - `end`: the queuing order the drain began at (`next_sequence`).
    /// - Returns: nothing; `error.OutOfMemory` with no room for them all,
    ///   when none move and they wait a drain.
    fn beginDraining(self: *Self, end: u64) std.mem.Allocator.Error!void {
        self.lock.lock();
        defer self.lock.unlock();
        self.draining.clearRetainingCapacity();
        self.draining_next.store(0, .monotonic);
        self.draining_active = true;
        if (self.timer_count == 0 and self.next_sequence == end) {
            std.mem.swap(std.ArrayList(mod.TaskEntry), &self.entries, &self.draining);
            self.setEarliestLocked(null, 0);
            return;
        }
        // Room for them all, made off the lock, while more may be queued.
        while (self.draining.capacity < self.entries.items.len) try self.reserveLocked(mod.TaskEntry, &self.draining, self.entries.items.len);
        const now_ms = self.now_ms.load(.monotonic);
        var kept: usize = 0;
        var timers: usize = 0;
        var earliest: ?u64 = null;
        for (self.entries.items) |entry| {
            if (entry.removed.load(.monotonic) or (entry.sequence < end and entry.due_ms <= now_ms)) {
                self.draining.appendAssumeCapacity(entry);
                continue;
            }
            self.entries.items[kept] = entry;
            kept += 1;
            if (entry.timer == 0) continue;
            timers += 1;
            if (entry.due_ms > now_ms) earliest = Self.earlier(earliest, entry.due_ms);
        }
        self.entries.shrinkRetainingCapacity(kept);
        self.timer_count = timers;
        self.setEarliestLocked(earliest, now_ms);
        self.peak_queued = @max(self.peak_queued, self.draining.items.len);
    }

    /// Ends the drain under way: empties `draining`, keeping its room.
    ///
    /// - `self`: the queue.
    fn endDraining(self: *Self) void {
        self.lock.lock();
        defer self.lock.unlock();
        self.draining.clearRetainingCapacity();
        self.draining_next.store(0, .monotonic);
        self.draining_active = false;
    }

    /// Fits the lists to their use since they were last fitted: one with room
    /// for more than four times its peak keeps twice it (`min_capacity` at
    /// the least), and the slots past the last in use are trimmed, the free
    /// list rebuilt lowest first so new tasks fill from the front. On the
    /// main thread, after a drain; allocates and frees off the lock.
    ///
    /// - `self`: the queue.
    fn compact(self: *Self) void {
        const peaks = peaks: {
            self.lock.lock();
            defer self.lock.unlock();
            const peaks = [4]usize{ self.peak_queued, self.peak_reaping, self.peak_reap_queue, self.peak_live };
            self.peak_queued = self.entries.items.len;
            self.peak_reaping = 0;
            self.peak_reap_queue = self.reap_queue.items.len;
            self.peak_live = self.live_count;
            self.trimSlotsLocked(peaks[3]);
            break :peaks peaks;
        };
        self.passes = 0;
        self.fit(mod.TaskEntry, &self.entries, peaks[0]);
        self.fit(mod.TaskEntry, &self.draining, peaks[0]);
        self.fit(mod.TaskFuture, &self.reaping, peaks[1]);
        self.fit(mod.TaskFuture, &self.reap_queue, peaks[2]);
        self.fit(mod.TaskSlot, &self.slots, peaks[3]);
    }

    /// Trims the free slots past the last in use, when the slots far
    /// outnumber the peak, and rebuilds the free list lowest first. The lock
    /// is held.
    ///
    /// - `self`: the queue.
    /// - `peak`: the most tasks live at once since the last fitting.
    fn trimSlotsLocked(self: *Self, peak: usize) void {
        if (self.slots.items.len <= 2 * @max(peak, Self.min_capacity)) return;
        var len = self.slots.items.len;
        // A free slot still listed as returned stays: the drain drops it from that list first.
        while (len > 0 and self.slots.items[len - 1].state == .free and !self.slots.items[len - 1].listed_done) len -= 1;
        self.slots.shrinkRetainingCapacity(len);
        self.free_slot = null;
        var index: u32 = @intCast(len);
        while (index > 0) {
            index -= 1;
            const slot = &self.slots.items[index];
            if (slot.state != .free) continue;
            slot.next_free = self.free_slot;
            self.free_slot = index;
        }
    }

    /// Shrinks `list`'s room to twice `peak` (`min_capacity` at the least)
    /// when it holds more than twice that, allocating and freeing off the
    /// lock; one grown past the new room meanwhile is left as it is.
    ///
    /// - `self`: the queue.
    /// - `T`: the list's item type.
    /// - `list`: the list, one of the queue's.
    /// - `peak`: the most items it held since the last fitting.
    fn fit(self: *Self, comptime T: type, list: *std.ArrayList(T), peak: usize) void {
        const room = @max(2 * peak, Self.min_capacity);
        {
            self.lock.lock();
            defer self.lock.unlock();
            if (list.capacity <= 2 * room) return;
        }
        const fresh = std.heap.smp_allocator.alloc(T, room) catch return;
        self.lock.lock();
        const spare = if (list.items.len > fresh.len or list.capacity <= 2 * room) fresh else swap: {
            @memcpy(fresh[0..list.items.len], list.items);
            const old = list.allocatedSlice();
            list.items = fresh[0..list.items.len];
            list.capacity = fresh.len;
            break :swap old;
        };
        self.lock.unlock();
        std.heap.smp_allocator.free(spare);
    }

    /// Reports whether futures wait for a reaper while every reaper is
    /// inside a cancel: a stall once `reap_stall_ms` pass. The lock is held.
    ///
    /// - `self`: the queue.
    /// - Returns: true when they do.
    fn reapStalledLocked(self: *Self) bool {
        return self.reap_next < self.reap_queue.items.len and self.reapers != 0 and self.reapers_busy == self.reapers;
    }

    /// Makes room for `count` more items in `list` without allocating or
    /// freeing under the lock, which is held on the way in and out but let go
    /// while the room is allocated and the old buffer freed: the caller
    /// rereads whatever it read before.
    ///
    /// - `self`: the queue.
    /// - `T`: the list's item type.
    /// - `list`: the list, one of the queue's.
    /// - `count`: how many more items it must hold.
    /// - Returns: nothing once there is room; `error.OutOfMemory` otherwise.
    fn reserveLocked(self: *Self, comptime T: type, list: *std.ArrayList(T), count: usize) std.mem.Allocator.Error!void {
        while (list.capacity - list.items.len < count) {
            const want = @max(list.items.len + count, list.capacity * 2, 8);
            self.lock.unlock();
            const fresh = std.heap.smp_allocator.alloc(T, want) catch |err| {
                self.lock.lock();
                return err;
            };
            self.lock.lock();
            // Room made meanwhile, or more needed than allocated: let it go and look again.
            const spare = if (list.capacity - list.items.len >= count or fresh.len < list.items.len + count) fresh else swap: {
                @memcpy(fresh[0..list.items.len], list.items);
                const old = list.allocatedSlice();
                list.items = fresh[0..list.items.len];
                list.capacity = fresh.len;
                break :swap old;
            };
            self.lock.unlock();
            std.heap.smp_allocator.free(spare);
            self.lock.lock();
        }
    }

    /// Marks the earliest due time for a scan when the timer it names is the
    /// one dropped. The lock is held.
    ///
    /// - `self`: the queue.
    /// - `entry`: the entry just marked removed.
    fn noteDroppedLocked(self: *Self, entry: *const mod.TaskEntry) void {
        if (entry.timer != 0 and entry.due_ms == self.earliest_due_ms) self.earliest_stale = true;
    }

    /// Sets the earliest due time anew from the timers queued and not yet
    /// due, for `nextDue` when the kept one was dropped, has come due, or
    /// the clock was set back past it. The lock is held.
    ///
    /// - `self`: the queue.
    /// - `now_ms`: the clock's time.
    fn rescanEarliestLocked(self: *Self, now_ms: u64) void {
        var earliest: ?u64 = null;
        for (self.entries.items) |*entry| {
            if (entry.timer == 0 or entry.removed.load(.monotonic) or entry.due_ms <= now_ms) continue;
            earliest = Self.earlier(earliest, entry.due_ms);
        }
        self.setEarliestLocked(earliest, now_ms);
    }

    /// Records the earliest due time of the timers queued, found at
    /// `found_ms`, as no longer stale. The lock is held.
    ///
    /// - `self`: the queue.
    /// - `earliest`: the earliest due time not yet due; null for none.
    /// - `found_ms`: the clock's time it was found at; 0 with no timers queued.
    fn setEarliestLocked(self: *Self, earliest: ?u64, found_ms: u64) void {
        self.earliest_due_ms = earliest;
        self.earliest_stale = false;
        self.earliest_found_ms = found_ms;
    }

    /// The earlier of an earliest due time so far and another.
    ///
    /// - `earliest`: the earliest so far; null for none yet.
    /// - `due_ms`: the due time to weigh against it.
    /// - Returns: the earlier of the two.
    fn earlier(earliest: ?u64, due_ms: u64) u64 {
        return if (earliest) |due| @min(due, due_ms) else due_ms;
    }

    /// The entries still to run or free: those queued, and those of the drain
    /// under way not yet taken. The lock is held.
    ///
    /// - `self`: the queue.
    /// - Returns: both, as slices into the queue's lists.
    fn queuedLocked(self: *Self) [2][]mod.TaskEntry {
        return .{ self.entries.items, self.draining.items[self.draining_next.load(.monotonic)..] };
    }

    /// The slot `task` names, while it still holds that task; the lock is held.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: the slot, or null for no task or a stale handle.
    fn slotOf(self: *Self, task: mod.Task) ?*mod.TaskSlot {
        if (task.generation == 0 or task.slot >= self.slots.items.len) return null;
        const slot = &self.slots.items[task.slot];
        if (slot.generation != task.generation or slot.state == .free) return null;
        return slot;
    }

    /// Marks removed every entry `task` queued, or whose context or task's
    /// owner is `context`, queued or due in the drain under way: none runs,
    /// and the next drain frees them. The lock is held; nothing allocates.
    ///
    /// - `self`: the queue.
    /// - `task`: the task whose entries go, or no task.
    /// - `context`: the context whose entries go, or 0 for none.
    /// - Returns: whether a payload was among them, for the caller to wake
    ///   the loop to free it once the lock is let go.
    fn removeLocked(self: *Self, task: mod.Task, context: usize) bool {
        var payloads = false;
        for (self.queuedLocked()) |queued| for (queued) |*entry| {
            if (entry.removed.load(.monotonic) or !entry.matches(task, context)) continue;
            entry.removed.store(true, .monotonic);
            self.noteDroppedLocked(entry);
            payloads = payloads or entry.drop != null;
        };
        return payloads;
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    std.testing.refAllDecls(@This());
}
