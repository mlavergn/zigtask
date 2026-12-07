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
/// The lock guards list changes only: nothing allocates, frees, calls a
/// callback, a payload's `deinit` or the waker, or awaits a future under it.
/// Work dropped (`cancel`, `forget`, `cancelTimer`) is marked removed where it
/// sits, and the next drain frees it on the main thread.
pub const TaskQueue = struct {
    const Self = @This();

    /// Guards everything below; held only to change the lists.
    lock: std.atomic.Mutex = .unlocked,
    /// The entries waiting for the main thread, oldest first.
    entries: std.ArrayList(mod.TaskEntry) = .empty,
    /// The tasks started, by slot.
    slots: std.ArrayList(mod.TaskSlot) = .empty,
    /// The main thread's clock, the pass's time (the loop sets it each pass, `Task.setTime`).
    now_ms: u64 = 0,
    /// What wakes the loop when work is queued or a task returns,
    /// installed by the loop (`Task.setWaker`); null for a loop that
    /// never sleeps.
    waker: std.atomic.Value(?*const fn () void) = .init(null),
    /// How many threads are inside the waker now, so `setWaker` can wait them
    /// out before the loop tears down what the waker calls.
    waking: std.atomic.Value(u32) = .init(0),
    /// The last timer id handed out.
    next_timer: u64 = 0,
    /// The queuing order the next entry takes (`TaskEntry.sequence`).
    next_sequence: u64 = 0,
    /// The entries a drain under way runs, oldest first, moved out of
    /// `entries` in one pass as it began.
    draining: std.ArrayList(mod.TaskEntry) = .empty,
    /// The next of `draining` to run.
    draining_next: usize = 0,
    /// Whether a drain is under way, so a drain called from one of its
    /// callbacks returns at once (what was queued meanwhile waits).
    draining_active: bool = false,

    /// The process's queue.
    var shared_queue: Self = .{};
    /// How many wakes this thread is inside, so a waker that calls
    /// `setWaker` does not wait for itself.
    threadlocal var wake_depth: u32 = 0;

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
            self.acquire();
            defer self.lock.unlock();
            // Queued, or due in the drain under way and not yet run (skipped there).
            for (self.queuedLocked()) |queued| for (queued) |*entry| {
                if (entry.removed or entry.timer != timer) continue;
                entry.removed = true;
                break :mark entry.drop != null;
            };
            break :mark false;
        };
        if (payload) self.wake();
    }

    /// Sets the clock timers are due by: the pass's time.
    ///
    /// - `self`: the queue.
    /// - `now_ms`: the time, on the loop's clock.
    pub fn setTime(self: *Self, now_ms: u64) void {
        self.acquire();
        defer self.lock.unlock();
        self.now_ms = now_ms;
    }

    /// The clock timers are due by, as last set.
    ///
    /// - `self`: the queue.
    /// - Returns: the time, on the loop's clock.
    pub fn time(self: *Self) u64 {
        self.acquire();
        defer self.lock.unlock();
        return self.now_ms;
    }

    /// When the earliest timer not yet due falls due: the loop wakes then.
    ///
    /// - `self`: the queue.
    /// - Returns: the time on the clock, or null when none waits.
    pub fn nextDue(self: *Self) ?u64 {
        self.acquire();
        defer self.lock.unlock();
        var earliest: ?u64 = null;
        for (self.entries.items) |entry| {
            if (entry.removed or entry.due_ms <= self.now_ms) continue;
            if (earliest == null or entry.due_ms < earliest.?) earliest = entry.due_ms;
        }
        return earliest;
    }

    /// Takes a slot for a task about to start.
    ///
    /// - `self`: the queue.
    /// - `io`: the `Io` it runs on.
    /// - `owner`: the owner's address, 0 for a detached task.
    /// - Returns: its handle; null when no slot could be had (logged).
    pub fn begin(self: *Self, io: std.Io, owner: usize) ?mod.Task {
        self.acquire();
        defer self.lock.unlock();
        const index = find: while (true) {
            for (self.slots.items, 0..) |*slot, at| {
                if (slot.state == .free) break :find at;
            }
            if (self.slots.items.len < self.slots.capacity) {
                self.slots.appendAssumeCapacity(.{});
                break :find self.slots.items.len - 1;
            }
            // Room is made off the lock: look again once it is back.
            self.reserveLocked(mod.TaskSlot, &self.slots, 1) catch |err| {
                log.warn("cannot keep a task: {s}", .{@errorName(err)});
                return null;
            };
        };
        const slot = &self.slots.items[index];
        // Generation 0 is no task's.
        var generation = slot.generation +% 1;
        if (generation == 0) generation = 1;
        slot.* = .{ .generation = generation, .state = .running, .owner = owner, .io = io };
        return .{ .slot = @intCast(index), .generation = generation };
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
        self.acquire();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return null;
        slot.attached = true;
        // Left null, as `cancel` leaves it: `drain` frees the slot once the task returns.
        if (slot.canceled and slot.state == .running) return .{ .io = slot.io, .future = future };
        slot.future = future;
        return null;
    }

    /// Gives a canceled task its future back when no reaper could take it
    /// off the main thread: the drain after it returns reaps it, so the
    /// main thread never waits on it.
    ///
    /// - `self`: the queue.
    /// - `task`: the canceled task.
    /// - `future`: its future, as `cancel` or `attach` handed it out.
    pub fn restore(self: *Self, task: mod.Task, future: std.Io.Future(void)) void {
        self.acquire();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return;
        slot.future = future;
    }

    /// Frees a slot `begin` took for a task that never started.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    pub fn abandon(self: *Self, task: mod.Task) void {
        self.acquire();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return;
        slot.state = .free;
        slot.attached = false;
        slot.future = null;
    }

    /// Marks a task returned and wakes the loop to reap it.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    pub fn finish(self: *Self, task: mod.Task) void {
        self.acquire();
        if (self.slotOf(task)) |slot| slot.state = .done;
        self.lock.unlock();
        self.wake();
    }

    /// Installs what wakes the loop; null for none. Returns once no other
    /// thread is still inside the waker it replaced, so the loop may tear
    /// down what that waker calls as soon as this returns, though a task
    /// still running queues work meanwhile. A waker may call it: it does not
    /// wait for the wake it is called from.
    ///
    /// - `self`: the queue.
    /// - `waker`: wakes the loop from any thread, or null.
    pub fn setWaker(self: *Self, waker: ?*const fn () void) void {
        self.waker.store(waker, .seq_cst);
        // Sequentially consistent, as the store above and the wake's count and
        // read are: an acquire load here could be ordered before the store and
        // miss a wake in flight.
        while (self.waking.load(.seq_cst) > Self.wake_depth) std.atomic.spinLoopHint();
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
            self.acquire();
            defer self.lock.unlock();
            const slot = self.slotOf(task) orelse {
                // Reaped already (it returned): what it queued still goes.
                payloads = self.removeLocked(task, 0);
                break :cancel null;
            };
            if (!slot.canceled) payloads = self.removeLocked(task, 0);
            slot.canceled = true;
            if (slot.state == .done and slot.attached) {
                returned = slot.reap();
                break :cancel null;
            }
            if (slot.state != .running or !slot.attached) break :cancel null;
            const future = slot.future orelse break :cancel null;
            slot.future = null;
            break :cancel mod.TaskFuture{ .io = slot.io, .future = future };
        };
        if (returned) |*reaped| reaped.future.await(reaped.io);
        if (payloads) self.wake();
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
        self.acquire();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return null;
        if (!slot.attached) return null;
        const future = slot.future orelse return null;
        slot.future = null;
        return .{ .io = slot.io, .future = future };
    }

    /// Reports whether `task` has returned, or names no task (reaped, stale, none).
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: true once it has returned.
    pub fn hasReturned(self: *Self, task: mod.Task) bool {
        self.acquire();
        defer self.lock.unlock();
        const slot = self.slotOf(task) orelse return true;
        return slot.state == .done;
    }

    /// The `Io` a task runs on.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: its `Io`; null for no task.
    pub fn ioOf(self: *Self, task: mod.Task) ?std.Io {
        self.acquire();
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
    /// - Returns: the tasks just canceled, for the caller to `Task.cancel`
    ///   (reap, or hand to a reaper), owned by the caller (`release`); short
    ///   of some when the list could not be had (logged): those run to the
    ///   end, their work still dropped, and the drain after reaps them.
    pub fn forget(self: *Self, owner: usize) std.ArrayList(mod.Task) {
        var tasks: std.ArrayList(mod.Task) = .empty;
        const payloads = mark: {
            self.acquire();
            defer self.lock.unlock();
            self.reserveForSlotsLocked(mod.Task, &tasks) catch |err| {
                log.warn("a dying owner's task is canceled without a reaper: {s}", .{@errorName(err)});
            };
            for (self.slots.items, 0..) |*slot, index| {
                if (slot.state == .free or slot.canceled or slot.owner != owner) continue;
                slot.canceled = true;
                if (tasks.items.len < tasks.capacity) tasks.appendAssumeCapacity(.{ .slot = @intCast(index), .generation = slot.generation });
            }
            break :mark self.removeLocked(.{}, owner);
        };
        if (payloads) self.wake();
        return tasks;
    }

    /// Frees a list `forget` returned.
    ///
    /// - `self`: the queue.
    /// - `tasks`: the list.
    pub fn release(self: *const Self, tasks: *std.ArrayList(mod.Task)) void {
        _ = self;
        tasks.deinit(std.heap.smp_allocator);
    }

    /// Drops every entry queued, due or not, freeing payloads: what never
    /// runs once the loop has ended.
    ///
    /// - `self`: the queue.
    pub fn discardQueued(self: *Self) void {
        var dropped: std.ArrayList(mod.TaskEntry) = .empty;
        defer dropped.deinit(std.heap.smp_allocator);
        {
            self.acquire();
            defer self.lock.unlock();
            std.mem.swap(std.ArrayList(mod.TaskEntry), &dropped, &self.entries);
            // Called from a callback: the drain under way frees the rest.
            for (self.draining.items[self.draining_next..]) |*entry| entry.removed = true;
        }
        for (dropped.items) |*entry| entry.discard();
    }

    /// On the main thread: reaps the tasks that returned, then runs the
    /// entries queued before it began that are due (timers by the clock),
    /// oldest first, each once, taking each out of the queue as it runs,
    /// and frees what was dropped. Entries queued while they run wait for
    /// the next drain; timers not yet due stay queued.
    ///
    /// - `self`: the queue.
    pub fn drain(self: *Self) void {
        var reaped: std.ArrayList(mod.TaskFuture) = .empty;
        defer reaped.deinit(std.heap.smp_allocator);
        const end = reap: {
            self.acquire();
            defer self.lock.unlock();
            // Called from a callback of the drain under way: that drain goes on.
            if (self.draining_active) return;
            // Room first, made off the lock: a slot is freed only once its future is held.
            self.reserveForSlotsLocked(mod.TaskFuture, &reaped) catch |err| {
                log.warn("a returned task waits a pass to be reaped: {s}", .{@errorName(err)});
            };
            for (self.slots.items) |*slot| {
                if (slot.state != .done or !slot.attached or reaped.items.len == reaped.capacity) continue;
                if (slot.reap()) |future| reaped.appendAssumeCapacity(future);
            }
            break :reap self.next_sequence;
        };
        // Off the lock: a task marks itself returned just before its future
        // resolves, so the await may block (or, on an evented `Io`, suspend).
        for (reaped.items) |*returned| returned.future.await(returned.io);
        // The entries due, and those dropped, moved in one pass to the
        // draining list, then taken one at a time from it: a callback that
        // forgets its owner or cancels a task marks what the owner or task
        // queued after it removed, so nothing runs on an owner freed earlier
        // in this drain, and no entry is scanned or moved twice.
        self.beginDraining(end);
        while (self.takeDraining()) |entry| {
            if (entry.removed) entry.discard() else entry.run(entry.context);
        }
    }

    /// Reports whether a drain has work: work due now, a dropped payload to
    /// free, or a task to reap. Timers not yet due, and dropped callbacks
    /// (nothing to free), do not count.
    ///
    /// - `self`: the queue.
    /// - Returns: true while any.
    pub fn pending(self: *Self) bool {
        self.acquire();
        defer self.lock.unlock();
        for (self.entries.items) |entry| {
            if (if (entry.removed) entry.drop != null else entry.due_ms <= self.now_ms) return true;
        }
        for (self.draining.items[self.draining_next..]) |entry| if (!entry.removed or entry.drop != null) return true;
        for (self.slots.items) |*slot| if (slot.state != .free) return true;
        return false;
    }

    /// Reports whether `task` was canceled.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: true when it was; false for no task or one reaped.
    pub fn isCanceled(self: *Self, task: mod.Task) bool {
        self.acquire();
        defer self.lock.unlock();
        return self.isCanceledLocked(task);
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
        self.acquire();
        self.reserveLocked(mod.TaskEntry, &self.entries, 1) catch |err| {
            self.lock.unlock();
            log.warn("work for the main thread dropped: {s}", .{@errorName(err)});
            if (drop) |free| free(context);
            return 0;
        };
        var entry = mod.TaskEntry{ .context = context, .run = run, .drop = drop, .task = task, .owner = self.ownerOfLocked(task), .sequence = self.nextSequenceLocked() };
        if (after_ms) |delay| {
            self.next_timer += 1;
            entry.timer = self.next_timer;
            // Saturating: a far-off timer (`maxInt`) never comes due rather than wrapping into the past.
            entry.due_ms = self.now_ms +| delay;
        }
        if (self.isCanceledLocked(task)) {
            self.lock.unlock();
            entry.discard();
            return 0;
        }
        self.entries.appendAssumeCapacity(entry);
        self.lock.unlock();
        self.wake();
        return entry.timer;
    }

    /// Wakes the loop, when it installed a waker.
    ///
    /// - `self`: the queue.
    fn wake(self: *Self) void {
        // Counted in before the waker is read, sequentially consistent with
        // `setWaker`'s store and wait: a waker read here is waited for there.
        _ = self.waking.fetchAdd(1, .seq_cst);
        Self.wake_depth += 1;
        defer {
            Self.wake_depth -= 1;
            _ = self.waking.fetchSub(1, .release);
        }
        if (self.waker.load(.seq_cst)) |waker| waker();
    }

    /// The queuing order for an entry being made; the lock is held.
    ///
    /// - `self`: the queue.
    /// - Returns: the order.
    fn nextSequenceLocked(self: *Self) u64 {
        const sequence = self.next_sequence;
        self.next_sequence += 1;
        return sequence;
    }

    /// Moves the entries dropped, and those due now and queued before `end`,
    /// out of `entries` to `draining`, in order, in one pass; the rest stay
    /// queued. With no room for them all (out of memory), none move and they
    /// wait a drain.
    ///
    /// - `self`: the queue.
    /// - `end`: the queuing order the drain began at (`next_sequence`).
    fn beginDraining(self: *Self, end: u64) void {
        self.acquire();
        defer self.lock.unlock();
        self.draining.clearRetainingCapacity();
        self.draining_next = 0;
        self.draining_active = true;
        // Room for them all, made off the lock, while more may be queued.
        while (self.draining.capacity < self.entries.items.len) {
            self.reserveLocked(mod.TaskEntry, &self.draining, self.entries.items.len) catch |err| {
                log.warn("work for the main thread waits a pass: {s}", .{@errorName(err)});
                return;
            };
        }
        var kept: usize = 0;
        for (self.entries.items) |entry| {
            if (entry.removed or (entry.sequence < end and entry.due_ms <= self.now_ms)) {
                self.draining.appendAssumeCapacity(entry);
                continue;
            }
            self.entries.items[kept] = entry;
            kept += 1;
        }
        self.entries.shrinkRetainingCapacity(kept);
    }

    /// The next entry of the drain under way, taken from `draining`, marked
    /// removed when it was dropped or its task canceled (the drain frees it
    /// rather than running it); once none is left, the drain is over.
    ///
    /// - `self`: the queue.
    /// - Returns: the entry, or null when the drain is done.
    fn takeDraining(self: *Self) ?mod.TaskEntry {
        self.acquire();
        defer self.lock.unlock();
        if (self.draining_next < self.draining.items.len) {
            var entry = self.draining.items[self.draining_next];
            self.draining_next += 1;
            if (self.isCanceledLocked(entry.task)) entry.removed = true;
            return entry;
        }
        self.draining.clearRetainingCapacity();
        self.draining_next = 0;
        self.draining_active = false;
        return null;
    }

    /// Makes room for `count` more items in `list` without allocating or
    /// freeing under the lock, which is held on the way in and out but let go
    /// while the room is allocated and the old buffer freed: the caller
    /// rereads whatever it read before.
    ///
    /// - `self`: the queue.
    /// - `T`: the list's item type.
    /// - `list`: the list, one of the queue's or the caller's own.
    /// - `count`: how many more items it must hold.
    /// - Returns: nothing once there is room; `error.OutOfMemory` otherwise.
    fn reserveLocked(self: *Self, comptime T: type, list: *std.ArrayList(T), count: usize) std.mem.Allocator.Error!void {
        while (list.capacity - list.items.len < count) {
            const want = @max(list.items.len + count, list.capacity * 2, 8);
            self.lock.unlock();
            const fresh = std.heap.smp_allocator.alloc(T, want) catch |err| {
                self.acquire();
                return err;
            };
            self.acquire();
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
            self.acquire();
        }
    }

    /// Makes room in `list`, empty, for one item per slot: as many as any
    /// pass over the slots can collect. The lock is held on the way in and out
    /// but let go while room is made (`reserveLocked`).
    ///
    /// - `self`: the queue.
    /// - `T`: the list's item type.
    /// - `list`: the caller's list, empty.
    /// - Returns: nothing once there is room; `error.OutOfMemory` otherwise.
    fn reserveForSlotsLocked(self: *Self, comptime T: type, list: *std.ArrayList(T)) std.mem.Allocator.Error!void {
        // The slots may grow while the lock is let go: look again after.
        while (list.capacity < self.slots.items.len) try self.reserveLocked(T, list, self.slots.items.len);
    }

    /// The entries still to run or free: those queued, and those of the drain
    /// under way not yet taken. The lock is held.
    ///
    /// - `self`: the queue.
    /// - Returns: both, as slices into the queue's lists.
    fn queuedLocked(self: *Self) [2][]mod.TaskEntry {
        return .{ self.entries.items, self.draining.items[self.draining_next..] };
    }

    /// Takes the lock, spinning: it is held only to change the lists.
    ///
    /// - `self`: the queue.
    fn acquire(self: *Self) void {
        while (!self.lock.tryLock()) std.atomic.spinLoopHint();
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

    /// The owner of the task `task` names; the lock is held.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: the owner's address; 0 for a detached task, no task, or a stale handle.
    fn ownerOfLocked(self: *Self, task: mod.Task) usize {
        const slot = self.slotOf(task) orelse return 0;
        return slot.owner;
    }

    /// Reports whether `task` was canceled; the lock is held.
    ///
    /// - `self`: the queue.
    /// - `task`: the task.
    /// - Returns: true when it was.
    fn isCanceledLocked(self: *Self, task: mod.Task) bool {
        const slot = self.slotOf(task) orelse return false;
        return slot.canceled;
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
            if (entry.removed or !entry.matches(task, context)) continue;
            entry.removed = true;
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
