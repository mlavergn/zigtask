//! The lock `TaskQueue` keeps its lists behind.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_lock);
const builtin = @import("builtin");

/// The queue's lock: held only to change its lists, so taken at once when
/// free. A thread that finds it held looks again a while, reading only so
/// the holder keeps its cache line, then sleeps on a futex (Linux's, or
/// Darwin's `__ulock`, as `std.Io.Threaded` uses) until it is let go, rather
/// than spinning out its time slice behind a holder the scheduler
/// preempted; elsewhere it yields its thread instead.
///
/// Never held across an `Io` call, so a fiber never suspends holding it.
/// The futex is the OS's, not `std.Io`'s (ZIGSTYLE B.4.c): `Io.futexWait`
/// needs an `Io`, and `Task.main`'s callers pass none.
pub const TaskLock = struct {
    const Self = @This();

    /// The lock word: 0 unlocked, 1 locked, 2 locked with a thread waiting
    /// (so the unlock wakes one).
    state: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),

    /// Whether the target is Linux, where a waiter sleeps on a futex.
    const is_linux = builtin.os.tag == .linux;
    /// Whether the target is Darwin's, where a waiter sleeps on a `__ulock`.
    const is_darwin = builtin.os.tag.isDarwin();
    /// How many times a thread looks again before it sleeps: about as long
    /// as the lock is held to change a list.
    const spin_limit = 100;

    /// Takes the lock, waiting for it when another thread holds it.
    ///
    /// - `self`: the lock.
    pub fn lock(self: *Self) void {
        if (self.state.cmpxchgWeak(0, 1, .acquire, .monotonic) == null) {
            @branchHint(.likely);
            return;
        }
        self.lockContended();
    }

    /// Lets the lock go, waking a thread that sleeps on it.
    ///
    /// - `self`: the lock, held by this thread.
    pub fn unlock(self: *Self) void {
        if (self.state.swap(0, .release) == 2) {
            @branchHint(.unlikely);
            self.wakeOne();
        }
    }

    /// Takes the lock another thread holds: looks again a while, reading
    /// only, then marks it waited on and sleeps until it is let go.
    ///
    /// - `self`: the lock.
    fn lockContended(self: *Self) void {
        @branchHint(.cold);
        for (0..Self.spin_limit) |_| {
            const state = self.state.load(.monotonic);
            if (state == 0 and self.state.cmpxchgWeak(0, 1, .acquire, .monotonic) == null) return;
            // Waited on already: the spin would only delay joining the waiters.
            if (state == 2) break;
            std.atomic.spinLoopHint();
        }
        while (self.state.swap(2, .acquire) != 0) self.sleep();
    }

    /// Sleeps while the lock is held with a thread waiting, or yields the
    /// thread where there is no futex; may return early (a signal, a
    /// spurious wake), so the caller looks again.
    ///
    /// - `self`: the lock.
    fn sleep(self: *Self) void {
        if (Self.is_linux) {
            _ = std.os.linux.futex_4arg(&self.state.raw, .{ .cmd = .WAIT, .private = true }, 2, null);
        } else if (Self.is_darwin) {
            // A timeout of 0 waits for as long as it takes.
            _ = std.c.__ulock_wait(.{ .op = .COMPARE_AND_WAIT, .NO_ERRNO = true }, &self.state.raw, 2, 0);
        } else {
            std.Thread.yield() catch std.atomic.spinLoopHint();
        }
    }

    /// Wakes one thread sleeping on the lock; where there is no futex, none sleeps.
    ///
    /// - `self`: the lock.
    fn wakeOne(self: *Self) void {
        if (Self.is_linux) {
            _ = std.os.linux.futex_3arg(&self.state.raw, .{ .cmd = .WAKE, .private = true }, 1);
        } else if (Self.is_darwin) {
            _ = std.c.__ulock_wake(.{ .op = .COMPARE_AND_WAIT, .NO_ERRNO = true }, &self.state.raw, 0);
        }
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
