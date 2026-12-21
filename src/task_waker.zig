//! What wakes the main thread's loop when work comes for it.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_waker);

/// The waker the loop installs and the wakes in flight through it, behind
/// atomics, not the queue's lock: any thread wakes the loop.
///
/// One wake stands until the drain it calls for consumes it: wakes meanwhile
/// call no waker, as the loop already has one to answer, so a burst of
/// queued work costs the waker (a syscall, as a rule) once, not once per item.
///
/// Wakes count themselves in, by epoch, so `install` can wait out the wakes
/// still inside the waker it replaces; it bumps the epoch first, so wakes
/// that begin meanwhile count in the other epoch and the wait ends however
/// busy the producers are.
pub const TaskWaker = struct {
    const Self = @This();

    /// The waker the loop installed; null for none.
    waker: std.atomic.Value(?*const fn () void) = std.atomic.Value(?*const fn () void).init(null),
    /// Whether a wake was delivered that no drain has consumed yet.
    pending: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// Bumped by each `install`; its low bit is the `waking` a wake counts in.
    epoch: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    /// How many threads are inside a wake, by the epoch's low bit.
    waking: [2]std.atomic.Value(u32) = .{ std.atomic.Value(u32).init(0), std.atomic.Value(u32).init(0) },

    /// How many wakes this thread is inside, by the epoch's low bit, so a
    /// waker that installs another does not wait for its own wake.
    threadlocal var depth: [2]u32 = .{ 0, 0 };

    /// Wakes the loop, unless a wake already stands that no drain has
    /// consumed, or no waker is installed.
    ///
    /// - `self`: the waker.
    pub fn wake(self: *Self) void {
        // Acquire-release, as `consume`: whatever this thread queued before is
        // seen by the drain that consumes the wake standing.
        if (self.pending.swap(true, .acq_rel)) return;
        const parity = self.enter();
        defer self.leave(parity);
        if (self.waker.load(.seq_cst)) |waker| waker();
    }

    /// Consumes the wake standing, as a drain begins: what is queued from
    /// here on wakes the loop again.
    ///
    /// - `self`: the waker.
    pub fn consume(self: *Self) void {
        _ = self.pending.swap(false, .acq_rel);
    }

    /// Installs what wakes the loop; null for none. Returns once no other
    /// thread is still inside the waker it replaced, so the loop may tear
    /// down what that waker calls as soon as this returns. A waker may call
    /// it: it does not wait for the wake it is called from.
    ///
    /// - `self`: the waker.
    /// - `waker`: wakes the loop from any thread, or null.
    pub fn install(self: *Self, waker: ?*const fn () void) void {
        self.waker.store(waker, .seq_cst);
        // The next wake reaches the waker installed, though one stood for the last.
        self.pending.store(false, .seq_cst);
        // Sequentially consistent, as the store above and a wake's count and
        // reads are: a wake that read the waker replaced counted itself in
        // this epoch before it read it, and later wakes count in the next.
        const parity: u1 = @truncate(self.epoch.fetchAdd(1, .seq_cst));
        while (self.waking[parity].load(.seq_cst) > Self.depth[parity]) std.atomic.spinLoopHint();
    }

    /// Counts this thread in to the epoch now, looking again when an
    /// `install` bumped it meanwhile, so `install` never misses it.
    ///
    /// - `self`: the waker.
    /// - Returns: the epoch's low bit, for `leave`.
    fn enter(self: *Self) u1 {
        while (true) {
            const epoch = self.epoch.load(.seq_cst);
            const parity: u1 = @truncate(epoch);
            _ = self.waking[parity].fetchAdd(1, .seq_cst);
            if (self.epoch.load(.seq_cst) == epoch) {
                @branchHint(.likely);
                Self.depth[parity] += 1;
                return parity;
            }
            _ = self.waking[parity].fetchSub(1, .release);
        }
    }

    /// Counts this thread out of the epoch `enter` counted it in.
    ///
    /// - `self`: the waker.
    /// - `parity`: what `enter` returned.
    fn leave(self: *Self, parity: u1) void {
        Self.depth[parity] -= 1;
        _ = self.waking[parity].fetchSub(1, .release);
    }
};

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
