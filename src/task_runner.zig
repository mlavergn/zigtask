//! The wrapper every task runs in on its `std.Io`.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_runner);
const mod = @import("module.zig");

/// The wrapper a task's work runs in: marks the thread's task, runs the
/// work, logs an error it returns, and marks the task returned.
///
/// - `function`: the work.
/// - Returns: the wrapper type, whose `run` `std.Io.concurrent` takes.
pub fn TaskRunner(comptime function: anytype) type {
    return struct {
        const Self = @This();

        /// Runs `function(arguments)` as `task`.
        ///
        /// - `task`: the task, or no task (run inline without a slot).
        /// - `arguments`: the work's arguments.
        pub fn run(task: mod.Task, arguments: std.meta.ArgsTuple(@TypeOf(function))) void {
            const previous = mod.Task.current_task;
            mod.Task.current_task = task;
            defer mod.Task.current_task = previous;
            Self.report(@call(.auto, function, arguments));
            mod.TaskQueue.shared().finish(task);
        }

        /// Logs the error a task returned; a value, or `error.Canceled`, is not.
        ///
        /// - `result`: what the work returned.
        fn report(result: anytype) void {
            switch (@typeInfo(@TypeOf(result))) {
                .error_union => if (result) |_| {} else |err| {
                    if (@as(anyerror, err) != error.Canceled) log.warn("a task ended with error.{s}", .{@errorName(err)});
                },
                else => {},
            }
        }
    };
}

// -----------------------------------------------------------------------------
// Unit Tests

test {
    std.testing.refAllDecls(@This());
}
