//! The wrapper every task runs in on its `std.Io`.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_runner);
const mod = @import("module.zig");

/// The wrapper a task's work runs in: marks the thread's task, runs the
/// work, logs an error it returns, and marks the task returned. Work whose
/// first parameter is a `Task` gets its own handle there, and the caller
/// passes the rest (`Arguments`).
///
/// - `function`: the work.
/// - Returns: the wrapper type, whose `run` `std.Io.concurrent` takes.
pub fn TaskRunner(comptime function: anytype) type {
    const param_types = @typeInfo(@TypeOf(function)).@"fn".param_types;
    const takes_task = param_types.len > 0 and (param_types[0] orelse void) == mod.Task;
    // The work's parameter types after its handle, for `Arguments`.
    const rest_types = rest: {
        var rest: [if (takes_task) param_types.len - 1 else 0]type = undefined;
        for (&rest, 0..) |*rest_type, index| rest_type.* = param_types[index + 1] orelse @compileError("TaskRunner: the work takes no `anytype` parameter");
        break :rest rest;
    };
    return struct {
        const Self = @This();

        /// Whether the work's first parameter is its own handle.
        pub const takes_handle = takes_task;
        /// What the caller passes: the work's arguments, without the leading
        /// `Task` when it takes its own handle.
        pub const Arguments = if (takes_task) @Tuple(&rest_types) else std.meta.ArgsTuple(@TypeOf(function));

        /// Runs `function(arguments)` as `task`, handing it `task` first when
        /// it takes its own handle.
        ///
        /// - `task`: the task, or no task (run inline without a slot).
        /// - `arguments`: the work's arguments, as the caller passed them.
        pub fn run(task: mod.Task, arguments: Self.Arguments) void {
            const previous = mod.Task.current_task;
            mod.Task.current_task = task;
            defer mod.Task.current_task = previous;
            if (Self.takes_handle) {
                Self.report(@call(.auto, function, .{task} ++ arguments));
            } else {
                Self.report(@call(.auto, function, arguments));
            }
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
