//! How a payload handed to `Task.main` is run or freed on the main thread.

const std = @import("std");
const log = std.log.scoped(.zigtask_task_payload);

/// The queue's two calls for a payload handed over through `Task.main`: run
/// it through `function`, or free it (`deinit`) when it will never run.
///
/// - `Payload`: the payload's type; it has a `pub fn deinit`.
/// - `function`: a `fn (*Payload) void` that takes ownership of it.
/// - Returns: the type whose `run` and `drop` the queue stores.
pub fn TaskPayload(comptime Payload: type, comptime function: anytype) type {
    if (!@hasDecl(Payload, "deinit")) @compileError("Task.main: the payload's type " ++ @typeName(Payload) ++ " has no pub deinit, so a payload that never runs would leak");
    return struct {
        const Self = @This();

        /// Runs the payload's function on the main thread.
        ///
        /// - `context`: the payload.
        pub fn run(context: ?*anyopaque) void {
            function(Self.payload(context));
        }

        /// Frees a payload that will never run.
        ///
        /// - `context`: the payload.
        pub fn drop(context: ?*anyopaque) void {
            Self.payload(context).deinit();
        }

        /// The payload a queue entry's context holds.
        ///
        /// - `context`: the payload, type-erased.
        /// - Returns: the payload.
        fn payload(context: ?*anyopaque) *Payload {
            return @ptrCast(@alignCast(context.?));
        }
    };
}

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
