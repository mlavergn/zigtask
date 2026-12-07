//! Documentation root.
//!
//! Zig's autodoc cannot root a module at `module.zig`, so this sibling exists
//! solely for the `docs` build step. It re-exports the barrel; the rest of the
//! module comes along with it.

const std = @import("std");
const log = std.log.scoped(.zigtask_root);

/// The library barrel, re-exported for autodoc.
pub const mod = @import("module.zig");

// -----------------------------------------------------------------------------
// Unit Tests

test {
    // Nothing here does I/O to trace.
    _ = log;
    std.testing.refAllDecls(@This());
}
