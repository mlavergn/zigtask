# zigtask

> Zig Task adds owner-scoped tasks with thread-safe main-thread handoff, modeled on Swift Task.

## Overview

zigtask is a `Task` for Zig, after Swift's. The main thread starts work on a
background thread (`Task.init`, `Task.detached`), the work hands its result
back (`Task.main`), and the main thread runs what was handed back on its next
pass through its loop (`Task.drain`). Work tied to an owner is canceled when
the owner dies (`Task.forget`), and whatever a canceled task queued is
dropped, so a task that outlives its owner never calls into freed state.

It is not a scheduler: it owns no threads and picks none. The app's `std.Io`
runs the work; zigtask keeps track of it and of what it hands back.

Any app with a main thread that runs a loop can use it. The loop drains the
queue each pass and, if it sleeps between passes, installs a waker
(`Task.setWaker`) that zigtask calls when there is work for it.

Use it for:

- loading or computing something without blocking the main thread, then
  acting on the result there;
- callbacks on the main thread after a delay (`.after_ms`), canceled by handle;
- work that must finish whoever started it (a final save, `Task.detached`).

## Requirements

- Zig 0.17.1 (`minimum_zig_version` in `build.zig.zon`).
- Platforms: macOS 26+ (Apple Silicon) and Linux (arm64, x86_64).
- An `std.Io` that runs work concurrently (`std.Io.Threaded`) for background
  work; on one that cannot, the work runs inline, on the calling thread.
- No dependency but `std` for the library; [zigbuildx](https://github.com/mlavergn/zigbuildx)
  for the build only.
- For development: [zlint](https://github.com/DonIsaac/zlint) and a sibling
  checkout of `../styleguide` (the shared `make format`, `lint`, `validate`).

## Setup

```sh
git clone git@github.com:mlavergn/zigtask.git
cd zigtask
zig build            # the static library
make test            # the unit tests
make validate        # clean, format, lint, build, test: the pre-commit gate
make bench           # time the queue (ReleaseFast)
make docs            # the API docs, served locally
```

To depend on zigtask, take it by path in `build.zig.zon`
(`.zigtask = .{ .path = "../zigtask" }`), then:

```zig
// build.zig
const zigtask = b.dependency("zigtask", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("zigtask", zigtask.module("zigtask"));
```

It is a library only, so a package taking it fetches nothing else.

## Configuration

None: no files, no environment variables. The app chooses the `std.Io` each
task runs on, and sets the clock and the waker in code.

zigtask logs its entry points at `debug` (`Task.init`, `Task.detached`,
`Task.cancel`) and warns when a task ends with an error, runs inline for want
of a thread, or work is dropped for want of memory.

## Usage

```zig
const zigtask = @import("zigtask");

// On a background thread, canceled when `self` dies.
_ = zigtask.Task.init(io, self, Loader.run, .{path});
// On a background thread, kept running whoever started it.
_ = zigtask.Task.detached(io, Saver.run, .{bytes});
// From the task: hand the result to the main thread; `Model.adopt` takes it over.
zigtask.Task.main(.{ .payload = result, .function = Model.adopt });
// On the main thread 2 s from now; cancel it by its handle.
var reminder = zigtask.Task.main(.{ .callback = callback, .after_ms = 2000 });
reminder.cancel();
// In the owner's deinit: cancel its tasks and drop the work they queued.
zigtask.Task.forget(self);
```

| Call | What it does |
| --- | --- |
| `Task.init(io, owner, function, args)` | Runs `function(args)` on a background thread; canceled by `Task.forget(owner)`. A `function` whose first parameter is a `Task` gets its own handle there (`args` leaves it out). |
| `Task.detached(io, function, args)` | The same, owned by no one. |
| `Task.main(work)` | Queues a callback (`.context` and `.function`, or `.callback = cb`) or a payload (`.payload` and `.function`) for the main thread's next drain; with `.after_ms`, that long from now, returning a handle; with `.task = task`, as that task's work (dropped when it is canceled). |
| `task.cancel()` | Asks a task to stop (its blocking `std.Io` calls get `error.Canceled`), or drops a timer; never waits for a running task (one that has just returned is reaped on the spot). |
| `task.wait()` | Blocks until a task returns: only outside the loop (a test, a `deinit` after the loop ended). |
| `Task.forget(owner)` | Cancels the owner's tasks and drops everything queued by them or for it. |

Three rules for the work itself:

- A task holds only values or memory it owns, never a pointer into app state:
  nothing waits for it.
- A task's return value is discarded; an error it returns is logged.
- A payload handed to `Task.main` is a `*T` whose `T` has a `pub fn deinit`,
  called when it will never run (its task canceled, its owner forgotten).
- On a fiber `std.Io` (`Kqueue`, `Uring`, `Dispatch`), a task takes its own
  handle and hands back through it (`.task = task`): tasks share threads
  there, so the thread cannot tell which task queued the work.

### The loop

The main thread's loop (or a test) runs the queue:

- Each pass, `Task.setTime(now_ms)` then `Task.drain()`: tasks that returned
  are reaped and the work due runs, oldest first.
- A loop that sleeps until something happens installs `Task.setWaker(wake)`,
  called from any thread, and sleeps no longer than `Task.nextDue()`. A wake
  stands until the next drain, so a burst of work calls the waker once. A loop
  that never sleeps needs neither. `Task.nextDue()` costs no scan: the
  earliest timer is kept as timers are set (and found again when the clock
  is set back past where it was found).
- A loop that acts only when something changed reads
  `Task.ranInLastDrain()` after the drain: zero when it ran nothing
  (a drain called from inside one runs nothing).
- As the loop ends, `Task.setWaker(null)` and `Task.discardQueued()`.
- Tests wait on `Task.pending()`.

## Architecture

```
src/module.zig        the module's root: re-exports every type below, and is_debug
src/task.zig          Task: the handle, and the calls that start, hand back and cancel work
src/task_queue.zig    TaskQueue: what Task keeps between threads, one per process
src/task_lock.zig     TaskLock: the queue's lock, a short spin then a futex sleep
src/task_waker.zig    TaskWaker: the loop's waker, its wakes merged until a drain
src/task_entry.zig    TaskEntry: one piece of work queued for the main thread
src/task_slot.zig     TaskSlot: one task started
src/task_state.zig    TaskState: how far a task has got
src/task_future.zig   TaskFuture: a task's future taken out of the queue, for whoever ends it
src/task_runner.zig   TaskRunner: the wrapper every task runs in
src/task_payload.zig  TaskPayload: runs or frees a payload handed to Task.main
src/task_fixture.zig  TaskFixture: what the unit tests run (test builds only)
src/root.zig          the root `zig build docs` builds from
bench/                the benchmark `make bench` runs (the root build only)
```

One type per file. `Task` is the API; the rest are its internals. `TaskQueue`
is its state: the tasks started and the work queued for the main thread,
behind one lock any thread may take. Background work runs on the app's
`std.Io`; what it hands back waits in the queue until the loop's next drain on
the main thread.

All Zig follows [ZIGSTYLE](../styleguide/ZIGSTYLE.md) (a sibling checkout).
