# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

zigtask is a library-only package: a generic `Task` (start work on the app's `std.Io`, cancel it with its owner, hand results back to the main thread) for any app whose main thread runs a loop (TUI apps among them), taken by path (`../zigtask`). What it is for and how it is used are in `README.md`; this file is how it works. Zig 0.17.1; macOS 26+ (Apple Silicon) and Linux (arm64, x86_64). All Zig follows `../styleguide/ZIGSTYLE.md` (a sibling repo: never edit it from here).

## Build / Test

- `zig build` (the static library), `make test` (`zig build test --summary all`), `make validate` (clean, format, lint against `../styleguide/zlint.json`, build, test). `-Dtest-filter=<text>` filters (`zig build test -Dtest-filter=cancel`). `make docs` builds and serves the API docs.
- No executable: the build declares only the module, `lib`, `test`, `docs` and `docs-serve`, so a package taking it fetches nothing else (ZIGSTYLE B.4.e).
- The version lives in `build.zig.zon` (`.version`); `make tag` tags it `v<version>` and pushes.

## Module layout

One type per file, each re-exported from the barrel; apps use `Task`, the rest are its internals.

- `src/module.zig`: the barrel: `is_debug` and every type below (`TaskFixture` in test builds only, `void` otherwise).
- `src/task.zig`: `Task`, the handle and the calls (`init`, `detached`, `main`, `cancel`, `wait`, `forget`, `drain`, `setTime`, `time`, `nextDue`, `setWaker`, `pending`, `discardQueued`), and every unit test that drives them.
- `src/task_queue.zig`: `TaskQueue` (behind `shared()`, a spin lock, lists on `std.heap.smp_allocator`). `Task` is its only caller.
- `src/task_entry.zig`, `src/task_slot.zig`, `src/task_state.zig`: `TaskEntry`, `TaskSlot`, `TaskState`, what `TaskQueue`'s lists hold (see Data model).
- `src/task_future.zig`: `TaskFuture`, a task's future and its `Io` taken out of the queue (what `TaskSlot.reap`, `cancel`, `attach` and `claim` hand back), for whoever awaits or cancels it.
- `src/task_runner.zig`: `TaskRunner(function)`, the wrapper `io.concurrent` runs every task in (sets `Task.current_task`, logs a returned error, calls `finish`).
- `src/task_payload.zig`: `TaskPayload(Payload, function)`, the `run`/`drop` pair `Task.main` queues for a payload (a compile error when `Payload` has no `deinit`).
- `src/task_fixture.zig`: `TaskFixture`, everything `task.zig`'s tests run: the counters, callbacks, wakers, sleeping tasks, and the payload type itself.
- `src/root.zig`: `zig build docs`'s root only (autodoc cannot root at `module.zig`); never add code to it.

## Data model

- **`Task`** (the handle, a value): `slot` and `generation` name a `TaskSlot`; `timer` names a timer (`Task.main` with `.after_ms`). Generation 0 is no task, so `.{}` is the empty handle; a stale handle (slot freed, generation moved on) names nothing and every call on it is a no-op. `Task.current_task` is a threadlocal `TaskRunner` sets while a task runs, so `Task.main` called from inside a task tags its entry with that task.
- **`TaskSlot`** (one per task started, reused once free): `state` (`free` → `running` → `done`), `canceled`, `attached` (its future was stored), `owner` (the owner's address, 0 for detached), `io`, `future` (null once handed to a reaper or a waiter).
- **`TaskEntry`** (one per piece of work for the main thread): `context` and `run`/`drop` (a payload's `drop` calls its `deinit`; a callback has none), the `task` that queued it and that task's `owner`, `due_ms` (0 for at once), `timer` id, `sequence` (queuing order), `removed`.
- **`TaskQueue`**: `entries` (waiting), `slots`, `draining` + `draining_next` + `draining_active` (the drain under way), `now_ms` (the loop's clock, set each pass), `waker` + `waking` (atomics), `next_timer`, `next_sequence`.

## Lifecycles

- **Start** (`Task.start` → `launch`): `TaskQueue.begin` takes a slot (`running`, generation bumped), then `io.concurrent` runs the work wrapped in `TaskRunner`, which sets `current_task`, logs a returned error (not `error.Canceled`), and calls `finish` (`done`, wake). `concurrent` failing (`ConcurrencyUnavailable`) falls back to `io.async`, inline, logged. `attach` stores the future; a task canceled between `begin` and `attach` (a `forget` on another thread) gets its future back from `attach` and a reaper. No slot to be had: the work runs inline with no handle.
- **Hand back** (`Task.main`): a callback (`context` + `function`, bare or as `.callback`) or a payload (`.payload`, `.function`, wrapped in `TaskPayload`) goes to `enqueue`, or with `.after_ms` to `schedule` (`due_ms = now_ms +| after_ms`, saturating so a far timer never comes due), which returns the timer id as the handle's `timer`. A canceled task's work is discarded at once, not queued.
- **Cancel** (`Task.cancel`): a timer handle goes to `cancelTimer`. Otherwise `TaskQueue.cancel` marks the slot canceled and marks what the task queued removed; a task already `done` is reaped there (its future awaited after unlocking); a running one hands its future out, and `startReaper` runs `future.cancel` on a reaper task of its own (`begin(io, 0)`, `concurrent`). With no thread for the reaper, the future goes back to the slot (`restore`) and the drain after the task returns reaps it.
- **Wait** (`Task.wait`): polls (`Task.poll`, 1 ms `io.sleep`) until the task returns or is canceled, the future left in the slot so a `cancel` meanwhile still hands it to a reaper; then `claim`s and awaits it, or, a reaper holding it, polls `hasReturned`.
- **Forget** (`Task.forget(owner)`): `TaskQueue.forget` in one locked pass marks every task the owner started canceled and every entry whose context is the owner, or whose task's owner is, removed; it returns the tasks for `Task.stop` (`cancel`, untraced) to reap or hand to reapers (their entries are already marked, so `cancel` scans nothing again).
- **Drain** (`TaskQueue.drain`): under the lock, frees each `done` + `attached` slot (`TaskSlot.reap`), records `next_sequence` as the end; off the lock, awaits the reaped futures; then `beginDraining` moves the entries removed, and those queued before the end and due by `now_ms`, to `draining` in one pass, and `takeDraining` hands them out one at a time, marking one whose task is canceled removed under the same lock; the drain frees (`discard`) a removed entry and runs the rest. Work queued during the drain, and timers not yet due, wait for the next one.

## Architecture conventions

- **Generic.** zigtask knows no UI (ZIGSTYLE B.4.d): it speaks of the main thread, its loop and each pass, never a UI thread, front end, frame, view or screen, and never names, imports or special-cases a package that uses it. Packages use it as is, each passing `.target` and `.optimize` so a graph holding several resolves one copy; a fix to `Task` is made here, never in a dependent. The wake is a waker the loop installs (`Task.setWaker`, an atomic function pointer, null for none), called as work is queued, a task returns, or a timer is set (`TaskQueue.schedule`), so a loop that runs on its waker alone hears one due at once.
- The lock guards only list changes. Under it, never allocate or free (`TaskQueue.reserveLocked` lets the lock go to grow a list, then swaps the buffer in, so reread after it), call a callback, a payload's `deinit` or the waker, or await a future. Drop work by marking it `removed` where it sits (`removeLocked`, `cancelTimer`, `forget`), never by moving it to a list of its own: the drain frees it on the main thread. Await a future only after unlocking: a task marks itself returned (`finish`) just before its future resolves, so the await can block, or suspend on an evented `Io` while other fibers spin; take it out (`TaskSlot.reap`) first, as `drain` and `cancel` do.
- Every entry carries the task that queued it and that task's owner (timers included), so `cancel` drops a task's work and `Task.forget(owner)` drops it even after the task was reaped (`cancel` on a reaped task's handle still drops what it queued).
- `drain` moves the entries due and queued before it began (by `TaskEntry.sequence`) to the queue's draining list in one pass, then runs them from it one at a time, a cursor advancing, so a drain costs one pass however long the queue is. A callback that forgets its owner or cancels a task or timer marks what that owner, task or timer queued after it in the same drain removed (`TaskEntry.removed`; `removeLocked`, `cancelTimer` and `discardQueued` reach the draining list), so it never runs; a drain called from a callback returns at once. Dropped work stays queued, marked, until the next drain frees it (or `discardQueued` as the loop ends): `nextDue` skips it, but a dropped payload counts as `pending` (a drain has it to free) and dropping one wakes the loop (`cancel`, `forget`, `cancelTimer` wake once the lock is let go), so neither a loop that sleeps nor a test that settles on `pending` leaves it unfreed. Never move entries anywhere `forget` and `cancel` cannot reach.
- A canceled task's reaper never runs inline (`Task.startReaper`): `Future.cancel` on the main thread would wait for the task. With no thread, the future goes back to the task's slot (`TaskQueue.restore`) and the drain after it returns reaps it. `Task.init`/`detached` still fall back to inline, logged, as std reports no concurrency and no threads alike (`ConcurrencyUnavailable`). Use `io.concurrent`, never `io.async`, to start work: `async` runs inline once a pool's limit is reached, holding the main thread.
- Out of memory never leaves work runnable for an owner that is going: an entry that cannot be queued is freed at once, off the lock (logged); `forget` marks every task canceled before it lists them, so one it cannot list runs to the end without a reaper but its work is dropped; a returned task that cannot be reaped, or work that cannot be moved to the draining list, waits a drain.
- `setWaker` waits out wakes in flight on other threads (`TaskQueue.waking`, sequentially consistent with the store), so the loop may tear down what the waker calls once `setWaker(null)` returns; it skips the wakes its own thread is inside (`wake_depth`, threadlocal), so a waker may uninstall itself. `Task.discardQueued` frees what is queued as the loop ends.
- Over `std` alone: no other dependency but `zigbuildx` for the build.
- `TaskQueue` takes no allocator: it is a process-lifetime singleton any thread appends to, so its lists use `std.heap.smp_allocator` (thread-safe, never freed), not ZIGSTYLE D.2.b's `std.heap.SafeAllocator` fallback, which wants an instance someone deinits.
- One type per file, strictly (ZIGSTYLE B.2.a): no second struct or enum in a file, private or not, and never a type nested in another type or in a function. A new type, internal ones included, gets its own `snake_case.zig`, `pub`, re-exported from `module.zig`, and siblings reach it as `mod.<Type>` (B.4.b), never by importing its file. A generic wrapper (a closure over a comptime function, as `std.Io.concurrent` and the queue's `fn (?*anyopaque) void` pointers need) is a type function in its own file (`TaskRunner`, `TaskPayload`), never a struct built inline. These two are the one deliberate exception to C.1.a's "no free-standing public functions": a Zig generic type must be a struct built in a function, so wrapping the function in a struct would only nest it (B.2.a); they follow std's `std.ArrayList` form, PascalCase as types (C.2).
- Inside a type, it is `Self` and nothing else; every other type is `mod.<Type>`. `const Self = @This();` opens every type (C.1.a), even one with nothing to call it from (`TaskFuture`, `TaskState`). Tests, outside the struct, name their file's type directly (`Task.drain()`).
- Test fixtures live in `TaskFixture` (`task_fixture.zig`), never as structs in a test section: add a callback, task or counter to it (`reset` clears every counter), and reach it as `mod.TaskFixture`. An instance is a payload (`value`, `create`, `deinit`) or a callback's context (`ran`, `other`). Fixtures propagate errors (`try mod.TaskFixture.create(…)`), never `@panic` (C.4.a).
- Tests pair every resource with `defer` where it is made (D.2.c): `defer single.deinit()` after each `std.Io.Threaded.init_single_threaded`, `defer thread.join()` after each spawn, in a block that ends before the test asserts on what the thread did.
- No aliases but `const Self = @This();` (ZIGSTYLE B.4.a), in code and in `README.md`'s examples (`zigtask.Task.init`, never `const Task = zigtask.Task`), and none for a value either: `std.heap.smp_allocator` in full, never `const allocator = …`. A type computed in a function (`const Work = @TypeOf(work)`) is not an alias.
- Every function, private and test fixtures included, has a `///` summary, a bullet per parameter and a `- Returns:` line when it returns a value (ZIGSTYLE E.1.b); zlint does not check this, so check it by hand.
- `std.Io` comes second, after `self` (ZIGSTYLE D.1.a): `TaskQueue.begin(self, io, owner)`. `Task`'s static calls take it first (`Task.init(io, owner, …)`).
- Trace only `Task.init`, `Task.detached` and `Task.cancel` (ZIGSTYLE D.3.a); `main` (per result), `drain` (per pass), `forget` (every owner's `deinit`, owners rebuilt each pass included; it cancels through the untraced `Task.stop`) and everything in `TaskQueue` never trace.

## Project-state heads-ups

- A test that starts a task ends with none unreaped (`Task.drain`, `cancel`, or the owner's `Task.forget`): `std.testing.io` is made anew for each test, so a `Future` left over crashes the next test's drain. A test that installs a waker removes it (`defer Task.setWaker(null)`); one that sets the clock resets it (`defer Task.setTime(0)`).
- `make test` prints `failed command: …` with a `warn` line from `task: a returned value is discarded and an error logged`: that is the test's expected log on stderr, not a failure; the summary line is what counts.

## Not yet implemented

- No CI.

### Follow-ups

Known, deliberately deferred; don't fix them in passing.

- **`Task.current_task` is wrong under a fiber `Io`.** It is a threadlocal, so under `std.Io.Kqueue`, `Uring` or `Dispatch` (tasks as fibers sharing OS threads, switching at every `Io` call) a task can resume with another task's value set, and its `Task.main` work is tagged with, and dropped or kept with, the wrong task and owner. `std.Io` has no task-local storage, so the fix is an API change (e.g. a task function whose first parameter is `Task` gets its own handle and hands back through it). Latent for now: Kqueue and Dispatch do not compile on Zig 0.17.1 for macOS.
- **The queue's lists never shrink.** `entries`, `draining` and `slots` keep the capacity of their largest burst for the life of the process (`TaskQueue` is a never-freed singleton).
