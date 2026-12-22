"""The executor: runs futures to completion on one thread, over one reactor.

flare drives its deferred requests from a park table inside the HTTP server's
worker loop (`http/_park.mojo`, `_park_ledger.mojo`; MIT, Ehsan M. Kermani).
This is the same machinery with the server taken out, so a library such as
iceberg.mojo can use it from plain synchronous code:

- each spawned future lives in a heap box in a slot; a slot's generation goes
  up every time it is reused, so a stale `Waker` or reactor event for an
  earlier task finds a different generation and does nothing;
- a pending task is parked on the reactor (its `Poll`'s fd) and/or the timer
  wheel (its `Poll`'s deadline); either queues it for its next poll, as does
  its `Waker`;
- before a task is polled again its fd is unregistered and its timer
  cancelled, so `poll` may close the fd it was waiting on;
- a finished task's future is dropped at once (closing whatever it owns), and
  its output waits in the box for its `JoinHandle`.

One executor belongs to one thread. `block_on` and `join_all` make a fresh one
for the call; `Executor` is there for a caller that wants to keep one (and its
reactor) across calls. A task that polls `block_on` blocks its whole executor
for the duration: don't, spawn instead.
"""

from std.collections import Optional
from std.ffi import c_int
from std.memory import Pointer
from std.sys import stderr

from ._box import Pool
from ._time import monotonic_now_ms
from ._thread import current_thread_id
from .cancel import CancelCell, CancelReason
from .event import Event
from .future import Context, Future, Poll, WakeFn, Waker
from .reactor import Reactor
from .timer_wheel import TimerWheel


comptime _FREE: Int = 0
comptime _RUNNING: Int = 1
comptime _DONE: Int = 2
"""Finished; the output (or the error) waits for its `JoinHandle`."""

comptime _PollFn = def(Int, mut Context) raises thin -> Poll
comptime _BoxFn = def(Int) thin -> None


# ── Task boxes ───────────────────────────────────────────────────────────────


struct _BoxHead:
    """The leading words of every `_TaskBox[F]`, readable without knowing `F`.
    """

    var poll_fn: _PollFn
    var finish_fn: _BoxFn
    var free_fn: _BoxFn


struct _TaskBox[F: Future](Movable):
    var poll_fn: _PollFn
    var finish_fn: _BoxFn
    """Drops the future, keeping the output."""
    var free_fn: _BoxFn
    """Drops everything and frees the box."""
    var fut: Optional[Self.F]
    var out: Optional[Self.F.Output]

    def __init__(out self, var f: Self.F):
        self.poll_fn = _poll_thunk[Self.F]
        self.finish_fn = _finish_thunk[Self.F]
        self.free_fn = _free_thunk[Self.F]
        self.fut = Optional[Self.F](f^)
        self.out = Optional[Self.F.Output]()


def _poll_thunk[F: Future](box: Int, mut cx: Context) raises -> Poll:
    var b = Pool[_TaskBox[F]].get_ptr(box)
    var p = b[].fut.value().poll(cx)
    if p.is_ready():
        b[].out = Optional[F.Output](b[].fut.value().take())
    return p


def _finish_thunk[F: Future](box: Int):
    Pool[_TaskBox[F]].get_ptr(box)[].fut = Optional[F]()


def _free_thunk[F: Future](box: Int):
    Pool[_TaskBox[F]].free(box)


@always_inline
def _head(box: Int) -> Pointer[_BoxHead, MutUnsafeUntrackedOrigin]:
    return Pointer[_BoxHead, MutUnsafeUntrackedOrigin](unsafe_from_address=box)


# ── The core: slots, reactor, timers ─────────────────────────────────────────


@always_inline
def _token(slot: Int, gen: Int) -> UInt64:
    return UInt64(slot) | (UInt64(gen & 0x7FFF_FFFF) << 32)


@always_inline
def _token_slot(tok: UInt64) -> Int:
    return Int(tok & 0xFFFF_FFFF)


@always_inline
def _token_gen(tok: UInt64) -> Int:
    return Int(tok >> 32)


def _wake_thunk(core: Int, slot: Int, gen: Int) -> Bool:
    var c = Pool[_Core].get_ptr(core)
    if c[].owner != current_thread_id():
        print(
            "evloop: Waker.wake called off the executor's thread; ignored",
            file=stderr,
        )
        return False
    return c[].mark_ready(slot, gen)


struct _Core(Movable):
    var wake_fn: WakeFn
    """First field: `future._core_wake` calls it through the core's address."""
    var refs: Int
    """The `Executor` plus every live `JoinHandle`; freed at zero."""
    var closed: Bool
    var owner: UInt64
    var reactor: Reactor
    var wheel: TimerWheel

    # Per slot.
    var box: List[Int]
    var gen: List[Int]
    var state: List[Int]
    var queued: List[Bool]
    var wait_fd: List[Int]
    var timer: List[UInt64]
    var joiner: List[Waker]
    var err: List[String]
    var cells: List[CancelCell]

    var free: List[Int]
    var ready: List[Int]
    var ready_gen: List[Int]
    var running: Int
    var events: List[Event]
    var fired: List[UInt64]

    def __init__(out self) raises:
        self.wake_fn = _wake_thunk
        self.refs = 1
        self.closed = False
        self.owner = current_thread_id()
        self.reactor = Reactor()
        self.wheel = TimerWheel(now_ms=UInt64(monotonic_now_ms()))
        self.box = List[Int]()
        self.gen = List[Int]()
        self.state = List[Int]()
        self.queued = List[Bool]()
        self.wait_fd = List[Int]()
        self.timer = List[UInt64]()
        self.joiner = List[Waker]()
        self.err = List[String]()
        self.cells = List[CancelCell]()
        self.free = List[Int]()
        self.ready = List[Int]()
        self.ready_gen = List[Int]()
        self.running = 0
        self.events = List[Event]()
        self.fired = List[UInt64]()

    @always_inline
    def is_task(self, slot: Int, gen: Int) -> Bool:
        return (
            slot >= 0
            and slot < len(self.gen)
            and self.gen[slot] == gen
            and self.state[slot] != _FREE
        )

    def spawn[F: Future](mut self, var f: F) raises -> Tuple[Int, Int]:
        if self.closed:
            raise Error("evloop: spawn on a closed executor")
        var box = Pool[_TaskBox[F]].alloc_move(_TaskBox[F](f^))
        var slot: Int
        if len(self.free) > 0:
            slot = self.free.pop()
        else:
            slot = len(self.box)
            self.box.append(0)
            self.gen.append(0)
            self.state.append(_FREE)
            self.queued.append(False)
            self.wait_fd.append(-1)
            self.timer.append(0)
            self.joiner.append(Waker.none())
            self.err.append(String())
            self.cells.append(CancelCell())
        self.box[slot] = box
        self.gen[slot] += 1
        self.state[slot] = _RUNNING
        self.queued[slot] = True
        self.wait_fd[slot] = -1
        self.timer[slot] = 0
        self.joiner[slot] = Waker.none()
        self.err[slot] = String()
        self.cells[slot].reset()
        self.ready.append(slot)
        self.ready_gen.append(self.gen[slot])
        self.running += 1
        return (slot, self.gen[slot])

    def mark_ready(mut self, slot: Int, gen: Int) -> Bool:
        """Queue a poll of a running task; repeated calls before it coalesce.
        """
        if not self.is_task(slot, gen) or self.state[slot] != _RUNNING:
            return False
        if not self.queued[slot]:
            self.queued[slot] = True
            self.ready.append(slot)
            self.ready_gen.append(gen)
        return True

    def _detach(mut self, slot: Int):
        var fd = self.wait_fd[slot]
        if fd >= 0:
            self.wait_fd[slot] = -1
            try:
                self.reactor.unregister(c_int(fd))
            except:
                pass  # the task closed it; the kernel already dropped it
        if self.timer[slot] != 0:
            try:
                _ = self.wheel.cancel(self.timer[slot])
            except:
                pass
            self.timer[slot] = 0

    def _finish(mut self, slot: Int, err: String):
        """The task is done, well or not: drop its future, wake its joiner."""
        self._detach(slot)
        _head(self.box[slot])[].finish_fn(self.box[slot])
        self.state[slot] = _DONE
        self.queued[slot] = False
        self.err[slot] = err
        self.running -= 1
        var j = self.joiner[slot]
        self.joiner[slot] = Waker.none()
        if not j.is_none():
            _ = self.mark_ready(j._slot, j._gen)

    def release(mut self, slot: Int, gen: Int):
        """Free a task's slot, aborting it if it still runs."""
        if not self.is_task(slot, gen):
            return
        if self.state[slot] == _RUNNING:
            self._detach(slot)
            self.running -= 1
        _head(self.box[slot])[].free_fn(self.box[slot])
        self.box[slot] = 0
        self.state[slot] = _FREE
        self.queued[slot] = False
        self.joiner[slot] = Waker.none()
        self.free.append(slot)

    def _attach(mut self, slot: Int, p: Poll):
        var tok = _token(slot, self.gen[slot])
        if p.fd >= 0:
            if self.reactor.is_registered(c_int(p.fd)):
                self._finish(
                    slot,
                    "evloop: fd "
                    + String(p.fd)
                    + " is already awaited by another task",
                )
                return
            try:
                self.reactor.register(c_int(p.fd), tok, p.interest)
            except e:
                self._finish(slot, String(e))
                return
            self.wait_fd[slot] = p.fd
        if p.deadline_ms > 0:
            var now = monotonic_now_ms()
            if p.deadline_ms <= now:
                _ = self.mark_ready(slot, self.gen[slot])
                return
            try:
                self.wheel.advance(UInt64(now), self.fired)
                self.timer[slot] = self.wheel.schedule(p.deadline_ms - now, tok)
            except e:
                self._finish(slot, String(e))

    def begin_poll(mut self, slot: Int, gen: Int) -> Bool:
        """Whether a queued entry is still due; clears its queued mark (a wake during the poll queues another) and detaches its waits.
        """
        if not self.is_task(slot, gen) or self.state[slot] != _RUNNING:
            return False
        if not self.queued[slot]:
            return False
        self.queued[slot] = False
        self._detach(slot)
        return True

    def end_poll(mut self, slot: Int, gen: Int, p: Poll):
        if not self.is_task(slot, gen) or self.state[slot] != _RUNNING:
            return  # aborted from inside its own poll
        if p.is_ready():
            self._finish(slot, String())
        else:
            self._attach(slot, p)

    def fail_poll(mut self, slot: Int, gen: Int, err: String):
        if self.is_task(slot, gen) and self.state[slot] == _RUNNING:
            self._finish(slot, err)

    def _fire_timers(mut self):
        try:
            self.wheel.advance(UInt64(monotonic_now_ms()), self.fired)
        except:
            pass
        for i in range(len(self.fired)):
            var tok = self.fired[i]
            var slot = _token_slot(tok)
            if slot < len(self.timer) and self.is_task(slot, _token_gen(tok)):
                self.timer[slot] = 0
                _ = self.mark_ready(slot, self.gen[slot])
        self.fired.clear()

    def can_progress(self) raises -> Bool:
        """Whether anything could ever wake a task: a queued poll, an fd, a timer.
        """
        return (
            len(self.ready) > 0
            or self.reactor.registered_count() > 0
            or self.wheel.active_count() > 0
            or len(self.fired) > 0
        )

    def wait(mut self, max_wait_ms: Int) raises:
        """Fire due timers; with nothing queued, sleep in the reactor for at most `max_wait_ms` (-1: no limit) or the next timer.
        """
        self._fire_timers()
        if len(self.ready) > 0:
            return
        var timeout = max_wait_ms
        if self.wheel.active_count() > 0:
            var now = monotonic_now_ms()
            var next = Int(self.wheel.next_fire_ms())
            var d = max(next - now, 0)
            if timeout < 0 or d < timeout:
                timeout = d
        _ = self.reactor.poll(timeout, self.events)
        for i in range(len(self.events)):
            var ev = self.events[i]
            if ev.is_wakeup():
                continue
            _ = self.mark_ready(_token_slot(ev.token), _token_gen(ev.token))
        self._fire_timers()

    def cancel_all(mut self, reason: Int):
        for slot in range(len(self.state)):
            if self.state[slot] == _RUNNING:
                self.cells[slot].flip(reason)
                _ = self.mark_ready(slot, self.gen[slot])

    def close(mut self):
        """The `Executor` is gone: abort the tasks still running. Finished ones keep their output for their `JoinHandle`s.
        """
        self.closed = True
        for slot in range(len(self.state)):
            if self.state[slot] == _RUNNING:
                self.release(slot, self.gen[slot])

    def release_all(mut self):
        for slot in range(len(self.state)):
            if self.state[slot] != _FREE:
                self.release(slot, self.gen[slot])


def _core_unref(core: Int):
    var c = Pool[_Core].get_ptr(core)
    c[].refs -= 1
    if c[].refs == 0:
        c[].release_all()
        Pool[_Core].free(core)


# A task's poll can spawn, abort or wake tasks on this same core through its
# Context, so no borrow of the core is held across the call: each step below
# re-reads it through its address.


def _step(core: Int, slot: Int, gen: Int):
    """Poll one queued task, then park or finish it."""
    if not Pool[_Core].get_ptr(core)[].begin_poll(slot, gen):
        return
    var c = Pool[_Core].get_ptr(core)
    var cx = Context(core, slot, gen, c[].cells[slot].handle().addr())
    var box = c[].box[slot]
    var p: Poll
    try:
        p = _head(box)[].poll_fn(box, cx)
    except e:
        Pool[_Core].get_ptr(core)[].fail_poll(slot, gen, String(e))
        return
    Pool[_Core].get_ptr(core)[].end_poll(slot, gen, p)


def _turn(core: Int, max_wait_ms: Int) raises:
    """One loop iteration: wait for something, then poll every queued task once.
    """
    Pool[_Core].get_ptr(core)[].wait(max_wait_ms)
    var slots = List[Int]()
    var gens = List[Int]()
    var c = Pool[_Core].get_ptr(core)
    swap(slots, c[].ready)
    swap(gens, c[].ready_gen)
    for i in range(len(slots)):
        _step(core, slots[i], gens[i])


# ── Public API ───────────────────────────────────────────────────────────────


struct JoinHandle[F: Future](Movable):
    """The result of a spawned task. Dropping it unfinished aborts the task.

    So `_ = ex.spawn(f)` aborts `f` at once: keep the handle until the task is
    done. A finished task's output outlives its `Executor` (Mojo destroys a
    value at its last use, so `ex.run()` followed by `h.take()` is the normal
    case), but a task still running when its executor goes is aborted.
    """

    var _core: Int
    var _slot: Int
    var _gen: Int
    var _done: Bool
    """Taken or aborted: the slot is no longer ours."""

    def __init__(out self, core: Int, slot: Int, gen: Int):
        self._core = core
        self._slot = slot
        self._gen = gen
        self._done = False
        Pool[_Core].get_ptr(core)[].refs += 1

    def __deinit__(deinit self):
        if not self._done:
            Pool[_Core].get_ptr(self._core)[].release(self._slot, self._gen)
        _core_unref(self._core)

    def is_finished(self) -> Bool:
        """Whether the task has finished (its result is ready to take)."""
        var c = Pool[_Core].get_ptr(self._core)
        return (
            not self._done
            and c[].is_task(self._slot, self._gen)
            and c[].state[self._slot] == _DONE
        )

    def poll_join(mut self, mut cx: Context) -> Bool:
        """From inside another task: True once finished, else the calling task is woken when it finishes.
        """
        if self.is_finished() or self._done:
            return True
        var c = Pool[_Core].get_ptr(self._core)
        if c[].is_task(self._slot, self._gen):
            c[].joiner[self._slot] = cx.waker()
        return False

    def take(mut self) raises -> Self.F.Output:
        """The task's output, or its error raised; once."""
        if self._done:
            raise Error("evloop: JoinHandle.take called twice")
        var c = Pool[_Core].get_ptr(self._core)
        if not c[].is_task(self._slot, self._gen):
            self._done = True
            raise Error("evloop: the task's executor is gone")
        if c[].state[self._slot] != _DONE:
            raise Error("evloop: JoinHandle.take before the task finished")
        var err = c[].err[self._slot]
        var box = c[].box[self._slot]
        var out = Optional[Self.F.Output]()
        if not err:
            swap(out, Pool[_TaskBox[Self.F]].get_ptr(box)[].out)
        self._done = True
        c[].release(self._slot, self._gen)
        if err:
            raise Error(err)
        if not out:
            raise Error("evloop: the task finished without an output")
        return out.take()

    def abort(mut self):
        """Drop the task now, finished or not."""
        if self._done:
            return
        self._done = True
        Pool[_Core].get_ptr(self._core)[].release(self._slot, self._gen)


def spawn[F: Future](mut cx: Context, var f: F) raises -> JoinHandle[F]:
    """From inside a task: run `f` as a task of its own on the same executor.
    """
    var core = cx.core_addr()
    var sg = Pool[_Core].get_ptr(core)[].spawn(f^)
    return JoinHandle[F](core, sg[0], sg[1])


struct Executor(Movable):
    """An executor you keep: spawn tasks on it, then drive it."""

    var _core: Int

    def __init__(out self) raises:
        self._core = Pool[_Core].alloc_move(_Core())

    def __deinit__(deinit self):
        Pool[_Core].get_ptr(self._core)[].close()
        _core_unref(self._core)

    def spawn[F: Future](mut self, var f: F) raises -> JoinHandle[F]:
        """Queue `f` for its first poll; nothing runs until the executor is driven.
        """
        var sg = Pool[_Core].get_ptr(self._core)[].spawn(f^)
        return JoinHandle[F](self._core, sg[0], sg[1])

    def turn(mut self, max_wait_ms: Int = -1) raises:
        """One loop iteration: see `run`."""
        _turn(self._core, max_wait_ms)

    def running(self) -> Int:
        """Tasks spawned and not yet finished."""
        return Pool[_Core].get_ptr(self._core)[].running

    def run(mut self) raises:
        """Drive the executor until no task is running."""
        var c = Pool[_Core].get_ptr(self._core)
        while c[].running > 0:
            if not c[].can_progress():
                raise Error(
                    "evloop: deadlock: "
                    + String(c[].running)
                    + " task(s) wait for a wake nothing can deliver"
                )
            _turn(self._core, -1)

    def run_until[F: Future](mut self, h: JoinHandle[F]) raises:
        """Drive the executor until the task behind `h` has finished."""
        var c = Pool[_Core].get_ptr(self._core)
        while not h.is_finished():
            if h._done or not c[].is_task(h._slot, h._gen):
                raise Error("evloop: run_until on a handle already taken")
            if not c[].can_progress():
                raise Error(
                    "evloop: deadlock: the task waits for a wake nothing can"
                    " deliver"
                )
            _turn(self._core, -1)

    def block_on[F: Future](mut self, var f: F) raises -> F.Output:
        """Run `f` (and whatever it spawns) until `f` is done; its output."""
        var h = self.spawn(f^)
        self.run_until(h)
        return h.take()

    def cancel_all(mut self, reason: Int = CancelReason.SHUTDOWN):
        """Flip every running task's cancel token and poll it once more."""
        Pool[_Core].get_ptr(self._core)[].cancel_all(reason)


def block_on[F: Future](var f: F) raises -> F.Output:
    """Run `f` to completion on a fresh executor: the bridge from synchronous code.
    """
    var ex = Executor()
    return ex.block_on(f^)


def join_all[F: Future](var fs: List[F]) raises -> List[F.Output]:
    """Run every future in `fs` concurrently on a fresh executor; their outputs, in order.

    All of them run to the end; then the first error, by position, is raised.
    """
    var ex = Executor()
    var handles = List[JoinHandle[F]](capacity=len(fs))
    while len(fs) > 0:
        handles.append(ex.spawn(fs.pop()))
    handles.reverse()
    ex.run()
    var out = List[F.Output](capacity=len(handles))
    for i in range(len(handles)):
        out.append(handles[i].take())
    return out^


struct JoinAll[F: Future](Future):
    """A future over several futures of one type, each run as its own task; ready when all are done.

    Its output is their outputs in order; taking it raises the first error
    (wrap each in `Try` to get `None` for a failure instead). With `limit`
    > 0, at most `limit` run at once, and the next starts as soon as any
    finishes, so a batch of 1000 requests can keep 16 in flight.
    """

    comptime Output = List[Self.F.Output]

    var _todo: List[Self.F]
    """Not started yet, last first (`pop` gives the next in order)."""
    var _handles: List[JoinHandle[Self.F]]
    var _limit: Int

    def __init__(out self, var fs: List[Self.F], limit: Int = 0):
        fs.reverse()
        self._todo = fs^
        self._handles = List[JoinHandle[Self.F]](capacity=len(self._todo))
        self._limit = limit

    def poll(mut self, mut cx: Context) raises -> Poll:
        while True:
            var running = 0
            var waiting = False
            for i in range(len(self._handles)):
                # Registers this task's waker on every child still running,
                # so whichever finishes first wakes us.
                if not self._handles[i].poll_join(cx):
                    running += 1
                    waiting = True
            if len(self._todo) == 0:
                return Poll.woken() if waiting else Poll.ready()
            if self._limit > 0 and running >= self._limit:
                return Poll.woken()
            var room = (
                len(self._todo) if self._limit <= 0 else self._limit - running
            )
            for _ in range(min(room, len(self._todo))):
                self._handles.append(spawn(cx, self._todo.pop()))

    def take(mut self) raises -> Self.Output:
        var out = List[Self.F.Output](capacity=len(self._handles))
        for i in range(len(self._handles)):
            out.append(self._handles[i].take())
        return out^


struct Try[F: Future](Future):
    """`F`, but a failure is an output of `None` rather than an error.

    For batches where one failure must not fail the rest: `JoinAll[Try[F]]`.
    The failure's message stays readable in `error` until `take`.
    """

    comptime Output = Optional[Self.F.Output]

    var _inner: Optional[Self.F]
    var _out: Optional[Self.F.Output]
    var error: String

    def __init__(out self, var inner: Self.F):
        self._inner = inner^
        self._out = None
        self.error = String()

    def poll(mut self, mut cx: Context) raises -> Poll:
        if not self._inner:
            return Poll.ready()
        try:
            var p = self._inner.value().poll(cx)
            if not p.is_ready():
                return p
            self._out = Optional[Self.F.Output](self._inner.value().take())
        except e:
            self.error = String(e)
        self._inner = None  # done either way: release what it holds
        return Poll.ready()

    def take(mut self) raises -> Self.Output:
        var out = Optional[Self.F.Output]()
        swap(out, self._out)
        return out^
