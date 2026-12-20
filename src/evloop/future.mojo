"""Futures: resumable state machines the executor polls until they are done.

Mojo has no `async`/`await`, so an operation that waits on I/O is a struct
implementing `Future`: `poll` advances it as far as it can without blocking
and returns a `Poll` that says either "done" or what to wait for, and `take`
hands over the result once. This is flare's `Pending`/`Park` model
(`http/deferred.mojo`, MIT, Ehsan M. Kermani) with the HTTP response taken out:
any `Output` type, and an executor (`executor.mojo`) that runs outside a server.

A `Poll` can name a file descriptor *and* a deadline at once, so a future can
wait for "this socket is readable, or 500 ms have passed, whichever is first".
That is what lets `Timeout` wrap any future: it keeps the inner future's wait
and adds its own deadline.
"""

from std.ffi import c_int

from ._box import Pool
from ._time import monotonic_now_ms
from ._thread import current_thread_id
from .cancel import Cancel
from .event import INTEREST_READ, INTEREST_WRITE


comptime POLL_READY: Int = 0
comptime POLL_PENDING: Int = 1


struct Poll(Copyable, ImplicitlyCopyable, Writable):
    """What one `Future.poll` call reports: done, or what to wait for.

    A pending poll with no fd and no deadline waits for a `Waker`.
    """

    var kind: Int
    var fd: Int
    """The fd to wait on, or -1."""
    var interest: Int
    """`INTEREST_READ` or `INTEREST_WRITE` when `fd` is set."""
    var deadline_ms: Int
    """Absolute monotonic milliseconds to wake at, or 0 for none."""

    @always_inline
    def __init__(out self, kind: Int, fd: Int, interest: Int, deadline_ms: Int):
        self.kind = kind
        self.fd = fd
        self.interest = interest
        self.deadline_ms = deadline_ms

    @staticmethod
    @always_inline
    def ready() -> Poll:
        """Done: the executor calls `take` next."""
        return Poll(POLL_READY, -1, 0, 0)

    @staticmethod
    @always_inline
    def readable(fd: c_int) -> Poll:
        """Wait until `fd` is readable (or hung up, or in error)."""
        return Poll(POLL_PENDING, Int(fd), INTEREST_READ, 0)

    @staticmethod
    @always_inline
    def writable(fd: c_int) -> Poll:
        """Wait until `fd` is writable (a non-blocking connect finishing, a full send buffer draining).
        """
        return Poll(POLL_PENDING, Int(fd), INTEREST_WRITE, 0)

    @staticmethod
    @always_inline
    def woken() -> Poll:
        """Wait until this task's `Waker.wake()` is called."""
        return Poll(POLL_PENDING, -1, 0, 0)

    @staticmethod
    @always_inline
    def at(deadline_ms: Int) -> Poll:
        """Wait until the monotonic clock reaches `deadline_ms`."""
        return Poll(POLL_PENDING, -1, 0, max(deadline_ms, 1))

    @staticmethod
    @always_inline
    def after(ms: Int) -> Poll:
        """Wait `ms` milliseconds."""
        return Poll.at(monotonic_now_ms() + max(ms, 0))

    @always_inline
    def until(self, deadline_ms: Int) -> Poll:
        """This wait, but no later than `deadline_ms`; a ready poll stays ready.
        """
        if self.kind == POLL_READY or deadline_ms <= 0:
            return self
        var d = deadline_ms
        if self.deadline_ms > 0 and self.deadline_ms < d:
            d = self.deadline_ms
        return Poll(self.kind, self.fd, self.interest, d)

    @always_inline
    def is_ready(self) -> Bool:
        return self.kind == POLL_READY

    def write_to(self, mut writer: Some[Writer]):
        if self.kind == POLL_READY:
            writer.write("Poll.ready")
            return
        writer.write("Poll.pending(fd=", self.fd)
        if self.fd >= 0:
            writer.write(
                ", write" if self.interest == INTEREST_WRITE else ", read"
            )
        writer.write(", deadline_ms=", self.deadline_ms, ")")


trait Future(Deinitable, Movable):
    """A resumable operation. User-implemented; see AGENTS.md for the pattern.

    Contract:

    - `poll` never blocks. It does what it can, then returns `Poll.ready()`
      or a `Poll` naming what to wait for. It may be called again before what
      it named happened (a spurious wake), and must cope.
    - The executor stops watching the fd of the previous `Poll` before it
      calls `poll` again, so `poll` may close that fd.
    - `take` is called once, after `poll` returned ready, and never again.
    - Raising from `poll` or `take` fails the task; the error reaches whoever
      takes its result.
    - Clean up (close fds, free buffers) in the destructor: a future can be
      dropped at any point, finished or not.
    """

    comptime Output: Deinitable & Movable

    def poll(mut self, mut cx: Context) raises -> Poll:
        """Advance the operation without blocking."""
        ...

    def take(mut self) raises -> Self.Output:
        """The result, once `poll` has returned ready."""
        ...


struct Context:
    """What a future sees of the executor during one `poll` call."""

    var _core: Int
    var _slot: Int
    var _gen: Int
    var _cancel: Int

    @always_inline
    def __init__(out self, core: Int, slot: Int, gen: Int, cancel: Int):
        self._core = core
        self._slot = slot
        self._gen = gen
        self._cancel = cancel

    def waker(self) -> Waker:
        """A handle that resumes this task (see `Waker`)."""
        return Waker(self._core, self._slot, self._gen)

    def cancel(self) -> Cancel:
        """This task's cancel token, flipped by `Executor.cancel_all` (on shutdown, say) so `poll` can finish early.
        """
        return Cancel(self._cancel)

    @always_inline
    def now_ms(self) -> Int:
        """The monotonic clock, in the milliseconds `Poll.at` takes."""
        return monotonic_now_ms()

    def core_addr(self) -> Int:
        """The executor this task runs on, for `spawn` (executor.mojo)."""
        return self._core


# The executor's side of a Waker: `wake(core, slot, gen) -> live`, installed by
# executor.mojo so this module needs no import of it.
comptime WakeFn = def(Int, Int, Int) thin -> Bool


struct Waker(Copyable, ImplicitlyCopyable):
    """Resumes one task from another task on the same executor thread.

    A waker whose task has finished (or whose slot was reused) is stale, and
    waking it does nothing. Waking from another thread is not supported yet:
    hand the result over through an fd (as `Resolve` and `Offload` do) and
    have the task wait on that fd instead.
    """

    var _core: Int
    var _slot: Int
    var _gen: Int

    @always_inline
    def __init__(out self, core: Int, slot: Int, gen: Int):
        self._core = core
        self._slot = slot
        self._gen = gen

    @staticmethod
    def none() -> Waker:
        """A waker bound to nothing; `wake` on it is a no-op."""
        return Waker(0, -1, 0)

    def is_none(self) -> Bool:
        return self._core == 0

    def wake(self) -> Bool:
        """Queue the task for a poll before the executor next sleeps; False when it already finished.
        """
        if self._core == 0:
            return False
        return _core_wake(self._core, self._slot, self._gen)

    def will_wake(self, other: Waker) -> Bool:
        """Whether both wake the same task."""
        return (
            self._core == other._core
            and self._slot == other._slot
            and self._gen == other._gen
        )


def _core_wake(core: Int, slot: Int, gen: Int) -> Bool:
    # The core's first word is its WakeFn (see executor._Core).
    var fp = Pointer[WakeFn, MutUntrackedOrigin](unsafe_from_address=core)
    return fp[](core, slot, gen)
