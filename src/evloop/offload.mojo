"""Offload: run a blocking call on its own thread as a future.

For the calls that cannot be made non-blocking: `getaddrinfo`, a sqlite query,
a libpq connect, a big decompression. The task that awaits an `Offload` waits
on an fd like any other I/O, so the executor's other tasks keep running.

The pattern is flare's `BackgroundResolver` (`dns/async_resolve.mojo`, MIT,
Ehsan M. Kermani) made generic: the job moves into a heap cell shared by the
task and a detached helper thread; the helper runs it, stores the result,
release-stores a done flag and sends one byte on a socketpair; the task, woken
by that byte, acquire-loads the flag and takes the result. An atomic reference
count frees the cell on whichever side lets go last, so dropping the future
while the job runs is safe (the job finishes, and its result is discarded).

Thread-safety obligation (Mojo cannot check it): nothing in the job may be
shared with another thread while it runs. Move owned data in (`String`,
`List` and friends are fine when nothing else holds them); never a value
whose reference count another thread may touch.
"""

from std.atomic import Atomic, Ordering
from std.ffi import c_int, c_size_t
from std.memory import Pointer, stack_allocation

from ._box import Pool
from ._libc import (
    INVALID_FD,
    MSG_DONTWAIT,
    _close,
    _recv,
    _send,
    _set_cloexec,
    _set_nonblocking,
    _socketpair,
)
from ._thread import ThreadHandle, _OpaquePtr
from .future import Context, Future, Poll


trait Job(Deinitable, Movable):
    """A blocking unit of work for `Offload`. Runs on another thread."""

    comptime Output: Deinitable & Movable

    def run(mut self) raises -> Self.Output:
        ...


struct _Cell[J: Job](Movable):
    var refs: Int64
    var done: Int64
    var job: Self.J
    var out: Optional[Self.J.Output]
    var err: String
    var rfd: c_int
    var wfd: c_int

    def __init__(out self, var job: Self.J, rfd: c_int, wfd: c_int):
        self.refs = 2  # the future and the helper thread
        self.done = 0
        self.job = job^
        self.out = None
        self.err = String()
        self.rfd = rfd
        self.wfd = wfd


@always_inline
def _atomic(p: Pointer[Int64, _]) -> Pointer[Scalar[DType.int64], MutUnsafeUntrackedOrigin]:
    return Pointer[Scalar[DType.int64], MutUnsafeUntrackedOrigin](
        unsafe_from_address=Int(p)
    )


def _release[J: Job](addr: Int):
    var c = Pool[_Cell[J]].get_ptr(addr)
    if Atomic[Int64].fetch_add(_atomic(Pointer(to=c[].refs)), Int64(-1)) != 1:
        return
    _ = _close(c[].rfd)
    _ = _close(c[].wfd)
    Pool[_Cell[J]].free(addr)


def _entry[J: Job](arg: _OpaquePtr) -> _OpaquePtr:
    var addr = Int(arg)
    var c = Pool[_Cell[J]].get_ptr(addr)
    try:
        c[].out = Optional[J.Output](c[].job.run())
    except e:
        c[].err = String(e)
        if not c[].err:
            c[].err = "evloop: offloaded job failed"
    Atomic[Int64].store[ordering=Ordering.release](
        _atomic(Pointer(to=c[].done)), Int64(1)
    )
    var one = UInt8(1)
    _ = _send(c[].wfd, Pointer(to=one), c_size_t(1), MSG_DONTWAIT)
    _release[J](addr)
    return arg


struct Offload[J: Job](Future):
    """Run `J.run()` on a new thread; ready when it returns. Output: `J.Output`.
    """

    comptime Output = Self.J.Output

    var _job: Optional[Self.J]
    var _cell: Int
    var _out: Optional[Self.J.Output]

    def __init__(out self, var job: Self.J):
        self._job = job^
        self._cell = 0
        self._out = None

    def __deinit__(deinit self):
        if self._cell != 0:
            _release[Self.J](self._cell)

    def _start(mut self) raises:
        var fds = Array[c_int, 2](fill=INVALID_FD)
        if _socketpair(fds) != c_int(0):
            raise Error("evloop: Offload: socketpair failed")
        for i in range(2):
            _ = _set_nonblocking(fds[i], True)
            _set_cloexec(fds[i])
        self._cell = Pool[_Cell[Self.J]].alloc_move(
            _Cell[Self.J](self._job.take(), fds[0], fds[1])
        )
        var th: ThreadHandle
        try:
            th = ThreadHandle.spawn_os[_entry[Self.J]](
                _OpaquePtr(unsafe_from_address=self._cell)
            )
        except e:
            # No helper: drop its reference too, so ours frees the cell.
            var c = Pool[_Cell[Self.J]].get_ptr(self._cell)
            _ = Atomic[Int64].fetch_add(
                _atomic(Pointer(to=c[].refs)), Int64(-1)
            )
            raise e^
        th.detach()

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._cell == 0:
            self._start()
        var c = Pool[_Cell[Self.J]].get_ptr(self._cell)
        var buf = stack_allocation[16, UInt8]()
        while _recv(c[].rfd, buf, c_size_t(16), MSG_DONTWAIT) > 0:
            pass
        if (
            Atomic[Int64].load[ordering=Ordering.acquire](
                _atomic(Pointer(to=c[].done))
            )
            == 0
        ):
            return Poll.readable(c[].rfd)
        if c[].err:
            raise Error(c[].err)
        swap(self._out, c[].out)
        return Poll.ready()

    def take(mut self) raises -> Self.Output:
        return self._out.take()
