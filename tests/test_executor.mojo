"""Executor: block_on, join_all, wakers, fds, timers, errors, aborts."""

from std.ffi import c_int, c_size_t
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from evloop._libc import MSG_DONTWAIT, _close, _recv, _send, _socketpair
from evloop._time import monotonic_now_ms
from evloop.cancel import CancelReason
from evloop.executor import (
    Executor,
    JoinAll,
    JoinHandle,
    Try,
    block_on,
    join_all,
    spawn,
)
from evloop.future import Context, Future, Poll
from evloop.time import Sleep, Timeout


struct Countdown(Future):
    """Ready after `n` polls, waking itself each time (a yield)."""

    comptime Output = Int

    var n: Int
    var polls: Int

    def __init__(out self, n: Int):
        self.n = n
        self.polls = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        self.polls += 1
        if self.polls >= self.n:
            return Poll.ready()
        _ = cx.waker().wake()
        return Poll.woken()

    def take(mut self) raises -> Int:
        return self.polls


struct Fails(Future):
    comptime Output = Int

    var msg: String

    def __init__(out self, msg: String):
        self.msg = msg

    def poll(mut self, mut cx: Context) raises -> Poll:
        raise Error(self.msg)

    def take(mut self) raises -> Int:
        return 0


struct Forever(Future):
    """Waits for a wake that never comes."""

    comptime Output = Int

    def __init__(out self):
        pass

    def poll(mut self, mut cx: Context) raises -> Poll:
        return Poll.woken()

    def take(mut self) raises -> Int:
        return 0


struct RecvByte(Future):
    """Reads one byte from a non-blocking fd, waiting on the reactor."""

    comptime Output = Int

    var fd: c_int
    var got: Int
    var polls: Int

    def __init__(out self, fd: c_int):
        self.fd = fd
        self.got = -1
        self.polls = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        self.polls += 1
        var b = UInt8(0)
        var n = _recv(self.fd, Pointer(to=b), c_size_t(1), MSG_DONTWAIT)
        if n == 1:
            self.got = Int(b)
            return Poll.ready()
        return Poll.readable(self.fd)

    def take(mut self) raises -> Int:
        return self.got


struct SendLater(Future):
    """Sleeps, then sends one byte: drives a RecvByte on the same executor."""

    comptime Output = Int

    var fd: c_int
    var sleep: Sleep

    def __init__(out self, fd: c_int, ms: Int):
        self.fd = fd
        self.sleep = Sleep(ms)

    def poll(mut self, mut cx: Context) raises -> Poll:
        var p = self.sleep.poll(cx)
        if not p.is_ready():
            return p
        var b = UInt8(9)
        _ = _send(self.fd, Pointer(to=b), c_size_t(1), MSG_DONTWAIT)
        return Poll.ready()

    def take(mut self) raises -> Int:
        return 0


struct Parent(Future):
    """Spawns two children from inside its poll and sums their outputs."""

    comptime Output = Int

    var a: Optional[JoinHandle[Countdown]]
    var b: Optional[JoinHandle[Countdown]]
    var sum: Int

    def __init__(out self):
        self.a = None
        self.b = None
        self.sum = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        if not self.a:
            self.a = spawn(cx, Countdown(3))
            self.b = spawn(cx, Countdown(5))
        if not self.a.value().poll_join(cx):
            return Poll.woken()
        if not self.b.value().poll_join(cx):
            return Poll.woken()
        self.sum = self.a.value().take() + self.b.value().take()
        return Poll.ready()

    def take(mut self) raises -> Int:
        return self.sum


struct WaitCancel(Future):
    comptime Output = Int

    def __init__(out self):
        pass

    def poll(mut self, mut cx: Context) raises -> Poll:
        if cx.cancel().cancelled():
            return Poll.ready()
        return Poll.woken()

    def take(mut self) raises -> Int:
        return 1


def _pair() raises -> Array[c_int, 2]:
    var fds = Array[c_int, 2](fill=c_int(-1))
    if _socketpair(fds) != c_int(0):
        raise Error("socketpair failed")
    return fds^


def test_block_on_yields() raises:
    assert_equal(block_on(Countdown(4)), 4)


def test_join_all_keeps_order() raises:
    var fs = List[Countdown]()
    fs.append(Countdown(5))
    fs.append(Countdown(1))
    fs.append(Countdown(3))
    var out = join_all(fs^)
    assert_equal(len(out), 3)
    assert_equal(out[0], 5)
    assert_equal(out[1], 1)
    assert_equal(out[2], 3)


def test_error_reaches_the_caller() raises:
    with assert_raises(contains="boom"):
        _ = block_on(Fails("boom"))


def test_deadlock_is_reported_not_hung() raises:
    with assert_raises(contains="deadlock"):
        _ = block_on(Forever())


def test_sleep_waits_on_the_timer() raises:
    var t0 = monotonic_now_ms()
    _ = block_on(Sleep(30))
    var dt = monotonic_now_ms() - t0
    assert_true(dt >= 30, "slept " + String(dt) + " ms")
    assert_true(dt < 1000, "slept " + String(dt) + " ms")


def test_timeout_fires() raises:
    var t0 = monotonic_now_ms()
    with assert_raises(contains="timed out after 20 ms"):
        _ = block_on(Timeout[Forever](Forever(), 20))
    assert_true(monotonic_now_ms() - t0 < 1000)


def test_timeout_passes_a_fast_future_through() raises:
    assert_equal(block_on(Timeout[Countdown](Countdown(2), 1000)), 2)


def test_fd_wait_and_timer_on_one_executor() raises:
    var fds = _pair()
    var ex = Executor()
    var r = ex.spawn(RecvByte(fds[0]))
    var s = ex.spawn(SendLater(fds[1], 10))
    ex.run()
    assert_equal(r.take(), 9)
    _ = s.take()
    _ = _close(fds[0])
    _ = _close(fds[1])


struct CountPolls[F: Future](Future):
    """`F`'s output thrown away; the output is how often `F` was polled."""

    comptime Output = Int

    var inner: Self.F
    var polls: Int

    def __init__(out self, var inner: Self.F):
        self.inner = inner^
        self.polls = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        self.polls += 1
        return self.inner.poll(cx)

    def take(mut self) raises -> Int:
        _ = self.inner.take()
        return self.polls


def test_reader_is_not_busy_polled() raises:
    var fds = _pair()
    var ex = Executor()
    var r = ex.spawn(CountPolls[RecvByte](RecvByte(fds[0])))
    var s = ex.spawn(SendLater(fds[1], 50))
    ex.run()
    _ = s.take()
    var polls = r.take()
    assert_true(polls <= 3, "polled " + String(polls) + " times in 50 ms")
    _ = _close(fds[0])
    _ = _close(fds[1])


def test_spawn_from_inside_a_task() raises:
    assert_equal(block_on(Parent()), 8)


def test_join_all_future() raises:
    var fs = List[Countdown]()
    fs.append(Countdown(2))
    fs.append(Countdown(6))
    var out = block_on(JoinAll[Countdown](fs^))
    assert_equal(out[0], 2)
    assert_equal(out[1], 6)


struct Gauge(Future):
    """Records the peak number of Gauges in flight in a shared cell."""

    comptime Output = Int

    var cell: Int  # address of [in_flight, peak]
    var sleep: Sleep
    var started: Bool

    def __init__(out self, cell: Int, ms: Int):
        self.cell = cell
        self.sleep = Sleep(ms)
        self.started = False

    def poll(mut self, mut cx: Context) raises -> Poll:
        var c = Pointer[Int, MutUnsafeUntrackedOrigin](
            unsafe_from_address=self.cell
        )
        if not self.started:
            self.started = True
            c[] += 1
            c[unsafe_offset=1] = max(c[unsafe_offset=1], c[])
        var p = self.sleep.poll(cx)
        if p.is_ready():
            c[] -= 1
        return p

    def take(mut self) raises -> Int:
        return 1


def test_join_all_limit_bounds_in_flight() raises:
    from std.memory import Layout, alloc

    var cell = alloc(Layout[Int](length=2)).unsafe_leak()
    cell[] = 0
    cell[unsafe_offset=1] = 0
    var fs = List[Gauge]()
    for i in range(20):
        fs.append(Gauge(Int(cell), 5 + (i % 3)))
    var t0 = monotonic_now_ms()
    var out = block_on(JoinAll[Gauge](fs^, limit=4))
    var dt = monotonic_now_ms() - t0
    assert_equal(len(out), 20)
    assert_equal(cell[unsafe_offset=1], 4, "never more than 4 at once")
    assert_true(dt >= 25, "20 jobs of 5-7 ms, 4 at a time: " + String(dt))
    cell.unsafe_free()


def test_try_turns_failures_into_none() raises:
    var fs = List[Try[Fails]]()
    fs.append(Try[Fails](Fails("one")))
    fs.append(Try[Fails](Fails("two")))
    var out = block_on(JoinAll[Try[Fails]](fs^))
    assert_equal(len(out), 2)
    assert_false(Bool(out[0]))
    assert_false(Bool(out[1]))
    var ok = block_on(Try[Countdown](Countdown(2)))
    assert_equal(ok.value(), 2)


def test_dropping_a_handle_aborts_the_task() raises:
    var ex = Executor()
    var h = ex.spawn(Forever())
    assert_equal(ex.running(), 1)
    h.abort()
    assert_equal(ex.running(), 0)
    ex.run()  # nothing left: returns at once


def test_handle_outliving_executor_is_harmless() raises:
    var h: JoinHandle[Countdown]
    with assert_raises(contains="executor is gone"):
        var ex = Executor()
        h = ex.spawn(Countdown(1))
        _ = ex^
        _ = h.take()


def test_cancel_all_reaches_tasks() raises:
    var ex = Executor()
    var h = ex.spawn(WaitCancel())
    ex.turn(0)
    assert_false(h.is_finished())
    ex.cancel_all(CancelReason.SHUTDOWN)
    ex.run()
    assert_equal(h.take(), 1)


def test_slots_are_reused_with_new_generations() raises:
    var ex = Executor()
    for _ in range(100):
        var h = ex.spawn(Countdown(2))
        ex.run_until(h)
        assert_equal(h.take(), 2)


def test_take_twice_raises() raises:
    var ex = Executor()
    var h = ex.spawn(Countdown(1))
    ex.run()
    _ = h.take()
    with assert_raises(contains="twice"):
        _ = h.take()


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
