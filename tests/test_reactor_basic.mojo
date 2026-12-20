"""Reactor over a socketpair: readiness, wakeups, interest changes."""

from std.ffi import c_int, c_size_t
from std.testing import TestSuite, assert_equal, assert_false, assert_true

from evloop.event import Event, INTEREST_READ, INTEREST_WRITE, WAKEUP_TOKEN
from evloop.reactor import Reactor
from evloop._libc import MSG_DONTWAIT, _close, _send, _socketpair


def _pair() raises -> Array[c_int, 2]:
    var fds = Array[c_int, 2](fill=c_int(-1))
    if _socketpair(fds) != c_int(0):
        raise Error("socketpair failed")
    return fds^


def test_readable_after_send() raises:
    var r = Reactor()
    var fds = _pair()
    r.register(fds[0], UInt64(7), INTEREST_READ)
    var out = List[Event]()
    assert_equal(r.poll(0, out), 0)
    var b = UInt8(42)
    _ = _send(fds[1], Pointer(to=b), c_size_t(1), MSG_DONTWAIT)
    _ = r.poll(1000, out)
    assert_equal(len(out), 1)
    assert_equal(out[0].token, UInt64(7))
    assert_true(out[0].is_readable())
    r.unregister(fds[0])
    _ = _close(fds[0])
    _ = _close(fds[1])


def test_writable_immediately() raises:
    var r = Reactor()
    var fds = _pair()
    r.register(fds[0], UInt64(3), INTEREST_WRITE)
    var out = List[Event]()
    _ = r.poll(1000, out)
    assert_equal(len(out), 1)
    assert_true(out[0].is_writable())
    r.modify(fds[0], INTEREST_READ)
    _ = r.poll(0, out)
    assert_equal(len(out), 0)
    r.unregister(fds[0])
    _ = _close(fds[0])
    _ = _close(fds[1])


def test_wakeup_breaks_poll_and_drains() raises:
    var r = Reactor()
    for _ in range(1000):
        r.wakeup()  # never blocks, even past the socket buffer
    var out = List[Event]()
    _ = r.poll(1000, out)
    assert_equal(len(out), 1)
    assert_true(out[0].is_wakeup())
    _ = r.poll(0, out)
    assert_equal(len(out), 0, "drained by the first poll")
    r.wakeup()
    _ = r.poll(1000, out)
    assert_equal(len(out), 1)


def test_registered_count_excludes_wakeup() raises:
    var r = Reactor()
    assert_equal(r.registered_count(), 0)
    var fds = _pair()
    r.register(fds[0], UInt64(1), INTEREST_READ)
    assert_equal(r.registered_count(), 1)
    assert_true(r.is_registered(fds[0]))
    r.unregister(fds[0])
    assert_false(r.is_registered(fds[0]))
    _ = _close(fds[0])
    _ = _close(fds[1])


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
