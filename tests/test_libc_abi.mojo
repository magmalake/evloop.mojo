"""The evloop package links into one binary with dista, morca, threads.mojo and objectstore.

Mojo allows one signature per C symbol in a program. This file declares the
symbols evloop also uses exactly as those libraries do (copied from their
sources at the revisions census 1.39 pins), plus morca's `read` and `pipe`
and a stdlib file read, in the same program as evloop's own wrappers, and
calls both, so it builds only while the declarations agree.
"""

from std.ffi import c_int, external_call
from std.testing import TestSuite, assert_equal, assert_true

from evloop import Job, Offload, Sleep, block_on
from evloop._thread import _OpaquePtr
from evloop.net import Resolve
from evloop.net.address import SocketAddr
from evloop.net.tcp import Connect, TcpListener
from evloop._libc import _close, _recv, _send, _socketpair, MSG_DONTWAIT
from evloop._time import monotonic_now_ms


# ── dista.socket ─────────────────────────────────────────────────────────────


def _dista_send(fd: Int32, buf_addr: Int, length: Int, flags: Int32) -> Int:
    return external_call["send", Int](fd, buf_addr, length, flags)


def _dista_recv(fd: Int32, buf_addr: Int, length: Int, flags: Int32) -> Int:
    return external_call["recv", Int](fd, buf_addr, length, flags)


def _dista_connect(fd: Int32, addr: Int, addrlen: Int32) -> Int32:
    return external_call["connect", Int32](fd, addr, addrlen)


def _dista_setsockopt(
    fd: Int32, level: Int32, name: Int32, value: Int, length: Int32
) -> Int32:
    return external_call["setsockopt", Int32](fd, level, name, value, length)


def _dista_getsockopt(
    fd: Int32, level: Int32, name: Int32, value: Int, length_addr: Int
) -> Int32:
    return external_call["getsockopt", Int32](
        fd, level, name, value, length_addr
    )


def _dista_poll(fds_addr: Int, nfds: Int, timeout_ms: Int32) -> Int32:
    return external_call["poll", Int32](fds_addr, nfds, timeout_ms)


def _dista_socketpair() -> Array[c_int, 2]:
    var fds = Array[c_int, 2](fill=0)
    _ = external_call["socketpair", c_int](
        c_int(1), c_int(1), c_int(0), fds.unsafe_ptr()
    )
    return fds^


def _dista_fcntl(fd: c_int, cmd: c_int, arg: c_int) -> c_int:
    return external_call["fcntl", c_int, num_fixed_args=2](fd, cmd, arg)


def _dista_clock() -> Int:
    var ts = Array[Int64, 2](fill=0)
    _ = external_call["clock_gettime", c_int](c_int(0), ts.unsafe_ptr())
    return Int(ts[0])


# ── morca ────────────────────────────────────────────────────────────────────


def _morca_pipe_read() -> Int:
    var fds = Array[c_int, 2](fill=-1)
    if external_call["pipe", c_int](fds.unsafe_ptr()) != 0:
        return -1
    var b = List[UInt8](length=1, fill=7)
    _ = external_call["write", Int](fds[1], b.unsafe_ptr(), 1)
    var buf = List[UInt8](length=16, fill=0)
    var n = external_call["read", Int](fds[0], buf.unsafe_ptr(), 16)
    _ = external_call["close", c_int](fds[0])
    _ = external_call["close", c_int](fds[1])
    return n


# ── objectstore ──────────────────────────────────────────────────────────────


def _objectstore_clock() -> Int:
    var ts = SIMD[DType.int64, 2](0)
    _ = external_call["clock_gettime", Int32](Int32(0), Pointer(to=ts))
    return Int(ts[0])


# ── threads.mojo ─────────────────────────────────────────────────────────────


def _threads_start(arg: _OpaquePtr) -> _OpaquePtr:
    return arg


def _threads_spawn_join() -> c_int:
    var tid = UInt64(0)
    var tid_ptr = Pointer[UInt64, MutUnsafeUntrackedOrigin](
        unsafe_from_address=Int(Pointer(to=tid))
    )
    var rc = external_call[
        "pthread_create",
        c_int,
        Pointer[UInt64, MutUnsafeUntrackedOrigin],
        Int,
        def(_OpaquePtr) thin -> _OpaquePtr,
        _OpaquePtr,
    ](tid_ptr, 0, _threads_start, _OpaquePtr(unsafe_from_address=1))
    if rc != 0:
        return rc
    return external_call["pthread_join", c_int, UInt64, Int](tid, 0)


struct _Two(Job):
    comptime Output = Int

    def __init__(out self):
        pass

    def run(mut self) raises -> Int:
        return 2


def test_both_declarations_in_one_binary() raises:
    # Theirs.
    var fds = _dista_socketpair()
    var b = UInt8(5)
    assert_equal(_dista_send(fds[1], Int(Pointer(to=b)), 1, 0), 1)
    var got = UInt8(0)
    assert_equal(_dista_recv(fds[0], Int(Pointer(to=got)), 1, 0), 1)
    assert_equal(got, UInt8(5))
    assert_true(_dista_fcntl(fds[0], c_int(3), c_int(0)) >= 0)  # F_GETFL
    var pfd: Array[Int32, 2] = [Int32(fds[0]), Int32(4)]  # POLLOUT
    assert_equal(_dista_poll(Int(pfd.unsafe_ptr()), 1, 0), 1)
    assert_true(pfd[1] != 4, "revents set")
    assert_equal(_morca_pipe_read(), 1)
    assert_true(_dista_clock() > 0)
    assert_true(_objectstore_clock() > 0)
    _ = _close(fds[0])
    _ = _close(fds[1])
    # Ours, in the same program.
    var listener = TcpListener(SocketAddr.localhost(0))
    var ours = Array[c_int, 2](fill=-1)
    assert_equal(_socketpair(ours), c_int(0))
    _ = _send(ours[1], Pointer(to=b), 1, MSG_DONTWAIT)
    assert_equal(_recv(ours[0], Pointer(to=got), 1, MSG_DONTWAIT), 1)
    _ = _close(ours[0])
    _ = _close(ours[1])
    _ = block_on(Connect(listener.local_addr()))
    _ = listener^  # listening until here
    _ = block_on(Sleep(1))
    assert_true(monotonic_now_ms() > 0)
    assert_equal(len(block_on(Resolve("localhost"))) >= 1, True)
    assert_equal(_threads_spawn_join(), c_int(0))
    assert_equal(block_on(Offload[_Two](_Two())), 2)


def test_stdlib_file_io_alongside() raises:
    from std.os import remove

    var path = "/tmp/evloop_abi_test.txt"
    with open(path, "w") as f:
        f.write("evloop")
    with open(path, "r") as f:
        assert_equal(f.read(), "evloop")
    remove(path)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
