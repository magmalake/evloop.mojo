"""A program that uses evloop can call C itself, through `libc`.

Mojo allows one signature per C function in a program. This file calls the
functions evloop also uses, and reads a file with the standard library, in the
same program as evloop's own calls: it builds only while all of them agree.
"""

import libc
from std.ffi import c_int
from std.testing import TestSuite, assert_equal, assert_true

from evloop import Job, Offload, Sleep, block_on
from evloop._thread import _OpaquePtr
from evloop.net import Resolve
from evloop.net.address import SocketAddr
from evloop.net.tcp import Connect, TcpListener
from evloop._libc import _close, _recv, _send, _socketpair, MSG_DONTWAIT
from evloop._time import monotonic_now_ms


def _pipe_read() -> Int:
    var fds = Array[c_int, 2](fill=-1)
    if libc.pipe(fds.unsafe_ptr()) != 0:
        return -1
    var b = UInt8(7)
    _ = libc.write(fds[1], Pointer(to=b), 1)
    var buf = Array[UInt8, 16](fill=0)
    var n = libc.read(fds[0], buf.unsafe_ptr(), 16)
    _ = libc.close(fds[0])
    _ = libc.close(fds[1])
    return Int(n)


def _start(arg: _OpaquePtr) -> _OpaquePtr:
    return arg


struct _Two(Job):
    comptime Output = Int

    def __init__(out self):
        pass

    def run(mut self) raises -> Int:
        return 2


def test_both_callers_in_one_binary() raises:
    # Theirs.
    var fds = Array[c_int, 2](fill=-1)
    assert_equal(libc.socketpair(1, 1, 0, fds.unsafe_ptr()), 0)
    var b = UInt8(5)
    assert_equal(libc.send(fds[1], Pointer(to=b), 1, 0), 1)
    var got = UInt8(0)
    assert_equal(libc.recv(fds[0], Pointer(to=got), 1, 0), 1)
    assert_equal(got, UInt8(5))
    assert_true(libc.fcntl(fds[0], 3) >= 0)  # F_GETFL
    var pfd: Array[Int32, 2] = [Int32(fds[0]), Int32(4)]  # POLLOUT
    assert_equal(libc.poll(pfd.unsafe_ptr(), 1, 0), 1)
    assert_true(pfd[1] != 4, "revents set")
    assert_equal(_pipe_read(), 1)
    var ts = Array[Int64, 2](fill=0)
    assert_equal(libc.clock_gettime(0, ts.unsafe_ptr()), 0)
    assert_true(ts[0] > 0)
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
    var tid = UInt64(0)
    var arg = _OpaquePtr(unsafe_from_address=1)
    assert_equal(libc.pthread_create(Pointer(to=tid), _start, arg), 0)
    assert_equal(libc.pthread_join(tid), 0)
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
