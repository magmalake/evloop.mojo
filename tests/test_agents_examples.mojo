"""The worked examples in AGENTS.md, compiled and run so the guide stays true.

Keep this file and AGENTS.md in step: the guide quotes `ReadBanner` and
`BannerAll` from here.
"""

from std.testing import TestSuite, assert_equal, assert_raises

from evloop import Executor, Future, JoinHandle, Poll, Timeout, block_on, spawn
from evloop.future import Context
from evloop.net import Connect, SocketAddr, TcpListener, TcpStream, WriteAll
from evloop.net.tcp import Accept


# ── Example 1: a future written by hand ──────────────────────────────────────

comptime _CONNECTING = 0
comptime _READING = 1


struct ReadBanner(Future):
    """Connect to `addr` and read up to the first newline. Output: the line.
    """

    comptime Output = String

    var _state: Int
    var _connect: Optional[Connect]  # the sub-future of the current state
    var _stream: Optional[TcpStream]  # what the previous state produced
    var _buf: List[UInt8]  # bytes so far: kept in the struct across polls
    var _line: String

    def __init__(out self, addr: SocketAddr):
        self._state = _CONNECTING
        self._connect = Connect(addr)
        self._stream = None
        self._buf = List[UInt8]()
        self._line = String()

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._state == _CONNECTING:
            var p = self._connect.value().poll(cx)
            if not p.is_ready():
                return p  # pass the sub-future's wait straight up
            self._stream = self._connect.value().take()
            self._connect = None  # done with it: drop it now
            self._state = _READING
        # _READING: read until it would block, then wait on the fd.
        while True:
            for i in range(len(self._buf)):
                if self._buf[i] == UInt8(ord("\n")):
                    self._line = String(from_utf8_lossy=Span(self._buf)[:i])
                    return Poll.ready()
            var n = self._stream.value().try_read_into(self._buf, 4096)
            if n == 0:
                raise Error("ReadBanner: closed before a newline")
            if n < 0:
                return Poll.readable(self._stream.value().fd())

    def take(mut self) raises -> String:
        var out = String()
        swap(out, self._line)  # not `return self._line^`: self stays whole
        return out^


# ── Example 2: fan-out from inside a task ────────────────────────────────────


struct BannerAll(Future):
    """Read the banners of several servers concurrently. Output: them, in order.
    """

    comptime Output = List[String]

    var _addrs: List[SocketAddr]
    var _handles: List[JoinHandle[ReadBanner]]  # keep them: dropping aborts

    def __init__(out self, var addrs: List[SocketAddr]):
        self._addrs = addrs^
        self._handles = List[JoinHandle[ReadBanner]]()

    def poll(mut self, mut cx: Context) raises -> Poll:
        if len(self._handles) == 0:
            for a in self._addrs:
                self._handles.append(spawn(cx, ReadBanner(a)))
        for i in range(len(self._handles)):
            if not self._handles[i].poll_join(cx):
                return Poll.woken()  # that child wakes us when it finishes
        return Poll.ready()

    def take(mut self) raises -> List[String]:
        var out = List[String]()
        for i in range(len(self._handles)):
            out.append(self._handles[i].take())  # re-raises a child's error
        return out^


# ── A server for the examples ────────────────────────────────────────────────


struct SayOnce(Future):
    """Accept one connection, write `text`, close."""

    comptime Output = NoneType

    var _accept: Optional[Accept]
    var _write: Optional[WriteAll]
    var _text: String

    def __init__(out self, var l: TcpListener, text: String):
        self._accept = Accept(l^)
        self._write = None
        self._text = text

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._accept:
            var p = self._accept.value().poll(cx)
            if not p.is_ready():
                return p
            self._write = WriteAll(
                self._accept.value().take(), List[UInt8](self._text.as_bytes())
            )
            self._accept = None
        return self._write.value().poll(cx)

    def take(mut self) raises -> NoneType:
        return None


def test_read_banner() raises:
    var l = TcpListener(SocketAddr.localhost(0))
    var addr = l.local_addr()
    var ex = Executor()
    var server = ex.spawn(SayOnce(l^, "hello\nrest"))
    assert_equal(ex.block_on(ReadBanner(addr)), "hello")
    _ = server^


def test_banner_all_and_timeout() raises:
    var ex = Executor()
    var servers = List[JoinHandle[SayOnce]]()
    var addrs = List[SocketAddr]()
    for i in range(5):
        var l = TcpListener(SocketAddr.localhost(0))
        addrs.append(l.local_addr())
        servers.append(ex.spawn(SayOnce(l^, "server " + String(i) + "\n")))
    var got = ex.block_on(Timeout[BannerAll](BannerAll(addrs^), 5000))
    for i in range(5):
        assert_equal(got[i], "server " + String(i))
    _ = servers^


def test_closed_before_newline_raises() raises:
    var l = TcpListener(SocketAddr.localhost(0))
    var addr = l.local_addr()
    var ex = Executor()
    var server = ex.spawn(SayOnce(l^, "no newline"))
    with assert_raises(contains="closed before a newline"):
        _ = ex.block_on(ReadBanner(addr))
    _ = server^


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
