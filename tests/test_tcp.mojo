"""TCP futures: connect, accept, write, read, on one executor."""

from std.testing import TestSuite, assert_equal, assert_raises, assert_true

from evloop.executor import Executor, JoinHandle, block_on, spawn
from evloop.future import Context, Future, Poll
from evloop.net.address import SocketAddr
from evloop.net.dns import Resolve
from evloop.offload import Job, Offload
from evloop.net.tcp import (
    Accept,
    Connect,
    ConnectHost,
    ReadToEnd,
    TcpListener,
    TcpStream,
    WriteAll,
)


struct EchoOnce(Future):
    """Accept one connection, read it to EOF, write it back, close."""

    comptime Output = Int

    var _accept: Optional[Accept]
    var _read: Optional[ReadToEnd]
    var _write: Optional[WriteAll]
    var _n: Int

    def __init__(out self, var listener: TcpListener):
        self._accept = Accept(listener^)
        self._read = None
        self._write = None
        self._n = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._accept:
            var p = self._accept.value().poll(cx)
            if not p.is_ready():
                return p
            var s = self._accept.value().take()
            self._accept = None
            self._read = ReadToEnd(s^)
        if self._read:
            var p = self._read.value().poll(cx)
            if not p.is_ready():
                return p
            var data = self._read.value().take()
            self._n = len(data)
            var stream = self._read.take().into_stream()
            self._write = WriteAll(stream^, data^)
        var p = self._write.value().poll(cx)
        if not p.is_ready():
            return p
        _ = self._write.value().take()  # dropping the stream closes it
        return Poll.ready()

    def take(mut self) raises -> Int:
        return self._n


struct Roundtrip(Future):
    """Connect, send `msg`, half-close, read the reply to EOF."""

    comptime Output = List[UInt8]

    var _addr: SocketAddr
    var _msg: List[UInt8]
    var _connect: Optional[Connect]
    var _write: Optional[WriteAll]
    var _read: Optional[ReadToEnd]

    def __init__(out self, addr: SocketAddr, msg: String):
        self._addr = addr
        self._msg = List[UInt8](msg.as_bytes())
        self._connect = Connect(addr)
        self._write = None
        self._read = None

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._connect:
            var p = self._connect.value().poll(cx)
            if not p.is_ready():
                return p
            var s = self._connect.value().take()
            self._connect = None
            var msg = List[UInt8]()
            swap(msg, self._msg)
            self._write = WriteAll(s^, msg^)
        if self._write:
            var p = self._write.value().poll(cx)
            if not p.is_ready():
                return p
            var s = self._write.value().take()
            self._write = None
            s.shutdown_write()
            self._read = ReadToEnd(s^)
        return self._read.value().poll(cx)

    def take(mut self) raises -> List[UInt8]:
        return self._read.value().take()


def test_echo_roundtrip() raises:
    var listener = TcpListener(SocketAddr.localhost(0))
    var addr = listener.local_addr()
    assert_true(addr.port != 0)
    var ex = Executor()
    var server = ex.spawn(EchoOnce(listener^))
    var client = ex.spawn(Roundtrip(addr, "hello, evloop"))
    ex.run()
    assert_equal(server.take(), 13)
    var got = client.take()
    assert_equal(String(unsafe_from_utf8=Span(got)), "hello, evloop")


def test_large_payload_crosses_full_buffers() raises:
    var listener = TcpListener(SocketAddr.localhost(0))
    var addr = listener.local_addr()
    var big = String("0123456789abcdef") * 262144  # 4 MiB: many EAGAINs
    var ex = Executor()
    var server = ex.spawn(EchoOnce(listener^))
    var client = ex.spawn(Roundtrip(addr, big))
    ex.run()
    assert_equal(server.take(), 4 * 1024 * 1024)
    var got = client.take()
    assert_equal(len(got), 4 * 1024 * 1024)
    assert_equal(got[4 * 1024 * 1024 - 1], UInt8(ord("f")))


def test_many_clients_on_one_thread() raises:
    var ex = Executor()
    var servers = List[JoinHandle[EchoOnce]]()
    var clients = List[JoinHandle[Roundtrip]]()
    for i in range(50):
        var l = TcpListener(SocketAddr.localhost(0))
        var addr = l.local_addr()
        servers.append(ex.spawn(EchoOnce(l^)))
        clients.append(ex.spawn(Roundtrip(addr, "client " + String(i))))
    ex.run()
    for i in range(50):
        var got = clients[i].take()
        assert_equal(String(unsafe_from_utf8=Span(got)), "client " + String(i))
        _ = servers[i].take()


def test_connect_refused_raises() raises:
    var l = TcpListener(SocketAddr.localhost(0))
    var addr = l.local_addr()
    _ = l^  # closed: nothing listens on addr now
    with assert_raises(contains="connect"):
        _ = block_on(Connect(addr))


struct ConnectHostRoundtrip(Future):
    """ConnectHost to localhost by name, then the same exchange as Roundtrip."""

    comptime Output = Int

    var _c: ConnectHost
    var _s: Optional[TcpStream]

    def __init__(out self, port: UInt16):
        self._c = ConnectHost("localhost", port, attempt_ms=2000)
        self._s = None

    def poll(mut self, mut cx: Context) raises -> Poll:
        var p = self._c.poll(cx)
        if p.is_ready():
            self._s = self._c.take()
        return p

    def take(mut self) raises -> Int:
        return Int(self._s.value().peer().port)


def test_connect_host_by_name() raises:
    # Listen on both loopbacks' port when possible: "localhost" may resolve to
    # ::1 first; ConnectHost then falls through to 127.0.0.1.
    var l = TcpListener(SocketAddr.localhost(0))
    var port = l.local_addr().port
    var ex = Executor()
    var server = ex.spawn(Accept(l^))
    var client = ex.spawn(ConnectHostRoundtrip(port))
    ex.run()
    assert_equal(client.take(), Int(port))
    _ = server.take()


def test_resolve_literal_needs_no_thread() raises:
    var out = block_on(Resolve("127.0.0.1"))
    assert_equal(len(out), 1)
    assert_true(out[0].is_v4())


def test_resolve_localhost() raises:
    var out = block_on(Resolve("localhost"))
    assert_true(len(out) >= 1)
    for a in out:
        assert_true(a.is_loopback())


def test_resolve_failure_raises() raises:
    with assert_raises():
        _ = block_on(Resolve("no-such-host.invalid"))


struct SleepJob(Job):
    """Blocks its thread for `ms`, then returns `v`."""

    comptime Output = Int

    var ms: Int
    var v: Int

    def __init__(out self, ms: Int, v: Int):
        self.ms = ms
        self.v = v

    def run(mut self) raises -> Int:
        from std.time import sleep

        sleep(Float64(self.ms) / 1000.0)
        if self.v < 0:
            raise Error("job failed on purpose")
        return self.v


def test_offloads_run_in_parallel() raises:
    from evloop._time import monotonic_now_ms
    from evloop.executor import join_all

    var t0 = monotonic_now_ms()
    var jobs = List[Offload[SleepJob]]()
    for i in range(8):
        jobs.append(Offload[SleepJob](SleepJob(100, i)))
    var out = join_all(jobs^)
    var dt = monotonic_now_ms() - t0
    for i in range(8):
        assert_equal(out[i], i)
    assert_true(dt < 600, "8 x 100 ms jobs took " + String(dt) + " ms")


def test_offload_error_raises() raises:
    with assert_raises(contains="on purpose"):
        _ = block_on(Offload[SleepJob](SleepJob(1, -1)))


def test_dropping_a_running_offload_is_safe() raises:
    var ex = Executor()
    var h = ex.spawn(Offload[SleepJob](SleepJob(50, 1)))
    ex.turn(0)  # starts the thread
    h.abort()  # the job finishes on its own; its cell is freed there
    from std.time import sleep

    sleep(0.1)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
