"""TLS over OpenSSL (dlopen): handshake, verification, reads and writes."""

from std.testing import TestSuite, assert_equal, assert_raises

import tls
from evloop.executor import Executor, block_on
from evloop.future import Context, Future, Poll
from evloop.net.address import SocketAddr
from evloop.net.tcp import Accept, Connect, TcpListener
from evloop.tls import (
    TlsAccept,
    TlsAcceptor,
    TlsConnect,
    TlsConnector,
    TlsStream,
    tls_poll,
)

comptime CA = "tests/fixtures/ca.pem"
comptime CERT = "tests/fixtures/server.pem"
comptime KEY = "tests/fixtures/server.key"


def _read_line(mut s: TlsStream, mut buf: List[UInt8]) raises -> Int:
    """Read until a newline: 1 when one is in `buf`, else a TLS_WANT_*."""
    while True:
        for i in range(len(buf)):
            if buf[i] == UInt8(ord("\n")):
                return 1
        var n = s.try_read_into(buf, 65536)
        if n == 0:
            raise Error("EOF before a newline")
        if n < 0:
            return n


struct LineServer(Future):
    """Accept, TLS-accept, read one line, answer `ok:<len>` + newline, close.
    """

    comptime Output = Int

    var _accept: Optional[Accept]
    var _acceptor: TlsAcceptor
    var _hs: Optional[TlsAccept]
    var _s: Optional[TlsStream]
    var _buf: List[UInt8]
    var _out: List[UInt8]
    var _at: Int

    def __init__(out self, var l: TcpListener, acceptor: TlsAcceptor):
        self._accept = Accept(l^)
        self._acceptor = acceptor
        self._hs = None
        self._s = None
        self._buf = List[UInt8]()
        self._out = List[UInt8]()
        self._at = -1

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._accept:
            var p = self._accept.value().poll(cx)
            if not p.is_ready():
                return p
            self._hs = TlsAccept(self._accept.value().take(), self._acceptor)
            self._accept = None
        if self._hs:
            var p = self._hs.value().poll(cx)
            if not p.is_ready():
                return p
            self._s = self._hs.value().take()
            self._hs = None
        if self._at < 0:
            var r = _read_line(self._s.value(), self._buf)
            if r < 0:
                return tls_poll(self._s.value().fd(), r)
            self._out = List[UInt8](
                ("ok:" + String(len(self._buf) - 1) + "\n").as_bytes()
            )
            self._at = 0
        while self._at < len(self._out):
            var n = self._s.value().try_write(Span(self._out)[self._at :])
            if n < 0:
                return tls_poll(self._s.value().fd(), n)
            self._at += n
        return Poll.ready()

    def take(mut self) raises -> Int:
        return len(self._buf) - 1


struct LineClient(Future):
    """Connect, TLS-connect as `host`, send `msg` + newline, read the answer line.
    """

    comptime Output = String

    var _c: Optional[Connect]
    var _hs: Optional[TlsConnect]
    var _s: Optional[TlsStream]
    var _host: String
    var _connector: TlsConnector
    var _msg: List[UInt8]
    var _at: Int
    var _buf: List[UInt8]

    def __init__(
        out self,
        addr: SocketAddr,
        host: String,
        connector: TlsConnector,
        msg: String,
    ):
        self._c = Connect(addr)
        self._hs = None
        self._s = None
        self._host = host
        self._connector = connector
        self._msg = List[UInt8]((msg + "\n").as_bytes())
        self._at = 0
        self._buf = List[UInt8]()

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._c:
            var p = self._c.value().poll(cx)
            if not p.is_ready():
                return p
            self._hs = TlsConnect(
                self._c.value().take(), self._host, self._connector
            )
            self._c = None
        if self._hs:
            var p = self._hs.value().poll(cx)
            if not p.is_ready():
                return p
            self._s = self._hs.value().take()
            self._hs = None
        while self._at < len(self._msg):
            var n = self._s.value().try_write(Span(self._msg)[self._at :])
            if n < 0:
                return tls_poll(self._s.value().fd(), n)
            self._at += n
        var r = _read_line(self._s.value(), self._buf)
        if r < 0:
            return tls_poll(self._s.value().fd(), r)
        return Poll.ready()

    def take(mut self) raises -> String:
        return String(unsafe_from_utf8=Span(self._buf)[: len(self._buf) - 1])


def _exchange(host: String, connector: TlsConnector, msg: String) raises -> String:
    var l = TcpListener(SocketAddr.localhost(0))
    var addr = l.local_addr()
    var ex = Executor()
    var server = ex.spawn(LineServer(l^, TlsAcceptor(CERT, KEY)))
    var client = ex.spawn(LineClient(addr, host, connector, msg))
    ex.run()
    var got = client.take()
    _ = server.take()
    return got^


def test_verified_by_name() raises:
    assert_equal(_exchange("localhost", TlsConnector(CA), "hello"), "ok:5")


def test_verified_by_ip() raises:
    assert_equal(_exchange("127.0.0.1", TlsConnector(CA), "hi"), "ok:2")


def test_wrong_name_fails_verification() raises:
    with assert_raises(contains="certificate verify failed"):
        _ = _exchange("example.com", TlsConnector(CA), "x")


def test_unknown_ca_fails_verification() raises:
    with assert_raises(contains="certificate verify failed"):
        _ = _exchange("localhost", TlsConnector(), "x")


def test_verify_off_accepts_anything() raises:
    assert_equal(
        _exchange("example.com", TlsConnector(verify=False), "abc"), "ok:3"
    )


def test_large_message_through_tls() raises:
    var big = String("x") * (2 * 1024 * 1024)
    assert_equal(
        _exchange("localhost", TlsConnector(CA), big),
        "ok:" + String(2 * 1024 * 1024),
    )


def test_connector_shared_by_many_connections() raises:
    var c = TlsConnector(CA)
    for i in range(5):
        assert_equal(_exchange("localhost", c, "n" * i), "ok:" + String(i))


def test_dropping_the_last_context_keeps_openssl_usable() raises:
    # Issue #1: freeing the last SSL_CTX called into a libssl that had
    # already been dlclose'd, which dyld unmaps (a crash on macOS).
    for _ in range(3):
        var c = TlsConnector(CA)
        var a = TlsAcceptor(CERT, KEY)
        _ = c^
        _ = a^
    assert_equal(_exchange("localhost", TlsConnector(CA), "again"), "ok:5")


struct Negotiate(Future):
    """Both ends of one handshake. Output: the ALPN protocol each end saw."""

    comptime Output = String

    var _c: TlsStream
    var _s: TlsStream

    def __init__(out self, var c: TlsStream, var s: TlsStream):
        self._c = c^
        self._s = s^

    def poll(mut self, mut cx: Context) raises -> Poll:
        while True:
            var c = self._c.handshake_step()
            var s = self._s.handshake_step()
            if c == 0 and s == 0:
                return Poll.ready()

    def take(mut self) raises -> String:
        return self._c.session().alpn() + " " + self._s.session().alpn()


def _pair(connector: TlsConnector, acceptor: TlsAcceptor) raises -> Negotiate:
    var l = TcpListener(SocketAddr.localhost(0))
    var ex = Executor()
    var a = ex.spawn(Connect(l.local_addr()))
    var b = ex.spawn(Accept(l^))
    ex.run()
    return Negotiate(
        TlsStream(a.take(), connector, "localhost"),
        TlsStream(b.take(), acceptor),
    )


def test_settings_from_the_tls_package() raises:
    var c = TlsConnector(tls.TlsConnector(ca_file=CA, alpn=["h2", "http/1.1"]))
    var a = TlsAcceptor(
        tls.TlsAcceptor(cert_file=CERT, key_file=KEY, alpn=["http/1.1"])
    )
    assert_equal(block_on(_pair(c, a)), "http/1.1 http/1.1")


def test_peer_that_just_closes_reads_as_eof() raises:
    """Without TLS's closing message: `TlsStream` never sends one."""
    var n = _pair(TlsConnector(CA), TlsAcceptor(CERT, KEY))
    while True:
        var c = n._c.handshake_step()
        var s = n._s.handshake_step()
        if c == 0 and s == 0:
            break
    n._s._tcp.shutdown_write()
    var buf = List[UInt8]()
    var got = -1
    while got < 0:
        got = n._c.try_read_into(buf, 16)
    assert_equal(got, 0)


def test_a_verifying_client_needs_a_host() raises:
    var l = TcpListener(SocketAddr.localhost(0))
    var tcp = block_on(Connect(l.local_addr()))
    with assert_raises(contains="a host name is needed"):
        _ = TlsStream(tcp^, TlsConnector(CA), "")
    _ = l^  # listening until here


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
