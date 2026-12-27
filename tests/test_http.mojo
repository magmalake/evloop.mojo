"""HTTP/1.1 client: parser, framing, keep-alive pooling, retries, TLS."""

import libc
from std.ffi import c_int
from std.testing import (
    TestSuite,
    assert_equal,
    assert_false,
    assert_raises,
    assert_true,
)

from evloop._box import Pool
from evloop._libc import IPPROTO_TCP, TCP_NODELAY
from evloop.executor import Executor, JoinAll, JoinHandle, block_on, spawn
from evloop.future import Context, Future, Poll
from evloop.http import (
    Conn,
    Header,
    HttpCall,
    HttpPool,
    HttpRequest,
    HttpResponse,
    ResponseParser,
    Url,
)
from evloop.http.message import str_index
from evloop.net.address import SocketAddr
from evloop.net.tcp import TcpListener, TcpStream, _set_int_opt
from evloop.time import Timeout
from evloop.tls import TlsAccept, TlsAcceptor, TlsConnector

comptime CA = "tests/fixtures/ca.pem"
comptime CERT = "tests/fixtures/server.pem"
comptime KEY = "tests/fixtures/server.key"


# ── Parser, on bytes ─────────────────────────────────────────────────────────


def _feed_all(raw: String, split: Int, head: Bool = False) raises -> HttpResponse:
    """Feed `raw` in pieces of `split` bytes, then EOF."""
    var p = ResponseParser(head_request=head)
    var buf = List[UInt8]()
    var b = raw.as_bytes()
    var i = 0
    var done = False
    while i < len(b) and not done:
        var j = min(i + split, len(b))
        buf.extend(b[i:j])
        done = p.feed(buf, False)
        i = j
    if not done:
        done = p.feed(buf, True)
    assert_true(done)
    var r = HttpResponse()
    swap(r, p.resp)
    return r^


def test_parse_content_length_in_any_split() raises:
    var raw = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-A: b\r\n\r\nhello"
    for split in [1, 2, 3, 7, 100]:
        var r = _feed_all(raw, split)
        assert_equal(r.status, 200)
        assert_equal(r.reason, "OK")
        assert_equal(r.text(), "hello")
        assert_equal(r.header("x-a"), "b")


def test_parse_chunked_with_extensions_and_trailers() raises:
    var raw = (
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        "5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: t\r\n\r\n"
    )
    for split in [1, 4, 1000]:
        assert_equal(_feed_all(raw, split).text(), "hello world")


def test_parse_close_delimited() raises:
    var r = _feed_all("HTTP/1.0 200 OK\r\n\r\nuntil eof", 3)
    assert_equal(r.text(), "until eof")


def test_parse_skips_100_continue() raises:
    var r = _feed_all(
        "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 201 Created\r\nContent-Length: 2\r\n\r\nok",
        5,
    )
    assert_equal(r.status, 201)
    assert_equal(r.text(), "ok")


def test_parse_no_body_cases() raises:
    var r = _feed_all("HTTP/1.1 204 No Content\r\n\r\n", 4)
    assert_equal(r.status, 204)
    var h = _feed_all("HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\r\n", 4, head=True)
    assert_equal(len(h.body), 0)


def test_parse_keep_alive_rules() raises:
    var p = ResponseParser()
    var buf = List[UInt8](
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".as_bytes()
    )
    assert_true(p.feed(buf, False))
    assert_false(p.keep_alive)
    var q = ResponseParser()
    var buf2 = List[UInt8](
        "HTTP/1.0 200 OK\r\nConnection: keep-alive\r\nContent-Length: 0\r\n\r\n".as_bytes()
    )
    assert_true(q.feed(buf2, False))
    assert_true(q.keep_alive)


def test_parse_truncated_body_raises() raises:
    var p = ResponseParser()
    var buf = List[UInt8]("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc".as_bytes())
    assert_false(p.feed(buf, False))
    with assert_raises(contains="closed before"):
        _ = p.feed(buf, True)


def test_url_parsing() raises:
    var u = Url("https://bucket.s3.amazonaws.com/a/b.parquet?x=1")
    assert_equal(u.host, "bucket.s3.amazonaws.com")
    assert_equal(Int(u.port), 443)
    assert_equal(u.target, "/a/b.parquet?x=1")
    assert_equal(u.authority(), "bucket.s3.amazonaws.com")
    var v = Url("http://[::1]:8080")
    assert_equal(v.host, "::1")
    assert_equal(Int(v.port), 8080)
    assert_equal(v.target, "/")
    assert_equal(v.authority(), "[::1]:8080")
    assert_equal(Url("http://h?q").target, "/?q")
    with assert_raises():
        _ = Url("ftp://x/")


def test_request_encoding() raises:
    var body = List[UInt8]("abc".as_bytes())
    var hs = List[Header]()
    hs.append(Header("Range", "bytes=0-9"))
    var r = HttpRequest("PUT", "http://h:81/k", hs^, body^)
    var wire = String(unsafe_from_utf8=Span(r.encode()))
    assert_true(wire.startswith("PUT /k HTTP/1.1\r\nHost: h:81\r\n"))
    assert_true(str_index(wire, "Content-Length: 3\r\n") > 0)
    assert_true(str_index(wire, "Range: bytes=0-9\r\n") > 0)
    assert_true(wire.endswith("\r\n\r\nabc"))


# ── A test server, built on evloop ───────────────────────────────────────────


def _find(buf: List[UInt8], pat: String, start: Int = 0) -> Int:
    var p = pat.as_bytes()
    var i = start
    while i + len(p) <= len(buf):
        var ok = True
        for k in range(len(p)):
            if buf[i + k] != p[k]:
                ok = False
                break
        if ok:
            return i
        i += 1
    return -1


def _respond(path: String, body: List[UInt8]) raises -> Tuple[List[UInt8], Bool]:
    """The bytes to send for `path`, and whether to close afterwards."""
    var out: String
    var close = False
    var payload = List[UInt8]()
    if path.startswith("/len/"):
        var n = Int(String(path[byte=5:]))
        out = "HTTP/1.1 200 OK\r\nContent-Length: " + String(n) + "\r\n\r\n"
        payload = List[UInt8](length=n, fill=UInt8(ord("a")))
    elif path.startswith("/chunked/"):
        var n = Int(String(path[byte=9:]))
        out = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        var left = n
        while left > 0:
            var c = min(left, 1000)
            out += String(hex(c))[byte=2:] + ";x=y\r\n" + String("b") * c + "\r\n"
            left -= c
        out += "0\r\nTrailer-Field: 1\r\n\r\n"
    elif path.startswith("/close/"):
        var n = Int(String(path[byte=7:]))
        out = "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"
        payload = List[UInt8](length=n, fill=UInt8(ord("c")))
        close = True
    elif path == "/echo":
        out = "HTTP/1.1 200 OK\r\nContent-Length: " + String(len(body)) + "\r\n\r\n"
        payload = body.copy()
    elif path.startswith("/status/"):
        out = "HTTP/1.1 " + String(path[byte=8:]) + " X\r\nContent-Length: 0\r\n\r\n"
        if path == "/status/204" or path == "/status/304":
            out = "HTTP/1.1 " + String(path[byte=8:]) + " X\r\n\r\n"
    elif path == "/continue":
        out = "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
    else:
        out = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"
    var wire = List[UInt8](out.as_bytes())
    wire.extend(Span(payload))
    return (wire^, close)


struct ConnHandler(Future):
    """Serve requests on one connection until the client closes it.

    Paths: see `_respond`; `/drop` closes without answering; `/early` answers
    403 and closes, and `/early-drop` closes, both as soon as the head is in,
    with the body still on its way; and a path
    ending in `?die-next` arms the connection to close, unanswered, on
    receiving its next request (a pooled connection that died).
    """

    comptime Output = Int

    var _tls: Optional[TlsAccept]
    var _conn: Optional[Conn]
    var _buf: List[UInt8]
    var _out: List[UInt8]
    var _at: Int
    var _close_after: Bool
    var _die_next: Bool
    var _served: Int

    def __init__(out self, var s: TcpStream, acceptor: Optional[TlsAcceptor]) raises:
        # As real servers do. With Nagle's delay, `/early`'s answer can wait
        # behind the TLS session tickets, and closing then discards it.
        _ = _set_int_opt(s.fd(), IPPROTO_TCP, TCP_NODELAY, 1)
        if acceptor:
            self._tls = TlsAccept(s^, acceptor.value())
            self._conn = None
        else:
            self._tls = None
            self._conn = Conn(s^)
        self._buf = List[UInt8]()
        self._out = List[UInt8]()
        self._at = 0
        self._close_after = False
        self._die_next = False
        self._served = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._tls:
            var p = self._tls.value().poll(cx)
            if not p.is_ready():
                return p
            self._conn = Conn(self._tls.value().take())
            self._tls = None
        while True:
            # Writing a response?
            if self._at < len(self._out):
                var n = self._conn.value().try_write(Span(self._out)[self._at :])
                if n < 0:
                    return self._conn.value().wait(n)
                self._at += n
                continue
            if self._close_after:
                return Poll.ready()
            # A whole request in the buffer?
            var end = _find(self._buf, "\r\n\r\n")
            if end >= 0:
                var head = String(unsafe_from_utf8=Span(self._buf)[:end])
                if str_index(head, " /early-drop ") > 0:
                    return Poll.ready()
                if str_index(head, " /early ") > 0:
                    self._buf.clear()
                    self._out = List[UInt8](
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\ndenied".as_bytes()
                    )
                    self._at = 0
                    self._close_after = True
                    continue
                var cl = 0
                var i = str_index(head, "Content-Length: ")
                if i >= 0:
                    var j = str_index(head, "\r\n", i)
                    var stop = j if j >= 0 else head.byte_length()
                    cl = Int(String(head[byte = i + 16 : stop]))
                if len(self._buf) >= end + 4 + cl:
                    if self._die_next:
                        return Poll.ready()
                    var sp1 = str_index(head, " ")
                    var sp2 = str_index(head, " ", sp1 + 1)
                    var path = String(head[byte = sp1 + 1 : sp2])
                    var body = List[UInt8](Span(self._buf)[end + 4 : end + 4 + cl])
                    var rest = List[UInt8](Span(self._buf)[end + 4 + cl :])
                    swap(self._buf, rest)
                    if path == "/drop":
                        return Poll.ready()
                    if path.endswith("?die-next"):
                        self._die_next = True
                        var trimmed = String(path[byte = : path.byte_length() - 9])
                        path = trimmed^
                    var r = _respond(path, body)
                    self._out = r[0].copy()
                    self._close_after = r[1]
                    self._at = 0
                    self._served += 1
                    continue
            var n = self._conn.value().try_read_into(self._buf, 65536)
            if n == 0:
                return Poll.ready()
            if n < 0:
                return self._conn.value().wait(n)

    def take(mut self) raises -> Int:
        return self._served


struct TestServer(Future):
    """Accept forever, a `ConnHandler` task per connection; counts accepts at `counter`.
    """

    comptime Output = Int

    var _l: TcpListener
    var _acceptor: Optional[TlsAcceptor]
    var _handlers: List[JoinHandle[ConnHandler]]
    var _counter: Int

    def __init__(out self, var l: TcpListener, acceptor: Optional[TlsAcceptor], counter: Int):
        self._l = l^
        self._acceptor = acceptor
        self._handlers = List[JoinHandle[ConnHandler]]()
        self._counter = counter

    def poll(mut self, mut cx: Context) raises -> Poll:
        while True:
            var s = self._l.try_accept()
            if not s:
                return Poll.readable(self._l.fd())
            Pool[Int].get_ptr(self._counter)[] += 1
            self._handlers.append(spawn(cx, ConnHandler(s.take(), self._acceptor)))

    def take(mut self) raises -> Int:
        return 0


struct Serve:
    """An executor with a test server on it; `run(call)` drives a call to completion.
    """

    var ex: Executor
    var server: JoinHandle[TestServer]
    var counter: Int
    var base: String

    def __init__(out self, tls: Bool = False) raises:
        self.ex = Executor()
        var l = TcpListener(SocketAddr.localhost(0))
        var port = l.local_addr().port
        self.counter = Pool[Int].alloc_move(0)
        var acc = Optional[TlsAcceptor]()
        if tls:
            acc = TlsAcceptor(CERT, KEY)
        self.server = self.ex.spawn(TestServer(l^, acc, self.counter))
        self.base = ("https" if tls else "http") + "://localhost:" + String(port)

    def accepted(self) -> Int:
        return Pool[Int].get_ptr(self.counter)[]

    def run[F: Future](mut self, var f: F) raises -> F.Output:
        var h = self.ex.spawn(f^)
        self.ex.run_until(h)
        return h.take()


# ── Client against the server ────────────────────────────────────────────────


def test_get_content_length() raises:
    var s = Serve()
    var pool = HttpPool()
    var r = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/1000")))
    assert_equal(r.status, 200)
    assert_equal(len(r.body), 1000)


def test_chunked_and_close_delimited() raises:
    var s = Serve()
    var pool = HttpPool()
    var c = s.run(HttpCall(pool, HttpRequest.get(s.base + "/chunked/2500")))
    assert_equal(len(c.body), 2500)
    assert_equal(c.body[2499], UInt8(ord("b")))
    var d = s.run(HttpCall(pool, HttpRequest.get(s.base + "/close/777")))
    assert_equal(len(d.body), 777)


def test_keep_alive_reuses_one_connection() raises:
    var s = Serve()
    var pool = HttpPool()
    for i in range(10):
        var r = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/" + String(i))))
        assert_equal(len(r.body), i)
    assert_equal(s.accepted(), 1)
    assert_equal(pool.stats()[1], 9)


def _check_fork(tls: Bool) raises:
    """A forked child leaves its parent's connections alone, and the parent keeps them."""
    var s = Serve(tls=tls)
    var pool = HttpPool(tls=TlsConnector(CA) if tls else Optional[TlsConnector]())
    var url = s.base + "/len/9"
    var key = HttpRequest.get(url).url.pool_key()
    # Two connections: one stays in the pool, one is in use across the fork.
    var calls = List[HttpCall]()
    calls.append(HttpCall(pool, HttpRequest.get(url)))
    calls.append(HttpCall(pool, HttpRequest.get(url)))
    _ = s.run(JoinAll[HttpCall](calls^))
    assert_equal(pool.idle_count(), 2)
    var in_use = pool.take(key)

    var pid = libc.fork()
    if pid == 0:
        var code = 0
        if pool.idle_count() != 0:
            code |= 1
        if pool.take(key):
            code |= 2
        pool.put(key, in_use.take())
        if pool.idle_count() != 0 or pool.take(key):
            code |= 4
        libc._exit(c_int(code))
    var status = c_int(-1)
    assert_equal(libc.waitpid(pid, Pointer(to=status), 0), pid)
    assert_equal(status, 0)

    pool.put(key, in_use.take())
    assert_equal(pool.idle_count(), 2)
    var again = List[HttpCall]()
    again.append(HttpCall(pool, HttpRequest.get(url)))
    again.append(HttpCall(pool, HttpRequest.get(url)))
    var out = s.run(JoinAll[HttpCall](again^))
    assert_equal(len(out[0].body), 9)
    assert_equal(len(out[1].body), 9)
    assert_equal(s.accepted(), 2)


def test_forked_child_does_not_share_connections() raises:
    _check_fork(tls=False)


def test_forked_child_does_not_share_https_connections() raises:
    _check_fork(tls=True)


def test_connection_close_is_not_pooled() raises:
    var s = Serve()
    var pool = HttpPool()
    _ = s.run(HttpCall(pool, HttpRequest.get(s.base + "/close/3")))
    _ = s.run(HttpCall(pool, HttpRequest.get(s.base + "/close/3")))
    assert_equal(s.accepted(), 2)


def test_concurrent_calls_open_connections_then_reuse_them() raises:
    var s = Serve()
    var pool = HttpPool()
    for _ in range(2):
        var calls = List[HttpCall]()
        for i in range(20):
            calls.append(HttpCall(pool, HttpRequest.get(s.base + "/len/" + String(100 + i))))
        var out = s.run(JoinAll[HttpCall](calls^))
        for i in range(20):
            assert_equal(len(out[i].body), 100 + i)
    assert_equal(s.accepted(), 20, "the second round reuses the first's")


def test_post_body_echo_and_statuses() raises:
    var s = Serve()
    var pool = HttpPool()
    var body = List[UInt8](String("payload " * 10000).as_bytes())
    var r = s.run(HttpCall(pool, HttpRequest("POST", s.base + "/echo", List[Header](), body.copy())))
    assert_equal(len(r.body), len(body))
    assert_equal(s.run(HttpCall(pool, HttpRequest.get(s.base + "/status/204"))).status, 204)
    assert_equal(s.run(HttpCall(pool, HttpRequest.get(s.base + "/status/503"))).status, 503)
    assert_equal(s.run(HttpCall(pool, HttpRequest.get(s.base + "/nope"))).status, 404)
    var c = s.run(HttpCall(pool, HttpRequest.get(s.base + "/continue")))
    assert_equal(c.text(), "ok")
    var h = s.run(HttpCall(pool, HttpRequest("HEAD", s.base + "/len/50")))
    assert_equal(len(h.body), 0)
    assert_equal(h.header("content-length"), "50")
    assert_equal(s.accepted(), 1, "all on one keep-alive connection")


def test_dead_pooled_connection_is_retried_once() raises:
    var s = Serve()
    var pool = HttpPool()
    _ = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/1?die-next")))
    # The pooled connection looks alive but dies on the next request:
    var r = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/5")))
    assert_equal(len(r.body), 5)
    assert_equal(s.accepted(), 2)


def test_non_idempotent_request_is_not_retried() raises:
    var s = Serve()
    var pool = HttpPool()
    _ = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/1?die-next")))
    with assert_raises(contains="closed before"):
        _ = s.run(HttpCall(pool, HttpRequest("POST", s.base + "/echo")))


def test_server_dropping_connection_raises() raises:
    var s = Serve()
    var pool = HttpPool()
    with assert_raises(contains="closed before"):
        _ = s.run(HttpCall(pool, HttpRequest.get(s.base + "/drop")))


def _put(url: String) raises -> HttpRequest:
    """A PUT too large for the socket buffers of a server that stopped reading.
    """
    return HttpRequest(
        "PUT", url, List[Header](), List[UInt8](length=32 << 20, fill=7)
    )


def _check_early_answer(tls: Bool) raises:
    var s = Serve(tls=tls)
    var pool = HttpPool(tls=TlsConnector(CA)) if tls else HttpPool()
    for i in range(5):
        # On a fresh connection, then on reused ones.
        if i > 0:
            _ = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/1")))
        var before = s.accepted()
        var r = s.run(HttpCall(pool, _put(s.base + "/early")))
        assert_equal(r.status, 403)
        assert_equal(r.text(), "denied")
        assert_equal(pool.idle_count(), 0, "half a request was sent on it")
        assert_equal(
            s.accepted() - before, 1 if i == 0 else 0, "it is not resent"
        )


def test_answer_before_the_body_is_sent() raises:
    _check_early_answer(tls=False)


def test_https_answer_before_the_body_is_sent() raises:
    _check_early_answer(tls=True)


def test_close_before_the_body_is_sent_raises_the_write_error() raises:
    var s = Serve()
    with assert_raises(contains="send to"):
        _ = s.run(HttpCall(HttpPool(), _put(s.base + "/early-drop")))
    var t = Serve(tls=True)
    var pool = HttpPool(tls=TlsConnector(CA))
    with assert_raises(contains="evloop.tls: write"):
        _ = t.run(HttpCall(pool, _put(t.base + "/early-drop")))


def test_timeout_bounds_a_call() raises:
    var pool = HttpPool()
    var l = TcpListener(SocketAddr.localhost(0))  # listens, never answers
    var url = "http://127.0.0.1:" + String(l.local_addr().port) + "/len/1"
    with assert_raises(contains="timed out"):
        _ = block_on(Timeout[HttpCall](HttpCall(pool, HttpRequest.get(url)), 100))
    assert_equal(pool.idle_count(), 0, "a dropped call is not pooled")
    _ = l^  # listening until here


def test_https_verified_and_pooled() raises:
    var s = Serve(tls=True)
    var pool = HttpPool(tls=TlsConnector(CA))
    for n in [10, 70000, 3]:
        var r = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/" + String(n))))
        assert_equal(len(r.body), n)
    var c = s.run(HttpCall(pool, HttpRequest.get(s.base + "/chunked/5000")))
    assert_equal(len(c.body), 5000)
    assert_equal(s.accepted(), 1)


def test_https_concurrent() raises:
    var s = Serve(tls=True)
    var pool = HttpPool(tls=TlsConnector(CA))
    var calls = List[HttpCall]()
    for i in range(16):
        calls.append(HttpCall(pool, HttpRequest.get(s.base + "/len/" + String(1000 * i))))
    var out = s.run(JoinAll[HttpCall](calls^))
    for i in range(16):
        assert_equal(len(out[i].body), 1000 * i)


def test_https_unknown_ca_fails() raises:
    var s = Serve(tls=True)
    var pool = HttpPool()  # default CA paths: the test CA is not among them
    with assert_raises(contains="certificate verify failed"):
        _ = s.run(HttpCall(pool, HttpRequest.get(s.base + "/len/1")))


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
