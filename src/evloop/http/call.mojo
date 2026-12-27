"""The HTTP/1.1 client: `HttpCall`, a future per request, over a keep-alive `HttpPool`.

```mojo
from evloop import block_on, join_all
from evloop.http import HttpCall, HttpPool, HttpRequest

var pool = HttpPool()
var one = block_on(HttpCall(pool, HttpRequest.get("https://example.com/")))
var calls = List[HttpCall]()
for url in urls:
    calls.append(HttpCall(pool, HttpRequest.get(url)))
var many = join_all(calls^)  # concurrently, one connection each
```

One request per connection at a time (no pipelining); concurrent calls to one
host open more connections, and finished ones go back to the pool for the
next call, across `block_on` calls too. Redirects are not followed and
nothing is decompressed: the response is what the server sent. Bound a call
with `Timeout[HttpCall]`; a call dropped half-way closes its connection
instead of pooling it.

A pooled connection can die while idle (servers close them after a few
seconds). The pool drops idle connections past `idle_timeout_ms` and ones a
probe read finds closed; if a reused connection still fails before any byte
of the response arrives, an idempotent request is sent once more on a fresh
connection.

A forked child drops the connections its parent pooled and opens its own: on a
shared one, the two would read each other's responses.

A server may answer before it has read the whole request (a 403 to a large
upload) and close: when writing fails, the answer that came is the result, and
the write's error is raised only if there is none.
"""

from std.memory import ArcPointer

from .._time import monotonic_now_ms
from ..future import Context, Future, Poll
from ..net.tcp import ConnectHost
from ..tls import TlsConnect, TlsConnector
from .conn import Conn
from .message import HttpRequest, HttpResponse
from .parse import ResponseParser


struct _PoolState(Movable):
    var keys: List[String]
    var conns: List[Conn]
    var since: List[Int]
    var max_idle: Int
    var connect_timeout_ms: Int
    var idle_timeout_ms: Int
    var tls: Optional[TlsConnector]
    var opened: Int
    var reused: Int

    def __init__(
        out self,
        var tls: Optional[TlsConnector],
        max_idle: Int,
        connect_timeout_ms: Int,
        idle_timeout_ms: Int,
    ):
        self.keys = List[String]()
        self.conns = List[Conn]()
        self.since = List[Int]()
        self.max_idle = max_idle
        self.connect_timeout_ms = connect_timeout_ms
        self.idle_timeout_ms = idle_timeout_ms
        self.tls = tls^
        self.opened = 0
        self.reused = 0

    def _drop(mut self, i: Int):
        _ = self.keys.pop(i)
        _ = self.conns.pop(i)
        _ = self.since.pop(i)

    def _drop_inherited(mut self):
        """In a child just forked, drops the parent's connections."""
        for i in range(len(self.conns) - 1, -1, -1):
            if self.conns[i].inherited():
                self._drop(i)


struct HttpPool(Copyable, ImplicitlyCopyable, Movable):
    """Idle keep-alive connections by scheme, host and port; copies share one pool.

    Belongs to one thread at a time, like the executor that uses it.
    """

    var _s: ArcPointer[_PoolState]

    def __init__(
        out self,
        tls: Optional[TlsConnector] = None,
        max_idle: Int = 64,
        connect_timeout_ms: Int = 10_000,
        idle_timeout_ms: Int = 15_000,
    ):
        """`tls` defaults to a verifying `TlsConnector()`, made at the first https request.
        """
        self._s = ArcPointer(
            _PoolState(tls, max_idle, connect_timeout_ms, idle_timeout_ms)
        )

    def take(self, key: String) -> Optional[Conn]:
        """The most recently pooled live connection for `key`, if any."""
        ref s = self._s[]
        s._drop_inherited()
        var now = monotonic_now_ms()
        var i = len(s.keys) - 1
        while i >= 0:
            if now - s.since[i] > s.idle_timeout_ms:
                s._drop(i)
            elif s.keys[i] == key:
                var c = s.conns.pop(i)
                _ = s.keys.pop(i)
                _ = s.since.pop(i)
                try:
                    if c.looks_alive():
                        s.reused += 1
                        return c^
                except:
                    pass
            i -= 1
        return None

    def put(self, key: String, var conn: Conn):
        ref s = self._s[]
        s._drop_inherited()
        if s.max_idle <= 0 or conn.inherited():
            return
        if len(s.keys) >= s.max_idle:
            s._drop(0)  # the oldest
        s.keys.append(key)
        s.conns.append(conn^)
        s.since.append(monotonic_now_ms())

    def tls(self) raises -> TlsConnector:
        ref s = self._s[]
        if not s.tls:
            s.tls = TlsConnector()
        return s.tls.value()

    def connect_timeout_ms(self) -> Int:
        return self._s[].connect_timeout_ms

    def note_opened(self):
        self._s[].opened += 1

    def idle_count(self) -> Int:
        ref s = self._s[]
        s._drop_inherited()
        return len(s.keys)

    def stats(self) -> Tuple[Int, Int]:
        """`(connections opened, requests sent on a reused connection)`."""
        return (self._s[].opened, self._s[].reused)


comptime _ACQUIRE = 0
comptime _CONNECT = 1
comptime _HANDSHAKE = 2
comptime _WRITE = 3
comptime _READ = 4
comptime _DONE = 5


struct HttpCall(Future):
    """One request, from connecting (or reusing a pooled connection) to the whole response. Output: `HttpResponse`.

    Any status is a response, not an error: check `resp.status`.
    """

    comptime Output = HttpResponse

    var _pool: HttpPool
    var _req: HttpRequest
    var _key: String
    var _wire: List[UInt8]
    var _at: Int
    var _state: Int
    var _connect: Optional[ConnectHost]
    var _handshake: Optional[TlsConnect]
    var _conn: Optional[Conn]
    var _parser: ResponseParser
    var _buf: List[UInt8]
    var _reused: Bool
    var _retried: Bool

    def __init__(out self, pool: HttpPool, var req: HttpRequest):
        self._pool = pool
        self._key = req.url.pool_key()
        self._wire = req.encode()
        self._parser = ResponseParser(head_request=req.method == "HEAD")
        self._req = req^
        self._at = 0
        self._state = _ACQUIRE
        self._connect = None
        self._handshake = None
        self._conn = None
        self._buf = List[UInt8]()
        self._reused = False
        self._retried = False

    def _may_retry(self) -> Bool:
        return (
            self._reused
            and not self._retried
            and not self._parser.started()
            and self._req.idempotent()
        )

    def _answered_early(mut self) -> Bool:
        """After a failed write: whether a whole response arrived before the connection died.
        """
        while True:
            try:
                var n = self._conn.value().try_read_into(self._buf, 65536)
                if n < 0:
                    return False  # the connection is dead: no more will come
                if self._parser.feed(self._buf, n == 0):
                    return True
            except:
                return False

    def _restart_fresh(mut self):
        self._conn = None  # closes it
        self._parser = ResponseParser(head_request=self._req.method == "HEAD")
        self._buf.clear()
        self._at = 0
        self._reused = False
        self._retried = True
        self._state = _CONNECT
        self._connect = None

    def poll(mut self, mut cx: Context) raises -> Poll:
        while True:
            if self._state == _ACQUIRE:
                var c = self._pool.take(self._key)
                if c:
                    self._conn = c.take()
                    self._reused = True
                    self._state = _WRITE
                else:
                    self._state = _CONNECT
            elif self._state == _CONNECT:
                if not self._connect:
                    self._connect = ConnectHost(
                        self._req.url.host,
                        self._req.url.port,
                        self._pool.connect_timeout_ms(),
                    )
                var p = self._connect.value().poll(cx)
                if not p.is_ready():
                    return p
                var stream = self._connect.value().take()
                self._connect = None
                self._pool.note_opened()
                if self._req.url.is_tls():
                    self._handshake = TlsConnect(
                        stream^, self._req.url.host, self._pool.tls()
                    )
                    self._state = _HANDSHAKE
                else:
                    self._conn = Conn(stream^)
                    self._state = _WRITE
            elif self._state == _HANDSHAKE:
                var p = self._handshake.value().poll(cx)
                if not p.is_ready():
                    return p
                self._conn = Conn(self._handshake.value().take())
                self._handshake = None
                self._state = _WRITE
            elif self._state == _WRITE:
                var n: Int
                try:
                    n = self._conn.value().try_write(Span(self._wire)[self._at :])
                except e:
                    if self._answered_early():
                        self._conn = None  # half a request went out on it
                        self._state = _DONE
                        return Poll.ready()
                    if self._may_retry():
                        self._restart_fresh()
                        continue
                    raise e^
                if n < 0:
                    return self._conn.value().wait(n)
                self._at += n
                if self._at >= len(self._wire):
                    self._state = _READ
            elif self._state == _READ:
                var n: Int
                var done: Bool
                try:
                    n = self._conn.value().try_read_into(self._buf, 65536)
                    done = self._parser.feed(self._buf, n == 0)
                except e:
                    if self._may_retry():
                        self._restart_fresh()
                        continue
                    raise e^
                if done:
                    self._state = _DONE
                    if self._parser.keep_alive and len(self._buf) == 0:
                        self._pool.put(self._key, self._conn.take())
                    else:
                        self._conn = None
                    return Poll.ready()
                if n < 0:
                    return self._conn.value().wait(n)
            else:
                return Poll.ready()

    def take(mut self) raises -> HttpResponse:
        var out = HttpResponse()
        swap(out, self._parser.resp)
        return out^
