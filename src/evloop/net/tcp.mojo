"""Non-blocking TCP: a stream, a listener, and the futures that drive them.

The socket calls and sockaddr handling come from flare's `net/socket.mojo` and
`tcp/stream.mojo` (MIT, Ehsan M. Kermani) via flare_mlake 0.16.0. Here every
socket is non-blocking from birth, and anything that would block is a
`Future`: `Connect`, `Accept`, `WriteAll`, `ReadToEnd`. A protocol built on top
(HTTP, say) uses `try_read`/`try_write` in its own `poll` and returns
`Poll.readable(stream.fd())` or `Poll.writable(stream.fd())` when they report
-1.
"""

from std.ffi import ErrNo, c_int, c_size_t, c_uint, get_errno
from std.memory import Pointer

from .._libc import (
    AF_INET,
    AF_INET6,
    INVALID_FD,
    IPPROTO_TCP,
    MSG_DONTWAIT,
    MSG_NOSIGNAL,
    SOCKADDR_IN6_SIZE,
    SOCKADDR_IN_SIZE,
    SOCK_STREAM,
    SOL_SOCKET,
    SO_ERROR,
    SO_NOSIGPIPE,
    SO_REUSEADDR,
    SHUT_WR,
    TCP_NODELAY,
    _accept,
    _bind,
    _close,
    _connect,
    _fill_sockaddr_in,
    _fill_sockaddr_in6,
    _get_family_from_sockaddr,
    _getsockname,
    _getsockopt,
    _inet_pton,
    _listen,
    _poll,
    _read_ip_from_sockaddr,
    _read_ipv6_from_sockaddr,
    _read_port_from_sockaddr,
    _recv,
    _send,
    _set_nonblocking,
    _setsockopt,
    _shutdown,
    _socket,
    _strerror,
)
from ..future import Context, Future, Poll
from .address import IpAddr, SocketAddr
from .dns import Resolve, order_happy_eyeballs
from .error import AddressParseError


# ── Socket helpers ───────────────────────────────────────────────────────────


def _errno_error(op: String) -> Error:
    var e = get_errno()
    return Error(
        op + ": " + _strerror(e.value) + " (errno " + String(e.value) + ")"
    )


def _sockaddr(addr: SocketAddr, mut buf: List[UInt8]) raises -> c_uint:
    """Fill `buf` (28 bytes) with the `sockaddr_in`/`sockaddr_in6` for `addr`.
    """
    buf = List[UInt8](length=28, fill=0)
    var ip = List[UInt8](length=16, fill=0)
    if addr.ip.is_v6():
        if _inet_pton(AF_INET6, String(addr.ip), ip.unsafe_ptr()) != 1:
            raise AddressParseError(String(addr.ip))
        _fill_sockaddr_in6(buf.unsafe_ptr(), addr.port, ip.unsafe_ptr())
        return SOCKADDR_IN6_SIZE
    if _inet_pton(AF_INET, String(addr.ip), ip.unsafe_ptr()) != 1:
        raise AddressParseError(String(addr.ip))
    _fill_sockaddr_in(buf.unsafe_ptr(), addr.port, ip.unsafe_ptr())
    return SOCKADDR_IN_SIZE


def _socket_addr(buf: Pointer[UInt8, _]) raises -> SocketAddr:
    var port = _read_port_from_sockaddr(buf)
    if _get_family_from_sockaddr(buf) == AF_INET6:
        return SocketAddr(IpAddr(_read_ipv6_from_sockaddr(buf), True), port)
    return SocketAddr(IpAddr(_read_ip_from_sockaddr(buf), False), port)


def _set_int_opt(fd: c_int, level: c_int, opt: c_int, value: Int) -> c_int:
    var v = c_int(value)
    return _setsockopt(
        fd, level, opt, Pointer(to=v).unsafe_bitcast[UInt8](), c_uint(4)
    )


def _new_socket(family: c_int) raises -> c_int:
    """A close-on-exec, non-blocking stream socket that never raises SIGPIPE.
    """
    var fd = _socket(family, SOCK_STREAM, c_int(0))
    if fd < c_int(0):
        raise _errno_error("socket")
    if _set_nonblocking(fd, True) < c_int(0):
        var e = _errno_error("fcntl O_NONBLOCK")
        _ = _close(fd)
        raise e^
    if SO_NOSIGPIPE != c_int(0):  # macOS; Linux passes MSG_NOSIGNAL per send
        _ = _set_int_opt(fd, SOL_SOCKET, SO_NOSIGPIPE, 1)
    return fd


comptime _POLLOUT = 4  # the same on Linux and macOS


# ── TcpStream ────────────────────────────────────────────────────────────────


struct TcpStream(Movable):
    """An owned, non-blocking, connected TCP socket. Closed on drop."""

    var _fd: c_int
    var _peer: SocketAddr

    def __init__(out self, fd: c_int, peer: SocketAddr):
        """Take ownership of a connected (or connecting) non-blocking `fd`."""
        self._fd = fd
        self._peer = peer

    def __deinit__(deinit self):
        if self._fd != INVALID_FD:
            _ = _close(self._fd)

    def fd(self) -> c_int:
        """The socket, for `Poll.readable` / `Poll.writable`."""
        return self._fd

    def peer(self) -> SocketAddr:
        return self._peer

    def local_addr(self) raises -> SocketAddr:
        var buf = List[UInt8](length=28, fill=0)
        var n = c_uint(28)
        if _getsockname(self._fd, buf.unsafe_ptr(), Pointer(to=n)) < 0:
            raise _errno_error("getsockname")
        return _socket_addr(buf.unsafe_ptr())

    def try_read(mut self, buf: MutPointer[UInt8, _], size: Int) raises -> Int:
        """One non-blocking `recv`: bytes read (> 0), 0 at EOF, or -1 when it would block.
        """
        while True:
            var got = _recv(self._fd, buf, c_size_t(size), MSG_DONTWAIT)
            if got >= 0:
                return Int(got)
            var e = get_errno()
            if e == ErrNo.EINTR:
                continue
            if e == ErrNo.EAGAIN or e == ErrNo.EWOULDBLOCK:
                return -1
            raise _errno_error("recv from " + String(self._peer))

    def try_read_into(mut self, mut buf: List[UInt8], max: Int) raises -> Int:
        """`try_read` appending at most `max` bytes to `buf`."""
        var at = len(buf)
        buf.resize(at + max, 0)
        var n = self.try_read(buf.unsafe_ptr().unsafe_offset(at), max)
        buf.resize(at + (n if n > 0 else 0), 0)
        return n

    def try_write(mut self, data: Span[UInt8, _]) raises -> Int:
        """One non-blocking `send`: bytes written (>= 0), or -1 when it would block (also while a connect is in progress).
        """
        if len(data) == 0:
            return 0
        while True:
            var sent = _send(
                self._fd,
                data.unsafe_ptr(),
                c_size_t(len(data)),
                MSG_NOSIGNAL | MSG_DONTWAIT,
            )
            if sent >= 0:
                return Int(sent)
            var e = get_errno()
            if e == ErrNo.EINTR:
                continue
            if e == ErrNo.EAGAIN or e == ErrNo.EWOULDBLOCK:
                return -1
            raise _errno_error("send to " + String(self._peer))

    def shutdown_write(mut self) raises:
        """Send FIN: the peer reads EOF; reading still works."""
        if _shutdown(self._fd, SHUT_WR) < 0:
            raise _errno_error("shutdown")

    def connect_finished(self) -> Bool:
        """Whether a non-blocking connect is over, for better or worse: `connect_error` then says which.
        """
        # struct pollfd: int fd, short events, short revents.
        var p: Array[Int32, 2] = [Int32(self._fd), Int32(_POLLOUT)]
        var n = _poll(p.unsafe_ptr().unsafe_bitcast[UInt8](), 1, 0)
        _ = p^
        return n > 0

    def connect_error(self) -> Int:
        """`SO_ERROR`: once `connect_finished`, 0 if a non-blocking connect succeeded, else its errno.

        It is 0 while the connect is still in progress, too.
        """
        var err = c_int(0)
        var n = c_uint(4)
        if (
            _getsockopt(
                self._fd,
                SOL_SOCKET,
                SO_ERROR,
                Pointer(to=err).unsafe_bitcast[UInt8](),
                Pointer(to=n),
            )
            < 0
        ):
            return Int(get_errno().value)
        return Int(err)


# ── Connect ──────────────────────────────────────────────────────────────────


comptime _C_START = 0
comptime _C_WAIT = 1
comptime _C_DONE = 2


struct Connect(Future):
    """Connect to one address. Output: the connected `TcpStream`."""

    comptime Output = TcpStream

    var _addr: SocketAddr
    var _state: Int
    var _stream: Optional[TcpStream]

    def __init__(out self, addr: SocketAddr):
        self._addr = addr
        self._state = _C_START
        self._stream = None

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._state == _C_START:
            var fd = _new_socket(AF_INET6 if self._addr.ip.is_v6() else AF_INET)
            self._stream = TcpStream(fd, self._addr)
            _ = _set_int_opt(fd, IPPROTO_TCP, TCP_NODELAY, 1)
            var sa = List[UInt8]()
            var n = _sockaddr(self._addr, sa)
            var rc = _connect(fd, sa.unsafe_ptr(), n)
            if rc == 0:
                self._state = _C_DONE
                return Poll.ready()
            var e = get_errno()
            if e != ErrNo.EINPROGRESS and e != ErrNo.EINTR:
                raise Error(
                    "connect "
                    + String(self._addr)
                    + ": "
                    + _strerror(e.value)
                    + " (errno "
                    + String(e.value)
                    + ")"
                )
            self._state = _C_WAIT
            return Poll.writable(fd)
        if self._state == _C_WAIT:
            # A poll for another reason (a deadline, a wake) proves nothing.
            if not self._stream.value().connect_finished():
                return Poll.writable(self._stream.value().fd())
            var err = self._stream.value().connect_error()
            if err != 0:
                raise Error(
                    "connect "
                    + String(self._addr)
                    + ": "
                    + _strerror(c_int(err))
                    + " (errno "
                    + String(err)
                    + ")"
                )
            self._state = _C_DONE
        return Poll.ready()

    def take(mut self) raises -> TcpStream:
        return self._stream.take()


struct ConnectHost(Future):
    """Resolve `host` and connect to `port` on its addresses, one after another in happy-eyeballs order, until one answers.

    Output: the connected `TcpStream`. Each attempt is bounded by
    `attempt_ms` (0: the kernel's own connect timeout); when every address
    fails, the last error is raised.
    """

    comptime Output = TcpStream

    var _host: String
    var _port: UInt16
    var _attempt_ms: Int
    var _resolve: Optional[Resolve]
    var _addrs: List[IpAddr]
    var _next: Int
    var _connect: Optional[Connect]
    var _deadline: Int
    var _last_err: String
    var _stream: Optional[TcpStream]

    def __init__(out self, host: String, port: UInt16, attempt_ms: Int = 0):
        self._host = host
        self._port = port
        self._attempt_ms = attempt_ms
        self._resolve = Resolve(host)
        self._addrs = List[IpAddr]()
        self._next = 0
        self._connect = None
        self._deadline = 0
        self._last_err = String()
        self._stream = None

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._resolve:
            var p = self._resolve.value().poll(cx)
            if not p.is_ready():
                return p
            self._addrs = order_happy_eyeballs(self._resolve.value().take())
            self._resolve = None
        while True:
            if not self._connect:
                if self._next >= len(self._addrs):
                    if self._last_err:
                        raise Error(self._last_err)  # names the address
                    raise Error(
                        "connect "
                        + self._host
                        + ":"
                        + String(self._port)
                        + ": no addresses"
                    )
                self._connect = Connect(
                    SocketAddr(self._addrs[self._next], self._port)
                )
                self._next += 1
                self._deadline = (
                    cx.now_ms() + self._attempt_ms if self._attempt_ms
                    > 0 else 0
                )
            try:
                var p = self._connect.value().poll(cx)
                if p.is_ready():
                    self._stream = self._connect.value().take()
                    self._connect = None
                    return Poll.ready()
                if self._deadline > 0 and cx.now_ms() >= self._deadline:
                    raise Error(
                        "connect "
                        + String(SocketAddr(self._addrs[self._next - 1], self._port))
                        + ": timed out after "
                        + String(self._attempt_ms)
                        + " ms"
                    )
                return p.until(self._deadline)
            except e:
                self._last_err = String(e)
                self._connect = None  # closes the half-open socket

    def take(mut self) raises -> TcpStream:
        return self._stream.take()


# ── WriteAll / ReadToEnd ─────────────────────────────────────────────────────


struct WriteAll(Future):
    """Write all of `data` to a stream. Output: the stream, for what comes next.
    """

    comptime Output = TcpStream

    var _stream: Optional[TcpStream]
    var _data: List[UInt8]
    var _at: Int

    def __init__(out self, var stream: TcpStream, var data: List[UInt8]):
        self._stream = stream^
        self._data = data^
        self._at = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        while self._at < len(self._data):
            var n = self._stream.value().try_write(
                Span(self._data)[self._at :]
            )
            if n < 0:
                return Poll.writable(self._stream.value().fd())
            self._at += n
        return Poll.ready()

    def take(mut self) raises -> TcpStream:
        return self._stream.take()


struct ReadToEnd(Future):
    """Read a stream until the peer closes it. Output: every byte read."""

    comptime Output = List[UInt8]

    var _stream: TcpStream
    var _buf: List[UInt8]

    def __init__(out self, var stream: TcpStream):
        self._stream = stream^
        self._buf = List[UInt8]()

    def poll(mut self, mut cx: Context) raises -> Poll:
        while True:
            var n = self._stream.try_read_into(self._buf, 65536)
            if n == 0:
                return Poll.ready()
            if n < 0:
                return Poll.readable(self._stream.fd())

    def take(mut self) raises -> List[UInt8]:
        var out = List[UInt8]()
        swap(out, self._buf)
        return out^

    def into_stream(deinit self) -> TcpStream:
        """The stream, once its bytes were taken (to reply on a half-closed connection).
        """
        return self._stream^


# ── TcpListener / Accept ─────────────────────────────────────────────────────


struct TcpListener(Movable):
    """A non-blocking listening socket. Closed on drop."""

    var _fd: c_int

    def __init__(out self, addr: SocketAddr, backlog: Int = 128) raises:
        """Bind and listen on `addr` (port 0 picks a free one; see `local_addr`).
        """
        var fd = _new_socket(AF_INET6 if addr.ip.is_v6() else AF_INET)
        _ = _set_int_opt(fd, SOL_SOCKET, SO_REUSEADDR, 1)
        var sa = List[UInt8]()
        var n = _sockaddr(addr, sa)
        if _bind(fd, sa.unsafe_ptr(), n) < 0:
            var e = _errno_error("bind " + String(addr))
            _ = _close(fd)
            raise e^
        if _listen(fd, c_int(backlog)) < 0:
            var e = _errno_error("listen")
            _ = _close(fd)
            raise e^
        self._fd = fd

    def __deinit__(deinit self):
        if self._fd != INVALID_FD:
            _ = _close(self._fd)

    def fd(self) -> c_int:
        return self._fd

    def local_addr(self) raises -> SocketAddr:
        var buf = List[UInt8](length=28, fill=0)
        var n = c_uint(28)
        if _getsockname(self._fd, buf.unsafe_ptr(), Pointer(to=n)) < 0:
            raise _errno_error("getsockname")
        return _socket_addr(buf.unsafe_ptr())

    def try_accept(mut self) raises -> Optional[TcpStream]:
        """One non-blocking `accept`: a connection, or None when none is waiting.
        """
        var buf = List[UInt8](length=28, fill=0)
        var n = c_uint(28)
        while True:
            var cfd = _accept(self._fd, buf.unsafe_ptr(), Pointer(to=n))
            if cfd >= c_int(0):
                _ = _set_nonblocking(cfd, True)
                if SO_NOSIGPIPE != c_int(0):
                    _ = _set_int_opt(cfd, SOL_SOCKET, SO_NOSIGPIPE, 1)
                return TcpStream(cfd, _socket_addr(buf.unsafe_ptr()))
            var e = get_errno()
            if e == ErrNo.EINTR or e == ErrNo.ECONNABORTED:
                continue
            if e == ErrNo.EAGAIN or e == ErrNo.EWOULDBLOCK:
                return None
            raise _errno_error("accept")


struct Accept(Future):
    """Accept one connection. Output: the new stream; the listener is closed with the future.

    A server accepting many connections calls `TcpListener.try_accept` in its
    own `poll` and waits on `Poll.readable(listener.fd())`.
    """

    comptime Output = TcpStream

    var _listener: TcpListener
    var _stream: Optional[TcpStream]

    def __init__(out self, var listener: TcpListener):
        self._listener = listener^
        self._stream = None

    def poll(mut self, mut cx: Context) raises -> Poll:
        var s = self._listener.try_accept()
        if s:
            self._stream = s.take()
            return Poll.ready()
        return Poll.readable(self._listener.fd())

    def take(mut self) raises -> TcpStream:
        return self._stream.take()
