"""One connection type over plain TCP or TLS, for the HTTP client (and test servers).
"""

import libc
from std.ffi import c_int, c_pid_t

from ..future import Poll
from ..net.tcp import TcpStream
from ..tls import TLS_WANT_READ, TLS_WANT_WRITE, TlsStream, tls_poll


struct Conn(Movable):
    """A connected stream, TLS or not. Closed on drop.

    `try_read_into` and `try_write` share TLS's convention: bytes (> 0), 0 at
    EOF (reads only), or `TLS_WANT_READ`/`TLS_WANT_WRITE` to wait; `wait(n)`
    turns the latter into the `Poll` to return.
    """

    var _tcp: Optional[TcpStream]
    var _tls: Optional[TlsStream]
    var _pid: c_pid_t

    def __init__(out self, var tcp: TcpStream):
        self._tcp = tcp^
        self._tls = None
        self._pid = libc.getpid()

    def __init__(out self, var tls: TlsStream):
        self._tcp = None
        self._tls = tls^
        self._pid = libc.getpid()

    def is_tls(self) -> Bool:
        return Bool(self._tls)

    def inherited(self) -> Bool:
        """Whether another process opened it, before a `fork`. That process
        still uses it, so all this one may do is drop it: that closes its own
        descriptor and sends nothing."""
        return self._pid != libc.getpid()

    def fd(self) -> c_int:
        if self._tls:
            return self._tls.value().fd()
        return self._tcp.value().fd()

    def try_read_into(mut self, mut buf: List[UInt8], max: Int) raises -> Int:
        if self._tls:
            return self._tls.value().try_read_into(buf, max)
        var n = self._tcp.value().try_read_into(buf, max)
        return TLS_WANT_READ if n < 0 else n

    def try_write(mut self, data: Span[UInt8, _]) raises -> Int:
        if self._tls:
            return self._tls.value().try_write(data)
        var n = self._tcp.value().try_write(data)
        return TLS_WANT_WRITE if n < 0 else n

    def wait(self, want: Int) -> Poll:
        return tls_poll(self.fd(), want)

    def looks_alive(mut self) raises -> Bool:
        """For an idle pooled connection: True when a read would block (nothing arrived, not closed).

        A peer that closed (EOF), reset, or sent unsolicited bytes makes it
        unusable for the next request.
        """
        var probe = List[UInt8]()
        try:
            var n = self.try_read_into(probe, 1)
            return n == TLS_WANT_READ or n == TLS_WANT_WRITE
        except:
            return False
