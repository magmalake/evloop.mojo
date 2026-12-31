"""Non-blocking TLS on the executor, over the `tls` package.

[tls.mojo](https://github.com/magmalake/tls.mojo) calls OpenSSL and moves the
bytes; this module ties a session to a `TcpStream` and turns what it waits for
into a `Poll`.

Verification is on by default: the peer's chain against the system or conda
CA bundle (OpenSSL's default paths, which honour `SSL_CERT_FILE` and
`SSL_CERT_DIR`), and its name (or IP address) against the host connected to.
TLS 1.2 is the floor.

Reading: a session can hold bytes the kernel no longer reports as readable, so
read until `try_read` says it would block before waiting on the fd again
(every future in evloop does).
"""

from std.ffi import c_int
from std.memory import Pointer

import tls

from .future import Context, Future, Poll
from .net.tcp import TcpStream


comptime TLS_WANT_READ: Int = tls.TLS_WANT_READ
"""`try_read`/`try_write`/`handshake_step`: wait for the fd to be readable."""
comptime TLS_WANT_WRITE: Int = tls.TLS_WANT_WRITE
"""`try_read`/`try_write`/`handshake_step`: wait for the fd to be writable."""


@fieldwise_init
struct TlsConnector(Copyable, ImplicitlyCopyable, Movable):
    """Client-side TLS settings, shared (cheaply copied) by every connection made with it.

    For ALPN, a client certificate or TLS 1.3 only, make a `tls.TlsConnector`
    and pass that. Set its `allow_truncation` to talk to HTTP servers that
    close without TLS's closing message, as the constructor below does.
    """

    var settings: tls.TlsConnector

    def __init__(out self, ca_file: String = "", verify: Bool = True) raises:
        """Verify against `ca_file` when given, else OpenSSL's default CA paths (the conda bundle, `SSL_CERT_FILE`, `SSL_CERT_DIR`).

        `verify=False` turns off chain and name checks: for tests only.

        A peer that closes without TLS's closing message reads as EOF; HTTP's
        own framing (`Content-Length`, chunked) catches a truncated body.
        """
        self.settings = tls.TlsConnector(
            ca_file=ca_file, verify=verify, allow_truncation=True
        )


@fieldwise_init
struct TlsAcceptor(Copyable, ImplicitlyCopyable, Movable):
    """Server-side TLS settings: a certificate chain and its key (PEM files).

    For ALPN or client certificates, make a `tls.TlsAcceptor` and pass that.
    """

    var settings: tls.TlsAcceptor

    def __init__(out self, cert_chain_file: String, key_file: String) raises:
        self.settings = tls.TlsAcceptor(
            cert_file=cert_chain_file, key_file=key_file, allow_truncation=True
        )


struct TlsStream(Movable):
    """A TLS session over an owned non-blocking `TcpStream`. Closed on drop.
    """

    var _tcp: TcpStream
    var _session: tls.TlsSession
    """Borrows the descriptor of `_tcp`."""

    def __init__(
        out self, var tcp: TcpStream, connector: TlsConnector, host: String
    ) raises:
        """Start a client session; drive it with `handshake_step` (or `TlsConnect`).

        `host` is the name sent as SNI and checked against the certificate (an
        IP literal is checked as an IP, and sent no SNI).
        """
        self._session = tls.TlsSession(
            connector.settings, host, fd=Int(tcp.fd())
        )
        self._tcp = tcp^

    def __init__(out self, var tcp: TcpStream, acceptor: TlsAcceptor) raises:
        """Start a server session; drive it with `handshake_step` (or `TlsAccept`).
        """
        self._session = tls.TlsSession(acceptor.settings, fd=Int(tcp.fd()))
        self._tcp = tcp^

    def fd(self) -> c_int:
        return self._tcp.fd()

    def tcp(self) -> ref[self._tcp] TcpStream:
        return self._tcp

    def session(self) -> ref[self._session] tls.TlsSession:
        """For what was negotiated: `alpn()`, `version()`, `server_name()`."""
        return self._session

    def _fail(self, op: String, e: Error) -> Error:
        var why = String(String(e).removeprefix("tls: " + op + " failed: "))
        return Error(
            "evloop.tls: "
            + op
            + " with "
            + String(self._tcp.peer())
            + ": "
            + String(why.removeprefix("tls: "))
        )

    def handshake_step(mut self) raises -> Int:
        """Advance the handshake: 0 once done, else `TLS_WANT_READ` or `TLS_WANT_WRITE`.
        """
        try:
            return self._session.handshake()
        except e:
            raise self._fail("handshake", e)

    def try_read(mut self, buf: Pointer[mut=True, UInt8, _], size: Int) raises -> Int:
        """Bytes read (> 0), 0 at EOF, or `TLS_WANT_READ`/`TLS_WANT_WRITE`."""
        try:
            return self._session.read(Span(unsafe_ptr=buf, length=size))
        except e:
            raise self._fail("read", e)

    def try_read_into(mut self, mut buf: List[UInt8], max: Int) raises -> Int:
        var at = len(buf)
        buf.resize(at + max, 0)
        var n = self.try_read(buf.unsafe_ptr().unsafe_offset(at), max)
        buf.resize(at + (n if n > 0 else 0), 0)
        return n

    def try_write(mut self, data: Span[UInt8, _]) raises -> Int:
        """Bytes written (> 0), or `TLS_WANT_READ`/`TLS_WANT_WRITE`: then call again with the same bytes.
        """
        try:
            return self._session.write(data)
        except e:
            raise self._fail("write", e)


@always_inline
def tls_poll(fd: c_int, want: Int) -> Poll:
    """The `Poll` for a `TLS_WANT_READ`/`TLS_WANT_WRITE` result."""
    if want == TLS_WANT_WRITE:
        return Poll.writable(fd)
    return Poll.readable(fd)


struct TlsConnect(Future):
    """The client handshake over a connected stream. Output: the `TlsStream`.
    """

    comptime Output = TlsStream

    var _s: Optional[TlsStream]

    def __init__(
        out self, var tcp: TcpStream, host: String, connector: TlsConnector
    ) raises:
        self._s = TlsStream(tcp^, connector, host)

    def poll(mut self, mut cx: Context) raises -> Poll:
        var w = self._s.value().handshake_step()
        if w == 0:
            return Poll.ready()
        return tls_poll(self._s.value().fd(), w)

    def take(mut self) raises -> TlsStream:
        return self._s.take()


struct TlsAccept(Future):
    """The server handshake over an accepted stream. Output: the `TlsStream`.
    """

    comptime Output = TlsStream

    var _s: Optional[TlsStream]

    def __init__(out self, var tcp: TcpStream, acceptor: TlsAcceptor) raises:
        self._s = TlsStream(tcp^, acceptor)

    def poll(mut self, mut cx: Context) raises -> Poll:
        var w = self._s.value().handshake_step()
        if w == 0:
            return Poll.ready()
        return tls_poll(self._s.value().fd(), w)

    def take(mut self) raises -> TlsStream:
        return self._s.take()
