"""Non-blocking TLS over OpenSSL 3, loaded with `dlopen`: no C shim.

flare reaches OpenSSL through its own C++ wrapper (`tls/ffi/openssl_wrapper.cpp`,
built into `libflare_tls`). Every call a TLS client makes is a plain C function
with fixed arguments, though, and the macros among them (`SSL_set_tlsext_host_name`,
`SSL_CTX_set_min_proto_version`, `SSL_set_mode`) are `SSL_ctrl`/`SSL_CTX_ctrl`
underneath. So this module loads conda-forge's `libssl`/`libcrypto` the way
postgres.mojo loads libpq: `open_library`, then function pointers. A function
pointer is not an `external_call` declaration, so nothing here can collide
with another library's signature for the same symbol.

Verification is on by default: the peer's chain against the system or conda
CA bundle (OpenSSL's default paths, which honour `SSL_CERT_FILE` and
`SSL_CERT_DIR`), and its name against the host connected to (`SSL_set1_host`,
or the IP for an address literal). TLS 1.2 is the floor.

Reading: OpenSSL can hold decrypted bytes the kernel no longer reports as
readable, so read until `try_read` says it would block before waiting on the
fd again (every future in evloop does).
"""

from std.ffi import RTLD, default_rtld, OwnedDLHandle, c_char, c_int, CStringSpan
from std.memory import ArcPointer, Pointer
from std.sys.info import CompilationTarget

from ._dlopen import open_library
from .future import Context, Future, Poll
from .net.address import IpAddr
from .net.tcp import TcpStream


comptime TLS_WANT_READ: Int = -1
"""`try_read`/`try_write`/`handshake_step`: wait for the fd to be readable."""
comptime TLS_WANT_WRITE: Int = -2
"""`try_read`/`try_write`/`handshake_step`: wait for the fd to be writable."""

# OpenSSL constants (ssl.h, tls1.h, x509_vfy.h).
comptime _SSL_ERROR_SSL: c_int = 1
comptime _SSL_ERROR_WANT_READ: c_int = 2
comptime _SSL_ERROR_WANT_WRITE: c_int = 3
comptime _SSL_ERROR_SYSCALL: c_int = 5
comptime _SSL_ERROR_ZERO_RETURN: c_int = 6
comptime _SSL_VERIFY_NONE: c_int = 0
comptime _SSL_VERIFY_PEER: c_int = 1
comptime _SSL_CTRL_MODE: c_int = 33
comptime _SSL_CTRL_SET_TLSEXT_HOSTNAME: c_int = 55
comptime _SSL_CTRL_SET_MIN_PROTO_VERSION: c_int = 123
comptime _TLS1_2_VERSION: Int = 0x0303
comptime _SSL_MODE_PARTIAL_WRITE_AND_MOVING_BUFFER: Int = 0x1 | 0x2
comptime _SSL_OP_IGNORE_UNEXPECTED_EOF: UInt64 = 1 << 7
"""A peer that closes without `close_notify` reads as EOF; HTTP's own framing
(`Content-Length`, chunked) is what catches a truncated body."""
comptime _SSL_FILETYPE_PEM: c_int = 1

comptime _P = Int  # a C pointer, passed as its address


def _lib_names() -> Tuple[String, String]:
    comptime if CompilationTarget.is_macos():
        return ("libssl.3.dylib", "libcrypto.3.dylib")
    else:
        return ("libssl.so.3", "libcrypto.so.3")


def _sym[FT: TrivialRegisterPassable](lib: OwnedDLHandle, name: String) raises -> FT:
    var opt = lib.get_symbol[FT](name)
    if not opt:
        raise Error("evloop.tls: OpenSSL symbol not found: " + name)
    var addr: Int = Int(opt.value())
    return Pointer(to=addr).unsafe_bitcast[FT]()[]


def _c_string(addr: Int) -> String:
    if addr == 0:
        return String()
    return String(
        StringSpan(
            unsafe_from_utf8=CStringSpan(
                unsafe_from_ptr=Pointer[c_char, MutUnsafeUntrackedOrigin](
                    unsafe_from_address=addr
                )
            )
        )
    )


struct _OpenSsl(Movable):
    """The OpenSSL entry points evloop uses, resolved once."""

    var _ssl: OwnedDLHandle
    var _crypto: OwnedDLHandle
    var TLS_client_method: def() thin abi("C") -> _P
    var TLS_server_method: def() thin abi("C") -> _P
    var SSL_CTX_new: def(_P) thin abi("C") -> _P
    var SSL_CTX_free: def(_P) thin abi("C") -> None
    var SSL_CTX_ctrl: def(_P, c_int, Int, _P) thin abi("C") -> Int
    var SSL_CTX_set_options: def(_P, UInt64) thin abi("C") -> UInt64
    var SSL_CTX_set_verify: def(_P, c_int, _P) thin abi("C") -> None
    var SSL_CTX_set_default_verify_paths: def(_P) thin abi("C") -> c_int
    var SSL_CTX_load_verify_locations: def(_P, _P, _P) thin abi("C") -> c_int
    var SSL_CTX_use_certificate_chain_file: def(_P, _P) thin abi("C") -> c_int
    var SSL_CTX_use_PrivateKey_file: def(_P, _P, c_int) thin abi("C") -> c_int
    var SSL_new: def(_P) thin abi("C") -> _P
    var SSL_free: def(_P) thin abi("C") -> None
    var SSL_set_fd: def(_P, c_int) thin abi("C") -> c_int
    var SSL_ctrl: def(_P, c_int, Int, _P) thin abi("C") -> Int
    var SSL_set1_host: def(_P, _P) thin abi("C") -> c_int
    var SSL_get0_param: def(_P) thin abi("C") -> _P
    var X509_VERIFY_PARAM_set1_ip_asc: def(_P, _P) thin abi("C") -> c_int
    var SSL_set_connect_state: def(_P) thin abi("C") -> None
    var SSL_set_accept_state: def(_P) thin abi("C") -> None
    var SSL_do_handshake: def(_P) thin abi("C") -> c_int
    var SSL_read: def(_P, _P, c_int) thin abi("C") -> c_int
    var SSL_write: def(_P, _P, c_int) thin abi("C") -> c_int
    var SSL_get_error: def(_P, c_int) thin abi("C") -> c_int
    var SSL_get_verify_result: def(_P) thin abi("C") -> Int
    var X509_verify_cert_error_string: def(Int) thin abi("C") -> _P
    var ERR_get_error: def() thin abi("C") -> UInt64
    var ERR_error_string_n: def(UInt64, _P, Int) thin abi("C") -> None
    var ERR_clear_error: def() thin abi("C") -> None

    def __init__(out self) raises:
        var names = _lib_names()
        # `RTLD_NODELETE`: the function pointers below must stay valid for
        # the life of the process, whatever happens to these handles. Mojo
        # destroys a value right after its last use, and calling a function
        # pointer is not a use of the handle it came from: in
        # `_Ctx.__deinit__`, `self.lib` (and with it both handles) was
        # destroyed after `SSL_CTX_free` had been loaded but before it was
        # called. glibc happened to keep the libraries mapped after
        # `dlclose`; dyld unmaps them, so the call jumped into unmapped
        # memory and every program that dropped its last `TlsConnector` or
        # `TlsAcceptor` crashed on macOS (issue #1). OpenSSL isn't meant to
        # be unloaded anyway: libcrypto registers an `atexit` handler.
        comptime flags = default_rtld | RTLD.NODELETE
        # libcrypto first: libssl needs it, and the ERR_/X509_ calls live there.
        self._crypto = open_library("evloop.mojo", names[1], flags)
        self._ssl = open_library("evloop.mojo", names[0], flags)
        ref s = self._ssl
        ref c = self._crypto
        self.TLS_client_method = _sym[type_of(self.TLS_client_method)](
            s, "TLS_client_method"
        )
        self.TLS_server_method = _sym[type_of(self.TLS_server_method)](
            s, "TLS_server_method"
        )
        self.SSL_CTX_new = _sym[type_of(self.SSL_CTX_new)](s, "SSL_CTX_new")
        self.SSL_CTX_free = _sym[type_of(self.SSL_CTX_free)](s, "SSL_CTX_free")
        self.SSL_CTX_ctrl = _sym[type_of(self.SSL_CTX_ctrl)](s, "SSL_CTX_ctrl")
        self.SSL_CTX_set_options = _sym[type_of(self.SSL_CTX_set_options)](
            s, "SSL_CTX_set_options"
        )
        self.SSL_CTX_set_verify = _sym[type_of(self.SSL_CTX_set_verify)](
            s, "SSL_CTX_set_verify"
        )
        self.SSL_CTX_set_default_verify_paths = _sym[
            type_of(self.SSL_CTX_set_default_verify_paths)
        ](s, "SSL_CTX_set_default_verify_paths")
        self.SSL_CTX_load_verify_locations = _sym[
            type_of(self.SSL_CTX_load_verify_locations)
        ](s, "SSL_CTX_load_verify_locations")
        self.SSL_CTX_use_certificate_chain_file = _sym[
            type_of(self.SSL_CTX_use_certificate_chain_file)
        ](s, "SSL_CTX_use_certificate_chain_file")
        self.SSL_CTX_use_PrivateKey_file = _sym[
            type_of(self.SSL_CTX_use_PrivateKey_file)
        ](s, "SSL_CTX_use_PrivateKey_file")
        self.SSL_new = _sym[type_of(self.SSL_new)](s, "SSL_new")
        self.SSL_free = _sym[type_of(self.SSL_free)](s, "SSL_free")
        self.SSL_set_fd = _sym[type_of(self.SSL_set_fd)](s, "SSL_set_fd")
        self.SSL_ctrl = _sym[type_of(self.SSL_ctrl)](s, "SSL_ctrl")
        self.SSL_set1_host = _sym[type_of(self.SSL_set1_host)](
            s, "SSL_set1_host"
        )
        self.SSL_get0_param = _sym[type_of(self.SSL_get0_param)](
            s, "SSL_get0_param"
        )
        self.X509_VERIFY_PARAM_set1_ip_asc = _sym[
            type_of(self.X509_VERIFY_PARAM_set1_ip_asc)
        ](c, "X509_VERIFY_PARAM_set1_ip_asc")
        self.SSL_set_connect_state = _sym[type_of(self.SSL_set_connect_state)](
            s, "SSL_set_connect_state"
        )
        self.SSL_set_accept_state = _sym[type_of(self.SSL_set_accept_state)](
            s, "SSL_set_accept_state"
        )
        self.SSL_do_handshake = _sym[type_of(self.SSL_do_handshake)](
            s, "SSL_do_handshake"
        )
        self.SSL_read = _sym[type_of(self.SSL_read)](s, "SSL_read")
        self.SSL_write = _sym[type_of(self.SSL_write)](s, "SSL_write")
        self.SSL_get_error = _sym[type_of(self.SSL_get_error)](
            s, "SSL_get_error"
        )
        self.SSL_get_verify_result = _sym[type_of(self.SSL_get_verify_result)](
            s, "SSL_get_verify_result"
        )
        self.X509_verify_cert_error_string = _sym[
            type_of(self.X509_verify_cert_error_string)
        ](c, "X509_verify_cert_error_string")
        self.ERR_get_error = _sym[type_of(self.ERR_get_error)](
            c, "ERR_get_error"
        )
        self.ERR_error_string_n = _sym[type_of(self.ERR_error_string_n)](
            c, "ERR_error_string_n"
        )
        self.ERR_clear_error = _sym[type_of(self.ERR_clear_error)](
            c, "ERR_clear_error"
        )

    def errors(self) -> String:
        """Drain this thread's OpenSSL error queue into one message."""
        var out = String()
        var buf = List[UInt8](length=256, fill=0)
        while True:
            var e = self.ERR_get_error()
            if e == 0:
                break
            self.ERR_error_string_n(e, Int(buf.unsafe_ptr()), 256)
            if out:
                out += "; "
            out += _c_string(Int(buf.unsafe_ptr()))
        return out^


struct _Ctx(Movable):
    """An `SSL_CTX` and the library it came from; shared by its streams."""

    var lib: _OpenSsl
    var ctx: Int
    var server: Bool

    def __init__(out self, var lib: _OpenSsl, ctx: Int, server: Bool):
        self.lib = lib^
        self.ctx = ctx
        self.server = server

    def __deinit__(deinit self):
        if self.ctx != 0:
            self.lib.SSL_CTX_free(self.ctx)


def _new_ctx(server: Bool) raises -> _Ctx:
    var lib = _OpenSsl()
    var method = lib.TLS_server_method() if server else lib.TLS_client_method()
    var ctx = lib.SSL_CTX_new(method)
    if ctx == 0:
        raise Error("evloop.tls: SSL_CTX_new failed: " + lib.errors())
    var out = _Ctx(lib^, ctx, server)
    _ = out.lib.SSL_CTX_ctrl(
        ctx, _SSL_CTRL_SET_MIN_PROTO_VERSION, _TLS1_2_VERSION, 0
    )
    _ = out.lib.SSL_CTX_ctrl(
        ctx, _SSL_CTRL_MODE, _SSL_MODE_PARTIAL_WRITE_AND_MOVING_BUFFER, 0
    )
    _ = out.lib.SSL_CTX_set_options(ctx, _SSL_OP_IGNORE_UNEXPECTED_EOF)
    return out^


@fieldwise_init
struct TlsConnector(Copyable, ImplicitlyCopyable, Movable):
    """Client-side TLS settings, shared (cheaply copied) by every connection made with it.
    """

    var _ctx: ArcPointer[_Ctx]

    def __init__(out self, ca_file: String = "", verify: Bool = True) raises:
        """Verify against `ca_file` when given, else OpenSSL's default CA paths (the conda bundle, `SSL_CERT_FILE`, `SSL_CERT_DIR`).

        `verify=False` turns off chain and name checks: for tests only.
        """
        var c = _new_ctx(False)
        if verify:
            c.lib.SSL_CTX_set_verify(c.ctx, _SSL_VERIFY_PEER, 0)
            if ca_file:
                var path = ca_file
                if (
                    c.lib.SSL_CTX_load_verify_locations(
                        c.ctx, Int(path.as_c_string_span().ptr()), 0
                    )
                    != 1
                ):
                    raise Error(
                        "evloop.tls: cannot load CA file "
                        + ca_file
                        + ": "
                        + c.lib.errors()
                    )
                _ = path^
            elif c.lib.SSL_CTX_set_default_verify_paths(c.ctx) != 1:
                raise Error(
                    "evloop.tls: no default CA paths: " + c.lib.errors()
                )
        else:
            c.lib.SSL_CTX_set_verify(c.ctx, _SSL_VERIFY_NONE, 0)
        self._ctx = ArcPointer(c^)


@fieldwise_init
struct TlsAcceptor(Copyable, ImplicitlyCopyable, Movable):
    """Server-side TLS settings: a certificate chain and its key (PEM files)."""

    var _ctx: ArcPointer[_Ctx]

    def __init__(out self, cert_chain_file: String, key_file: String) raises:
        var c = _new_ctx(True)
        var cert = cert_chain_file
        var key = key_file
        if (
            c.lib.SSL_CTX_use_certificate_chain_file(
                c.ctx, Int(cert.as_c_string_span().ptr())
            )
            != 1
        ):
            raise Error(
                "evloop.tls: cannot load certificate "
                + cert_chain_file
                + ": "
                + c.lib.errors()
            )
        if (
            c.lib.SSL_CTX_use_PrivateKey_file(
                c.ctx, Int(key.as_c_string_span().ptr()), _SSL_FILETYPE_PEM
            )
            != 1
        ):
            raise Error(
                "evloop.tls: cannot load key " + key_file + ": " + c.lib.errors()
            )
        _ = cert^
        _ = key^
        self._ctx = ArcPointer(c^)


struct TlsStream(Movable):
    """A TLS session over an owned non-blocking `TcpStream`. Closed on drop.
    """

    var _tcp: TcpStream
    var _ctx: ArcPointer[_Ctx]
    var _ssl: Int
    var _host: String
    var _done: Bool
    """Handshake finished."""

    def __init__(
        out self, var tcp: TcpStream, ctx: ArcPointer[_Ctx], host: String
    ) raises:
        """Start a session; drive it with `handshake_step` (or `TlsConnect`).

        For a client, `host` is the name sent as SNI and checked against the
        certificate (an IP literal is checked as an IP, and sent no SNI).
        """
        self._tcp = tcp^
        self._ctx = ctx
        self._host = host
        self._done = False
        ref lib = self._ctx[].lib
        self._ssl = lib.SSL_new(self._ctx[].ctx)
        if self._ssl == 0:
            raise Error("evloop.tls: SSL_new failed: " + lib.errors())
        if lib.SSL_set_fd(self._ssl, self._tcp.fd()) != 1:
            raise Error("evloop.tls: SSL_set_fd failed: " + lib.errors())
        if self._ctx[].server:
            lib.SSL_set_accept_state(self._ssl)
            return
        lib.SSL_set_connect_state(self._ssl)
        if not host:
            return
        var name = host
        var p = Int(name.as_c_string_span().ptr())
        var literal = _is_ip_literal(host)
        if literal:
            if lib.X509_VERIFY_PARAM_set1_ip_asc(lib.SSL_get0_param(self._ssl), p) != 1:
                raise Error("evloop.tls: bad IP for verification: " + host)
        else:
            _ = lib.SSL_ctrl(self._ssl, _SSL_CTRL_SET_TLSEXT_HOSTNAME, 0, p)
            if lib.SSL_set1_host(self._ssl, p) != 1:
                raise Error("evloop.tls: bad host for verification: " + host)
        _ = name^

    def __deinit__(deinit self):
        if self._ssl != 0:
            self._ctx[].lib.SSL_free(self._ssl)  # the fd is the TcpStream's

    def fd(self) -> c_int:
        return self._tcp.fd()

    def tcp(self) -> ref[self._tcp] TcpStream:
        return self._tcp

    def _fail(self, op: String, rc: c_int) -> Error:
        ref lib = self._ctx[].lib
        var err = lib.SSL_get_error(self._ssl, rc)
        var msg = "evloop.tls: " + op + " with " + String(self._tcp.peer())
        var detail = lib.errors()
        var v = lib.SSL_get_verify_result(self._ssl)
        if v != 0:
            msg += ": certificate verify failed: " + _c_string(
                lib.X509_verify_cert_error_string(v)
            )
        elif detail:
            msg += ": " + detail
        elif err == _SSL_ERROR_SYSCALL:
            msg += ": connection closed or reset"
        else:
            msg += ": SSL error " + String(err)
        return Error(msg)

    def _would_block(self, rc: c_int) -> Int:
        """`TLS_WANT_READ`/`TLS_WANT_WRITE` for a retryable result, else 0."""
        var err = self._ctx[].lib.SSL_get_error(self._ssl, rc)
        if err == _SSL_ERROR_WANT_READ:
            return TLS_WANT_READ
        if err == _SSL_ERROR_WANT_WRITE:
            return TLS_WANT_WRITE
        return 0

    def handshake_step(mut self) raises -> Int:
        """Advance the handshake: 0 once done, else `TLS_WANT_READ` or `TLS_WANT_WRITE`.
        """
        if self._done:
            return 0
        ref lib = self._ctx[].lib
        lib.ERR_clear_error()
        var rc = lib.SSL_do_handshake(self._ssl)
        if rc == 1:
            self._done = True
            return 0
        var w = self._would_block(rc)
        if w != 0:
            return w
        raise self._fail("handshake", rc)

    def try_read(mut self, buf: Pointer[UInt8, _], size: Int) raises -> Int:
        """Bytes read (> 0), 0 at EOF, or `TLS_WANT_READ`/`TLS_WANT_WRITE`."""
        ref lib = self._ctx[].lib
        lib.ERR_clear_error()
        var rc = lib.SSL_read(self._ssl, Int(buf), c_int(min(size, 1 << 30)))
        if rc > 0:
            return Int(rc)
        var err = lib.SSL_get_error(self._ssl, rc)
        if err == _SSL_ERROR_ZERO_RETURN:
            return 0
        var w = self._would_block(rc)
        if w != 0:
            return w
        raise self._fail("read", rc)

    def try_read_into(mut self, mut buf: List[UInt8], max: Int) raises -> Int:
        var at = len(buf)
        buf.resize(at + max, 0)
        var n = self.try_read(buf.unsafe_ptr().unsafe_offset(at), max)
        buf.resize(at + (n if n > 0 else 0), 0)
        return n

    def try_write(mut self, data: Span[UInt8, _]) raises -> Int:
        """Bytes written (> 0), or `TLS_WANT_READ`/`TLS_WANT_WRITE`."""
        if len(data) == 0:
            return 0
        ref lib = self._ctx[].lib
        lib.ERR_clear_error()
        var rc = lib.SSL_write(
            self._ssl, Int(data.unsafe_ptr()), c_int(min(len(data), 1 << 30))
        )
        if rc > 0:
            return Int(rc)
        var w = self._would_block(rc)
        if w != 0:
            return w
        raise self._fail("write", rc)


def _is_ip_literal(host: String) -> Bool:
    try:
        _ = IpAddr.parse(host)
        return True
    except:
        return False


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
        self._s = TlsStream(tcp^, connector._ctx, host)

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
        self._s = TlsStream(tcp^, acceptor._ctx, "")

    def poll(mut self, mut cx: Context) raises -> Poll:
        var w = self._s.value().handshake_step()
        if w == 0:
            return Poll.ready()
        return tls_poll(self._s.value().fd(), w)

    def take(mut self) raises -> TlsStream:
        return self._s.take()
