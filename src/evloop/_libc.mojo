"""Internal libc socket bindings — not part of the public API.

From flare (MIT, Ehsan M. Kermani) via flare_mlake 0.16.0: every C symbol is
declared exactly as flare_mlake, dista and morca declare it, because Mojo
allows one signature per C symbol in a program. `read(2)`/`write(2)` are
deliberately absent (the stdlib declares them differently); wakeups go
through a socketpair and `send`/`recv` instead.
"""

from std.ffi import (
    external_call,
    c_int,
    c_uint,
    c_ulong,
    c_size_t,
    c_ssize_t,
    c_char,
    get_errno,
    CStringSpan,
)
from std.memory import Pointer, stack_allocation
from std.sys.info import CompilationTarget, platform_map


comptime _pm = platform_map[T=Int, ...]

comptime AF_UNSPEC: c_int = 0
comptime AF_INET: c_int = 2
comptime AF_INET6: c_int = c_int(_pm["AF_INET6", linux=10, macos=30]())

comptime SOCK_STREAM: c_int = 1
comptime SOCK_DGRAM: c_int = 2

comptime IPPROTO_IP: c_int = 0
comptime IPPROTO_TCP: c_int = 6
comptime IPPROTO_UDP: c_int = 17
# IPv4 DF: ``IP_PMTUDISC_PROBE`` ignores the kernel PMTU cache (Linux).
comptime IP_MTU_DISCOVER: c_int = 10
comptime IP_PMTUDISC_PROBE: c_int = 3
comptime IP_DONTFRAG: c_int = c_int(_pm["IP_DONTFRAG", linux=67, macos=28]())

comptime SOL_SOCKET: c_int = c_int(_pm["SOL_SOCKET", linux=1, macos=0xFFFF]())
comptime SO_REUSEADDR: c_int = c_int(_pm["SO_REUSEADDR", linux=2, macos=4]())
comptime SO_REUSEPORT: c_int = c_int(
    _pm["SO_REUSEPORT", linux=15, macos=0x0200]()
)
comptime SO_KEEPALIVE: c_int = c_int(_pm["SO_KEEPALIVE", linux=9, macos=8]())
comptime SO_RCVTIMEO: c_int = c_int(
    _pm["SO_RCVTIMEO", linux=20, macos=0x1006]()
)
comptime SO_SNDTIMEO: c_int = c_int(
    _pm["SO_SNDTIMEO", linux=21, macos=0x1005]()
)
comptime SO_SNDBUF: c_int = c_int(_pm["SO_SNDBUF", linux=7, macos=0x1001]())
comptime SO_RCVBUF: c_int = c_int(_pm["SO_RCVBUF", linux=8, macos=0x1002]())

comptime TCP_NODELAY: c_int = 1

comptime F_GETFL: c_int = 3
comptime F_SETFL: c_int = 4
comptime O_NONBLOCK: c_int = c_int(_pm["O_NONBLOCK", linux=2048, macos=4]())

comptime INVALID_FD: c_int = -1

comptime SOCKADDR_IN_SIZE: c_uint = 16
comptime SOCKADDR_IN6_SIZE: c_uint = 28

comptime TIMEVAL_SIZE: c_uint = 16  # 8 bytes tv_sec + 8 bytes tv_usec on 64-bit

comptime MSG_NOSIGNAL: c_int = c_int(
    _pm["MSG_NOSIGNAL", linux=0x4000, macos=0]()
)
comptime MSG_DONTWAIT: c_int = c_int(
    _pm["MSG_DONTWAIT", linux=0x40, macos=0x80]()
)
comptime MSG_PEEK: c_int = 2
comptime SO_NOSIGPIPE: c_int = c_int(
    _pm["SO_NOSIGPIPE", linux=0, macos=0x1022]()
)

comptime SO_ERROR: c_int = c_int(_pm["SO_ERROR", linux=4, macos=0x1007]())

comptime SHUT_RD: c_int = 0
comptime SHUT_WR: c_int = 1
comptime SHUT_RDWR: c_int = 2

comptime POLLOUT: c_int = 4
comptime POLLERR: c_int = 8
comptime POLLHUP: c_int = 16

comptime SO_BROADCAST: c_int = c_int(
    _pm["SO_BROADCAST", linux=6, macos=0x0020]()
)

# struct pollfd { int fd; short events; short revents; } = 8 bytes
comptime POLLFD_SIZE: Int = 8

comptime AI_PASSIVE: c_int = c_int(_pm["AI_PASSIVE", linux=1, macos=1]())
comptime AI_NUMERICHOST: c_int = c_int(
    _pm["AI_NUMERICHOST", linux=4, macos=4]()
)
comptime NI_MAXHOST: Int = 1025
comptime NI_MAXSERV: Int = 32

comptime ADDRINFO_AI_FAMILY_OFF: Int = 4
comptime ADDRINFO_AI_SOCKTYPE_OFF: Int = 8
comptime ADDRINFO_AI_ADDRLEN_OFF: Int = 16
comptime ADDRINFO_AI_ADDR_OFF: Int = _pm["AI_ADDR_OFF", linux=24, macos=32]()
comptime ADDRINFO_AI_NEXT_OFF: Int = 40
comptime ADDRINFO_SIZE: Int = 48


# Byte-order helpers


@always_inline
def _htons(x: UInt16) -> UInt16:
    """Convert a ``UInt16`` from host byte order to network (big-endian) order.
    """
    return ((x & 0xFF) << 8) | (x >> 8)


@always_inline
def _ntohs(x: UInt16) -> UInt16:
    return _htons(x)  # byte-swap is its own inverse


@always_inline
def _htonl(x: UInt32) -> UInt32:
    """Convert a ``UInt32`` from host byte order to network (big-endian) order.
    """
    return (
        ((x & 0xFF) << 24)
        | (((x >> 8) & 0xFF) << 16)
        | (((x >> 16) & 0xFF) << 8)
        | (x >> 24)
    )


# sockaddr helpers


@always_inline
def _fill_sockaddr_in(
    buf: Pointer[UInt8, _],
    port: UInt16,
    ip_bytes: Pointer[UInt8, _],
) where type_of(buf).mut:
    comptime if CompilationTarget.is_macos():
        # BSD-style: first byte is struct length, second is family
        buf.unsafe_offset(0).unsafe_write(UInt8(16))  # sin_len
        buf.unsafe_offset(1).unsafe_write(UInt8(2))  # AF_INET
    else:
        # Linux: sin_family as little-endian UInt16 → [2, 0]
        buf.unsafe_offset(0).unsafe_write(UInt8(2))  # family low byte
        buf.unsafe_offset(1).unsafe_write(UInt8(0))  # family high byte

    # Port in network byte order (big-endian)
    buf.unsafe_offset(2).unsafe_write(UInt8(port >> 8))
    buf.unsafe_offset(3).unsafe_write(UInt8(port & 0xFF))

    # IPv4 address (already in network byte order from inet_pton)
    buf.unsafe_offset(4).unsafe_write(ip_bytes.unsafe_offset(0).unsafe_load())
    buf.unsafe_offset(5).unsafe_write(ip_bytes.unsafe_offset(1).unsafe_load())
    buf.unsafe_offset(6).unsafe_write(ip_bytes.unsafe_offset(2).unsafe_load())
    buf.unsafe_offset(7).unsafe_write(ip_bytes.unsafe_offset(3).unsafe_load())
    # bytes 8-15 remain zero-initialised by caller (sin_zero padding)


@always_inline
def _fill_sockaddr_in6(
    buf: Pointer[UInt8, _],
    port: UInt16,
    ip_bytes: Pointer[UInt8, _],
) where type_of(buf).mut:
    var af6 = Int(AF_INET6)

    comptime if CompilationTarget.is_macos():
        buf.unsafe_offset(0).unsafe_write(UInt8(28))  # sin6_len
        buf.unsafe_offset(1).unsafe_write(UInt8(af6))  # AF_INET6
    else:
        buf.unsafe_offset(0).unsafe_write(UInt8(af6 & 0xFF))
        buf.unsafe_offset(1).unsafe_write(UInt8((af6 >> 8) & 0xFF))

    # Port in network byte order
    buf.unsafe_offset(2).unsafe_write(UInt8(port >> 8))
    buf.unsafe_offset(3).unsafe_write(UInt8(port & 0xFF))

    # sin6_flowinfo (4 bytes zeroed)
    for i in range(4, 8):
        buf.unsafe_offset(i).unsafe_write(UInt8(0))

    # sin6_addr (16 bytes)
    for i in range(16):
        buf.unsafe_offset(8 + i).unsafe_write(
            ip_bytes.unsafe_offset(i).unsafe_load()
        )

    # sin6_scope_id (4 bytes zeroed)
    for i in range(24, 28):
        buf.unsafe_offset(i).unsafe_write(UInt8(0))


@always_inline
def _read_port_from_sockaddr(buf: Pointer[UInt8, _]) -> UInt16:
    debug_assert[assert_mode="safe"](
        Int(buf) != 0, "_read_port_from_sockaddr: null sockaddr buffer"
    )
    return UInt16(buf[unsafe_offset=2]) << 8 | UInt16(buf[unsafe_offset=3])


@always_inline
def _read_ip_from_sockaddr(buf: Pointer[UInt8, _]) raises -> String:
    debug_assert[assert_mode="safe"](
        Int(buf) != 0, "_read_ip_from_sockaddr: null sockaddr buffer"
    )
    var ntop_buf = stack_allocation[64, UInt8]()
    for i in range(64):
        ntop_buf.unsafe_offset(i).unsafe_write(0)

    # inet_ntop(AF_INET, &sin_addr, dst, dst_len) — sin_addr is at offset 4
    _ = external_call["inet_ntop", Pointer[UInt8, MutUnsafeUntrackedOrigin]](
        AF_INET,
        buf.unsafe_offset(4).unsafe_bitcast[NoneType](),
        ntop_buf.unsafe_bitcast[c_char](),
        c_uint(64),
    )
    if ntop_buf[unsafe_offset=0] == 0:
        raise Error("inet_ntop failed: errno " + String(get_errno()))
    return String(
        StringSpan(
            unsafe_from_utf8=CStringSpan(
                unsafe_from_ptr=ntop_buf.unsafe_bitcast[c_char]()
            )
        )
    )


@always_inline
def _read_ipv6_from_sockaddr(buf: Pointer[UInt8, _]) raises -> String:
    debug_assert[assert_mode="safe"](
        Int(buf) != 0, "_read_ipv6_from_sockaddr: null sockaddr buffer"
    )
    var ntop_buf = stack_allocation[64, UInt8]()
    for i in range(64):
        ntop_buf.unsafe_offset(i).unsafe_write(0)

    # inet_ntop(AF_INET6, &sin6_addr, dst, dst_len) — sin6_addr at offset 8
    _ = external_call["inet_ntop", Pointer[UInt8, MutUnsafeUntrackedOrigin]](
        AF_INET6,
        buf.unsafe_offset(8).unsafe_bitcast[NoneType](),
        ntop_buf.unsafe_bitcast[c_char](),
        c_uint(64),
    )
    if ntop_buf[unsafe_offset=0] == 0:
        raise Error("inet_ntop (IPv6) failed: errno " + String(get_errno()))
    return String(
        StringSpan(
            unsafe_from_utf8=CStringSpan(
                unsafe_from_ptr=ntop_buf.unsafe_bitcast[c_char]()
            )
        )
    )


@always_inline
def _get_family_from_sockaddr(buf: Pointer[UInt8, _]) -> c_int:
    comptime if CompilationTarget.is_macos():
        return c_int(Int(buf[unsafe_offset=1]))
    else:
        return c_int(
            Int(buf[unsafe_offset=0]) | (Int(buf[unsafe_offset=1]) << 8)
        )


# errno → typed error helpers


@always_inline
def _strerror(code: c_int) -> String:
    var ptr = external_call["strerror", Pointer[UInt8, MutUnsafeUntrackedOrigin]](
        code
    )
    if ptr[unsafe_offset=0] == 0:
        return "unknown error " + String(code)
    return String(
        StringSpan(
            unsafe_from_utf8=CStringSpan(
                unsafe_from_ptr=ptr.unsafe_bitcast[c_char]()
            )
        )
    )


@always_inline
def _os_error(op: String) -> String:
    var e = get_errno()
    return op + ": " + _strerror(e.value) + " (errno " + String(e.value) + ")"


# Core socket system calls


@always_inline
def _socket(family: c_int, kind: c_int, protocol: c_int) -> c_int:
    comptime if CompilationTarget.is_linux():
        return external_call["socket", c_int](
            family, kind | _SOCK_CLOEXEC_LINUX, protocol
        )
    else:
        var fd = external_call["socket", c_int](family, kind, protocol)
        _set_cloexec(fd)
        return fd


@always_inline
def _close(fd: c_int) -> c_int:
    return external_call["close", c_int](fd)


@always_inline
def _bind(fd: c_int, addr: Pointer[UInt8, _], addrlen: c_uint) -> c_int:
    debug_assert[assert_mode="safe"](
        Int(addr) != 0 and Int(addrlen) > 0,
        "_bind: null addr or zero addrlen",
    )
    return external_call["bind", c_int](
        fd, addr.unsafe_bitcast[NoneType](), addrlen
    )


@always_inline
def _listen(fd: c_int, backlog: c_int) -> c_int:
    return external_call["listen", c_int](fd, backlog)


@always_inline
def _accept(
    fd: c_int,
    addr: Pointer[UInt8, _],
    addrlen: Pointer[c_uint, _],
) -> c_int:
    """Wrapper around ``accept(2)``; the accepted fd is close-on-exec (``accept4`` with ``SOCK_CLOEXEC`` on Linux).
    """
    debug_assert[assert_mode="safe"](
        Int(addr) != 0 and Int(addrlen) != 0,
        "_accept: null addr / addrlen out-parameter",
    )
    comptime if CompilationTarget.is_linux():
        return external_call["accept4", c_int](
            fd, addr.unsafe_bitcast[NoneType](), addrlen, _SOCK_CLOEXEC_LINUX
        )
    else:
        # `Int` addresses, as dista declares accept(2): see _send.
        var cfd = external_call["accept", c_int](fd, Int(addr), Int(addrlen))
        _set_cloexec(cfd)
        return cfd


@always_inline
def _connect(fd: c_int, addr: Pointer[UInt8, _], addrlen: c_uint) -> c_int:
    debug_assert[assert_mode="safe"](
        Int(addr) != 0 and Int(addrlen) > 0,
        "_connect: null addr or zero addrlen",
    )
    # Declared as dista declares it: see _send.
    return external_call["connect", Int32](fd, Int(addr), Int32(addrlen))


@always_inline
def _getsockname(
    fd: c_int,
    addr: Pointer[UInt8, _],
    addrlen: Pointer[c_uint, _],
) -> c_int:
    debug_assert[assert_mode="safe"](
        Int(addr) != 0 and Int(addrlen) != 0,
        "_getsockname: null addr / addrlen out-parameter",
    )
    return external_call["getsockname", c_int](
        fd, addr.unsafe_bitcast[NoneType](), addrlen
    )


@always_inline
def _getpeername(
    fd: c_int,
    addr: Pointer[UInt8, _],
    addrlen: Pointer[c_uint, _],
) -> c_int:
    debug_assert[assert_mode="safe"](
        Int(addr) != 0 and Int(addrlen) != 0,
        "_getpeername: null addr / addrlen out-parameter",
    )
    return external_call["getpeername", c_int](
        fd, addr.unsafe_bitcast[NoneType](), addrlen
    )


@always_inline
def _send(
    fd: c_int, buf: Pointer[UInt8, _], n: c_size_t, flags: c_int
) -> c_ssize_t:
    debug_assert[assert_mode="safe"](
        Int(n) == 0 or Int(buf) != 0, "_send: null buffer with non-zero length"
    )
    # Mojo allows one signature per C symbol in a program, so send, recv,
    # connect, accept, setsockopt, getsockopt, poll and getaddrinfo are
    # declared exactly as dista and Mosaad-M/tcp declare them (`Int32` ints,
    # `Int` addresses and sizes); a binary can then import flare and dista
    # together. `buf` is borrowed from the caller, so the memory it points at
    # outlives the call.
    return external_call["send", Int](fd, Int(buf), Int(n), flags)


@always_inline
def _recv(
    fd: c_int, buf: Pointer[UInt8, _], n: c_size_t, flags: c_int
) -> c_ssize_t:
    debug_assert[assert_mode="safe"](
        Int(n) == 0 or Int(buf) != 0, "_recv: null buffer with non-zero length"
    )
    # Declared as dista declares it: see _send.
    return external_call["recv", Int](fd, Int(buf), Int(n), flags)


@always_inline
def _setsockopt(
    fd: c_int,
    level: c_int,
    optname: c_int,
    optval: Pointer[UInt8, _],
    optlen: c_uint,
) -> c_int:
    # Declared as dista declares it: see _send.
    return external_call["setsockopt", Int32](
        fd, level, optname, Int(optval), Int32(optlen)
    )


@always_inline
def _fcntl2(fd: c_int, cmd: c_int, arg: c_int) -> c_int:
    # Declared variadic (two fixed arguments), as dista and morca declare it: a
    # program that links two different declarations of fcntl doesn't compile.
    return external_call["fcntl", c_int, num_fixed_args=2](fd, cmd, arg)


@always_inline
def _shutdown(fd: c_int, how: c_int) -> c_int:
    return external_call["shutdown", c_int](fd, how)


@always_inline
def _getsockopt(
    fd: c_int,
    level: c_int,
    optname: c_int,
    optval: Pointer[UInt8, _],
    optlen: Pointer[c_uint, _],
) -> c_int:
    # Declared as dista declares it: see _send.
    return external_call["getsockopt", Int32](
        fd, level, optname, Int(optval), Int(optlen)
    )


@always_inline
def _poll(fds: Pointer[UInt8, _], nfds: c_uint, timeout_ms: c_int) -> c_int:
    # Declared as dista declares it: see _send.
    return external_call["poll", Int32](Int(fds), Int(nfds), timeout_ms)


@always_inline
def _getaddrinfo(
    host: String,
    hints: Pointer[UInt8, _],
    res_slot: Pointer[UInt8, _],
) raises -> c_int:
    if c_str_verdict(host.as_bytes(), EMPTY_REJECT) != CSTR_PASS:
        raise Error("getaddrinfo host: empty or contains a NUL byte")
    var host_copy = host
    # Declared as dista declares it, with `Int` addresses: see _send.
    var rc = external_call["getaddrinfo", Int32](
        Int(host_copy.as_c_string_span().ptr()),
        Int(0),
        Int(hints),
        Int(res_slot),
    )
    # The call only saw the string's address: keep the string alive past it.
    _ = host_copy^
    return rc


@always_inline
def _freeaddrinfo(head: Int):
    if head == 0:
        return
    _ = external_call["freeaddrinfo", NoneType](
        Pointer[NoneType, MutUnsafeUntrackedOrigin](unsafe_from_address=head)
    )


@always_inline
def _gai_strerror(code: c_int) -> String:
    var ptr = external_call["gai_strerror", Pointer[UInt8, MutUnsafeUntrackedOrigin]](
        code
    )
    if ptr[unsafe_offset=0] == 0:
        return "unknown getaddrinfo error " + String(code)
    return String(
        StringSpan(
            unsafe_from_utf8=CStringSpan(
                unsafe_from_ptr=ptr.unsafe_bitcast[c_char]()
            )
        )
    )


@always_inline
def _inet_pton(family: c_int, src: String, dst: Pointer[UInt8, _]) -> c_int:
    # An empty address, or one C would read cut short at a NUL, is invalid.
    if c_str_verdict(src.as_bytes(), EMPTY_REJECT) != CSTR_PASS:
        return 0
    # as_c_string_span() is mutating; copy into a local var first.
    var src_copy = src
    return external_call["inet_pton", c_int](
        family, src_copy.as_c_string_span(), dst.unsafe_bitcast[NoneType]()
    )


# Close-on-exec (flare's _libc_cloexec.mojo)


comptime F_GETFD: c_int = 1
comptime F_SETFD: c_int = 2
comptime FD_CLOEXEC: c_int = 1
comptime _SOCK_CLOEXEC_LINUX: c_int = 0o2000000
comptime _FIOCLEX_MACOS: c_ulong = 0x20006601


def _set_cloexec(fd: c_int) -> None:
    if fd < c_int(0):
        return
    comptime if CompilationTarget.is_linux():
        _ = external_call["fcntl", c_int, num_fixed_args=2](
            fd, F_SETFD, FD_CLOEXEC
        )
    else:
        _ = external_call["ioctl", c_int](fd, _FIOCLEX_MACOS)


# Which strings may cross into C as NUL-terminated char* (flare's cstr.mojo)



comptime CSTR_PASS: Int = 0
comptime CSTR_NULL: Int = 1
comptime CSTR_REJECT: Int = 2

comptime EMPTY_REJECT: Int = 0
comptime EMPTY_NULL: Int = 1
comptime EMPTY_PASS: Int = 2


def c_str_verdict(s: Span[UInt8, _], empty: Int) -> Int:
    """Decide how ``s`` crosses into C as a ``char*``."""
    if len(s) == 0:
        if empty == EMPTY_NULL:
            return CSTR_NULL
        return CSTR_PASS if empty == EMPTY_PASS else CSTR_REJECT
    for i in range(len(s)):
        if s[i] == 0:
            return CSTR_REJECT
    return CSTR_PASS


def c_str_addr(mut s: String, empty: Int, what: String) raises -> Int:
    """The address to hand C for ``s``: its NUL-terminated buffer, or 0."""
    var v = c_str_verdict(s.as_bytes(), empty)
    if v == CSTR_NULL:
        return 0
    if v == CSTR_REJECT:
        raise Error(what + ": empty or contains a NUL byte")
    if s.byte_length() == 0:
        s = String(unsafe_from_utf8=Span(List[UInt8]()))
    return Int(s.as_c_string_span().ptr())


# Additions for evloop


def _set_nonblocking(fd: c_int, enabled: Bool) -> c_int:
    """Set or clear O_NONBLOCK with fcntl, on Linux and macOS alike.

    flare routes the macOS case through its C shim because fcntl is variadic;
    declaring it with `num_fixed_args=2` (as flare_mlake, dista and morca do)
    passes the third argument the variadic way on Apple arm64 too.
    """
    var flags = _fcntl2(fd, F_GETFL, c_int(0))
    if flags < c_int(0):
        return flags
    var want = (flags | O_NONBLOCK) if enabled else (flags & ~O_NONBLOCK)
    if want == flags:
        return c_int(0)
    return _fcntl2(fd, F_SETFL, want)


def _socketpair(mut fds: Array[c_int, 2]) -> c_int:
    """A connected AF_UNIX stream pair, declared as dista declares it."""
    return external_call["socketpair", c_int](
        c_int(1), SOCK_STREAM, c_int(0), fds.unsafe_ptr()
    )
