"""OS thread handles: what DNS lookups and offloaded blocking calls run on.

From flare's `runtime/_thread.mojo` (MIT, Ehsan M. Kermani) via flare_mlake
0.16.0, cut down to dedicated pthreads: no AsyncRT task backend and no CPU
pinning. The C functions are declared in the `libc` package.
"""

from std.collections import Optional
import libc
from std.ffi import c_int
from std.memory import Pointer
from std.sys.info import CompilationTarget


comptime _OpaquePtr = Pointer[UInt8, MutUnsafeUntrackedOrigin]
comptime _NullableOpaquePtr = Optional[_OpaquePtr]

@always_inline
def _null_ptr() -> _OpaquePtr:
    """Non-null opaque sentinel for unused thread start-routine returns/args.

    Mojo 1.3 ``Pointer`` is non-nullable and aborts on address 0; C FFI calls
    that require a real ``NULL`` use ``_NullableOpaquePtr`` (``None``) instead.
    """
    return _OpaquePtr(unsafe_from_address=1)


struct ThreadHandle(Movable):
    """Owning handle to a live OS thread or AsyncRT task."""

    var _thread_id: UInt64

    def __init__(out self, *, _thread_id: UInt64):
        self._thread_id = _thread_id

    @staticmethod
    def spawn_os[
        start: def(_OpaquePtr) thin -> _OpaquePtr
    ](arg: _OpaquePtr,) raises -> ThreadHandle:
        """Spawn a dedicated OS thread (pthread) that runs ``start(arg)``."""
        var tid = UInt64(0)
        # No attributes: the defaults, which include PTHREAD_CREATE_JOINABLE.
        var rc = libc.pthread_create(Pointer(to=tid), start, arg)

        if rc != c_int(0):
            raise Error("pthread_create failed with rc=" + String(Int(rc)))
        return ThreadHandle(_thread_id=tid)

    def join(mut self) raises:
        """Wait for the thread to finish."""
        if self._thread_id == 0:
            return
        var rc = libc.pthread_join(self._thread_id)
        if rc != c_int(0):
            raise Error("pthread_join failed with rc=" + String(Int(rc)))
        self._thread_id = UInt64(0)

    def detach(mut self) raises:
        """Detach the thread so the OS reclaims it when it exits."""
        if self._thread_id == 0:
            return
        var rc = libc.pthread_detach(self._thread_id)
        if rc != c_int(0):
            raise Error("pthread_detach failed with rc=" + String(Int(rc)))
        self._thread_id = UInt64(0)




@always_inline
def current_thread_id() -> UInt64:
    """Return the OS thread id of the calling thread (pthread_self)."""
    return libc.pthread_self()


def num_cpus() -> Int:
    """Return the number of available logical CPUs."""
    comptime _SC_NPROCESSORS_ONLN_LINUX: c_int = 84
    comptime _SC_NPROCESSORS_ONLN_MACOS: c_int = 58
    comptime if CompilationTarget.is_linux():
        var rc = Int(libc.sysconf(_SC_NPROCESSORS_ONLN_LINUX))
        if rc <= 0:
            return 1
        return rc
    else:
        var rc = Int(libc.sysconf(_SC_NPROCESSORS_ONLN_MACOS))
        if rc <= 0:
            return 1
        return rc
