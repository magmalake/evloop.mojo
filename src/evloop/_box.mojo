"""Typed heap boxes addressed by `Int`.

From flare (MIT, Ehsan M. Kermani) via flare_mlake 0.16.0 (`runtime/pool.mojo`). A box's address can cross a thread boundary or a type-erased thunk as a plain
integer; whoever holds it owns the value until `free`.
"""

from std.memory import Layout, Pointer, alloc
from std.sys.info import size_of


struct Pool[T: Deinitable & Movable]:
    """Typed heap allocator over ``Pointer[T].alloc(1)``."""

    @staticmethod
    @always_inline
    def alloc_move(var value: Self.T) raises -> Int:
        """Heap-allocate one ``T``, move ``value`` into it, return the address.
        """

        comptime if size_of[Self.T]() > 0:
            var p = alloc(Layout[Self.T](length=1)).unsafe_leak()
            p.unsafe_write(value^)
            return Int(p)
        else:
            var raw = alloc(Layout[UInt8](length=1)).unsafe_leak()
            raw.unsafe_bitcast[Self.T]().unsafe_write(value^)
            return Int(raw)

    @staticmethod
    @always_inline
    def free(addr: Int) -> None:
        """Run ``T``'s destructor at ``addr`` and release the memory."""
        if addr == 0:
            return

        comptime if size_of[Self.T]() > 0:
            var ptr = Pointer[UInt8, MutUnsafeUntrackedOrigin](
                unsafe_from_address=addr
            ).unsafe_bitcast[Self.T]()
            ptr.unsafe_deinit_pointee()
            ptr.unsafe_free()
        else:
            var raw = Pointer[UInt8, MutUnsafeUntrackedOrigin](
                unsafe_from_address=addr
            )
            raw.unsafe_bitcast[Self.T]().unsafe_deinit_pointee()
            raw.unsafe_free()

    @staticmethod
    @always_inline
    def get_ptr(addr: Int) -> Pointer[Self.T, MutUnsafeUntrackedOrigin]:
        """Re-materialise a typed pointer from an address."""
        return Pointer[UInt8, MutUnsafeUntrackedOrigin](
            unsafe_from_address=addr
        ).unsafe_bitcast[Self.T]()
