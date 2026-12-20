"""Time-based futures: `Sleep`, and `Timeout` around any future."""

from ._time import monotonic_now_ms
from .future import Context, Future, Poll


struct Sleep(Future):
    """Ready `ms` milliseconds after its first poll."""

    comptime Output = NoneType

    var _ms: Int
    var _deadline: Int

    def __init__(out self, ms: Int):
        self._ms = ms
        self._deadline = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        var now = cx.now_ms()
        if self._deadline == 0:
            self._deadline = now + max(self._ms, 0)
        if now >= self._deadline:
            return Poll.ready()
        return Poll.at(self._deadline)

    def take(mut self) raises -> NoneType:
        return None


struct Timeout[F: Future](Future):
    """`F`, but failing with `evloop: timed out after N ms` if it is not done `ms` milliseconds after its first poll.

    The inner future's wait is kept and the deadline added to it, so `F`
    still wakes on its fd. On a timeout the inner future is dropped with the
    task, which closes whatever it owns.
    """

    comptime Output = Self.F.Output

    var _inner: Self.F
    var _ms: Int
    var _deadline: Int

    def __init__(out self, var inner: Self.F, ms: Int):
        self._inner = inner^
        self._ms = ms
        self._deadline = 0

    def poll(mut self, mut cx: Context) raises -> Poll:
        var now = cx.now_ms()
        if self._deadline == 0:
            self._deadline = now + max(self._ms, 0)
        var p = self._inner.poll(cx)
        if p.is_ready():
            return p
        if now >= self._deadline:
            raise Error("evloop: timed out after " + String(self._ms) + " ms")
        return p.until(self._deadline)

    def take(mut self) raises -> Self.Output:
        return self._inner.take()
