"""Name resolution as a future: `getaddrinfo` on a helper thread.

`getaddrinfo` blocks and has no portable non-blocking form, so `Resolve` runs
it through `Offload` (as flare's `BackgroundResolver` does). An address
literal is answered without a thread.
"""

from ..future import Context, Future, Poll
from ..offload import Job, Offload
from .address import IpAddr
from .resolver import resolve


struct _ResolveJob(Job):
    comptime Output = List[IpAddr]

    var host: String

    def __init__(out self, host: String):
        self.host = host

    def run(mut self) raises -> List[IpAddr]:
        return resolve(self.host)


struct Resolve(Future):
    """Resolve `host`. Output: its addresses, in resolver order."""

    comptime Output = List[IpAddr]

    var _host: String
    var _literal: Optional[IpAddr]
    var _job: Optional[Offload[_ResolveJob]]

    def __init__(out self, host: String):
        self._host = host
        self._literal = None
        self._job = None
        try:
            self._literal = IpAddr.parse(host)
        except:
            pass

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._literal:
            return Poll.ready()
        if not self._job:
            self._job = Offload[_ResolveJob](_ResolveJob(self._host))
        return self._job.value().poll(cx)

    def take(mut self) raises -> List[IpAddr]:
        if self._literal:
            var out = List[IpAddr]()
            out.append(self._literal.value())
            return out^
        return self._job.value().take()


def order_happy_eyeballs(addrs: List[IpAddr]) -> List[IpAddr]:
    """Interleave IPv6 and IPv4, starting with the family of the first result (RFC 8305 order).

    From flare's `dns/async_resolve.mojo`, unchanged.
    """
    var v6 = List[IpAddr]()
    var v4 = List[IpAddr]()
    for i in range(len(addrs)):
        if addrs[i].is_v6():
            v6.append(addrs[i].copy())
        else:
            v4.append(addrs[i].copy())
    var first_v6 = len(addrs) == 0 or addrs[0].is_v6()
    ref first = v6 if first_v6 else v4
    ref second = v4 if first_v6 else v6
    var out = List[IpAddr](capacity=len(addrs))
    var i = 0
    while i < len(first) or i < len(second):
        if i < len(first):
            out.append(first[i].copy())
        if i < len(second):
            out.append(second[i].copy())
        i += 1
    return out^
