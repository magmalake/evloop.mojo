"""Poll-based futures and a single-threaded executor over epoll/kqueue.

Extracted from flare (https://github.com/ehsanmok/flare, MIT, Ehsan M.
Kermani) via flare_mlake 0.16.0, so that libraries outside an HTTP server can
wait on many sockets at once. See README.md for the model and AGENTS.md for
how to write a future.

```mojo
from evloop import block_on, join_all
from evloop.net import ConnectHost

var stream = block_on(ConnectHost("example.com", 80))
```
"""

from .cancel import Cancel, CancelReason
from .executor import Executor, JoinAll, JoinHandle, block_on, join_all, spawn
from .future import Context, Future, Poll, Waker
from .offload import Job, Offload
from .time import Sleep, Timeout
