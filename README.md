# evloop.mojo

> **Credit where it is due: most of this code is
> [flare](https://github.com/ehsanmok/flare)'s, by
> [Ehsan M. Kermani](https://github.com/ehsanmok) and contributors (MIT).**
> evloop takes flare's reactor, timer wheel, deferred-request machinery,
> background DNS resolver and TCP plumbing out of its HTTP server so other
> libraries can use them. The parts that came from flare match upstream
> commit [`806247e`](https://github.com/ehsanmok/flare/tree/806247e10b9d01b5193ab40071a8ea95a7d19433)
> and were taken from the packaged build
> [flare_mlake](https://github.com/magmalake/flare_mlake) 0.16.0. Every file
> that came from flare says so in its docstring; [NOTICE](NOTICE) carries
> flare's license. If you want an HTTP server or client, go upstream: flare
> is the project, and this is a small slice of it.

Poll-based futures and a single-threaded executor over epoll (Linux) and
kqueue (macOS), for Mojo code that needs to wait on many sockets at once
outside an HTTP server.

**Most of this code is [flare](https://github.com/ehsanmok/flare)'s**, by
Ehsan M. Kermani, taken from the packaged build
[flare_mlake](https://github.com/magmalake/flare_mlake) 0.16.0 (MIT; see
[NOTICE](NOTICE)). flare already runs deferred requests as resumable state
machines on its reactor. They can only run inside its HTTP server, and every
one produces an HTTP response. evloop takes that machinery out of the server
so that a library such as iceberg.mojo can issue fifty range reads at once
from plain synchronous code.

Status: milestone 1 of 2. Futures, the executor, timers, TCP, DNS and
offloaded blocking calls work and are tested on Linux x86-64. Milestone 2 adds
TLS and an HTTP/1.1 client.

## The model

Mojo has no `async`/`await`. An operation that waits is a struct:

```mojo
trait Future(Deinitable, Movable):
    comptime Output: Deinitable & Movable
    def poll(mut self, mut cx: Context) raises -> Poll
    def take(mut self) raises -> Self.Output
```

`poll` does what it can without blocking. It returns either `Poll.ready()` or
what to wait for: `Poll.readable(fd)`, `Poll.writable(fd)`, `Poll.at(deadline)`,
`Poll.woken()`. A wait on an fd can also carry a deadline
(`Poll.readable(fd).until(deadline)`). The executor parks the task on the
reactor and/or its timer wheel, polls it again when something happens, and
calls `take` once it is done.

```mojo
from evloop import block_on, join_all, Timeout
from evloop.net import ConnectHost

# One future, from synchronous code:
var stream = block_on(Timeout[ConnectHost](ConnectHost("example.com", 80), 5000))

# Many of one type, concurrently, outputs in order:
var outs = join_all(futures^)
```

| Piece | What it is |
|---|---|
| `Future`, `Poll`, `Context`, `Waker` | The trait and what `poll` sees and returns (`future.mojo`). |
| `Executor`, `JoinHandle`, `spawn` | Runs tasks on one thread. A handle dropped before its task finishes aborts the task. A task spawns more tasks with `spawn(cx, f)` (`executor.mojo`). |
| `block_on`, `join_all`, `JoinAll` | Run futures from synchronous code, or join a list from inside a task. |
| `Sleep`, `Timeout[F]` | Timers. `Timeout` keeps the inner future's wait and adds its own deadline (`time.mojo`). |
| `Offload[J: Job]` | A blocking call (`getaddrinfo`, sqlite, a libpq connect) on its own thread, awaited through an fd (`offload.mojo`). |
| `net.Connect`, `ConnectHost`, `TcpStream`, `WriteAll`, `ReadToEnd`, `TcpListener`, `Accept`, `Resolve` | Non-blocking TCP and DNS (`net/`). |
| `Reactor`, `TimerWheel` | flare's epoll/kqueue loop and hashed timing wheel. |

The executor reports a deadlock instead of hanging: if the task `block_on`
waits for can never be woken (no fd, no timer, nothing queued), it raises.

## What differs from flare

- **No C shim.** flare reads and writes its wakeup fd, and sets `O_NONBLOCK`
  on macOS, through `libflare_tls`, because the stdlib's `read`/`write`
  declarations collide with any other and `fcntl` is variadic. evloop's
  wakeup channel is a socketpair used through `send`/`recv`, and it declares
  `fcntl` variadic (`num_fixed_args=2`) on both platforms. Nothing native
  needs to be built or found at run time.
- **C declarations match the neighbours.** Every C symbol is declared as
  flare_mlake, dista and morca declare it, because Mojo allows one signature
  per symbol in a program. `read`, `write` and `pipe` are not declared at
  all.
- **Plain pthreads** for offloaded work, without flare's AsyncRT task backend.
- **No HTTP**, and no server-side pieces (scheduler, listener handoff,
  io_uring). Those stay in flare.

## Development

```sh
pixi run test                # every tests/test_*.mojo, each its own process
pixi run test test_executor  # one
```

Requires Mojo `==1.3.0` (the `max` channel), the toolchain every magmalake
library uses.
