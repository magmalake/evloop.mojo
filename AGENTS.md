# AGENTS.md: writing code on evloop

For people and coding agents writing futures on evloop, or porting a library
(objectstore, iceberg, postgres) to it. The README says what evloop is; this
says how to write code that is correct on it. The examples quoted here are
compiled and run by `tests/test_agents_examples.mojo`: change both together.

Most of the machinery here comes from [flare](https://github.com/ehsanmok/flare)
by Ehsan M. Kermani (MIT; see [NOTICE](NOTICE)). A file taken from flare says
so in its docstring. Keep that line when you edit such a file, and add the
file to NOTICE's list when you take another.

## 1. The model

- **One executor, one thread, one reactor.** A task runs only when the
  executor polls it, on the executor's thread. Nothing preempts a task, so a
  task's state needs no locks. A task that blocks stalls every other task.
- **A future is a resumable state machine.** `poll(mut self, mut cx) -> Poll`
  advances it as far as it can without blocking, then returns either
  `Poll.ready()` or what it waits for:

  | Return | Woken when |
  |---|---|
  | `Poll.readable(fd)` / `Poll.writable(fd)` | the fd is ready, hung up, or in error |
  | `Poll.at(deadline_ms)` / `Poll.after(ms)` | the monotonic clock passes the deadline |
  | `Poll.woken()` | something calls this task's `Waker.wake()` |
  | any of the above `.until(deadline_ms)` | whichever comes first |

- **`take` hands over the result once,** after `poll` returned ready.
  Raising from `poll` or `take` fails the task, and the error reaches whoever
  takes the result.
- **Cleanup is in destructors.** A future can be dropped at any point (a
  `Timeout`, an aborted `JoinHandle`, an executor going away). Own your fds
  and buffers in fields so that dropping the future releases them.
- **What the executor does around a poll:** it unregisters the fd of your
  previous `Poll` and cancels its timer *before* polling again, so `poll` may
  close or replace that fd. Wakes are coalesced, and a poll can be spurious:
  always re-check readiness by trying the operation.

## 2. Writing a future

`ReadBanner` connects, then reads up to the first newline (constructor
omitted; the full file is `tests/test_agents_examples.mojo`):

```mojo
comptime _CONNECTING = 0
comptime _READING = 1


struct ReadBanner(Future):
    comptime Output = String

    var _state: Int
    var _connect: Optional[Connect]  # the sub-future of the current state
    var _stream: Optional[TcpStream]  # what the previous state produced
    var _buf: List[UInt8]  # bytes so far: kept in the struct across polls
    var _line: String

    def poll(mut self, mut cx: Context) raises -> Poll:
        if self._state == _CONNECTING:
            var p = self._connect.value().poll(cx)
            if not p.is_ready():
                return p  # pass the sub-future's wait straight up
            self._stream = self._connect.value().take()
            self._connect = None  # done with it: drop it now
            self._state = _READING
        while True:
            for i in range(len(self._buf)):
                if self._buf[i] == UInt8(ord("\n")):
                    self._line = String(from_utf8_lossy=Span(self._buf)[:i])
                    return Poll.ready()
            var n = self._stream.value().try_read_into(self._buf, 4096)
            if n == 0:
                raise Error("ReadBanner: closed before a newline")
            if n < 0:
                return Poll.readable(self._stream.value().fd())

    def take(mut self) raises -> String:
        var out = String()
        swap(out, self._line)  # not `return self._line^`: self stays whole
        return out^
```

The rules it follows:

1. **The state is a field.** Use `comptime` integers for the states, and
   write `poll` so it can fall through from one state into the next in the
   same call. Don't return just to come straight back.
2. **Each state's sub-future or resource is an `Optional` field.** Set it
   when you enter the state, `take()` its result, and set it to `None` when
   you leave, which drops it (and closes what it owns) at once.
3. **Pass a sub-future's `Poll` straight up** when it is not ready. Don't
   build a new one, because you would lose its fd or its deadline.
4. **Try, then wait.** Call the non-blocking operation (`try_read_into`,
   `try_write`, `try_accept`, `handshake_step`) and return a `Poll` only when
   it reports that it would block. In evloop, `-1` means would-block for TCP.
   TLS and `http.Conn` use `TLS_WANT_READ`/`TLS_WANT_WRITE`, and
   `conn.wait(n)` or `tls_poll(fd, n)` turns that into the right `Poll`.
5. **Read until it would block.** A TLS session holds bytes that the
   kernel no longer reports as readable. If you return
   `Poll.readable(fd)` while some remain, nothing will ever wake you.
6. **Keep partial progress in the struct:** bytes read, the write offset, the
   parser. A local variable is gone at the next poll.
7. **Never block in `poll`.** No `sleep`, no blocking syscall, no
   `block_on`. Use `Offload` (section 4) for calls that block.

## 3. Composing futures

Mojo cannot yet store a closure that captures variables (see flare's
`docs/concurrency.md`), so combinators are structs with type parameters, not
functions that take callbacks.

- **One after another:** keep the sub-futures in fields, as `ReadBanner`
  does with `Connect`.
- **A deadline:** wrap a future in `Timeout[F](f, ms)`. It keeps the inner
  future's wait and adds its own deadline with `Poll.until`. To bound only
  one step of a larger future, compute the deadline yourself and return
  `p.until(deadline)`, as `ConnectHost` does for each connection attempt.
- **Concurrently, from synchronous code:** `join_all(list)` or
  `Executor.spawn` plus `run`.
- **Concurrently, from inside a task:** `spawn(cx, f)` returns a
  `JoinHandle`. `BannerAll` shows the pattern:

  ```mojo
  def poll(mut self, mut cx: Context) raises -> Poll:
      if len(self._handles) == 0:
          for a in self._addrs:
              self._handles.append(spawn(cx, ReadBanner(a)))
      for i in range(len(self._handles)):
          if not self._handles[i].poll_join(cx):
              return Poll.woken()  # that child wakes us when it finishes
      return Poll.ready()
  ```

  For a list of futures of one type, `JoinAll[F]` already does this.
- **Keep every `JoinHandle`.** Dropping one before its task finishes aborts
  the task, so `_ = spawn(cx, f)` aborts `f` at once. Store handles in a
  field and take their results.
- **Wakers are for the same thread only.** `cx.waker()` lets another task on
  the same executor resume this one, for a queue or a pool handing out a
  connection. To be woken by another thread, have that thread write to an fd
  and wait on the fd, as `Offload` does.

## 4. Bridging to synchronous code

- **At a library's edges, call `block_on(f)`** (or `join_all`): the public
  synchronous function builds the future and runs it on a fresh executor. A
  caller that wants to keep a reactor across calls keeps an `Executor` and
  calls `ex.block_on(f)`.
- **Expose both forms.** A library offers `read_ranges(...)` for synchronous
  callers and `ReadRanges` (or `read_ranges_async(...)` returning one) for
  callers already inside a task. Write the synchronous one as `block_on` of
  the async one, never the other way round.
- **Don't call `block_on` from inside `poll`.** It works, but it blocks the
  outer executor for as long as the inner one runs. Spawn instead.
- **Blocking calls go through `Offload[J: Job]`.** Use it for
  `getaddrinfo`, sqlite, a libpq connect, a large decompression. The job runs
  on its own thread and the task waits on an fd. Each `Offload` starts a
  thread, so batch small jobs together rather than starting thousands.
- **Keep the pool.** `HttpPool` (and any pool like it) is a cheap handle, and
  copies share one pool. Keep it in a long-lived value, so its idle
  connections serve the next `block_on`.
- **The executor reports a deadlock rather than hang.** If `block_on` raises
  `evloop: deadlock`, the task returned `Poll.woken()` with nothing holding
  its waker, or returned a `Poll` with neither an fd nor a deadline by
  mistake.

## 5. Threads

Mojo does not check what may be shared between threads (it has no
`Send`/`Sync`). The rules, from flare's `docs/concurrency.md`:

- Executors, tasks, `HttpPool`, `TlsConnector` and `Waker`s belong to one
  thread.
- Move data across threads only by handing over ownership: a `Job` moved into
  `Offload`, or an `Int` address whose owner is stated. Never share a
  `String`, `List` or `ArcPointer` that both threads touch: their reference
  counts are not built for that.
- Publish with a release store and read with an acquire load
  (`Atomic[Int64]`), then signal over an fd. `Offload` and `Cancel` show
  both halves.

## 6. Declaring C functions

- **Mojo allows one signature per C symbol in a program.** If two libraries
  in one binary declare `send` differently, the binary does not build.
  Declare every symbol exactly as flare_mlake, dista and morca already do (see
  `_libc.mojo`), and add a case to `tests/test_libc_abi.mojo` for any new one.
- **Never declare `read`, `write` or `pipe`.** The standard library and morca
  declare them in ways that conflict. For a wakeup channel, use
  `_socketpair` with `_send`/`_recv`.
- **`fcntl` is variadic:** `external_call["fcntl", c_int, num_fixed_args=2]`.
  Apple arm64 passes variadic arguments differently, and only this form is
  right there.
- **Load other C libraries with `dlopen`.** Use `open_library` from
  `_dlopen.mojo` (a file the magmalake libraries that need it share, kept
  identical; copy it from sqlite.mojo) and resolve function pointers once, as
  the `tls` package does in `_openssl.mojo`. A function pointer
  is not an `external_call` declaration, so it cannot collide with anyone
  else's. Keep the `OwnedDLHandle` in the same struct as its function
  pointers, because closing the handle invalidates them.
- **C-library macros are usually functions underneath.** Look up the macro:
  most of OpenSSL's are `SSL_ctrl`/`SSL_CTX_ctrl` with a command number.
- **Keep a string alive across a C call.** `var p = s;
  f(p.as_c_string_span().ptr()); _ = p^`, so the bytes outlive the call.

## 7. Mojo 1.3 pitfalls met while building evloop

| Symptom | Cause | Fix |
|---|---|---|
| A listener refuses connections, or an `Executor` has gone when you call `take` | **Values are destroyed after their last use**, not at the end of the scope | Keep a value alive with `_ = x^` after the point where it must still exist, or keep using it. evloop keeps a finished task's output past its executor for this reason |
| `'self.x' is uninitialized at return` in `take` | `return self.x^` moves a field out of a `mut self` | `swap` the field with an empty value and return that, or use an `Optional` field and `.take()` |
| `field destroyed out of the middle of a value` | Moving a field out of a local struct | The same: `swap`, or give the type a `def into_x(deinit self)` that returns the field |
| `'Optional[Int]' does not implement '__ge__'` | `String.find` returns `Optional[Int]` | `str_index(s, sub)` from `evloop.http.message` returns -1 when there is no match |
| `aliasing values passed immutably ... constructed as a result` | `x = String(x[byte=:n])` or `x = "/" + x` | Build into a temporary first: `var t = ...; x = t^` |
| `use of invalidated interior reference` | A `mut self` method called while a pointer into `self`'s buffer is live | Make the helper a free function over the fd or value it needs (see `_drain_wake` in `reactor.mojo`) |
| State corrupted after a task spawns from its own poll | Holding `mut self` on shared state across a call that reaches it through another pointer | Don't hold a borrow across the call. Re-read through the address afterwards (see `_step` in `executor.mojo`) |
| `cannot be implicitly copied` for a handle type | Handles such as `TlsConnector` and `HttpPool` are an `ArcPointer` inside | Make them `ImplicitlyCopyable`: a copy is a reference-count increment |
| Trait or field type errors with `Optional[T]`/`List[T]` of generic `T` | Container fields need `Deinitable` | Constrain with `Deinitable & Movable` (see `Future.Output`) |

## 8. Errors

- Raise `Error` with a message that starts with the module (`evloop.http:`,
  `evloop.tls:`) and names the peer or the operation, for example
  `connect 127.0.0.1:443: Connection refused (errno 111)`.
- A protocol answer is not an error: an HTTP 503 is a response. Raise only
  when the operation itself failed.
- Retry only what is safe to repeat. `HttpCall` resends an idempotent
  request once if a reused connection died before any byte of the response
  arrived, and never otherwise.

## 9. Testing

- `pixi run test` runs every `tests/test_*.mojo` as its own process, and
  `pixi run test test_http` runs one. Use `TestSuite.discover_tests`.
- Test against local peers, never the internet: a `socketpair` for
  readiness, a `TcpListener` on port 0 with a server written as an evloop
  future in the same executor (see `ConnHandler` in `test_http.mojo`), and
  the throwaway CA in `tests/fixtures` for TLS.
- Drive the client with `ex.run_until(handle)` while a server task runs
  forever on the same executor. Dropping the server's handle at the end
  aborts it.
- Catch busy loops by counting polls: wrap a future in a counter (see
  `CountPolls` in `test_executor.mojo`) and assert it was polled only a few
  times while it waited.
- Test the failure paths: timeouts, a peer that closes early, a wrong
  certificate, a dropped future. Each one has to release its fd.
