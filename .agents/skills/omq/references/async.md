# Async, runtimes, and lifecycle

## Choosing a context

A `Context` owns the runtime that does OMQ's network work and the
`inproc://` namespace. Create one per application and clone it; every
`Context::new()` starts its own threads.

| Constructor | Network work runs on | Use when |
| --- | --- | --- |
| `Context::new()` | One owned IO thread | Default. The application may use any async runtime, or none |
| `Context::with_config(ContextConfig { io_threads: n })` | `n` owned IO threads; each connection is pinned to the least-loaded one | Many connections or high throughput. `ContextConfig::from_env()` reads `OMQ_IO_THREADS` |
| `Context::current()` | The caller's tokio runtime; no extra threads | Embedding in a tokio application, or lowest latency on a `current_thread` runtime. Panics outside a runtime |
| `ctx.blocking_socket(type, options)` | The context's owned IO threads | Synchronous code. Panics on a `Context::current()` context |

- With owned IO threads the caller's runtime does no network work, so a
  busy application cannot stall OMQ's IO.
- With `Context::current()`, OMQ's IO shares the runtime with your tasks.
  Never block that runtime: no `std::thread::sleep`, no blocking file or
  network calls, no blocking-socket methods.
- Blocking-socket methods block the calling thread. Never call them from an
  async task; use the async socket there.
- In a plain `fn main()`, use `blocking_socket` or `Context::block_on`.
- `inproc://` endpoints live in one context's namespace. Both ends must come
  from the same `Context` or its clones.

## Sharing sockets across tasks

- Clone a socket once per task, not per message. Clones are the same socket.
- Sequential sends through one clone keep FIFO order per destination.
  Concurrent sends, or sends through different clones, have no relative
  order. Keep each ordered stream on one task.
- Several tasks may `recv` on clones of one socket; each message goes to
  exactly one of them. This is a simple worker pool.
- REQ and REP keep one request state per socket, shared by all clones. Tasks
  that interleave on one REQ socket get `Error::Protocol`. Give each task its
  own REQ, or use DEALER.

## Cancellation

- **`recv()` is cancel-safe.** A cancelled `recv` consumes nothing, so
  `tokio::time::timeout(d, socket.recv())` and `recv()` in a `select!` arm
  lose no messages.
- **`send(msg)` is not.** It takes ownership. If the future is dropped before
  OMQ admits the message, the message is gone. When another `select!` arm
  can win, keep the message yourself and use `try_send`:

```rust
use omq::{Error, Message, Socket, TrySendError};

async fn send_or_handle_commands(
    socket: &Socket,
    msg: Message,
    commands: &mut tokio::sync::mpsc::Receiver<Command>,
) -> Result<(), Error> {
    let mut pending = Some(msg); // survives when the other arm wins
    while let Some(msg) = pending.take() {
        match socket.try_send(msg) {
            Ok(()) => break,
            Err(TrySendError::Full(msg)) => pending = Some(msg),
            Err(TrySendError::Closed) => return Err(Error::Closed),
            Err(TrySendError::Error(error)) => return Err(error),
        }
        tokio::select! {
            () = socket.wait_send_ready() => {}
            Some(command) = commands.recv() => handle(command),
        }
    }
    Ok(())
}
```

- `wait_send_ready()` only reports observed space; another clone can take it
  first, so always retry `try_send` in a loop.
- Cancelling a REQ `send` leaves the socket able to send again. A REP `send`
  never waits: a reply is dropped once `send_hwm` replies wait for its client.

## Request timeouts (Lazy Pirate)

REQ waits forever for a reply that was lost while the connection stayed up.
Time out the `recv`, then close the socket and create a new one before
retrying:

```rust
let reply = loop {
    req.send(Message::single(request.clone())).await?;
    match tokio::time::timeout(Duration::from_millis(500), req.recv()).await {
        Ok(reply) => break reply?,
        Err(_elapsed) => {
            req.close().await?;
            req = ctx.socket(SocketType::Req, Options::default());
            req.connect(endpoint.clone()).await?;
        }
    }
};
```

Retries resend the request, so the server must tolerate duplicates.
DEALER/ROUTER avoids socket recreation; the application then matches
replies to requests itself, for example with a request ID part.

## Shutdown

- `socket.close().await` stops new work, drains queued sends for up to
  `Options::linger`, then stops the socket. Other clones then return
  `Error::Closed`.
- The default linger is zero: queued, unsent messages are dropped at close.
  Set `Options::linger(d)`, or `linger_forever()`, when the last messages
  must leave before exit.
- Dropping the last handle starts the same linger in the background, but
  nothing waits for it. A process that exits right after dropping sockets
  can still lose messages; call `close().await` instead.
- `close_with_linger(Some(Duration::ZERO))` drops queued sends immediately.

## Tests

- Bind to `tcp://127.0.0.1:0` and connect to the endpoint `bind` returns.
- Wait for state, never for time: `wait_connected(1, timeout)` before
  asserting on round-robin distribution, `publisher.wait_subscribed(n,
  timeout)` before publishing to new subscribers.
- Wrap every `recv` in `tokio::time::timeout` so a lost message fails the
  test instead of hanging it.
- `inproc://` is fastest for unit tests; both ends need the same `Context`.
