# Porting from `zeromq` (zmq.rs)

For code that uses the [`zeromq`](https://crates.io/crates/zeromq) crate, 0.6
or 0.7. Both crates speak ZMTP 3.x, so you can port one side at a time: OMQ
sockets talk to `zeromq` and libzmq peers.

- [Steps](#steps)
- [What behaves differently](#what-behaves-differently)
- [API](#api)
- [Example](#example)
- [Lost peers](#lost-peers)
- [Request timeouts](#request-timeouts)
- [Tests](#tests)

## Steps

1. Replace the dependency: `cargo add omq-tokio --rename omq`. It needs Rust
   1.92. TCP and IPC need no features.
2. Create one `Context` and pass it to the code that opens sockets.
3. Replace the socket types and messages with the tables under [API](#api).
4. Set a linger on every socket that sends, and close it before the process
   ends.
5. Decide for each PUB and ROUTER what a slow peer may cost: lost messages or a
   waiting sender.
6. Find code that waits for an error from `recv` or `send` to notice a lost
   peer. It needs another way: see [Lost peers](#lost-peers).
7. Remove reconnect loops and sleeps before the first send.

## What behaves differently

The compiler finds none of these. Most show only under load, at shutdown, or
when a peer goes away.

### Sending

| Case | `zeromq` | `omq-tokio` | To keep the old behavior |
| --- | --- | --- | --- |
| Socket dropped after `send` | Accepted messages still go out while the runtime runs | Unsent messages are discarded | `Options::linger(d)`, then `close().await` |
| PUB, slow subscriber | 0.6: `send` waits. 0.7: drops after 100,000 messages | Drops after about `send_hwm` (1000) messages | `xpub_nodrop: true` to wait, or a larger `send_hwm` |
| PUSH or DEALER, slow peer | 0.6: `send` waits. 0.7: waits after 100,000 messages | Waits after about `send_hwm` + `recv_hwm` (2000) messages | A larger `send_hwm` |
| ROUTER, slow peer | 0.6: `send` waits. 0.7: waits after 100,000 messages | Drops after `send_hwm` messages | `router_mandatory(true)` |
| ROUTER, unknown identity | Error | Drops the message | `router_mandatory(true)`: `Error::Unroutable` |
| PUSH or DEALER without a peer | `ReturnToSender` error | Queues if the socket connects, waits if it binds | `try_send`, or a timeout |

### Receiving

| Case | `zeromq` | `omq-tokio` | To keep the old behavior |
| --- | --- | --- | --- |
| Peer disconnects | `recv` may return an error | `recv` keeps waiting | See [Lost peers](#lost-peers) |
| REQ, server gone | `recv` returns an error | `recv` keeps waiting | See [Request timeouts](#request-timeouts) |
| Messages read ahead | Few, limited by socket buffers | Up to `recv_hwm` (1000) per peer | A lower `recv_hwm` |
| More than 1024 parts | Accepted | Closes the connection | `max_message_parts(None)` |

High-water marks count messages, not bytes. With large messages, lower them.

### Connecting

| Case | `zeromq` | `omq-tokio` | To keep the old behavior |
| --- | --- | --- | --- |
| `connect` without a listener | Waits, then `ConnectTimeout` (30 s) | Returns at once, dials in the background | `wait_connected(1, timeout)` |
| Peer restarts | Only SUB and XSUB reconnect | Every connecting socket reconnects | `ReconnectPolicy::Disabled` |
| Messages left from a peer that restarted | Come before those of its new connection | May mix with them, as each connection keeps only its own order | One socket per connection, with `ReconnectPolicy::Disabled` |

## API

### Sockets

| `zeromq` | `omq-tokio` |
| --- | --- |
| `PushSocket::new()` | `ctx.socket(SocketType::Push, Options::default())` |
| `PushSocket::with_options(options)` | `ctx.socket(SocketType::Push, options)` |
| `use zeromq::{Socket, SocketSend, SocketRecv}` | No traits; all methods are on `Socket` |
| `&mut self` methods | `&self` methods |
| `split()`, or an `Arc<Mutex<_>>` around the socket | `socket.clone()`, one per task |
| `bind` returns `Endpoint` | The same, with the real port for `:0` |
| `bind_listener` | The same, also with abstract Unix sockets. The socket file stays on close |
| `unbind(endpoint)` | `unbind(endpoint)`; also `disconnect(endpoint)` |
| `close()` returns `Vec<ZmqError>` | `close()` returns `Result<()>` |
| `subscribe(&str)` | `subscribe(prefix)`, any bytes |
| `zeromq::proxy(a, b, capture)` | `omq::proxy::proxy(a, b, capture)` |

A socket runs where its context runs:

| Context | Network work runs on |
| --- | --- |
| `Context::new()` | One thread of its own. The application may use any async runtime, so this also replaces the `async-std-runtime` and `async-dispatcher-runtime` features |
| `Context::current()` | The caller's Tokio runtime, as with `zeromq` |

### Messages

| `zeromq` | `omq-tokio` |
| --- | --- |
| `ZmqMessage::from(x)` | `Message::single(x)` |
| `ZmqMessage::try_from(frames)` | `Message::multipart(frames)` |
| `push_back`, `push_front`, `prepend` | Build the message with all its parts |
| `message.into_vec()` | `message.iter().collect::<Vec<Bytes>>()` |
| `message.get(0)`: `Option<&Bytes>` | `message.part_bytes(0)`: `Option<Bytes>`, or `message.get(0)`: `Option<&[u8]>` |
| `message.pop_front()` | `message.pop_front()` |
| `String::try_from(message)` | `std::str::from_utf8(&message[0])` |

Parts and prefixes are `Into<Bytes>`. For a `&str` that is not `'static`, pass
`text.to_owned()`.

### Options

| `SocketOptions` | `Options` |
| --- | --- |
| `peer_identity` | `identity` |
| `connect_timeout` | None; use `wait_connected(1, timeout)` |
| `read_buffer` | None |
| Fixed queue sizes (0.7: 100,000 messages) | `send_hwm`, `recv_hwm` |
| Fixed reconnect intervals | `reconnect(ReconnectPolicy::..)` |
| None | `linger`, `heartbeat_interval`, `max_message_size`, `handshake_timeout` |

### Errors

| `ZmqError` | `omq-tokio` |
| --- | --- |
| `ReturnToSender`, no peer | `TrySendError::Full(message)` from `try_send`; `send` waits |
| `ReturnToSender`, REQ or REP out of turn | `Error::Protocol` |
| `Other("Destination client not found by identity")` | `Error::Unroutable`, with `router_mandatory` |
| `ConnectTimeout` | `Error::Timeout` from `wait_connected` |
| `NoSuchBind` | `Error::Unroutable` from `unbind` |
| `Endpoint` | `Error::InvalidEndpoint`, `Error::UnsupportedScheme` |
| `Network` | `Error::Io` |
| `NoMessage` | None; `recv` waits |

After `close()`, the other clones of the socket get `Error::Closed`.

### Monitor events

`monitor()` returns a stream; read it with `recv().await`. Several monitors can
run at once.

| `SocketEvent` | `MonitorEvent` |
| --- | --- |
| `Connected`, `Accepted` | `HandshakeSucceeded` |
| `Disconnected` | `Disconnected` |
| `Listening` | `Listening` |
| `AcceptFailed` | `AcceptFailed`, `HandshakeFailed` |

OMQ also has `Connected` and `Accepted`, but sends them before the handshake.

## Example

With `zeromq`:

```rust,ignore
use zeromq::{PushSocket, Socket, SocketSend, ZmqMessage, ZmqResult};

async fn send_one(endpoint: &str) -> ZmqResult<()> {
    let mut push = PushSocket::new();
    push.connect(endpoint).await?;
    let mut message = ZmqMessage::from("topic");
    message.push_back("body".into());
    push.send(message).await
}
```

With `omq-tokio`:

```rust
use std::time::Duration;
use omq::{Context, Message, Options, Result, SocketType};

async fn send_one(ctx: &Context, endpoint: &str) -> Result<()> {
    let options = Options::default().linger(Duration::from_secs(5));
    let push = ctx.socket(SocketType::Push, options);
    push.connect(endpoint).await?;
    push.wait_connected(1, Duration::from_secs(30)).await?;
    push.send(Message::multipart(["topic", "body"])).await?;
    push.close().await // waits until the message is out, up to 5 s
}
```

`wait_connected` only keeps the old error for a missing peer. Without it, the
message waits in the queue until the peer is there.

## Lost peers

Code that ends when `recv` or `send` fails after a disconnect now waits
forever. Watch the connections instead:

```rust
use omq::{Result, Socket};

/// Returns once no peer is connected. Call it after `wait_connected`.
async fn peers_gone(socket: &Socket) -> Result<()> {
    loop {
        let seen = socket.connections_generation();
        if socket.connections().await?.is_empty() {
            return Ok(());
        }
        socket.connections_changed(seen).await?;
    }
}
```

- In a `select!` loop, create this future once, before the loop. A new one per
  message starts over each time.
- A peer that is back before the check goes unnoticed. Compare
  `ConnectionStatus::connection_id` if that matters.
- `monitor()` also reports `Disconnected`, but it can miss events under load.
- A peer that vanishes without closing its connection is found only with
  `Options::heartbeat_interval`.

## Request timeouts

A REQ whose server went away waits for the reply. Limit the wait, then replace
the socket, since a REQ cannot send again before it got its reply:

```rust
use std::time::Duration;
use omq::{Context, Message, Options, Result, SocketType};

async fn request(ctx: &Context, endpoint: &str, body: &str) -> Result<Message> {
    loop {
        let req = ctx.socket(SocketType::Req, Options::default());
        req.connect(endpoint).await?;
        req.send(Message::single(body.to_owned())).await?;
        match tokio::time::timeout(Duration::from_secs(2), req.recv()).await {
            Ok(reply) => return reply,
            Err(_elapsed) => req.close().await?,
        }
    }
}
```

The server can get a request twice. DEALER needs no new socket, but the
application then matches replies to requests.

## Tests

- Bind to `tcp://127.0.0.1:0` and connect to the endpoint that `bind` returns.
- `connect` returns before the peer is there. Replace sleeps with
  `wait_connected(1, timeout)`, and with `wait_subscribed(1, timeout)` on a PUB.
- `inproc://name` needs no ports. Both sockets need the same `Context`.
- Put a timeout around `recv`, as a lost message no longer ends in an error.

See also [GETTING_STARTED.md](../GETTING_STARTED.md) and
[semantics.md](libzmq/semantics.md) for sends without a peer, linger, and
high-water marks.
