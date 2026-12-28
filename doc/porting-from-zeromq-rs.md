# Porting from `zeromq` (zmq.rs)

For code that uses the [`zeromq`](https://crates.io/crates/zeromq) crate, 0.6
or 0.7. Both crates speak ZMTP 3.x, so you can port one side at a time.
`omq-tokio` needs Rust 1.92.

## What behaves differently

These compile and pass simple tests, then differ under load, at shutdown, or
when a peer goes away.

| Case | `zeromq` | `omq-tokio` | To keep the old behavior |
| --- | --- | --- | --- |
| Socket dropped after `send` | Accepted messages still go out while the runtime runs | Unsent messages are discarded | `Options::linger(d)`, then `close().await` |
| PUB, slow subscriber | 0.6: `send` waits. 0.7: drops after 100,000 messages | Drops after about `send_hwm` (1000) messages | `xpub_nodrop: true` to wait, or a larger `send_hwm` |
| `connect` without a listener | Waits, then `ConnectTimeout` (30 s) | Returns at once, dials in the background | `wait_connected(1, timeout)` |
| PUSH or DEALER `send` without a peer | `ReturnToSender` error | Queues if the socket connects, waits if it binds | `try_send`, or a timeout |
| Peer restarts | Only SUB and XSUB reconnect | Every connecting socket reconnects | `ReconnectPolicy::Disabled` |
| ROUTER, unknown identity | Error | Drops the message | `router_mandatory(true)`: `Error::Unroutable` |
| Peer disconnects | `recv` or `send` may fail | Never an error | See [Lost peers](#lost-peers) |

High-water marks count messages, not bytes. A receiver reads up to `recv_hwm`
(1000) messages ahead of the application; lower it if messages are large.

## API

| `zeromq` | `omq-tokio` |
| --- | --- |
| `PushSocket::new()` | `ctx.socket(SocketType::Push, Options::default())` |
| `SocketOptions::peer_identity` | `Options::identity` |
| `&mut self` methods from the `Socket*` traits | `&self` methods on `Socket`, no traits to import |
| `split()` | `socket.clone()` |
| `ZmqMessage::from(x)` | `Message::single(x)` |
| `ZmqMessage::try_from(frames)` | `Message::multipart(frames)` |
| `message.into_vec()` | `message.iter().collect::<Vec<Bytes>>()` |
| `message.get(0)`: `Option<&Bytes>` | `message.part_bytes(0)`: `Option<Bytes>` |
| `ZmqError` | `Error`; `TrySendError` for `try_send` |
| `zeromq::proxy` | `omq::proxy::proxy` |

```rust
use std::time::Duration;
use omq::{Context, Message, Options, Result, SocketType};

async fn send_one(endpoint: &str) -> Result<()> {
    let ctx = Context::new();
    let options = Options::default().linger(Duration::from_secs(5));
    let push = ctx.socket(SocketType::Push, options);
    push.connect(endpoint).await?;
    push.wait_connected(1, Duration::from_secs(30)).await?;
    push.send(Message::multipart(["topic", "body"])).await?;
    push.close().await // waits until the message is out, up to 5 s
}
```

`Context::new()` does the network work on its own thread. `Context::current()`
uses the caller's Tokio runtime, as `zeromq` does. Create one context and clone
it.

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

A peer that is back before the check goes unnoticed; compare
`ConnectionStatus::connection_id` if that matters. `monitor()` also reports
`Disconnected`, but it can miss events under load. A peer that vanishes without
closing its connection is found only with `Options::heartbeat_interval`.
