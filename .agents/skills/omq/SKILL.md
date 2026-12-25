---
name: omq
description: "Use when writing, reviewing, or debugging Rust code that uses OMQ (the `omq-tokio` crate, usually renamed to `omq`), a ZeroMQ-compatible messaging library: socket types, bind/connect, send/recv, contexts and tokio runtimes, HWM and backpressure, missing or lost messages, hangs, reconnects, and ZeroMQ Guide patterns. Also use before blaming connection order, peers, or timing for an OMQ failure, and before changing socket behavior inside the OMQ repository."
---

# OMQ

OMQ implements ZeroMQ (ZMTP 3.x) in Rust and interoperates with libzmq
peers. Add it with `cargo add omq-tokio --rename omq`.

A socket is a queue of complete messages with a routing pattern attached,
not a TCP connection. Pick a socket type, `bind` or `connect` endpoints, then
`send` and `recv`. OMQ handles connections, reconnects, framing, and
backpressure in the background.

```rust
use omq::{Context, Message, Options, Result, SocketType};

#[tokio::main]
async fn main() -> Result<()> {
    let ctx = Context::new(); // owns one background IO thread

    let pull = ctx.socket(SocketType::Pull, Options::default());
    let endpoint = pull.bind("tcp://127.0.0.1:0").await?; // the real port

    let push = ctx.socket(SocketType::Push, Options::default());
    push.connect(endpoint).await?;
    push.send(Message::single("hello")).await?;

    assert_eq!(&pull.recv().await?[0], b"hello");
    Ok(())
}
```

## Fundamentals

These hold for every socket type and transport. Check every design and every
diagnosis against them first.

- **Connection order never matters.** Either side may bind. `connect()`
  before the peer binds succeeds and retries in the background. Never blame
  or "fix" bind/connect order.
- **Peers never cause errors.** Disconnects, restarts, and slow peers never
  make `send` or `recv` fail. Errors mean misuse (a protocol violation, such
  as REQ sending twice) or a closed socket.
- **Sockets self-heal.** Connect-side sockets reconnect on their own (every
  100 ms by default; `ReconnectPolicy::Exponential` backs off) and replay
  subscriptions. Applications never manage connections or reconnect by
  hand.
- **Messages are atomic.** A message has one or more parts and arrives
  whole or not at all.
- **HWM is backpressure, not an error.** `send_hwm` and `recv_hwm` (default
  1000 messages per peer) bound the queues. Round-robin and exclusive
  sockets block when full (`try_send` returns `Full`). PUB, XPUB, and RADIO
  drop for that subscriber instead.
- **Fairness.** Sends round-robin across ready peers; receives fair-queue
  across connections. Fast peers never starve slow ones, and slow peers
  never block fast ones.
- **Heartbeats detect dead peers, not slow ones.** They are off by default
  (`Options::heartbeat_interval`). They never relieve a slow consumer.
- **`send` returning `Ok` means queued, not delivered.** There is no
  delivery receipt. Acknowledge in the application protocol when it matters.
- **One socket, many endpoints.** A socket can bind and connect several
  endpoints over several transports at once.
- **Sockets are shared by cloning.** `Socket` is `Clone + Send`; clones are
  the same socket. Concurrent `recv` calls deliver each message to exactly
  one caller.

## Socket types

Socket types come in compatible pairs; the handshake rejects other
combinations, so a wrong pair never connects.

| Pattern | Pair | Behavior |
| --- | --- | --- |
| Pipeline | PUSH -> PULL | One message goes to one peer, round-robin |
| Pipeline, single-part | SCATTER -> GATHER | Like PUSH/PULL, one part per message |
| Publish/subscribe | PUB -> SUB | Every SUB whose prefix matches the first part gets a copy |
| Raw pub/sub | XPUB <-> XSUB | Subscriptions surface as messages; for proxies |
| Groups | RADIO -> DISH | Exact groups (`send_group`, `join`/`leave`); also over UDP |
| Request/reply | REQ <-> REP | Strict send/recv alternation; REP answers the asker |
| Async request/reply | DEALER <-> ROUTER | No alternation; ROUTER sees `[identity, ...body]` and routes by the first part |
| Client/server | CLIENT <-> SERVER | Single-part DEALER/ROUTER; SERVER replies via `Message::with_routing_id` |
| Exclusive | PAIR <-> PAIR, CHANNEL <-> CHANNEL | Exactly one peer; CHANNEL is single-part |
| Peer-to-peer | PEER <-> PEER | Many peers, identity routing both ways |
| Raw TCP | STREAM | Non-ZMQ TCP clients; the identity part selects the peer |

## Where messages legitimately go missing

Check these before suspecting OMQ.

1. **Linger is zero by default.** `close()` or dropping the last handle
   discards queued, unsent messages. A process that sends and then exits
   must set `Options::default().linger(Duration::from_secs(5))` and
   `close().await`, or wait for an application-level ack.
2. **PUB keeps no history.** A SUB that connects or subscribes after a
   publish never sees it (the slow-joiner effect). Tests wait with
   `publisher.wait_subscribed(n, timeout)`. Production designs tolerate it,
   for example with a snapshot plus updates (Zguide Clone pattern).
3. **Fan-out drops at full subscribers.** PUB, XPUB, and RADIO drop for a
   subscriber whose queue is full. With
   `Options { xpub_nodrop: true, ..Options::default() }`, `try_send`
   returns `Full` instead.
4. **SUB filters everything until it subscribes.** Call
   `subscribe(prefix)`; `""` matches all. The prefix matches the leading
   bytes of the first part.
5. **ROUTER drops sends to unknown identities** unless
   `Options::router_mandatory(true)` turns them into errors.
6. **Drop policies drop by design:** `OnMute::DropNewest`,
   `OnMute::DropOldest`, and `conflate` (last message per peer only, not per
   topic).
7. **A cancelled `send` future drops its message.** `send` takes ownership;
   if `select!` or `timeout` cancels it before admission, the message is
   gone. See [references/async.md](references/async.md).

## Debugging checklist

- Never add sleeps or reorder bind/connect to fix a race. Wait on state:
  `wait_connected(n, timeout)` for handshaken peers, `wait_subscribed` on
  PUB/XPUB, `connections_changed(seen)` for peer set changes.
- **`send` hangs:** a bound PUSH, DEALER, REQ, CLIENT, or SCATTER with no
  ready peer waits for one (connect-side sockets queue up to `send_hwm`
  instead), or the receiver is slow or not receiving and HWM is full.
- **`recv` hangs:** SUB without a subscription; mismatched socket pair;
  `inproc://` endpoints on different `Context`s; REQ waiting for a reply
  that was lost (Lazy Pirate: time out, `close()`, create a new socket).
- **`Error::Protocol`:** socket misuse, such as REQ sending twice, REP
  sending without a request, multipart on a single-part type, or
  `send_group` on a non-RADIO socket.
- **`Error::Closed`:** this socket was closed, possibly through another
  clone.
- `monitor()` is lossy under load and is for diagnostics only. Never drive
  application logic from it; use `connections()` and
  `connections_changed()`.

## References

- [references/async.md](references/async.md): contexts and runtimes, the
  blocking API, sharing sockets across tasks, cancellation, shutdown, tests.
- [references/patterns.md](references/patterns.md): choosing sockets for a
  pattern, reliability patterns, proxies, and the ported Zguide examples.
- [references/options.md](references/options.md): transports, Cargo
  features, important options and their defaults, security, compression.
- [GETTING_STARTED.md](https://github.com/paddor/omq.rs/blob/main/GETTING_STARTED.md)
  and [doc/libzmq/semantics.md](https://github.com/paddor/omq.rs/blob/main/doc/libzmq/semantics.md)
  in the OMQ repository.
