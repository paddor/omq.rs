# Architecture

OMQ sockets exchange complete messages. Applications choose a transport by URI;
the socket owns routing, connections, framing, and backpressure. This page maps
components, threads, and message paths. Protocol details live in the transport
RFCs; C and language bindings are covered in [bindings.md](bindings.md).

## Components

```mermaid
flowchart TD
    app["Rust application"] --> tokio
    capp["C application"] --> libzmq["omq-libzmq<br/>libzmq C ABI"]
    bind["Language bindings"] --> tokio
    bind --> libzmq
    libzmq --> tokio["omq-tokio<br/>sockets, routing, drivers, transports"]
    tokio --> proto["omq-proto<br/>sans-I/O codec, messages, options"]
    tokio --> shm["omq-shm<br/>Linux shared memory"]
    tokio --> rings["yring / fanring<br/>bounded queues"]
    shm --> proto
```

| Component | Responsibility |
| --- | --- |
| `omq-proto` | ZMTP codec, messages, options, mechanisms, and transforms |
| `omq-tokio` | Async and blocking sockets, routing, I/O drivers, and reconnects |
| `omq-shm` | Shared mappings, payload storage, and remote leases; isolates unsafe mapping code |
| `fanring`, `yring` | MPSC and MPMC channels, and the SPSC ring under them; also usable without OMQ |
| `omq-libzmq` | libzmq-compatible C API |
| `bindings/` | Language APIs over `omq-tokio` or `omq-libzmq` |
| `omq-bench` | Benchmark peers, result storage, and charts |

The codec owns no socket or runtime.

## Threads and runtimes

`ContextCore` owns runtime resources, socket actors, and the context's
`inproc://` namespace. `Context` handles share it.

| Construction | Runtimes | Fan-out lanes |
| --- | --- | --- |
| `Context::new()` | One `current_thread` runtime on `<name>/IO/0` for control and I/O | One |
| `ContextConfig { io_threads: N }`, N > 1 | `<name>/Ctrl` plus N `current_thread` I/O runtimes | One per I/O runtime |
| `Context::current()` | The caller's runtime; no owned threads | One |

A typical async application runs its own multi-thread Tokio runtime next to
OMQ's default context with one I/O thread:

```mermaid
flowchart LR
    subgraph app["Application runtime, multi-thread"]
        send["task calling send()"]
        recv["task calling recv()"]
    end
    subgraph io["OMQ0/IO/0, current_thread"]
        actor["socket actor<br/>peers, lifecycle"]
        drv["connection driver<br/>encode, decode, I/O"]
    end
    peer(("remote peer"))
    send -- "send pipe" --> drv
    drv -- "receive lane" --> recv
    actor -. "control" .-> drv
    drv <-- "TCP" --> peer
```

With N > 1 I/O threads, the socket actor moves to its own `OMQ0/Ctrl` thread,
and each `OMQ0/IO/i` thread runs its own drivers and fan-out lane. Application
threads enqueue and dequeue messages; encoding, compression, and wire I/O run
on the I/O runtimes. Wakeups cross runtimes through signals, so application
workers never run OMQ tasks.

The socket actor runs on the control runtime. Connection drivers, raw STREAM,
UDP/DART endpoints, and fan-out lanes are pinned to one I/O runtime for life,
assigned least-loaded at connect or accept. I/O runtimes do not steal tasks
from one another. A borrowed context runs everything on the caller's runtime.
Blocking sockets use the same backend. Owned contexts can share ingress and
egress byte buckets across network transports; IPC, inproc, and SHM bypass
them.

## Message paths

An ordinary TCP PUSH/PULL exchange:

```mermaid
flowchart LR
    send["send(Message)"] --> pipe["send pipe"]
    pipe --> enc["ConnectionDriver<br/>encode + frame"]
    enc -- TCP --> dec["ConnectionDriver<br/>read + decode"]
    dec --> lane["receive lane"]
    lane --> recv["recv() -> Message"]
```

The socket actor owns the peer table, endpoint lifecycle, identities,
subscriptions, groups, and monitor events. It does not touch every payload.
The caller enqueues an unencoded `Message`; drivers or fan-out lanes encode,
compress, and write. REP and ROUTER receives pass through the actor for route
state; other receives go straight to the socket's receive lanes.

Data and control use separate bounded queues in both directions. Handshakes and
protocol commands reach the actor through a control mailbox, so data
backpressure cannot hide connection management or shutdown. Delivery keeps
each connection's order.

A latency-profile plain-TCP peer may write once directly from the caller with
a nonblocking vectored write; the driver owns any unfinished output.

## Routing and fan-out

| Policy | Socket types | Destination |
| --- | --- | --- |
| Round-robin | PUSH, DEALER, REQ, CLIENT, SCATTER | One eligible peer |
| Fan-out | PUB, XPUB, RADIO | Matching subscribers or groups |
| Identity or reply route | ROUTER, REP, SERVER, PEER | Selected peer or saved request route |
| Exclusive | PAIR, CHANNEL | One peer |

Round-robin and exclusive peers have bounded send pipes. A connect-side pipe
belongs to its `connect()` route and exists before the peer binds, so early
sends keep their order. Each connection borrows the pipe and gives it back when
it ends, so the redial sends what is still queued; a lost connection loses only
what it took out. REQ drops a request that a ready connection may have sent. An
exclusive socket sends to its connected peer. Without one, it queues sends on
its only connect route; with several, sends wait for the first peer. A
bind-side socket without a ready pipe is mute. HWM bounds each pipe,
not total socket memory. Queue rings start small, grow toward the HWM as a
backlog builds, and keep their peak size until dropped.

A PUSH socket on one I/O thread picks one ready peer per message:

```mermaid
flowchart LR
    caller["caller thread<br/>send()"] --> rr{"round-robin"}
    subgraph io["IO/0"]
        p1["peer A send pipe"] --> d1["driver A"]
        p2["peer B send pipe"] --> d2["driver B"]
    end
    rr --> p1
    rr --> p2
```

A PUB socket with two I/O threads publishes into one ring per lane. Each lane
worker matches subscriptions, encodes, compresses, and fills the transmit
slots of the peers pinned to its thread:

```mermaid
flowchart LR
    caller["caller thread<br/>send()"]
    subgraph io1["IO/1"]
        r1["lane ring 1"] --> w1["lane worker 1<br/>match, encode, compress"] --> d1["peer slots + drivers"]
    end
    subgraph io0["IO/0"]
        r0["lane ring 0"] --> w0["lane worker 0<br/>match, encode, compress"] --> d0["peer slots + drivers"]
    end
    caller --> r0
    caller --> r1
```

The caller pushes each publication into every active lane's ring under one
lock, so lanes see publications in socket order. Each lane encodes and
compresses on its own, once per compatible codec group. Lanes share no
encoder or compression state, so they never lock each other; repeating the
compression per lane costs less than a shared encoder. A slow subscriber
cannot stop the others: fan-out drops for muted peers unless `xpub_nodrop` is
set. Lane control uses its own channel, drained every iteration. A new peer gets
only what is published after it joined its lane. When a dialed connection is
lost, the redial stays on the same IO thread and goes on in the lane's queue.

PUB and XPUB pass each peer SUBSCRIBE through `Options::subscription_admission`
before registration; rejected ones never reach XPUB receive and surface as
`SubscribeRejected` monitor events. XPUB reports a prefix's first SUBSCRIBE
and last CANCEL among its peers, unless `xpub_verbose` or `xpub_verboser` is
set; the actor decides when it stages each notification, so the reports stay
consistent in the order the application reads them. What a lost or dropped
peer still held is reported as unsubscribes. `disconnect_peer()`
closes one connection; its reconnect resubscribes through admission. The
actor publishes peer readiness, subscription, and disconnect events in step
with its routing table, so `monitor_with_subscriptions()` snapshots that
table in step with a new monitor stream.

ROUTER routes by identity, SERVER by routing ID, and REP by the saved request
route. PEER routes by identity in both directions; outbound PEER sends use
per-clone, per-destination queues. A replacement identity invalidates the old
route. A dialed connection that was replaced dials again once the replacing one
ends. When two sockets dial each other, one connection replaces the other and
drops its queued output, so only one side should dial. Received identities carry
immutable `PeerInfo` snapshots.

## Receive ownership and backpressure

PULL, GATHER, SUB, and XSUB give each connection a bounded receive lane; PEER
gives one to each peer identity. A PEER connection that another one of its
identity replaces sends nothing more, but reads on until its client has closed,
stays silent, or goes on sending for too long. The new one writes to the lane
after that. The number of such replaced connections is limited by
`peer_max_peers`; further ones wait with a completed handshake. If two sockets
connected to each other at once, the older connection ends at once, as every
replaced one does over `dart://`. What the socket had not taken in is lost then.
Receives drain lanes fairly with FIFO order per lane. Socket clones share the
drain.
PEER, PULL, and GATHER can claim a lane with `recv_with_receipt` and pause it
while the application decides; the claim belongs to one connection generation.
See the
[receive backpressure contract](../DEVELOPMENT.md#receive-lane-backpressure).

Backpressure is per lane: a full lane stops reading from its connection only,
then the transport buffers and the sender's queues fill while other peers keep
flowing. PULL and GATHER bound each lane by `recv_hwm` messages, PEER also by
bytes. No socket-wide budget couples peers, and transport buffers are outside
these budgets. A departed peer's lane stays until the application drains it;
with 1024 such lanes, a socket refuses new TCP, IPC, and other stream peers
until it reads. A binding that reads the lanes itself allows `recv_hwm` more.

Round-robin and exclusive sends wait when mute; nonblocking sends report
`Full`. REP, and ROUTER without `router_mandatory`, drop a message for a peer
whose queue is full, so one client that does not read never stops the others.
Fan-out applies its drop or block policy. Peer loss and slow consumers
never become send errors; sockets reconnect and replay subscriptions and
groups.

With `conflate`, a send pipe holds one message, which the next one replaces.
PUB, XPUB, and RADIO then use one such pipe per peer on every transport and no
lanes: the caller matches the message against each peer and replaces what its
pipe holds, whatever the topic. One lock covers a whole publication, so all
peers see the messages of all clones in the same order. The driver takes the
message once its connection has written the one before. Over UDP and DART, the
DISH filters the groups itself, so that pipe holds one message per group.

A conflating receiver keeps the latest message of each peer in one place, for
all transports, and the peers take turns. The C API and PyOMQ receive from there
as well. A relay into a queue of their own would take a message out before the
next one can replace it. Over SHM, the message is copied to the heap first,
because its sender needs the shared memory back.

Close stops new sends. Nonzero linger lets accepted output drain under one
socket-wide deadline; zero linger cancels at once. A drained stream connection
then shuts down its write side and reads until the peer closes too, within the
deadline (10 s without one): bytes the peer sends to a closed socket would
reset it and discard unsent output. A raw STREAM peer need not close, so there
the wait ends when it has been silent for 200 ms, or after 10 s. Wire completion
does not prove remote delivery. Heartbeats detect silent peers, not slow ones. A
receive-only socket keeps reading after a write fails, until its input ends.

Nobody has to empty the receive queue of a closed socket. A protocol error
that was read waits for the messages before it only while another handle goes
on receiving. Behind such a queue the driver reads a little ahead to find a
PONG, and leaves the rest with the peer. Without a PONG, it drops a peer that
takes no output for the heartbeat timeout, but at least 10 s.

With unlimited linger, heartbeats judge the peer in the same way whenever the
output of a closed socket waits: a PING cannot pass that output, and nothing else
would end the socket. Any input and any output that the peer takes restart the
time.

What a live peer sends to a closed socket is for the next socket on the
endpoint. But the peer may also close with full queues, or send before it reads.
So once a peer has taken no output for 10 s and no handle is left that could
receive, the socket drops its queues, and all its connections discard their
input. It also does so once everything is written and it waits only for its peers
to read that.

A socket whose last handle goes without a close lingers in the same way. Its
receive queues go with the handle. The C API and `pyomq.asyncio` drop their
own at once when they close. The socket's receive side closes before that, and
its connections then discard their input and go on sending. They let go of the
queues too: over SHM, an unread message holds memory that its sender needs.

## Message storage and wire work

Small bodies live inline in `Message` or `Payload`; larger bodies use shared
storage, so cloning does not copy. `PayloadPool` provides fixed storage
classes with an owned fallback, and `Options::recv_payload_pool` supplies
receive destinations. On Linux, `shm_payload_pool` backs the same pool with
sealed memfds that work over every transport. `FrameBuffer` arenas hold
headers and small bodies; large bodies go out by gather write.

LZ4 and Zstd compress complete messages before ZMTP framing and batch small
messages into bounded arenas. Dictionaries ship once per connection and
direction. Zstd drivers adapt their level to the bottleneck; fan-out lanes use
a fixed level. Wire formats: [LZ4 RFC](lz4-rfc.md), [Zstd RFC](zstd-rfc.md).

## Batching and signals

OMQ batches naturally: the application sends one message at a time, and
batches form from whatever queues up while a task is busy. Nothing waits to
fill a batch, so an idle socket sends at once and a loaded one sends in bulk.

- **Send:** callers append to a ring. `DataSignal` wakes the driver only on
  the empty-to-pending edge, so a burst of sends costs one wakeup. Queued
  small messages collect in one `FrameBuffer` arena, and the driver writes
  everything queued with one vectored write.
- **Compression:** LZ4 and Zstd pack queued small messages into one arena,
  which also improves the ratio.
- **Fan-out:** a lane worker drains its ring in batches and encodes each batch
  once per codec group.
- **Receive:** one read decodes many frames, and the driver publishes them to
  the receive lane once per batch. `recv_many_into` and `recv_batching` let
  the application take bursts too.

Messages cross threads through bounded `yring` and `fanring` rings. Each I/O
thread owns its drivers and lane outright, so I/O threads never contend with
each other. The remaining locks guard short appends: a peer's transmit slot, a
ring producer shared by socket clones, and publication across lanes. No message
is dropped under a lock that a send or receive needs, because the owner of a
payload can run code of the application then, which may use the same socket.

Every drain loop is bounded by message and byte budgets, so tasks revisit
control, shutdown, and the other I/O direction. A task blocked on a full queue
keeps its pending item; retries keep order and never decode twice.
`StateSignal` reports capacity and route changes. Signals schedule work;
queues own the messages.

## Inproc

```mermaid
flowchart LR
    s["sender thread<br/>send()"] --> route["routing"] --> q["bounded connection ring"] --> r["receiver thread<br/>recv()"]
```

Inproc moves owned messages without ZMTP or kernel I/O. The receiving socket
owns one ring per connection direction, sized from the sender's send HWM and
the receiver's receive HWM. Sends enqueue on the caller's thread; receives
drain on the receiver's thread. Direct routes never pass a message through
an I/O-thread task.

Fan-out senders match subscriptions on the calling thread and push into each
subscriber ring. Setup, subscription commands, and lifecycle run on the
context runtime. A settle mark follows the subscriber's commands, and
`connect`, `subscribe` and `join` return once the publisher's actor handled
it, so the next publication sees them. PEER and `conflate` relay through peer
tasks with separate data and control queues. The data queue of a conflating
sender holds one message, so that the others wait where they can be replaced.
Each context has its own inproc namespace.

## Other execution paths

- `omq_tokio::exclusive::Socket` is caller-driven: it owns one TCP stream
  through `&mut self` with no background task. The caller runs `maintain()`
  for reconnect and heartbeats.
- `Proxy` joins two sockets without an unbounded queue. A blocked direction
  holds one pending message while the other direction and the control socket
  keep running.
- `Socket::send_ready` and `wait_send_ready` report `try_send` admission.
  C and Python sockets use libzmq-compatible admission instead.

## Monitoring

`Socket::monitor()` streams lifecycle events through a bounded, lossy queue
(`Options::monitor_capacity`). Consumers that track the connection set use
`connections()` with `connections_generation()` and `connections_changed()`,
which never lag. `wait_connected()` gates on readiness.

## Transports

| URI family | Path |
| --- | --- |
| `tcp://`, `ipc://` | Byte streams with ZMTP framing |
| `shm://` | Unix rendezvous, shared carrier ring and payload references (Linux, all but STREAM) |
| `ws://`, `wss://` | ZWS over WebSocket, optionally TLS |
| `quic://` | ZMTP byte stream over QUIC (Quinn, TLS 1.3); listeners also accept WebTransport with `webtransport` |
| `inproc://` | Context-local message transfer without ZMTP |
| `udp://` | RADIO/DISH datagrams |
| `dart://` | Reliable ordered messages over UDP |
| `lz4+...`, `zstd+...` | Message transforms over supported carriers |

STREAM uses raw TCP without a ZMTP handshake. SHM sets up connections over
Unix sockets and moves messages through shared memory; received messages keep
their storage until released ([omq-shm](../omq-shm/README.md)). QUIC uses a
separate liveness stream so heartbeats ignore receive backpressure
([quic-rfc.md](quic-rfc.md)). Each DART endpoint task drives all its peers'
sans-I/O sessions with bounded receive credit ([dart-rfc.md](dart-rfc.md)).

`Options::ip_allowlist` admits IP peers by exact source address, once per
connection. TCP, WS, and QUIC listeners close or refuse other peers before
carrier setup, the ZMTP greeting, or a handshake slot; DART listeners ignore
their handshakes, and DISH drops their datagrams.

## Source map

| Question | Start here |
| --- | --- |
| Who owns runtimes and threads? | [context.rs](../omq-tokio/src/context.rs) |
| What does a socket call do? | [handle.rs](../omq-tokio/src/socket/handle.rs), [blocking.rs](../omq-tokio/src/blocking.rs) |
| Who manages peers and lifecycle? | [socket/actor/](../omq-tokio/src/socket/actor/) |
| Where are queues drained and bytes written? | [engine/](../omq-tokio/src/engine/) |
| How are peers selected? | [routing/](../omq-tokio/src/routing/) |
| How are receives managed? | [fanin.rs](../omq-tokio/src/socket/fanin.rs), [recv.rs](../omq-tokio/src/socket/recv.rs), [peer_recv.rs](../omq-tokio/src/socket/peer_recv.rs) |
| How are payloads stored and framed? | [message.rs](../omq-proto/src/message.rs), [frame_buffer.rs](../omq-proto/src/frame_buffer.rs) |
| Where are codec and transport rules? | [proto/connection/](../omq-proto/src/proto/connection/), [transport/](../omq-tokio/src/transport/) |
| How do I test or measure a change? | [DEVELOPMENT.md](../DEVELOPMENT.md), [RUNNING_BENCHMARKS.md](../RUNNING_BENCHMARKS.md), [perf-verification.md](perf-verification.md) |
