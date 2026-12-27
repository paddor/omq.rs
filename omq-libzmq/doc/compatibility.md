# omq-libzmq Compatibility

`omq-libzmq` ships a libzmq 4.3.6-compatible `zmq.h` and exports every C
symbol declared there. `tests/abi_matrix.rs` enforces that the header, Rust
exports, and tracked socket option matrix stay in sync. Compatibility means
ABI and common behavior; it does not claim identical implementation details,
performance, or support for every draft/platform feature.

## Supported Surface

- Core context, socket, bind/connect, send/recv, message, proxy, poll, poller,
  timer, atomic counter, stopwatch, thread helper, Curve/Z85, and monitor v1
  APIs are exported.
- Transports: `inproc://`, `tcp://`, `ipc://`, `ws://`, and `wss://`.
  The optional `quic` feature adds `quic://` for native OMQ peers.
- Security mechanisms: NULL, PLAIN, CURVE. GSSAPI option constants exist for
  ABI compatibility. Setting one fails with `EINVAL`, as in a libzmq without
  GSSAPI.
- Socket types: PAIR, PUB/SUB, REQ/REP, DEALER/ROUTER, PULL/PUSH, XPUB/XSUB,
  STREAM, SERVER/CLIENT, RADIO/DISH, GATHER/SCATTER, PEER, CHANNEL.
- C++ users should use upstream cppzmq directly. The staged compat package
  provides `libzmq` pkg-config and CMake aliases.

## Unsupported Or Partial APIs

- `ZMQ_DGRAM` is declared for header compatibility but `zmq_socket()` rejects it
  with `EINVAL`.
- `zmq_connect_peer()` is a stub: it returns zero for the historical ABI
  shape but sets `errno` to `ENOTSUP`. `zmq_disconnect_peer()` works on SERVER
  sockets only; on others it returns `-1` with `ENOTSUP`.
- A `ZMQ_PEER` socket names its peers in a first message frame, like a ROUTER.
  It ignores `zmq_msg_set_routing_id()` and drops a message without that frame.
- `ZMQ_STREAM` works over `tcp://` only. On any other transport `zmq_bind()` and
  `zmq_connect()` fail with `ENOCOMPATPROTO`.
- `zmq_socket_monitor_versioned()` supports monitor version 1 only. Monitor v2
  and `ZMQ_EVENT_PIPES_STATS` are not implemented.
- `zmq_socket_monitor_pipes_stats()` and `zmq_socket_get_peer_state()` return
  `ENOTSUP`.
- `zmq_recviov()` returns `ENOTSUP`. `zmq_sendiov()` with `ZMQ_SNDMORE` sends all
  buffers as one message or none of them; libzmq can leave a part of the message
  staged.
- `zmq_ppoll()` delegates to `zmq_poll()` only when `sigmask` is null. A
  non-null signal mask returns `ENOTSUP`.
- `zmq_msg_get()` with `ZMQ_SRCFD` returns -1 with `EINVAL`.
- `zmq_poller_fd()` returns `EINVAL`; the poller is implemented over
  `zmq_poll()` and has no native fd.
- SCTP, VMCI, NORM, PGM/EPGM, and DGRAM transports are not implemented.
- `zmq_connect()` takes no source address: `tcp://source:port;target:port`
  returns `-1` with `EINVAL`.
- `zmq_bind()` takes no name of a network interface: `tcp://eth0:5555` returns
  `-1` with `ENODEV`. Bind the address of the interface or `*`.
- `inproc://` has no security. A socket with PLAIN, CURVE or a `ZMQ_ZAP_DOMAIN`
  gets `EINVAL` from `zmq_bind()` and `zmq_connect()` there; libzmq ignores these
  options over inproc. Use another socket for it.
- The ZAP handler at `inproc://zeromq.zap.01` has to be a REP or a ROUTER. Its own
  security options have no effect there, only on its other endpoints.
- Over inproc, only sockets of matching types connect, as over the network. In
  libzmq a `ZMQ_PAIR` can send to a `ZMQ_PULL` there. Here the calls succeed, but
  no message arrives.
- `zmq_disconnect()` does not discard what the socket has received already. libzmq
  does. The messages stay readable, whole and in order.
- A `ZMQ_ROUTER`, `ZMQ_DISH`, `ZMQ_XPUB` or `ZMQ_CLIENT` takes messages from the
  network in the order in which they came. libzmq takes one message from each
  peer in turn, as OMQ does for the other types.
- Over inproc, a message can arrive a moment after `zmq_send()` has returned: at
  a `ZMQ_ROUTER`, `ZMQ_DISH` or `ZMQ_XPUB`, and with `ZMQ_CONFLATE`. In libzmq it
  is there at once. Give the receive or `zmq_poll()` a timeout.

## Forked Processes

A forked child may close the sockets and the context of its parent and then use a
context of its own. `zmq_close()` and `zmq_ctx_term()` return 0 at once there and
leave the parent's sockets alone. In libzmq `zmq_ctx_term()` returns -1 with
`EINTR`. Do nothing else with these sockets in the child. Calls such as
`zmq_unbind()` and a blocking `zmq_recv()` fail there with `ETERM`, in libzmq
with `EINTR`.

## Behavior That Differs

- `zmq_disconnect()` drops messages that `zmq_send()` accepted for the endpoint
  and that have not left yet. libzmq still delivers them, for as long as
  `ZMQ_LINGER` allows. Close the socket instead if they matter: `zmq_close()`
  delivers what is queued.
- `zmq_unbind()` only stops new connections. Those that the endpoint accepted
  stay and go on to get messages; libzmq ends them.
- A `ZMQ_RADIO` refuses a message without a group with `EPROTONOSUPPORT`. libzmq
  takes it, but it reaches nobody.
- `zmq_unbind()` takes the address as `zmq_bind()` got it, such as
  `tcp://*:5555`, as well as the one of `ZMQ_LAST_ENDPOINT`. libzmq knows only
  the latter.
- PUSH, DEALER, REQ, CLIENT and SCATTER send to their peers in turn, but in a
  random order. In libzmq it is the one in which they connected.
- A REQ whose peer is lost before the reply may send its next request. In libzmq
  it can fail with `EFSM` until the socket is closed.
- With a `ZMQ_RECONNECT_IVL` of -1, OMQ gives up on an endpoint that it cannot
  reach, and sends find no peer (`EAGAIN`). libzmq queues messages that never
  leave.
- An inproc socket that connected keeps its endpoint. When the bound socket is
  closed and another one binds the name, it connects to that, as over `tcp://`.
  libzmq forgets the endpoint.
- A SERVER that connects gives its CLIENT a new routing ID after each reconnect.
  Until then a send with the old one fails with `EHOSTUNREACH`; libzmq keeps the
  ID and queues the message.
- An XPUB that connects reports the unsubscriptions of a peer that it lost, as
  one that binds does. In libzmq it keeps quiet about them.
- `ZMQ_PROBE_ROUTER` sends its empty message after each reconnect, too. libzmq
  sends it once for each `zmq_connect()`.
- NULL and CURVE servers with a `ZMQ_ZAP_DOMAIN` let nobody in while no ZAP
  handler is bound, and clients keep trying. libzmq needs
  `ZMQ_ZAP_ENFORCE_DOMAIN` for that and lets everybody in without it.
- `ZMQ_HEARTBEAT_IVL` sends nothing to peers that greet with ZMTP 3.0, such as
  older versions of libzmq. ZMTP 3.0 has no PING. A PING with a context longer
  than 16 bytes ends the connection; libzmq cuts the context.
- `ZMQ_HANDSHAKE_IVL` defaults to 10 seconds, not 30. 0 sets that default too,
  where libzmq waits without a limit.

## Monitor Events

`ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL` always has the value
`ZMQ_PROTOCOL_ERROR_ZMTP_UNSPECIFIED`. A ZAP handler that is missing, closes or
sends a malformed reply counts as status 300, so it is reported as
`ZMQ_EVENT_HANDSHAKE_FAILED_AUTH`. Events that carry a file descriptor in libzmq
have the value 0. Inproc connections are reported too, except those of the ZAP
handler.

## Message Metadata

`zmq_msg_gets()` knows the properties of a peer only on sockets that use ZAP, and
only of peers that connect after the first bind with it. For others it returns
`NULL` with `EINVAL` for every name. libzmq also knows `Socket-Type`, `Identity`
and `Peer-Address` there, except over inproc, and `Peer-Address` for `ZMQ_STREAM`.

## Option Behavior

Socket options fall into three groups:

- Functional round-trip options, such as HWM, timeouts, linger, identity,
  reconnect, heartbeats, TCP keepalive, buffers, IPv6, PLAIN/CURVE/ZAP, and WSS
  TLS options.
- State options, such as `ZMQ_TYPE`, `ZMQ_EVENTS`, `ZMQ_FD`, `ZMQ_RCVMORE`,
  `ZMQ_LAST_ENDPOINT`, and `ZMQ_MECHANISM`.
- Compatibility defaults/no-ops for legacy or transport-specific options that
  do not map to omq-tokio behavior, such as VMCI, NORM, multicast tuning,
  batch sizes, and busy-poll.

`zmq_setsockopt()` fails with `EINVAL` for the values and socket types that
libzmq refuses. It also fails for what OMQ does not have:

- `ZMQ_SOCKS_PROXY` for every proxy, as OMQ would connect directly.
- `ZMQ_ROUTER_RAW` for every value but 0. Use a `ZMQ_STREAM` socket.
- `ZMQ_METADATA`, as OMQ sends a peer no properties of the application.

Options can change after the first bind or connect, as in libzmq.
`ZMQ_SNDTIMEO`, `ZMQ_RCVTIMEO`, `ZMQ_LINGER`, `ZMQ_ROUTER_MANDATORY`,
`ZMQ_ROUTER_HANDOVER`, `ZMQ_PROBE_ROUTER`, the `ZMQ_XPUB` options and the two
`ZMQ_REQ` options apply at once. Each bind and connect takes the others as they
are at that time, and keeps them for its reconnects. That includes the security
options, so each endpoint can have its own mechanism. These differ:

- `ZMQ_SNDHWM` and `ZMQ_RCVHWM` change no existing connection, as they do in
  libzmq. The subscribers of a PUB, XPUB or RADIO also share one queue, and so
  do the messages that a ROUTER, or a socket with several peers, receives. These
  keep the size that they got with the first bind, connect, send or receive.
- `ZMQ_CONFLATE`, `OMQ_ON_MUTE` and `OMQ_WORKLOAD_PROFILE` cannot change after
  the first bind, connect, send or receive: a new value fails with `EBUSY`. In
  libzmq `ZMQ_CONFLATE` holds for the endpoints that follow.
- The OMQ limits for parts, subscriptions and peers, the allowed origins and the
  QUIC options fail with `EBUSY` from then on.

These options are accepted without an error and have no effect:

- Subscriptions: `ZMQ_ONLY_FIRST_SUBSCRIBE` (always on). A subscription behind
  another part of the same message is data.
- Network and scheduling: `ZMQ_AFFINITY`, `ZMQ_TOS`, `ZMQ_PRIORITY`,
  `ZMQ_USE_FD`, `ZMQ_BUSY_POLL`, `ZMQ_IN_BATCH_SIZE`, `ZMQ_OUT_BATCH_SIZE`,
  `ZMQ_LOOPBACK_FASTPATH`, `ZMQ_RATE`, `ZMQ_RECOVERY_IVL`, and all
  `ZMQ_MULTICAST_*`, `ZMQ_VMCI_*` and `ZMQ_NORM_*` options.

`ZMQ_TOPICS_COUNT` of a PUB or XPUB goes down when a subscriber is lost. libzmq
goes on counting the topics of that peer.

A SUB of OMQ does not filter what it receives; the publisher does. So
`ZMQ_INVERT_MATCHING` counts on the publisher, and is without effect on the SUB,
where libzmq needs it too. A publisher sends `ZMQ_XPUB_WELCOME_MSG` to a SUB with
its first subscription that matches it, also when that comes long after the
connection. From a libzmq publisher a SUB gets it without a subscription. A
publisher that connects sends it again after each reconnect, which libzmq does
only with `ZMQ_IMMEDIATE`.

`zmq_connect()` fails with `EINVAL` if another peer has the ID of
`ZMQ_CONNECT_ROUTING_ID`, where libzmq aborts the process. No other peer can take
that ID later. The ID also counts with `ZMQ_IMMEDIATE`; libzmq ignores it then.

A ROUTER that connects keeps the ID of its peer, and what it sends there, while the
connection is lost, as in libzmq. If a peer with another ID answers at the
endpoint later, messages come with that one; libzmq stays with the first. A peer
that connects to the ROUTER itself in the meantime takes its ID along, and what
waited for it is lost; libzmq refuses that peer.

The hiccup and the disconnect message arrive behind the messages of the lost
connection. If the receive queue is full, a lost connection is dialed again only
when there is space for the hiccup message.

`ZMQ_SNDHWM` and `ZMQ_RCVHWM` count messages. libzmq reads 0 as no limit; OMQ
bounds every queue, so 0 sets the largest bound, 1,048,576 messages. Queues grow
with the backlog, not up front. The option reads back as 0.

`ZMQ_MAXMSGSIZE` limits the bytes of each frame, and has no effect over inproc, as
in libzmq. On the compressed transports, such as `lz4+tcp://`, it limits the
whole decompressed message, and each frame counts for some bytes more.

An inproc pipe holds the sender's `ZMQ_SNDHWM` plus the receiver's `ZMQ_RCVHWM`,
rounded up to a power of two. DEALER to ROUTER can hold more.

`ZMQ_ROUTER_HANDOVER` is 1 unless a program sets it to 0; libzmq's default is 0.
A new peer with the routing ID of a connected one then takes the ID over, if
both have the same credentials, and the older connection ends. That connection
reconnects and takes the ID back, so two running peers with one routing ID lose
messages. With 0, ROUTER refuses the new peer.

`ZMQ_TCP_ACCEPT_FILTER` works on `tcp://` and its compressed forms, and
`ZMQ_IPC_FILTER_UID`, `ZMQ_IPC_FILTER_GID` and, on Linux, `ZMQ_IPC_FILTER_PID` on
`ipc://`. A `ws://` listener admits every address, as in libzmq. With `ZMQ_IPV6`,
the prefix length of an IPv4 network counts from the start of its form in IPv6,
also as in libzmq: `10.0.0.0/8` admits every IPv4 peer there, write
`10.0.0.0/104`. Addresses with a zone, such as `fe80::1%eth0`, fail with
`EINVAL`.

`ZMQ_BINDTODEVICE` works on Linux for `tcp://`, `ws://` and `udp://`. Elsewhere it
fails with `EINVAL`, and `quic://` endpoints refuse to bind or connect with it.
Over `udp://`, `zmq_bind()` and `zmq_connect()` fail with `ENODEV` for an unknown
interface; in libzmq they return 0, and no message arrives.

`ZMQ_BACKLOG` sets the listen backlog of TCP, WebSocket and IPC listeners. It
defaults to 1024, not libzmq's 100.

`OMQ_ARENA_THRESHOLD` is an OMQ extension. It sets the outbound frame arena
threshold for later binds and connects; `-1` restores the 4 KiB native default.

`OMQ_MAX_MESSAGE_PARTS` (default 65,536) and `OMQ_MAX_PEER_SUBSCRIPTIONS`
(default 1,048,576) are OMQ extensions. They bound the parts of one received
message and the prefixes or groups one peer may hold; `-1` removes the limit.
Set them before first bind/connect; later changes fail with `EBUSY`.

`OMQ_CONNECT_RESOLVE` is an OMQ extension. With 1, `zmq_connect` waits for the
first lookup of a `tcp://` host name and fails with `EIO` if it finds nothing.
With 0 (default) this is no error, as in libzmq: the lookup is repeated.

`ZMQ_RECONNECT_STOP` is stored and returned. Both the connection-refused and
handshake-failed bits stop automatic retries until an explicit reconnect.

`ZMQ_THREAD_SAFE` returns 1 for CLIENT, SERVER, RADIO, DISH, GATHER, SCATTER,
PEER and CHANNEL. As in libzmq, several threads may use such a socket at once. Each
of them sends and receives whole PEER messages. When one calls `zmq_close()`, the
calls of the others end with `ENOTSOCK`; in libzmq they can wait for ever.
`ZMQ_FD` also works for these types, where libzmq returns `EINVAL`.

Any other socket is for one application thread at a time. It may pass the socket
to another thread with a full fence, such as the one of a mutex or a thread
start.

Unnamed contexts use background thread names such as `OMQ0/IO/0`. Contexts
configured with more than one IO thread also have an `OMQ0/Ctrl` thread.
`ZMQ_THREAD_NAME_PREFIX` replaces the generated `OMQ0` context name and must be
set before creating a socket. Later changes of it and of `ZMQ_IO_THREADS` have
no effect, as in libzmq.

The other options for the threads of a context are not supported.
`ZMQ_THREAD_SCHED_POLICY`, `ZMQ_THREAD_AFFINITY_CPU_ADD` and
`ZMQ_THREAD_AFFINITY_CPU_REMOVE` fail with `EINVAL`. `ZMQ_THREAD_PRIORITY` is
accepted without an effect. The threads start at the first bind, connect, send
or receive of a socket and inherit the CPU affinity and scheduling policy of the
calling thread.

### QUIC options

Build with the `quic` feature and check availability with `zmq_has("quic")`.
The following OMQ extensions work through `zmq_setsockopt()` and
`zmq_getsockopt()`:

| Option | Type | Purpose |
| --- | --- | --- |
| `OMQ_QUIC_CERT_PEM` | PEM bytes | Listener certificate chain |
| `OMQ_QUIC_KEY_PEM` | PEM bytes | Listener private key |
| `OMQ_QUIC_TRUST_PEM` | PEM bytes | Connector trust anchors |
| `OMQ_QUIC_TRUST_SYSTEM` | `int32_t` | Use system roots; default 1 |
| `OMQ_QUIC_SERVER_NAME` | String bytes | Override the verified server name |
| `OMQ_QUIC_STREAM_WINDOW` | `int32_t` | Receive window in bytes; 16 KiB to 256 MiB, default 1 MiB |
| `OMQ_QUIC_MAX_READY_PEERS` | `int32_t` | Ready QUIC peer limit per socket; positive, default 1024 |

Set these options before the backend socket is materialized by bind,
connect, or other I/O. Later changes fail with `EBUSY`; builds without
`quic` reject these options with `EINVAL`. Server certificate verification
is always enabled. See [quic-rfc.md](../../doc/quic-rfc.md) for TLS,
liveness, and endpoint behavior.

## OMQ extension API

`libomq_zmq.so` also exports a small `omq_*` extension surface. These symbols
are not part of upstream libzmq and are not covered by the compatibility
promise:

- `omq_ctx_share_key()` / `omq_ctx_from_share_key()` share an OMQ context
  between compatible binding instances, with its inproc names and ZAP handler;
- `omq_socket_send_async()` submits an atomically encoded multipart message to
  the OMQ Tokio runtime and invokes a caller-supplied C callback on completion;
- `omq_async_task_cancel()` requests cancellation of that task;
- `omq_async_task_free()` releases the returned task handle after completion.
- `omq_socket_set_plain_server_credentials()` configures a copied, fixed PLAIN
  username/password allowlist before bind/connect. Each field is limited to
  255 ASCII VCHAR bytes. An empty allowlist denies every client.
- `omq_socket_set_ready_callback()` is the push form of `ZMQ_FD`, for event
  loops that cannot wait on a descriptor. Registering and each `ZMQ_EVENTS`
  read arm it; it then runs once, on any thread, when `ZMQ_FD` would be
  signaled.
- `omq_recv_into()` receives one frame into a caller buffer without
  truncating it: a larger frame goes into an overflow `zmq_msg_t` instead.
  Small frames need one call and one copy, with no message allocation.

The async message encoding is an OMQ-specific length-table format. Its routed
form also carries a SERVER routing ID. Bindings must use these functions only
when linked against `omq-libzmq`; they must not assume they exist in upstream
`libzmq`.
