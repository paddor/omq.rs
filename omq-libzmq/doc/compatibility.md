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
- `ZMQ_STREAM` works over `tcp://` only. On any other transport `zmq_bind()` and
  `zmq_connect()` fail with `ENOCOMPATPROTO`.
- `zmq_socket_monitor_versioned()` supports monitor version 1 only. Monitor v2
  and `ZMQ_EVENT_PIPES_STATS` are not implemented.
- `zmq_socket_monitor_pipes_stats()` and `zmq_socket_get_peer_state()` return
  `ENOTSUP`.
- `zmq_sendiov()` and `zmq_recviov()` return `ENOTSUP`.
- `zmq_ppoll()` delegates to `zmq_poll()` only when `sigmask` is null. A
  non-null signal mask returns `ENOTSUP`.
- `zmq_poller_fd()` returns `EINVAL`; the poller is implemented over
  `zmq_poll()` and has no native fd.
- SCTP, VMCI, NORM, PGM/EPGM, and DGRAM transports are not implemented.
- `inproc://` has no security. A socket with PLAIN, CURVE or a `ZMQ_ZAP_DOMAIN`
  gets `EINVAL` from `zmq_bind()` and `zmq_connect()` there; libzmq ignores these
  options over inproc. Use another socket for it.

## Forked Processes

A forked child may close the sockets and the context of its parent and then use a
context of its own. `zmq_close()` and `zmq_ctx_term()` return 0 at once there and
leave the parent's sockets alone. In libzmq `zmq_ctx_term()` returns -1 with
`EINTR`. Do nothing else with these sockets in the child. Calls such as
`zmq_unbind()` and a blocking `zmq_recv()` fail there with `ETERM`, in libzmq
with `EINTR`.

## Monitor Events

`ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL` always has the value
`ZMQ_PROTOCOL_ERROR_ZMTP_UNSPECIFIED`. A ZAP handler that is missing, does not
answer or sends a malformed reply counts as status 300, so it is reported as
`ZMQ_EVENT_HANDSHAKE_FAILED_AUTH`. Events that carry a file descriptor in libzmq
have the value 0. Inproc connections are reported too.

## Message Metadata

`zmq_msg_gets()` knows the properties of a peer only on sockets that use ZAP. On
others it returns an empty string for `Socket-Type`, `Identity`, `Routing-Id`
and `Peer-Address`, not the value.

## Option Behavior

Socket options fall into three groups:

- Functional round-trip options, such as HWM, timeouts, linger, identity,
  reconnect, heartbeats, TCP keepalive, buffers, IPv6, PLAIN/CURVE/ZAP, and WSS
  TLS options.
- State options, such as `ZMQ_TYPE`, `ZMQ_EVENTS`, `ZMQ_FD`, `ZMQ_RCVMORE`,
  `ZMQ_LAST_ENDPOINT`, and `ZMQ_MECHANISM`.
- Compatibility defaults/no-ops for legacy or transport-specific options that
  do not map to omq-tokio behavior, such as VMCI, NORM, multicast tuning,
  batch sizes, busy-poll, and most XPUB manual knobs.

`zmq_setsockopt()` fails with `EINVAL` for the values and socket types that
libzmq refuses. `ZMQ_SOCKS_PROXY` fails for every proxy, as OMQ would connect
directly.

Set the options before the first bind, connect, send or receive.
Subscriptions, joins and `zmq_socket_monitor()` may come first. After that, only
`ZMQ_SNDTIMEO`, `ZMQ_RCVTIMEO`, `ZMQ_LINGER` and the two `ZMQ_REQ` options still
apply, and the compression options and `ZMQ_IPV6` for later endpoints. Security
options and OMQ limits then fail with `EBUSY`; the others return 0 and read back,
without effect. libzmq applies some to later endpoints, such as the HWMs, and
others at once, such as `ZMQ_ROUTER_MANDATORY` and `ZMQ_XPUB_VERBOSE`.

These options are accepted without an error and have no effect:

- Routing and subscriptions: `ZMQ_CONNECT_ROUTING_ID`, `ZMQ_ROUTER_RAW`,
  `ZMQ_ROUTER_NOTIFY`, `ZMQ_INVERT_MATCHING`, `ZMQ_XPUB_MANUAL`,
  `ZMQ_XPUB_MANUAL_LAST_VALUE`, `ZMQ_XPUB_WELCOME_MSG`,
  `ZMQ_ONLY_FIRST_SUBSCRIBE`, `ZMQ_XSUB_VERBOSE_UNSUBSCRIBE`,
  `ZMQ_STREAM_NOTIFY` (always on).
- Messages on connection events: `ZMQ_HELLO_MSG`, `ZMQ_DISCONNECT_MSG`,
  `ZMQ_HICCUP_MSG`, `ZMQ_METADATA`.
- Access control: `ZMQ_TCP_ACCEPT_FILTER`, `ZMQ_IPC_FILTER_PID`,
  `ZMQ_IPC_FILTER_UID`, `ZMQ_IPC_FILTER_GID`. They refuse nobody.
- Network and scheduling: `ZMQ_AFFINITY`, `ZMQ_TOS`, `ZMQ_PRIORITY`,
  `ZMQ_BINDTODEVICE`, `ZMQ_USE_FD`, `ZMQ_BUSY_POLL`, `ZMQ_IN_BATCH_SIZE`,
  `ZMQ_OUT_BATCH_SIZE`, `ZMQ_LOOPBACK_FASTPATH`, `ZMQ_RATE`,
  `ZMQ_RECOVERY_IVL`, and all `ZMQ_MULTICAST_*`, `ZMQ_VMCI_*` and
  `ZMQ_NORM_*` options.

A program that depends on one of the first three groups does not work with OMQ.

`ZMQ_SNDHWM` and `ZMQ_RCVHWM` count messages. libzmq reads 0 as no limit; OMQ
bounds every queue, so 0 sets the largest bound, 1,048,576 messages. Queues grow
with the backlog, not up front. The option reads back as 0.

An inproc pipe holds the sender's `ZMQ_SNDHWM` plus the receiver's `ZMQ_RCVHWM`,
rounded up to a power of two. DEALER to ROUTER can hold more.

`ZMQ_BACKLOG` sets the listen backlog of TCP, WebSocket and IPC listeners. It
defaults to 1024, not libzmq's 100.

`OMQ_ARENA_THRESHOLD` is an OMQ extension. It sets the outbound frame arena
threshold before first bind/connect; `-1` restores the 4 KiB native default.

`OMQ_MAX_MESSAGE_PARTS` (default 65,536) and `OMQ_MAX_PEER_SUBSCRIPTIONS`
(default 1,048,576) are OMQ extensions. They bound the parts of one received
message and the prefixes or groups one peer may hold; `-1` removes the limit.
Set them before first bind/connect; later changes fail with `EBUSY`.

`OMQ_CONNECT_RESOLVE` is an OMQ extension. With 1, `zmq_connect` waits for the
first lookup of a `tcp://` host name and fails with `EIO` if it finds nothing.
With 0 (default) this is no error, as in libzmq: the lookup is repeated.

`ZMQ_RECONNECT_STOP` is stored and returned. Both the connection-refused and
handshake-failed bits stop automatic retries until an explicit reconnect.

`ZMQ_THREAD_SAFE` returns 0. Match libzmq discipline: one application thread
uses a socket at a time. It may pass the socket to another thread with a full
fence, such as the one of a mutex or a thread start.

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
  between compatible binding instances;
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
