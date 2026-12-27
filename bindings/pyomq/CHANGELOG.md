# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.33.0] - 2026-12-27

### Changed

- Bundle `omq-tokio` 0.46.0 with lz4rip 0.12.23 and zrip 0.8.38, with all fixes
  since 0.43.1.
- `Poller.register()` watches `POLLIN | POLLOUT` by default, as in pyzmq. It was
  `POLLIN`, so a poll of a sender never returned. Pass `POLLIN` for sockets that
  you only want to receive from.
- `Poller.register(sock, 0)` removes the socket, `modify()` adds it, `unregister()`
  raises `KeyError` for one that is not there, and a poll without any socket
  sleeps for its timeout.
- `LINGER` is -1 by default, as in pyzmq, except on SUB, XSUB and DISH. It was 0,
  so `close()` dropped the messages that the peer had not taken yet, and a program
  that sent, closed and ended lost most of them. `Context.term()` now waits for
  the peer, for ever if there is none. Set `ctx.linger = 0`, or a time in
  milliseconds, before you create the sockets to limit that.
- `REP` drops a reply when `SNDHWM` replies already wait for that client, as in
  libzmq. `send` waited instead, so a client that read no replies kept all others
  waiting.
- With many tasks that wait on one `pyomq.asyncio` socket, a message wakes one of
  them. It ran a callback for each task.

### Fixed

- `send_multipart([])` raises `IndexError`, as in pyzmq. It returned as if the
  message was sent, and only an inproc peer got one.
- `bind_to_random_port()` keeps to `min_port`, `max_port` and `max_tries`, and
  raises `ZMQBindError` if none of them is free. It took any port.
- An option value with an `__index__()` in Python no longer hangs the process if
  another thread uses the socket at that time.
- `Context.term()` and `destroy()` close the sockets of `Context.shadow()` too and
  wait for their messages. It dropped the ones that the peer had not taken yet.
- `sock.mechanism` tells `PLAIN` and `CURVE`. It was always `NULL`.
- `recv()` on a REQ without an open request raises `ZMQError` with `zmq.EFSM`, and
  on a type that only sends with `zmq.ENOTSUP`. It waited for ever.
- A REP replies before it receives the next request, as in libzmq: `recv()` raises
  `ZMQError` with `zmq.EFSM` until then, and `poll()` and `EVENTS` report no input.
  It returned the next request, so the reply went to that client, and the first
  one waited for ever.
- A REQ drops what it has received when it sends a request. It took a second reply
  to an earlier request, or one that came late with `REQ_RELAXED`, for the reply to
  the new one. With `REQ_RELAXED`, it can also send while parts of a reply are left.
- `MAXMSGSIZE` limits the bytes of each frame, as in libzmq, and has no effect over
  inproc. It limited a whole message and counted some bytes more for each frame, so
  a message of just that size ended the connection.
- Errors have the `errno` of pyzmq: `zmq.ETERM` for a closed socket or context,
  `zmq.EFSM` for a send of a REQ or REP in the wrong state, and `ENOTSUP` for a
  send on a type that only receives. A worker that ends on
  `error.errno == zmq.ETERM` did not end. `EFSM`, `ENOCOMPATPROTO`, `EMTHREAD`,
  `ENOBUFS`, `ENETDOWN`, `ECONNREFUSED`, `EINPROGRESS` and `EPROTONOSUPPORT` are
  new, and `ENOTSOCK` is the number of the system.
- `IMMEDIATE`, `PROBE_ROUTER`, `REQ_RELAXED`, `REQ_CORRELATE` and
  `ROUTER_HANDOVER` work as in pyzmq. PyOMQ accepted and ignored them, so half of
  the messages went to a peer that was not there, or a REQ could not ask again.
  Only the default of `ROUTER_HANDOVER` stays 1.
- A program that sends buffers with `copy=False` and ends without
  `Context.term()` no longer hangs at exit.
- A `ZMQStream` whose messages come as fast as its callback takes them lets the
  event loop run after 10 ms. Timers and other sockets waited until it was empty.
- `asyncio.wait()` takes receives and waiting sends of `pyomq.asyncio`, which also
  got `cancel()`, `cancelled()`, `exception()` and `add_done_callback()`. It
  raised `AttributeError` unless a message was there already.
- `loop.run_until_complete(sock.recv())` and other receives that are called
  before the event loop of `pyomq.asyncio` runs return a message that was waiting.
  They raised `RuntimeError`, and the message was lost. On Windows, they still
  need the running loop.
- A program that ends without `Context.term()` while a callback of
  `set_curve_auth()`, `set_plain_auth()` or `pyomq.auth` runs no longer crashes
  at exit.
- `asyncio.wait_for(sock.send(msg), 0)` returns if the message was sent. It raised
  `TimeoutError`, so a program that tried again sent the message twice. The same
  held for a task around the send that was canceled at once.
- `recv_into()` checks its buffer before it takes a message. A read-only buffer
  or one with gaps cost a message. It raises `BufferError` for both, as in pyzmq,
  and `ValueError` for an `nbytes` that is negative or beyond the buffer.
- Sockets and contexts take the names of options in any case, as in pyzmq, and
  `sub.subscribe = b"topic"`. `sock.LINGER = 0` and `sock.RCVTIMEO = 1000` only
  created an attribute, so the program waited for ever. An option that PyOMQ does
  not have, such as `sock.xpub_nodrop`, raises `AttributeError`.
- `ZMQStream.close()` closes the socket, as in pyzmq. It left the socket open and
  its endpoint bound.
- `ZMQStream.send()` and `send_multipart()` no longer block the event loop when
  the queue of the socket is full. The message goes out once there is space, and
  the callback of `on_send()` runs then, as in pyzmq. `sending()` and
  `receiving()` exist.
- `ZMQStream` goes on with the next message after a callback has raised. The
  messages that had arrived waited for the next one.
- A forked child no longer connects a synchronous socket to an endpoint that the
  parent had left with `disconnect()`, nor binds one it had left with `unbind()`.
- `Poller` and `select()` watch descriptors and objects with `fileno()` next to
  sockets, as in pyzmq, except on Windows. They raised `AttributeError`.
  `sock in poller` works.
- `POLLPRI` is 8, as in libzmq.
- `Poller.register()` and a `poll(0)` no longer fix the options of a socket that
  has no endpoint yet: options such as `IDENTITY` and `RCVHWM` that were set after
  them had no effect. `Poller.unregister()` takes a closed socket.
- `select()` reports both directions of a socket that is in both lists. It never
  reported input.
- A program ends while a `poll()` of `pyomq.asyncio` still waits. It hung at exit
  when the event loop had stopped without `asyncio.run()`.
- All calls raise the documented subclass of `ZMQError`. `poll()`, `proxy()`,
  `connections()` and the `recv()` of a monitor raised a bare `ZMQError`, which
  `except Again` or `except ContextTerminated` did not catch. `proxy()` does so
  whenever its context ends, and no longer returns now and then.
- `poll()`, `Poller.poll()` and `select()` raise `ContextTerminated` when another
  thread ends the context or closes the socket, as in pyzmq. They waited for ever.
- Options set on a `Context`, such as `ctx.linger = 0` or `ctx.setsockopt()`, are
  the defaults of the sockets that it creates from then on, as in pyzmq. The
  attributes had no effect, and the method did not exist.
- `close()` returns at once, as in pyzmq, and the socket sends its messages in the
  background for up to `LINGER`. `Context.term()` waits for that. A `close()` with
  `LINGER` set blocked for that time while its peer took nothing, which hung a
  program that reads the messages in the same thread or event loop. Ctrl+C ends
  `term()`, and it can be called again.
- Ctrl+C ends a blocking call in the main thread, as in pyzmq: `recv()`,
  `send()`, `poll()`, `proxy()`, `MessageTracker.wait()` and the `recv()` of a
  monitor. Other signal handlers run while such a call waits. Python programs
  that waited for a message could only be killed.
- `NOBLOCK`, `RCVTIMEO` and `SNDTIMEO` work on `pyomq.asyncio` sockets, as in
  pyzmq: the call raises `Again`, and nothing is received or sent later. Receives
  waited for ever, and only `recv_from()` took `NOBLOCK`.
- Blocking calls on a shadow of a `pyomq.asyncio` socket, and `result()` of its
  futures, work in a process with more than 1,000 open files. They raised
  `ValueError: filedescriptor out of range in select()`.
- Threads that use a new socket at the same time no longer hang the process, and
  a `close()` meanwhile ends their calls with `ContextTerminated`.
- `Context.term()` and `destroy()` no longer hang the process while a PLAIN,
  CURVE or `pyomq.auth` callback runs, nor while a message sent with
  `copy=False` is freed. When the context ends during a proxy or another call in
  a second thread, that call raises `ContextTerminated` instead of a
  `PanicException`.
- PAIR and CHANNEL sockets of `pyomq.asyncio` return the messages of successive
  connections in order. When the application read late, the messages of the
  third and later connections came mixed with those of earlier ones.
- `pyomq.asyncio` sockets that close with unlimited linger no longer wait for
  each other for ever when both have a full receive queue. A closing socket now
  drops what it still receives. Other sockets do so once the peer has taken
  nothing for 10 seconds.
- A PUB, XPUB or RADIO that closes no longer takes the whole linger time while
  several peers go on sending subscriptions or joins without a pause.
- A closing STREAM reads no more input while its output waits. After the output,
  it discards what the peer still sends until that closes too or has sent nothing
  for 200 ms, for the linger time but at most 10 seconds. A busy peer could lose
  the end of the output. A client that writes a large request to the end before it
  reads can still lose the reply when the socket closes.
- A message that a peer sends over `ws://` or `wss://` right before it closes is
  received. It was lost when the application took more than 10 seconds for the
  messages before it. The connection now ends only when the application has
  received all of them, and a socket that dialed connects again only after that.
  Until then its output waits, so go on receiving also where only the output
  matters. `pyomq.asyncio` sockets wait without limit. Any other socket that has
  never received gives up its unread messages once output has waited a minute.
- A SUB that subscribed to a topic several times keeps it until its last
  unsubscribe, also with a libzmq publisher, which lost it with the first one.
  An XPUB now reports the unsubscribe of a libzmq SUB that had subscribed
  several times.
- A SUB, XSUB or DISH that subscribes or joins over `ws://` or `wss://` while the
  publisher closes receives the last messages. They were lost.
- `CONFLATE` has an effect only on DEALER, PULL, PUSH, PUB and SUB, as in pyzmq,
  and on RADIO, DISH, SCATTER and GATHER. An XSUB with the option kept only the
  latest message.
- Options set after `subscribe` or `join` and before the first bind or connect
  apply, as in pyzmq. `CONFLATE`, `RCVHWM`, `MAXMSGSIZE` and others were stored but
  had no effect.
- `CONFLATE` on a receiving socket keeps only the last message of each peer, as
  in pyzmq. A `pyomq.asyncio` socket kept all that did not arrive together, up to
  its HWM. A synchronous one kept a single message for all peers, so a busy peer
  made the last message of a quiet one vanish.
- A receiving socket with `CONFLATE` returns the last message after a `poll()`
  too, and no longer the one that the poll saw.
- Inproc sockets that connect before the other side binds are connected once
  `bind()` returns, as in pyzmq. A `send()` with `NOBLOCK` right after raised
  `Again`, a PUB sent its first messages to nobody, and with `RECONNECT_IVL` -1 no
  connection came at all.
- When messages of several peers wait, sockets of `pyomq.asyncio` take one from
  each peer in turn, as in libzmq. Every second receive took one of the peer
  that had connected first.
- With heartbeats and unlimited linger, a socket that closes while output waits no
  longer waits for ever for a peer that hangs. It drops one that takes no output
  and sends nothing for the heartbeat timeout, but at least 10 seconds.
- A socket no longer hangs the process when it frees a message that was sent from
  a Python buffer with `copy=False`. It could happen when `CONFLATE` on either
  side replaced such a message, and when a peer closed. `getsockopt(EVENTS)`
  releases the GIL while it looks at the socket.
- The first `recv()` on an asyncio socket, `poll()` with asyncio sockets and
  the `FD` option could miss a message that arrived at the same moment, and
  then wait until a later message or forever.
- `asyncio.wait_for(sock.recv(), timeout)` lost a message that arrived together
  with the end of the timeout, most often with a busy event loop. The same holds
  for `asyncio.timeout()` and canceled tasks, and for the other receive methods.
  The message now stays in the socket. A send that times out or is canceled is
  not sent; it could go out although the caller saw the timeout.
- Several asyncio receives that wait on one socket get the messages in order, as
  in pyzmq, and waiting sends go out in order. The last one was served first.
- An asyncio send that finds the queue full goes out only when it is awaited, on
  Windows too. A pending receive or send there is no longer an
  `asyncio.Future`, so `asyncio.wait()` needs `asyncio.ensure_future()` around
  it, as on the other platforms.
- A `poll()` on asyncio sockets without its own timeout that was canceled or
  timed out by `asyncio.wait_for()` kept a thread waiting. Later polls hung once
  all threads of the event loop were taken, and the program did not end. The
  same happened if a socket was closed during the poll, which now raises
  `ZMQError`.
- Any number of `poll()` calls on asyncio sockets can wait at once. They took
  the threads of the event loop, at most 32 and fewer on small machines, so
  further polls and `asyncio.to_thread()` had to wait until one ended.
- `.result()` of an asyncio send could block forever when the queue got space
  between the full send and the wait.
- With several receives or sends waiting on one asyncio socket, a finished
  `.result()` or a blocking call on its shadow socket could leave the others
  waiting although messages or space were there, or the socket had closed.
- Reading the `FD` option of a synchronous socket created a second, empty
  socket. The descriptor never turned readable, and `EVENTS`, `poll()`,
  `Poller` and `ZMQStream` saw nothing from then on, for receiving and for
  sending. The descriptor now follows the socket, as in pyzmq.
- A message sent frame by frame with `SNDMORE` lost its first frames when the
  final one gave `Again`. A full `PUSH`, `DEALER` or `PAIR` socket now gives
  `Again` at the first frame, as in pyzmq. If the final frame still gives it,
  retry that frame or restart the message.
- Blocking calls on the shadow (`Socket.shadow`) of an asyncio socket ignored
  `NOBLOCK`, `RCVTIMEO` and `SNDTIMEO` and waited forever. They raise `Again`
  now, as in pyzmq.
- `stop_on_recv()` in the callback of a `ZMQStream` lost the next message, and
  the callback error stopped the stream.
- A `ZMQStream` did not hand out messages that were queued before `on_recv()`
  when it used the shadow of an asyncio socket or had been stopped before.
  They waited until another message came.

## [0.32.0] - 2026-12-13

### Changed

- `Frame` buffers are writable, as in pyzmq, so `np.frombuffer` returns a
  writable array. Bytes the frame alone owns are written in place: copied
  frames, frames up to 62 bytes and large TCP and IPC frames. Shared bytes
  are copied for the first writable view; read-only views such as
  `frame.buffer` keep sharing them.
  A frame sent while it has a writable view sends a copy.

## [0.31.0] - 2026-12-12

### Added

- `BACKLOG` sets the listen backlog of TCP and IPC listeners, 1024 by
  default.

### Changed

- Bundle `omq-tokio` 0.43.0.
- `OMQ_MAX_MESSAGE_PARTS` defaults to 65,536, as in omq-libzmq, instead of
  1024. pyzmq has no part limit.

### Fixed

- `SNDHWM` and `RCVHWM` 0 select the largest queue, as pyzmq's "no limit".
  They selected the default of 1000. Large send and receive queues grow
  with their backlog instead of allocating their full HWM up front.
- `RCVHWM` below 16 bounds the receive queue.

## [0.30.5] - 2026-12-04

### Changed

- Bundle `omq-tokio` 0.42.0 with lz4rip 0.12.14 and zrip 0.8.34.
- `zstd+tcp://` follows the Zstd RFC (zeromq/rfc#201). A part above
  2^30 - 1 bytes goes out as several Zstandard frames, which pyomq 0.30.4
  cannot decode: it closes the connection. Trained dictionaries get a
  Dictionary_ID that takes 2 bytes per frame instead of 4.
- XPUB reports a prefix's first subscribe and last cancel among its peers,
  as libzmq does, instead of every one. `XPUB_VERBOSE` reports every
  subscribe instead of being ignored, and `XPUB_VERBOSER` (new) every
  subscribe and cancel.
- With `TCP_KEEPALIVE` 1, unset `TCP_KEEPALIVE_IDLE`, `_INTVL` and `_CNT`
  keep the OS defaults instead of 60 s, 10 s and 3.

### Fixed

- `zstd+tcp://` decodes a frame without a Dictionary_ID without the
  dictionary. It closes the connection on a skippable frame, a frame that
  declares no content, or stray bytes after a part's last frame.
- Setting `TCP_KEEPALIVE_IDLE`, `_INTVL` or `_CNT` turned keepalive on,
  even after `TCP_KEEPALIVE` 0. As in libzmq, they now apply only while
  `TCP_KEEPALIVE` is 1.

## [0.30.4] - 2026-12-03

### Changed

- Bundle `omq-tokio` 0.40.3 with lz4rip 0.12.14 and zrip 0.8.33. Without a
  dictionary, `lz4` writes JSON messages up to 5% smaller and compresses
  1-64 KiB messages 6-10% faster. With a trained dictionary, `zstd` frames
  of 64 B to 1 KiB JSON messages shrink 9-29%.

### Fixed

- A SUB socket that set `SUBSCRIBE` before `bind()` received nothing: the
  prefix went to a second backend socket that never bound. Sync sockets now
  keep subscriptions on the socket that binds and connects.
- Each `connect()` subscribed every recorded prefix again, so an
  `UNSUBSCRIBE` after a later `connect()` left the prefix active.
- A `close()` with linger keeps a TCP or IPC connection open until the peer
  has read everything or the linger runs out. Before, a heartbeat PING from
  the peer could reset the connection and discard unsent messages.
- PULL and SUB keep reading after a heartbeat PING to a closed peer fails,
  so the peer's last messages arrive.
- A `tcp://` dial to a free local port no longer connects to itself.

## [0.30.3] - 2026-11-28

### Changed

- Bundle `omq-tokio` 0.40.0 with lz4rip 0.12.10 and zrip 0.8.30.
- With no heartbeat timeout set, a connection closes after three heartbeat
  intervals of silence that follow an unanswered PING, not one. A live peer
  whose PONG waits behind its own output, such as a subscriber far behind a
  publisher, is no longer dropped and reconnected.
- A socket's connections share one pool of large-body receive buffers, at
  most 64 MiB per socket instead of per connection. Large CURVE messages
  decrypt in that pool, which holds tcp throughput at 910-1000 MB/s from
  256 KiB to 8 MiB instead of about 510 MB/s at 8 MiB.

### Fixed

- A pooled receive buffer could hold a much smaller body, and receive byte
  budgets charged the whole buffer, so backpressure began far too early.
- Without a maximum message size, a `tcp://` or `ipc://` body over 8 MiB
  grew past its declared size, up to almost twice that size.

## [0.30.2] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.2.

### Fixed

- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  so a subscriber that kept up lost most of a burst of 64 KiB messages.
  They now drop only at the send HWM, as in libzmq, so a stalled subscriber
  can hold up to that many messages.
- A send on an inproc connection could stay blocked when the peer opened
  its receive queue just as the send began to wait.

## [0.30.1] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.1 with zrip 0.8.27. Zstd levels 3 and 4 write
  0.2-3.9% smaller output on inputs over 256 KiB, and level -7 compresses
  better but encodes slower. A Zstd dictionary whose repeat offsets exceed
  its content is rejected, as C zstd does.

### Fixed

- A socket that stays readable no longer starves other sockets on its
  runtime worker. Under steady input, a `quic://` or `shm://` connection
  lets other connections on its IO thread run.

## [0.30.0] - 2026-11-24

### Added

- `pyomq.auth`, pyzmq's `zmq.auth` API: `Authenticator`,
  `pyomq.auth.thread.ThreadAuthenticator`,
  `pyomq.auth.asyncio.AsyncioAuthenticator`, `CURVE_ALLOW_ANY`, and the
  certificate helpers `create_certificates`, `load_certificate`, and
  `load_certificates`. A running authenticator covers its context's CURVE
  and PLAIN servers without their own policy and NULL sockets with a ZAP
  domain. It runs on the handshake worker thread, with no ZAP socket.
  `start()` raises `ZMQError` (`EADDRINUSE`) for a second authenticator on
  a context and `RuntimeError` when a CURVE server or ZAP-domain socket is
  already in use. A stopped authenticator rejects new peers; terminating
  the context stops it. A raising policy rejects and logs; awaitable
  results time out after 30 seconds.
- `pyomq.utils.z85`, pyzmq's Z85 `encode` and `decode`.
- `Socket.zap_domain`. `ZAP_DOMAIN` is stored and read back; before, it was
  accepted and dropped.

### Changed

- `PeerInfo` passed to CURVE callbacks includes `peer_address`; PLAIN
  callbacks get `identity`.
- `set_curve_auth()` after first socket use raises `ValueError`, like
  `set_plain_auth()`. Before, the new policy was ignored.
- Bundle `omq-tokio` 0.39.0 with zrip 0.8.25. Receive rings, send pipes,
  and fan-out lanes start at 1024 slots and grow toward the HWM, so idle
  peers stay small. Adaptive `zstd+tcp://` picks better levels for senders
  that wait on replies.

### Fixed

- ROUTER and PEER admit peers whose identity starts with a zero byte, as
  libzmq does. Only the 9-byte generated form stays reserved.

## [0.29.0] - 2026-11-21

### Added

- `Socket.set_ip_allowlist()` and `pyomq.asyncio.Socket.set_ip_allowlist()`
  admit only exact remote IP addresses on later TCP, QUIC, DART, and UDP
  binds. Other peers are closed before the ZMTP handshake, in Rust, with no
  per-message cost. `None` admits every peer; an empty iterable admits none.
  An invalid entry raises `ValueError` and keeps the current list. A call
  while an IP endpoint is bound raises `ZMQError` (`EINVAL`).

### Changed

- Build with zrip 0.8.24. Zstd level -7 encodes 4-25% faster, decoding is
  faster, and 64-256 B dictionary frames are 12-24% smaller.

### Fixed

- Configuration errors from the native core raise `ZMQError` with `EINVAL`
  and their message. Before, they raised `EIO` with "internal error".
- `setsockopt(RECONNECT_STOP, ...)` no longer hangs. It locked the option
  overlay a second time.
- Bundle `omq-tokio` 0.38.0. Zstd compression with a dictionary no longer
  panics or writes a frame the peer cannot decode.

## [0.28.2] - 2026-11-19

### Changed

- Build with zrip 0.8.18 (faster Zstd encoding and decoding) and lz4rip
  0.12.3 (same LZ4 output on every target).

### Fixed

- Bundle `omq-tokio` 0.37.1. On Linux, an `shm://` sender closes a
  disconnected connection's lease table, eventfds, and peer pidfd once its
  leases complete. Before, every reconnect could leave four descriptors
  open.

## [0.28.1] - 2026-11-17

### Fixed

- Bundle `omq-tokio` 0.37.0. An inproc connect to a bound endpoint,
  subscribe, unsubscribe, join and leave take effect before the
  publisher's next send, as in libzmq. Before, that send could miss them.
- Build with rustls 0.23.46 (RUSTSEC-2026-0285, -0346, -0348 and -0349),
  salsabox 0.1.1, zrip 0.8.17 and lz4rip 0.12.2.

## [0.28.0] - 2026-11-14

### Added

- `OMQ_MAX_MESSAGE_PARTS` (`max_message_parts`, default 1024) limits the
  parts of one received message. `OMQ_MAX_PEER_SUBSCRIPTIONS`
  (`max_peer_subscriptions`, default 65536) limits the prefixes or groups
  one peer may hold on a PUB, XPUB or RADIO socket. -1 removes a limit.

### Changed

- Bundle `omq-tokio` 0.36.0. Messages queued on a `connect()` route
  survive a reconnect, as in libzmq. A peer that sends more than 1024
  message parts is disconnected, and one peer holds at most 65,536
  subscriptions or groups. An `ipc://` bind on a path with a live
  listener fails.

## [0.27.8] - 2026-11-12

### Changed

- Bundle `omq-tokio` 0.35.1. A connection driver with steady output
  pauses every 16 KiB, so other tasks and timers on its IO thread run on
  time.

## [0.27.7] - 2026-11-09

### Changed

- Bundle `omq-tokio` 0.35.0.

## [0.27.6] - 2026-11-04

### Changed

- Bundle `omq-tokio` 0.34.3. A silent peer is dropped once its announced
  PING TTL passes while a PING waits behind unsent output.
- Require `yring` 0.3.21 and `fanring` 0.3.10.

## [0.27.5] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.2. Single-peer receives no longer allocate when a
  message arrives mid-receive.

## [0.27.4] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.0. TCP REQ/REP round trips are faster.

## [0.27.3] - 2026-10-24

### Changed

- `OMQ_COMPRESSION_LEVEL` accepts -7..=4. zrip dropped level -8.
- Bundle `omq-tokio` 0.32.0.

## [0.27.2] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.31.0. CURVE is faster and rejects low-order
  peer keys. RADIO over UDP sends large datagrams on macOS.

## [0.27.1] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.30.1 with SHM send pool fixes.

## [0.27.0] - 2026-10-20

### Added

- `TCP_MAXRT` sets the TCP user timeout instead of being ignored.

### Changed

- Incomplete PLAIN or CURVE options no longer fall back to NULL. Either
  PLAIN credential selects PLAIN, any CURVE option selects CURVE, a CURVE
  server derives a missing public key from its secret key, and other gaps
  raise `ValueError` at bind or connect.
- `RECONNECT_IVL_MAX=0` turns backoff off, as in libzmq.
- Bundle `omq-tokio` 0.30.0 and `omq-proto` 0.34.0 with adaptive Zstd
  levels, handshake flood limits, and wakeup and lifecycle fixes.

## [0.26.0] - 2026-10-16

### Added

- `recv_from()` returns an owning identity and body frames on ROUTER and PEER.
  Peer authentication and diagnostics remain available after disconnect.

### Changed

- Bundle `omq-tokio` 0.29.0 and `omq-proto` 0.33.0.

## [0.25.0] - 2026-10-15

### Changed

- Bundle `omq-tokio` 0.28.0 and `omq-proto` 0.32.0 with LZ4/Zstd arena
  compression for batches of small messages. Compressed peers require the
  updated transport revisions.


## [0.24.0] - 2026-10-14

### Added

- Linux `shm://` and `dart://` endpoints, with DART enabled in wheels.
- Endpoint methods accept URI strings.

### Fixed

- Sync receives with `RCVTIMEO`, sends with `SNDTIMEO` on a full queue,
  `Poller`/`poll()` waits on sync sockets, and all receives in forked children
  park until woken instead of polling every 1-10 ms. This capped such
  sockets at ~100-900 messages per second.
- Forking no longer delays the first send of each socket by 100 ms.
- `Poller`, `select`, and `Socket.poll` report `POLLOUT` only when a send
  would be accepted, as libzmq does, and wake when a socket becomes
  writable. They reported every socket writable.
- `EVENTS` reports `POLLOUT`, and `POLLIN` for messages queued on sync
  sockets.
- Sync `Poller` waits no longer wake every 100 ms.

## [0.23.0] - 2026-10-07

- Bundle `omq-tokio` 0.25.0 and `omq-proto` 0.29.0 with bounded receive
  queues, ZMTP compliance fixes, and reconnect improvements.

### Added

- `connect_stopped` monitor events expose fatal handshake refusal mechanism,
  reason, and optional status code.
- Verified TLS QUIC transport in standard builds. Configure certificates,
  trust anchors, server names, stream windows, and ready-peer limits before
  bind/connect. Rust interoperability covers sync and asyncio sockets.

### Changed

- Require published `yring` 0.3.20 and `fanring` 0.3.9 for batched release
  wake hints, async capacity waits, and receiver lane control.
- Admit eligible async sends directly into native queues, preserving FIFO
  behind accepted fallback sends through native admission. Keep bounded
  workers for pre-ready/full sends and small throughput queues.
- Deliver eligible async receives through recyclable external sinks and
  avoid executor dispatch for already-ready asyncio polls.

### Fixed

- Cancel one subscription copy at a time, preserving remaining duplicates in
  receive filtering.
- Reject oversized and NUL-prefixed identities immediately without overwriting
  the previous value. Wire receives inherit ZMTP framing and heartbeat fixes.

- Stop retries after fatal authentication refusals. Default ROUTER sends drop
  full-destination messages; mandatory sends retain blocking and `Again` behavior.
- Map empty nonblocking receives to `Again` instead of an internal error.
- Honor `DONTWAIT` on sync sends without waiting for `SNDTIMEO`.
- Preserve `EADDRINUSE` for duplicate QUIC binds and `EBUSY` when changing
  QUIC options after bind/connect, with consistent messages on Windows.
- Preserve one native send scope across internal blocking and proxy handle
  copies, keeping fallback FIFO and capacity waits on the sending lane.

- Keep REP peer, envelope, and body together until application receive.
  Sync polling and async relays no longer advance REQ/REP state early.
- Reject request/reply sends until remaining receive frames are consumed.
- Dispatch Windows native readiness hooks outside producer and binding locks;
  preserve callback coalescing, follow-up wakes, and shutdown cancellation.

## [0.22.0] - 2026-09-19
### Added

- Complete native type stubs and shared buffer, connection, and monitor types.
- Consumer typing tests for ty, mypy, and pyright, plus `mypy.stubtest`
  validation of `_native.pyi` against the extension runtime.
- Real buffer-lifetime tracking for frames and sync, async, and shadow sends.
- pyzmq-style bind/connect scope managers, `recv_into()`, `routing_id` send
  keywords, and public `Context(shadow=...)` construction.
- RADIO/DISH groups as pyzmq-style metadata: pass `group=` when sending and
  read `Frame.group` when receiving.

### Changed

- Raise the Python minimum from 3.11 to 3.12 and use `abi3-py312` wheels.
- Match pyzmq public keyword names for endpoints, subscriptions, multipart
  sends, socket-option strings, `curve_public()`, and `strerror()`.
- Accept contiguous buffer-protocol objects, including multibyte formats,
  consistently across send APIs. Reject strided buffers and implicit text
  conversion; use `send_string()` for text.
- Match pyzmq's copied-send and tracked-frame return contracts.
- Reduce tracked-send wrapper allocations, especially for multipart messages.

### Fixed

- Preserve converted multipart messages and one-shot iterables across async
  and shadow send backpressure. Release pending buffers on cancel and close.
- Correct receive overloads, option descriptors, callback and factory types,
  byte endpoints, and the `ZMQStream` import cycle.
- Honor per-send stream callbacks and pass their message parts and tracker.
- Preserve queued messages when an asyncio receive is canceled before its
  readiness callback runs.
- Release completed future descriptors even when callers retain the future
  after polling `done()`.

## [0.21.0] - 2026-09-04

### Added

- `Socket.set_plain_auth()` and its asyncio equivalent accept an iterable of
  username/password pairs or an authentication callback.
- PLAIN callbacks receive peer address, username, and password metadata.

### Changed

- PLAIN servers require an explicit authentication policy and fail closed
  when none is configured.
- Refresh the pyomq performance chart with benchmark peers pinned to separate
  physical cores.
- *(deps)* Bundle `omq-tokio` 0.22.0 and `omq-proto` 0.27.0.

### Fixed

- Close Windows asyncio wakeup descriptor reuse, cancellation, and event-loop
  shutdown races.
- Reject CURVE public keys that do not match the configured secret key.

## [0.20.3] - 2026-09-02

### Added

- Include the `py.typed` marker so downstream type checkers recognize pyomq
  as typed.

## [0.20.2] - 2026-09-01

### Added

- Accept Python buffer-protocol objects for sync and asyncio `send()` calls.

### Changed

- Refresh the pyomq vs pyzmq benchmark chart and proxy table.

## [0.20.1] - 2026-08-23

### Fixed

- Preserve `routing_id` metadata on messages received by `SERVER` sockets.
- Allow `inproc://` sends across OMQ runtime threads.
- Preserve `REP` reply state when a latency-profile peer disconnects.
- Bound socket shutdown paths under blocked sends and receives.
- Handle LZ4 compressor epoch rollover without corrupting the stream.

### Changed

- Add mixed transport, protocol, lifecycle, and resource soak coverage.
- *(deps)* Bump bundled `omq-tokio` to 0.21.4 and `omq-proto` to 0.26.1.

## [0.20.0] - 2026-08-16

### Added

- `Context.share_key()` and `Context.from_share_key()` expose native context
  core sharing for Python and Rust interop.
- Python zguide examples now cover request/reply, pub/sub, and pipeline flows.

### Fixed

- `Poller` now reports `POLLOUT` readiness and avoids blocking when writable
  sockets are already ready.
- Deadline handling now avoids overflow near very large timeout values.

### Changed

- `inproc://` names now rely on the native per-context-core namespace instead
  of Python-side endpoint rewriting.
- *(deps)* Bump bundled `omq-tokio` to 0.21.2, `omq-proto` to 0.26.0, and
  `yring` to 0.3.14.

## [0.19.2] - 2026-08-08

### Added

- Sync sockets now use `omq-tokio` blocking receive timeout support.

### Fixed

- Large messages delivered through `omq-tokio` receive rings now keep payload
  bytes stable after producer slot reuse.
- Reconnect-heavy sockets no longer retain stale empty TCP receive rings.

### Changed

- *(deps)* Bump bundled `omq-tokio` to 0.21.1, `omq-proto` to 0.25.1,
  and `yring` to 0.3.13.

## [0.19.1] - 2026-08-02

### Fixed

- `CONFLATE` now keeps only the latest inbound message on receive-side
  sockets through `omq-tokio` 0.21.0.
- Pyomq CI uses its own nextest `ci` profile so root workspace overrides for
  `omq-tokio` binaries do not break test runs.

### Changed

- *(deps)* Bump bundled `omq-tokio` to 0.21.0 and `yring` to 0.3.12.

## [0.19.0] - 2026-07-31

### Added

- `zstd+tcp://` support in the published wheel feature set.
- `OMQ_COMPRESSION_LEVEL` / `Socket.compression_level` for zstd levels.

### Changed

- *(deps)* Bump `omq-tokio` to 0.20.3 and `omq-proto` to 0.25.0.

## [0.18.3] - 2026-07-31

### Changed

- *(deps)* Bump `omq-tokio` to 0.20.2, fixing large byte-stream `PUB`
  fan-out delivery over IPC and TCP.

## [0.18.2] - 2026-07-28

### Added

- `pyomq.asyncio.Socket` now exposes `bind_to_random_port()`.

### Fixed

- `pyomq.Context.instance()` and `pyomq.asyncio.Context.instance()` now keep
  separate singleton contexts.
- `Context().instance()` remains available on sync and asyncio context objects.

## [0.18.1] - 2026-07-28

### Changed

- Security option setters now delegate to `omq-tokio` builders, keeping
  pyomq aligned with the backend CURVE/PLAIN option API.
- *(deps)* Bump `omq-tokio` to 0.20.1 and `omq-proto` to 0.24.1.

## [0.18.0] - 2026-07-27

### Added

- Native `Frame`/`Message` objects now back `recv(copy=False)` and
  `recv_multipart(copy=False)`, allowing received frames to be re-sent
  without copying payload bytes back through Python `bytes`.
- `Frame`/`Message` now expose direct read-only buffer views over their
  Rust `Bytes` storage.

### Changed

- Minimum supported Python version is now 3.11.
- *(deps)* Bump `omq-tokio` to 0.20.0 and `omq-proto` to 0.24.0.

## [0.17.1] - 2026-07-24

### Fixed

- macOS wheels no longer compile the Linux-only `eventfd` wakeup path.
- PyPI release wheel builds no longer inherit local `target-cpu=native`
  rustflags from the repository checkout.
- PyPI release smoke tests now install `pytest-asyncio` so async pytest hooks
  load correctly.

### Changed

- PyPI release workflow now smoke-tests macOS wheels before publishing.

## [0.17.0] - 2026-07-24

### Added

- Windows support, including Win32-backed readiness signals for sync and
  asyncio sockets.
- PyPI release workflow now builds Linux, macOS, and Windows wheels.
- CI now runs ruff linting and ty type checks for pyomq.

### Fixed

- Windows async readiness drains now consume the latched wakeup bit, avoiding
  repeated stale drain callbacks after a waiter remains blocked.
- Windows readiness signals no longer latch wakeups when no waiter is armed,
  reducing stale async callbacks during sustained receive drains.
- Windows shadow sync-over-async waits now recheck readiness after clearing
  the event, avoiding a lost wake between clear and wait.

### Changed

- `scripts/update_perf.py` has a `--quick` local-only mode and benchmark
  knobs for shorter diagnostic runs.
- `scripts/update_perf.py --quick` caps total throughput bytes per cell so
  large-message checks do not spend the whole timeout on one sample.
- `scripts/update_perf.py` now reports two-process throughput timeouts instead
  of silently rendering them as `0`.

## [0.16.4] - 2026-07-23

### Fixed

- Python async readiness paths now use stateful OMQ signal primitives instead
  of raw `Notify`-style wakeups. This avoids lost wakeups from issue #186.

### Changed

- Rename internal Python readiness fields to `recv_ready` and `send_ready`.
- Rename the Unix eventfd bridge to `EventFdSignal`.
- *(deps)* Bump `omq-tokio` to 0.19.3, `omq-proto` to 0.23.2, and
  `yring` to 0.3.10.

## [0.16.3] - 2026-07-22

### Added

- CURVE authentication callbacks now receive `PeerInfo.identity`, exposing
  the peer routing identity from READY metadata.

### Fixed

- Python CURVE authenticators can now bind an authenticated client public key
  to the ROUTER identity frame seen by application code.
- The `compression_auto_train` overlay default now matches the documented
  off-by-default behavior.

## [0.16.2] - 2026-07-22

### Added

- `proxy()` and `proxy_steerable()` APIs backed by the native tokio proxy,
  including capture and control sockets.

### Fixed

- Native proxy blocking mode preserves multipart messages under
  backpressure instead of dropping later frames from the same message.

### Changed

- *(deps)* Bump `omq-tokio` to 0.19.2, `omq-proto` to 0.23.1, and
  `yring` to 0.3.9.

### Performance

- Refresh pyomq charts and proxy throughput measurements.

## [0.16.1] - 2026-07-19

### Fixed

- Build PyPI wheels without inheriting the repo-local `target-cpu=native`
  rustflags, so release artifacts stay portable across Linux CPUs.

## [0.16.0] - 2026-07-19

### Fixed

- Native proxy preserves full REP routing envelopes across byte-stream
  ROUTER/DEALER brokers. Multiple identity hops now round-trip over TCP
  and lz4+tcp.

### Changed

- Port to `Context` API and sync sockets. `Context::blocking_socket()`
  with `dispatch()` for recv-loop multiplexing.
- Remove BLAKE3ZMQ support (mechanism removed upstream).
- *(deps)* Bump `omq-tokio` to 0.19.0, `omq-proto` to 0.23.0,
  `x25519-dalek` to 3.0.

## [0.15.0] - 2026-07-10

### Fixed

- Drop Python-owned send buffers immediately after copying into Rust-owned `Bytes`, instead of holding them until the send completes. Reduces Python memory pressure under sustained send load.

### Changed

- Migrate to PyO3 0.29.
- *(deps)* Bump `omq-tokio` to 0.17.0, `omq-proto` to 0.21.0.

## [0.14.0] - 2026-07-04

### Changed

- *(deps)* Bump `omq-tokio` to 0.16.0, `omq-proto` to 0.20.0, and
  `yring` to 0.3.5.

## [0.13.0] - 2026-07-03

### Changed

- *(deps)* Bump `omq-tokio` to 0.15.0 and `omq-proto` to 0.19.0.

## [0.12.7] - 2026-06-27

### Added

- `Context.shadow()` method.

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.6.

## [0.12.6] - 2026-06-26

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.5 (lz4+ws transport, WS send bypass fix, Windows support).

## [0.12.5] - 2026-06-22

### Fixed

- `pyproject.toml` version was not bumped in 0.12.4, causing wheels to publish as 0.12.3.

## [0.12.4] - 2026-06-22

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.4, `lz4rip` to 0.8.

## [0.12.3] - 2026-06-17

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.3, `lz4rip` to 0.5.2.

## [0.12.2] - 2026-06-12

### Changed

- `compression_auto_train` option now defaults to `false`, matching `omq-proto` 0.17.1.
- *(deps)* Bump `omq-tokio` to 0.14.2, `omq-proto` to 0.17.1.

## [0.12.1] - 2026-06-12

### Removed

- `zstd` feature and `OMQ_COMPRESSION_LEVEL` constant. `lz4+tcp://` covers the compression use case.

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.1, `omq-proto` to 0.17.0.

## [0.12.0] - 2026-06-10

### Changed

- Port from `omq-compio` to `omq-tokio` backend. Jupyter notebook compatibility (tokio runtime coexists with running event loops).
- Set `arena_threshold` to 64 KiB (eliminates the 32 KiB message throughput cliff from gather-write refcount overhead on Python objects).
- *(deps)* Bump `omq-tokio` to 0.14.0, `omq-proto` to 0.16.0. Drop `omq-compio`, `blume`, `compio` dependencies.

## [0.11.0] - 2026-05-30

### Added

- Expose `on_mute`, `compression_level`, `compression_dict`, `compression_auto_train` options.

### Changed

- *(deps)* Bump `omq-compio` to 0.12.0, `omq-proto` to 0.15.0.

## [0.10.3] - 2026-05-25

### Fixed

- Cancel pump tasks before destroying socket.

## [0.10.2] - 2026-05-25

### Fixed

- `pyproject.toml` version was not bumped in 0.10.1.

## [0.10.1] - 2026-05-25

### Fixed

- Suppress `dead_code` warnings from PyO3 proc-macro call sites.

## [0.10.0] - 2026-05-25

### Changed

- *(deps)* Bump `omq-compio` to 0.11.0, `omq-proto` to 0.14.0, `blume` to 0.2.4, `yring` to 0.2.2.

## [0.9.0] - 2026-05-23

### Changed

- Async send bypasses the compio thread entirely — yring push runs
  inline on the Python thread, no future, no cross-thread hop.
- Async recv uses `loop.add_reader()` on the recv eventfd instead of
  routing through `compio_future_into_py`. Wakeup goes straight from
  epoll to a Python callback that pops the yring on the Python thread.
- Async throughput improved from ~9k msg/s to ~960k msg/s at 128 B
  (previously bottlenecked by ~100 µs per-message `call_soon_threadsafe`
  round-trip).
- Benchmark script (`scripts/update_perf.py`) now measures async
  throughput and latency (pyomq + pyzmq) and generates dual-axis SVG
  charts to `doc/charts/`.

### Added

- Native `_send_direct`, `_send_multipart_direct`, `_try_recv`,
  `_try_recv_multipart`, `_recv_fd` methods on `AsyncSocket` for the
  Python-side hot path.
- BLAKE3ZMQ authentication section in README.
- 7 new async tests: SNDMORE, RCVMORE, context manager, REQ/REP,
  unsubscribe, DEALER/ROUTER identity, close-while-pending.

## [0.8.1] - 2026-05-23

### Changed

- *(deps)* Bump `omq-compio` to 0.10.1, `yring` to 0.2.1.

## [0.8.0] - 2026-05-23

### Added

- CURVE client authentication via `socket.set_curve_auth()`: pass a list of
  allowed Z85 public keys (pure Rust check) or a Python callable receiving
  `PeerInfo` and returning bool. No ZAP protocol.
- `PeerInfo` class exposed to authenticator callbacks with a `public_key`
  property (40-byte Z85 bytes).

### Changed

- *(deps)* Bump `omq-compio` to 0.10.0.

## [0.7.1] - 2026-05-21

### Fixed

- Poller busy-wait fix from omq-compio 0.9.1.

### Changed

- *(deps)* Bump `omq-proto` to 0.12.0, `omq-compio` to 0.9.1.

## [0.7.0] - 2026-05-21

### Added

- CURVE encrypted sockets: `curve_server`, `curve_publickey`, `curve_secretkey`, `curve_serverkey` options wired through to the backend.
- PLAIN/CURVE socket tests and CURVE interop tests against pyzmq.
- CI smoke tests on built wheels before publishing.

### Removed

- `blake3zmq` feature from the published wheel (not yet wired up).

## [0.6.1] - 2026-05-21

### Fixed

- Fix example in README.
- Fix flaky CI port allocation with OS-assigned wildcard ports.

## [0.6.0] - 2026-05-20

### Added

- Socket attribute-style option access (`socket.linger = 0`, `socket.identity`, etc.).
- `Socket.poll(timeout, flags)` per-socket polling method.
- `Socket.set_hwm()` / `Socket.get_hwm()` / `hwm` property.
- `Socket.set_string()` / `Socket.get_string()` aliases.
- `Socket.send_serialized()` / `Socket.recv_serialized()` for custom serialization.
- `Socket.__repr__()` showing socket type.
- `Socket.underlying` property (returns self, pyzmq compat).
- `Context.closed` property.
- `Context.destroy(linger=None)` with socket tracking.
- `Poller.sockets` property.
- `zmq.select(rlist, wlist, xlist, timeout)` function.
- `zmq.zmq_version()`, `zmq.pyomq_version()`, `zmq.pyomq_version_info()`.
- `zmq.curve_keypair()` and `zmq.curve_public(secret)` (when curve feature compiled).
- `zmq.has()` now checks compiled features (curve, plain, lz4, zstd, blake3zmq).
- `ZMQVersionError` exception.
- 30+ missing pyzmq constants (ROUTING_ID, MECHANISM, PLAIN_*, SNDBUF, RCVBUF, device types, security mechanism IDs).
- `getsockopt` support for RECONNECT_IVL, RECONNECT_IVL_MAX, HEARTBEAT_IVL/TTL/TIMEOUT, HANDSHAKE_IVL, CONFLATE.
- No-op `setsockopt`/`getsockopt` for 15+ pyzmq compat constants.
- SNDBUF/RCVBUF wired through to socket options.
- PLAIN_SERVER/USERNAME/PASSWORD stored in overlay, wired to `MechanismConfig` when plain feature enabled.
- `socket_id()` on AsyncSocket (enables async Poller).
- Async parity: `asyncio.Poller`, all new Socket convenience methods, attribute access, `Context.closed`/`destroy()`.
- `CurveSecretKey::derive_public()` in omq-proto.
- `plain` Cargo feature forwarding to omq-compio.

### Removed

- Dead pyproject.toml extras (curve, blake3zmq, lz4, zstd, all). The published wheel includes all features.

### Fixed

- README install section: document that all features are built into the wheel.

## [0.5.0] - 2026-05-20

### Changed

- *(deps)* Bump `omq-compio` to 0.8.0, `omq-proto` to 0.10.0.

## [0.4.2] - 2026-05-20

### Changed

- *(deps)* Bump `omq-compio` to 0.7.0, `omq-proto` to 0.9.0.

## [0.4.1] - 2026-05-19

### Fixed

- Fix `pyproject.toml` version not matching `Cargo.toml` (maturin uses `pyproject.toml`).

## [0.4.0] - 2026-05-19

### Changed

- *(deps)* Bump `omq-compio` to 0.6.0, `omq-proto` to 0.9.0.

## [0.3.1] - 2026-05-18

### Fixed

- `destroy_socket`: wait for pump tasks to drain and call `sock.close()` before returning. Previously leaked driver tasks and buffers on every Context/Socket teardown cycle.

### Added

- Soak test suite (7 scenarios) covering PUSH/PULL throughput, reconnect storm, PUB/SUB churn, peer churn, REQ/REP cycles, context/socket creation churn, and large messages. Each monitors RSS for memory leaks.

## [0.3.0] - 2026-05-14

### Changed

- *(deps)* Bump `omq-compio` to 0.4.0 and `omq-proto` to 0.8.0.

## [0.2.4](https://github.com/paddor/omq.rs/compare/pyomq-v0.2.3...pyomq-v0.2.4) - 2026-05-12

### Changed

- *(deps)* Bump `omq-compio` to 0.2.12 and `omq-proto` to 0.4.0. Update `Cargo.lock`.

## [0.2.3](https://github.com/paddor/omq.rs/compare/pyomq-v0.2.2...pyomq-v0.2.3) - 2026-05-09

### Changed

- Commit `Cargo.lock` (omitted from 0.2.2). pyomq ships its own lockfile.

## [0.2.2](https://github.com/paddor/omq.rs/compare/pyomq-v0.2.1...pyomq-v0.2.2) - 2026-05-09

### Changed

- *(deps)* bump `pyproject.toml` version to match `Cargo.toml`. The two were
  out of sync; maturin reads `pyproject.toml` as the authoritative version.

## [0.2.1](https://github.com/paddor/omq.rs/compare/pyomq-v0.2.0...pyomq-v0.2.1) - 2026-05-09

### Changed

- *(deps)* replace `compio` git dep with `version = "0.19.0-rc.1"` and add
  `"time"` feature. Aligns with omq-compio's registry dep to avoid duplicate
  compio-runtime instances; `compio::time::sleep` was already used in the
  source but the feature was missing from Cargo.toml.

## [0.2.0](https://github.com/paddor/omq.rs/releases/tag/pyomq-v0.2.0) - 2026-05-04

### Added

- First PyPI release. Python binding for omq-compio (compio/io_uring backend).
  Linux x86_64 and aarch64 wheels; stable ABI covers Python 3.9+.
