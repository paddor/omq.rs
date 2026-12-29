# Changelog

## [Unreleased]

## [0.3.11] - 2026-12-29

### Changed

- Bundle `omq-tokio` 0.47.0.

### Fixed

- Compile on Ruby 4.1, which added fields to the C struct that describes a
  native type.

## [0.3.10] - 2026-12-27

### Changed

- Bundle `omq-tokio` 0.46.0 with lz4rip 0.12.23 and zrip 0.8.38, with all fixes
  since 0.42.0.
- REP drops a reply when `send_hwm` replies already wait for that client, as in
  libzmq. `send` waited instead, so a client that read no replies kept all
  others waiting.
- `send`, `bind`, `connect`, and `subscribe` on a closed socket raise `IOError`
  like `recv`. They raised `RuntimeError` ("socket not materialized").

### Fixed

- A blocking send on a socket with a send HWM of 1 or 2 could wait forever
  although its queue had space again.
- When several threads or fibers waited in `send` or `recv` on one socket, one
  of them could sleep forever although there was space or a message.
- Closing a socket could raise `IOError` ("stream closed in another thread") in
  threads that waited on other files, sockets included, and in a `close` that
  ran at the same time.
- A fiber in `recv` or `send` could sleep forever after another fiber closed the
  socket.
- When several threads waited in `wait_for_peer`, `wait_for_subscriber`, or for a
  monitor event, only one of them went on. The others raised `IOError` or slept
  on. `wait_readable` could take the signal of a thread in `recv`.
- `wait_for_peer` never returned on a STREAM socket. On other sockets, and in
  `wait_for_subscriber`, a peer with hundreds of subscriptions could go unnoticed
  on a busy computer.
- A monitor reports events that got lost, because the program did not read them in
  time, as `{event: :lagged, count: 236}`. They were gone without a word.
- In a forked child, the sockets that the parent has used are closed. `send` lost
  its message there, `recv` and `close` hung, and `inproc://` names of the parent
  were taken. When such a child exited, `wait_for_peer` and `wait_for_subscriber`
  of the parent returned although nobody was there.
- A forked child could crash or hang when it opened a socket, if
  `OMQ::Rust.io_threads` was greater than 1. On macOS it crashed always.
- An authenticator that was set before a fork is asked in the child, too. Its
  clients waited forever.
- `connect` and `bind` end on `Timeout.timeout`, `Thread#kill`, and Ctrl-C while
  they look up a name. They went on until the name server answered or the lookup
  failed, which can take ten seconds and more.
- With a fiber scheduler, `connect` and `bind` let the other fibers run while they
  look up a name. All of them stood still until the name server answered.
- `send` raises when it cannot send. These messages were lost without a word:
  - to an unknown peer with `router_mandatory: true`
  - over 16 MiB on a PEER socket without `max_message_size`
  - to a RADIO group with a name over 255 bytes
  - without any frame. A REQ socket also waited for the reply.
  - on PULL, SUB, DISH, and GATHER sockets
- `recv` raises on PUSH, PUB, RADIO, and SCATTER sockets, and does not wait
  forever.
- A REQ socket can send again once the server that had its request is gone. It
  raised "REQ must receive before sending again" from then on.
- `wait_readable` returns at once while messages wait. It could wait for the next
  one, if several had come at the same time.
- Opening a socket without enough file descriptors raises `Errno::EMFILE`, and
  works later. It raised `native Rust panic`, and from then on no socket could be
  opened or this one not even closed.
- `conflate: true` on a socket type without it raises `ArgumentError`, not
  `native Rust panic` at the first `bind` or `connect`.
- `close(linger: Float::INFINITY)` gave up after 30 seconds and dropped what was
  queued. A finite linger could take twice its time. A closing socket did not
  take messages meanwhile, so it waited in vain for a peer that had to send its
  own messages first.
- A process that ended while a CURVE or PLAIN authenticator ran hung forever. On
  TruffleRuby it still does.
- `close` waits only for the authenticator call that runs. It let the socket ask
  for all clients that waited, and ignored a `Timeout.timeout` or a `Thread#kill`
  meanwhile.
- A very large `send_hwm` or `recv_hwm`, such as 1,000,000,000, ended the process,
  because the socket reserved memory for all messages. With a HWM of zero, which
  means no limit, `try_send` could report a full queue.
- `conflate: true` on a receiving socket keeps only the last message of each
  peer. The socket kept all of them, up to its HWM, unless they arrived together.

## [0.3.9] - 2026-12-06

### Added

- `Socket#close(linger:)` closes with this linger instead of the configured
  one. `linger: 0` drops queued sends.

### Fixed

- GC of a socket that was never closed no longer waits for its close. It
  released the GVL in the middle of the sweep, so another Ruby thread could
  allocate and abort the process with `[BUG] object allocation during
  garbage collection phase`. The close lingers on the IO runtime instead
  of blocking GC for up to the linger.

## [0.3.8] - 2026-12-04

### Added

- `tcp_keepalive`, `tcp_keepalive_idle`, `tcp_keepalive_interval` and
  `tcp_keepalive_count` socket options. `true` enables TCP keepalive,
  `false` disables it, `nil` keeps the OS default. Unset timing options
  keep the OS defaults.
- `xpub_verbose` and `xpub_verboser` socket options: XPUB reports every
  subscribe, or every subscribe and cancel.

### Changed

- Bundle `omq-tokio` 0.42.0 with lz4rip 0.12.14 and zrip 0.8.34.
- XPUB reports a prefix's first subscribe and last cancel among its peers,
  as libzmq does, instead of every one.

## [0.3.7] - 2026-12-03

### Changed

- Bundle `omq-tokio` 0.41.0 with lz4rip 0.12.14 and zrip 0.8.34.
- `zstd+tcp://` follows the Zstd RFC (zeromq/rfc#201). A part above
  2^30 - 1 bytes goes out as several Zstandard frames, which omq-rs 0.3.6
  cannot decode: it closes the connection. Trained dictionaries get a
  Dictionary_ID that takes 2 bytes per frame instead of 4.
- `lz4+tcp://` writes JSON messages up to 5% smaller without a dictionary
  and compresses 1-64 KiB messages 6-10% faster. With a trained dictionary,
  `zstd+tcp://` frames of 64 B to 1 KiB JSON messages shrink 9-29%.
- A send on PUSH, DEALER, CLIENT, SCATTER, PAIR, and CHANNEL that finds
  room queues the message directly. 32 B PUSH/PULL is about 10% faster over
  TCP and IPC.

### Fixed

- `#close` waits for queued sends to flush and for the peer to close
  through the fiber scheduler instead of blocking the thread. A peer
  running as a fiber on the same thread, such as a Ruby-backed OMQ socket,
  could not read what was left and close its side, so the close took the
  whole linger time, 10 s without one.
- A `tcp://` or `ws://` dial that got its own port as its source connected
  to itself. It now drops that connection and retries.
- A graceful close with linger reads until the peer closes too or the
  linger runs out, so bytes the peer still sends no longer reset the
  connection and discard unsent output.
- PULL, SUB, DISH and GATHER keep reading after a write fails, so a failed
  heartbeat PING no longer drops the peer's last messages.
- `zstd+tcp://` decodes a frame without a Dictionary_ID without the
  dictionary. It closes the connection on a skippable frame, a frame that
  declares no content, or stray bytes after a part's last frame.

## [0.3.6] - 2026-11-28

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

## [0.3.5] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.2.

### Fixed

- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  so a subscriber that kept up lost most of a burst of 64 KiB messages.
  They now drop only at the send HWM, as in libzmq, so a stalled subscriber
  can hold up to that many messages.
- A send on an inproc connection could stay blocked when the peer opened
  its receive queue just as the send began to wait.

## [0.3.4] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.1. Receive rings, send pipes, and fan-out lanes
  start at 1024 slots and grow toward the HWM, so idle peers stay small.
  Adaptive `zstd+tcp://` picks better levels for senders that wait on
  replies.
- Build with zrip 0.8.27 and lz4rip 0.12.5. Zstd levels 3 and 4 write
  0.2-3.9% smaller output on inputs over 256 KiB, and level -7 compresses
  better but encodes slower. A Zstd dictionary whose repeat offsets exceed
  its content is rejected, as C zstd does. LZ4 with a dictionary compresses
  129-256 B messages 7-16% smaller and delivers about 11% more 256 B-16 KiB
  messages; without one, 256 KiB messages drop about 7%.

### Fixed

- ROUTER and PEER admit peers whose identity starts with a zero byte, as
  libzmq does. Only the 9-byte generated form stays reserved.
- A socket that stays readable no longer starves other sockets on its
  runtime worker. Under steady input, an `shm://` connection lets other
  connections on its IO thread run.

## [0.3.3] - 2026-11-21

### Changed

- Build with zrip 0.8.24. Zstd level -7 encodes 4-25% faster, decoding is
  faster, and 64-256 B dictionary frames are 12-24% smaller.

### Fixed

- Bundle `omq-tokio` 0.38.0. Zstd compression with a dictionary no longer
  panics or writes a frame the peer cannot decode.

## [0.3.2] - 2026-11-19

### Changed

- Build with zrip 0.8.18 (faster Zstd encoding and decoding) and lz4rip
  0.12.3 (same LZ4 output on every target).

### Fixed

- Bundle `omq-tokio` 0.37.1. On Linux, an `shm://` sender closes a
  disconnected connection's lease table, eventfds, and peer pidfd once its
  leases complete. Before, every reconnect could leave four descriptors
  open.

## [0.3.1] - 2026-11-17

### Fixed

- Bundle `omq-tokio` 0.37.0. An inproc connect to a bound endpoint,
  subscribe, unsubscribe, join and leave take effect before the
  publisher's next send, as in libzmq. Before, that send could miss them.
- Build with rustls 0.23.46 (RUSTSEC-2026-0285, -0346, -0348 and -0349),
  salsabox 0.1.1, zrip 0.8.17 and lz4rip 0.12.2.

## [0.3.0] - 2026-11-14

### Added

- `max_message_parts` limits the parts of one received message (default
  1024). `max_peer_subscriptions` limits the prefixes or groups one peer may
  hold on a PUB, XPUB or RADIO socket (default 65536). A negative value
  removes a limit.

### Changed

- Bundle `omq-tokio` 0.36.0. Messages queued on a `connect()` route
  survive a reconnect, as in libzmq. A peer that sends more than 1024
  message parts is disconnected, and one peer holds at most 65,536
  subscriptions or groups. An `ipc://` bind on a path with a live
  listener fails.

## [0.2.15] - 2026-11-12

### Changed

- Bundle `omq-tokio` 0.35.1. A connection driver with steady output
  pauses every 16 KiB, so other tasks and timers on its IO thread run on
  time.

## [0.2.14] - 2026-11-09

### Changed

- Bundle `omq-tokio` 0.35.0.

## [0.2.13] - 2026-11-04

### Changed

- Bundle `omq-tokio` 0.34.3. A silent peer is dropped once its announced
  PING TTL passes while a PING waits behind unsent output.
- Require `yring` 0.3.21 and `fanring` 0.3.10.

## [0.2.12] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.2. Single-peer receives no longer allocate when a
  message arrives mid-receive.

## [0.2.11] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.0. TCP REQ/REP round trips are faster.

## [0.2.10] - 2026-10-24

### Changed

- `compression_level` accepts -7..=4. zrip dropped level -8.
- Bundle `omq-tokio` 0.32.0. Monitors report subscribe and cancel
  messages from ZMTP 3.0 peers.

## [0.2.9] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.31.0. CURVE is faster and rejects low-order
  peer keys. RADIO over UDP sends large datagrams on macOS.

## [0.2.8] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.30.1 with SHM send pool fixes. WSS connections no
  longer stall with the end of a burst buffered in TLS.

## [0.2.7] - 2026-10-20

### Changed

- Bundle `omq-tokio` 0.30.0 and `omq-proto` 0.34.0 with adaptive Zstd
  levels, handshake flood limits, and wakeup and lifecycle fixes.

### Fixed

- Socket construction no longer releases the GVL under the materialization
  lock, and close serializes with wrapper setup.

## [0.2.6] - 2026-10-16

### Changed

- Require `omq-tokio` 0.29.0 and `omq-proto` 0.33.0 with the latest PEER
  limits and fan-out send readiness fixes.

## [0.2.5] - 2026-10-15

### Fixed

- Admit REQ/REP messages when Ruby receives them, so prefetched requests
  cannot redirect replies or advance request/reply state.
- Capture REP reply destinations at application send and preserve them
  across backpressure retries.
- Require `omq-tokio` 0.28.1 and `omq-proto` 0.32.1 to reject unrelated
  REQ replies and REP requests without a body frame.

## [0.2.4] - 2026-10-15

### Fixed

- Make the packaged native manifest independent of the development workspace
  so installation works outside the source checkout.
- Check the packaged manifest in CI and require an isolated gem installation
  and messaging smoke test before publication.

### Changed

- Require `omq-proto` 0.32.0 and `omq-tokio` 0.28.0 with LZ4/Zstd arenas.

## [0.2.3] - 2026-10-14

### Changed

- Bundle `omq-tokio` 0.26.0 and `omq-proto` 0.30.0, including Linux
  shared-memory endpoints.

## [0.2.2] - 2026-10-07

- Bundle `omq-tokio` 0.25.0 and `omq-proto` 0.29.0 with bounded receive
  queues, ZMTP compliance fixes, and reconnect improvements.

### Changed

- Name authentication worker threads so lifecycle checks track owned workers.
- Require `omq-proto` 0.29.0, `omq-tokio` 0.25.0, and published
  `yring` 0.3.20.
  Workspace checks now exercise the current core through local patches.

### Fixed

- Subscribe to monitor events before socket materialization returns. Arm monitor
  waits before polling and retry stale wakes within the receive deadline.

## [0.2.1] - 2026-09-19

### Changed

- Bundle the current OMQ core release.

## [0.2.0] - 2026-09-04

- Add PLAIN username/password allowlists and authentication callbacks through
  `plain_auth:` and `Socket#set_plain_auth`.
- Expand authenticator peer metadata with transport address and PLAIN
  credentials.
- Require explicit PLAIN server policy; bare PLAIN server mode fails closed.
- Reject CURVE public keys that do not match the configured secret key.
- Require `omq-proto` 0.27.0 and `omq-tokio` 0.22.0.

## [0.1.2] - 2026-09-01

- Route `Socket#try_recv` directly through the native nonblocking receive path.
- Avoid Ruby-side batch array churn in hot polling loops.

## [0.1.1] - 2026-08-23

- Document the full public API and publish the RubyDoc documentation link.
- Reject unknown socket options instead of silently ignoring misspellings.
- Make peer, subscriber, and monitor waits stop cleanly when a socket closes.
- Release the CURVE auth-worker mutex before joining its thread during close.
- Add mixed transport, protocol, lifecycle, and resource soak coverage.
- Require `omq-proto` 0.26.1 and `omq-tokio` 0.21.4.

## [0.1.0] - 2026-08-20

- Add standalone `omq-rs` Ruby binding with all 20 OMQ socket types.
- Add PLAIN and CURVE sockets, Z85 key generation, CURVE client authentication,
  and pyzmq CURVE interoperability.
- Add LZ4/zstd transports and compression options.
- Add socket lifecycle monitoring with Fiber-aware waits.
- Add receive wake and monitor-fd hooks for backend adapters.
- Support Ractor-owned sockets and cross-Ractor inproc/TCP messaging on Ruby 4.
- Support synchronous sockets on TruffleRuby and test them in CI.
