# OMQ.beam Changelog

## [Unreleased]

## [0.4.5] - 2026-12-27

### Changed

- Bundle `omq-tokio` 0.46.0 with lz4rip 0.12.23 and zrip 0.8.38, with all fixes
  since 0.42.0.

### Fixed

- A PUB, XPUB or RADIO over `ws://`, or over `tcp://` with CURVE, sends in order
  and keeps up to its send HWM of messages for a subscriber. A burst could
  arrive out of order, and drop messages although the queue had space.
- With `conflate`, `poll/2` and `select/4` leave the message in the socket, so
  the next receive returns the newest one. It returned the message that the
  poll had seen, however many came after it.
- A socket that is garbage collected with unsent messages no longer blocks a
  scheduler thread until a peer took them, which stopped the processes of that
  scheduler, for ever without a peer. The messages still go out, for as long as
  the `linger` option says, or without a limit if it was never set.
- `close/2` with a linger waits in `receive`, not on a dirty scheduler, so
  lingering closes no longer hold up file IO and other sockets. When the caller
  dies, the messages still go out.
- `close/1` follows the `linger` option, which was ignored. It can be set until
  the close, and is still 0 by default.
- `poll/2` and `select/4` without a timeout, `proxy/2,3` and
  `proxy_steerable/4` end when one of their sockets is closed. They waited for
  ever.
- `proxy/2,3` and `proxy_steerable/4` return the error when a message cannot be
  sent on, such as a timeout by `sndtimeo`, as `zmq_proxy` does. They dropped
  the message and went on.
- When the last frame of a message sent with `sndmore` fails with `would_block`
  or `timeout`, sending that frame again sends the whole message. The earlier
  frames were lost, so the last one arrived alone.

## [0.4.4] - 2026-12-06

### Changed

- Bundle `omq-tokio` 0.42.0 with lz4rip 0.12.14 and zrip 0.8.34.
- Without a dictionary, `lz4+tcp://` writes JSON messages up to 5% smaller
  and compresses 1-64 KiB messages 6-10% faster. With a trained dictionary,
  `zstd+tcp://` frames of 64 B to 1 KiB JSON messages shrink 9-29%.
- `zstd+tcp://` follows the Zstd RFC (zeromq/rfc#201). A part above
  2^30 - 1 bytes goes out as several Zstandard frames, which omq 0.4.3
  cannot decode: it closes the connection. Trained dictionaries get a
  Dictionary_ID that takes 2 bytes per frame instead of 4.
- XPUB reports a prefix's first subscribe and last cancel among its peers,
  as libzmq does, instead of every one. `xpub_verbose` reports every
  subscribe instead of being ignored, and `xpub_verboser` (new) every
  subscribe and cancel.
- Unset `tcp_keepalive_idle`, `_intvl` and `_cnt` keep the OS defaults
  instead of 60 s, 10 s and 3. A negative value unsets one instead of
  setting it to 0.

### Fixed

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

## [0.4.3] - 2026-11-28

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

## [0.4.2] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.2.

### Fixed

- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  so a subscriber that kept up lost most of a burst of 64 KiB messages.
  They now drop only at the send HWM, as in libzmq, so a stalled subscriber
  can hold up to that many messages.
- A send on an inproc connection could stay blocked when the peer opened
  its receive queue just as the send began to wait.

## [0.4.1] - 2026-11-25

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

- `send`, `recv`, `poll`, `monitor_recv`, `wait_connected`, and
  `wait_subscribed` wait in `receive` instead of on a dirty IO scheduler. A
  waiting process can be killed, so VM shutdown no longer hangs on a
  blocked `recv`. Many waiting processes no longer starve file IO and
  other dirty IO work.
- Collecting an open socket after `term/1` no longer aborts the VM.
- ROUTER and PEER admit peers whose identity starts with a zero byte, as
  libzmq does. Only the 9-byte generated form stays reserved.
- A socket that stays readable no longer starves other sockets on its
  runtime worker. Under steady input, a `quic://` or `shm://` connection
  lets other connections on its IO thread run.

## [0.4.0] - 2026-11-21

### Added

- `ws://`, `wss://`, and `quic://` endpoints. The NIF builds the `ws`,
  `quic`, and `webtransport` features by default, and `has/1` reports them.
- Options with omq-libzmq IDs: `omq_ws_allowed_origins` lists the browser
  origins WebSocket listeners admit, `wss_*` set WSS certificates and
  trust, and `omq_quic_*` set QUIC certificates, trust, browser origins,
  and the WebTransport path. Browsers connect through OMQ.ts
  (`@paddor/omq`).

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
- Build with salsabox 0.1.1, zrip 0.8.17 and lz4rip 0.12.2.

## [0.3.0] - 2026-11-14

### Added

- `omq_max_message_parts` (1101) and `omq_max_peer_subscriptions` (1102)
  socket options, with Elixir and Gleam constants. -1 means no limit.

### Changed

- Bundle `omq-tokio` 0.36.0. Messages queued on a `connect()` route
  survive a reconnect, as in libzmq. A peer that sends more than 1024
  message parts is disconnected, and one peer holds at most 65,536
  subscriptions or groups. An `ipc://` bind on a path with a live
  listener fails.

## [0.2.14] - 2026-11-12

### Changed

- Bundle `omq-tokio` 0.35.1. A connection driver with steady output
  pauses every 16 KiB, so other tasks and timers on its IO thread run on
  time.

## [0.2.13] - 2026-11-09

### Changed

- Bundle `omq-tokio` 0.35.0.

## [0.2.12] - 2026-11-04

### Changed

- Bundle `omq-tokio` 0.34.3. A silent peer is dropped once its announced
  PING TTL passes while a PING waits behind unsent output.

## [0.2.11] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.2. Single-peer receives no longer allocate when a
  message arrives mid-receive.

## [0.2.10] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.0. TCP REQ/REP round trips are faster.

## [0.2.9] - 2026-10-24

### Changed

- `omq_compression_level` accepts -7..=4. zrip dropped level -8.
- Bundle `omq-tokio` 0.32.0. Monitors report subscribe and cancel
  messages from ZMTP 3.0 peers.

## [0.2.8] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.31.0. CURVE is faster and rejects low-order
  peer keys. RADIO over UDP sends large datagrams on macOS.

## [0.2.7] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.30.1 with SHM send pool fixes. WSS connections no
  longer stall with the end of a burst buffered in TLS.

## [0.2.6] - 2026-10-20

### Changed

- Bundle `omq-tokio` 0.30.0 and `omq-proto` 0.34.0 with adaptive Zstd
  levels, handshake flood limits, and wakeup and lifecycle fixes.

### Fixed

- Incomplete mechanism options are rejected, and credential setup
  serializes with socket materialization.

## [0.2.5] - 2026-10-16

### Changed

- Bundle `omq-tokio` 0.29.0 and `omq-proto` 0.33.0 with configurable PEER
  queue limits and corrected fan-out send readiness.

## [0.2.4] - 2026-10-15

### Changed

- Bundle `omq-tokio` 0.28.0 and `omq-proto` 0.32.0 with LZ4/Zstd arena
  compression for batches of small messages. Compressed peers require the
  updated transport revisions.


## [0.2.3] - 2026-10-14

### Changed

- Bundle `omq-tokio` 0.26.0 and `omq-proto` 0.30.0.

### Fixed

- Timed sends, monitor receives, and `wait_any` park until woken instead of
  polling every 1-10 ms.

## [0.2.2] - 2026-10-07

- Bundle `omq-tokio` 0.25.0 and `omq-proto` 0.29.0 with bounded receive
  queues, ZMTP compliance fixes, and reconnect improvements.

- Use the current backend's 10-second setup deadline and reconnect behavior.
- Keep initial DNS errors visible; retry later resolution failures internally.

## [0.2.1] - 2026-09-19

### Changed

- Bundle the current OMQ core release.

## [0.2.0] - 2026-09-04

- Add fixed PLAIN server credentials to the Erlang, Elixir, and Gleam APIs.
- Require explicit PLAIN server policy; bare PLAIN server mode fails closed.
- Reject CURVE public keys that do not match the configured secret key.
- Expand generated Erlang API documentation.
- Bundle `omq-tokio` 0.22.0.

## [0.1.0] - 2026-09-01

- First Hex releases of the `omq`, `omq_elixir`, and `omq_gleam` packages.
- Provide all 20 OMQ socket types, PLAIN and CURVE security, compression,
  monitoring, polling, proxies, and context sharing across wrappers.
