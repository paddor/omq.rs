# OMQ.go Changelog

## [Unreleased]

## [0.2.9] - 2026-12-27

### Changed

- Bundle `omq-tokio` 0.46.0 with lz4rip 0.12.23 and zrip 0.8.38, with all fixes
  since 0.42.0.

### Fixed

- `Socket.Send` and `SendTimeout` could return `ErrTimeout` or `ErrCanceled`
  for a message that was sent, if the context ended at that moment.
- `SocketChannels.Close` could drop a received message although `Rx` had room.
- A received message that found `Rx` full when `SocketChannels` ended, by `Close`
  or with `OverrunReturnError`, was dropped. It now goes back to the socket.
- After a `Socket.Run` that left messages no peer had taken yet, a later
  send or `Close` could wait on after its context or linger had ended.
- In `Socket.Run`, a PUSH or SCATTER send of 8 to 16 MiB could wait forever
  after a send of another size, although all earlier messages were gone.
- In `Socket.Run`, `TrySend` of 16 MiB or more no longer waits for earlier
  messages, and `Send` of such a body ends with its context meanwhile.
- In `Socket.Run` on PUSH and SCATTER, multipart messages and bodies of
  16 MiB or more no longer overtake single-part messages sent before them.
  `TrySend` returns `ErrAgain` until the socket has taken those. A body of
  that size no longer waits until peers have received them.
- A PUB, XPUB or RADIO over `ws://`, or over `tcp://` with CURVE, sends in order
  and keeps up to its send HWM of messages for a subscriber. A burst could
  arrive out of order, and drop messages although the queue had space.
- `ReceiveAny` and `Poller` could wait on although messages were there, if a
  `Recv` of another goroutine on the same socket ran at that moment.
- In `Socket.Run`, `RecvInto` dropped a message of more than 4 MiB with a
  `ConfigError`, however large the buffer was.
- `Socket.Run` dropped up to 512 messages that it had read ahead and `fn` had
  not received by the time it returned. Later receives now get them, in order.
- In `Socket.Run`, `BoundSocket.RecvInto` did not see messages that an earlier
  `Recv` had read ahead. It could wait on although they were there, or return
  later ones first.
- Calls on a socket no longer wait for a `Send` or `Recv` of another goroutine
  that waits. `Connect`, `Subscribe`, a `Send` beside a `Recv` or a `Recv` with
  a timeout were stuck behind it, and `Socket.Channels` on `PAIR`, `DEALER`,
  `ROUTER` and other two-way sockets did not send while nothing arrived.
- `Socket.Run` returned while its function was still running, if the context
  ended. It now returns what the function returns.
- `Socket.Close` and `Context.Close` were stuck while a function in
  `Socket.Run` waited in a receive or send. These calls now return
  `ErrClosed`.
- One message that a socket refused, such as one to an unknown peer with
  `RouterMandatory`, ended the sending of `SocketChannels` for good: later
  sends to `Tx` blocked. Now only that message is dropped, with its error in
  `Errors`.
- After `Socket.Close`, the goroutines of `SocketChannels` kept running and
  `Errors` stayed open until `SocketChannels.Close`.
- Closing the context that a `ShareKey` came from aborted the process if a
  context from `OpenShared` still had a socket. The native context now ends
  with the last of its handles.
- `Context.Close` dropped messages that a `Socket.Run` had sent and the socket
  not taken yet, whatever its linger. Only `Socket.Close` kept them.
- `Context.Close` closes all sockets at once. Calls that waited on one were
  held up by the linger of others.
- `Socket.Close` could take twice the linger after a `Socket.Run`.
- `Proxy` forwards both ways at the same time. When one side did not take
  messages, it stopped forwarding the other way too, which could block both
  peers for good, and it ignored `Control`.
- When `Proxy` ends, a message it could not forward yet goes back to its socket
  instead of being dropped.

## [0.2.8] - 2026-12-06

### Fixed

- Closing a socket while a goroutine receives on it no longer corrupts the
  heap: close canceled the receive through a handle the receive could free
  meanwhile. This aborted with `malloc(): unaligned tcache chunk detected`.
- A call racing with close no longer sends on a closed channel, a data
  race `go test -race` reported.
- `Socket.Run` on PUSH and SCATTER no longer drops messages that
  `BoundSocket` sends queued but the socket could not take yet, such as
  before the first peer attached. `Run` still returns at once; the ring's
  worker hands those messages to the socket afterwards. Later sends wait
  behind them, and `Close` gives them the linger.

## [0.2.7] - 2026-12-04

### Added

- `XPubVerbose` and `XPubVerboser` socket options: XPUB reports every
  subscribe, or every subscribe and cancel.

### Changed

- Bundle `omq-tokio` 0.42.0 with lz4rip 0.12.14 and zrip 0.8.34.
- Without a dictionary, `lz4+tcp://` writes JSON messages up to 5% smaller
  and compresses 1-64 KiB messages 6-10% faster. With a trained dictionary,
  `zstd+tcp://` frames of 64 B to 1 KiB JSON messages shrink 9-29%.
- `zstd+tcp://` follows the Zstd RFC (zeromq/rfc#201). A part above
  2^30 - 1 bytes goes out as several Zstandard frames, which OMQ.go 0.2.6
  cannot decode: it closes the connection. Trained dictionaries get a
  Dictionary_ID that takes 2 bytes per frame instead of 4.
- XPUB reports a prefix's first subscribe and last cancel among its peers,
  as libzmq does, instead of every one.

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

## [0.2.6] - 2026-11-28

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

## [0.2.5] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.2.

### Fixed

- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  so a subscriber that kept up lost most of a burst of 64 KiB messages.
  They now drop only at the send HWM, as in libzmq, so a stalled subscriber
  can hold up to that many messages.
- A send on an inproc connection could stay blocked when the peer opened
  its receive queue just as the send began to wait.

## [0.2.4] - 2026-11-25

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

## [0.2.3] - 2026-11-21

### Changed

- Build with zrip 0.8.24. Zstd level -7 encodes 4-25% faster, decoding is
  faster, and 64-256 B dictionary frames are 12-24% smaller.

### Fixed

- Bundle `omq-tokio` 0.38.0. Zstd compression with a dictionary no longer
  panics or writes a frame the peer cannot decode.

## [0.2.2] - 2026-11-19

### Changed

- Build with zrip 0.8.18 (faster Zstd encoding and decoding) and lz4rip
  0.12.3 (same LZ4 output on every target).

### Fixed

- Bundle `omq-tokio` 0.37.1. On Linux, an `shm://` sender closes a
  disconnected connection's lease table, eventfds, and peer pidfd once its
  leases complete. Before, every reconnect could leave four descriptors
  open.

## [0.2.1] - 2026-11-17

### Fixed

- Bundle `omq-tokio` 0.37.0. An inproc connect to a bound endpoint,
  subscribe, unsubscribe, join and leave take effect before the
  publisher's next send, as in libzmq. Before, that send could miss them.
- Build with rustls 0.23.46 (RUSTSEC-2026-0285, -0346, -0348 and -0349),
  salsabox 0.1.1, zrip 0.8.17 and lz4rip 0.12.2.

## [0.2.0] - 2026-11-14

### Added

- `MaxMessageParts` limits the parts of one received message (default 1024).
  `MaxPeerSubscriptions` limits the prefixes or groups one peer may hold on
  a PUB, XPUB or RADIO socket (default 65536). `NoMaxMessageParts` and
  `NoMaxPeerSubscriptions` remove the limits.

### Changed

- Bundle `omq-tokio` 0.36.0. Messages queued on a `connect()` route
  survive a reconnect, as in libzmq. A peer that sends more than 1024
  message parts is disconnected, and one peer holds at most 65,536
  subscriptions or groups. An `ipc://` bind on a path with a live
  listener fails.

## [0.1.16] - 2026-11-12

### Changed

- Bundle `omq-tokio` 0.35.1. A connection driver with steady output
  pauses every 16 KiB, so other tasks and timers on its IO thread run on
  time.

## [0.1.15] - 2026-11-09

### Changed

- Bundle `omq-tokio` 0.35.0.

## [0.1.14] - 2026-11-04

### Changed

- Bundle `omq-tokio` 0.34.3. A silent peer is dropped once its announced
  PING TTL passes while a PING waits behind unsent output.

## [0.1.13] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.2. Single-peer receives no longer allocate when a
  message arrives mid-receive.

## [0.1.12] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.0. TCP REQ/REP round trips are faster.

## [0.1.11] - 2026-10-24

### Changed

- `CompressionLevel` accepts -7..=4. zrip dropped level -8.
- Bundle `omq-tokio` 0.32.0. Monitors report subscribe and cancel
  messages from ZMTP 3.0 peers.

## [0.1.10] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.31.0. CURVE is faster and rejects low-order
  peer keys. RADIO over UDP sends large datagrams on macOS.

## [0.1.9] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.30.1 with SHM send pool fixes. WSS connections no
  longer stall with the end of a burst buffered in TLS.

## [0.1.8] - 2026-10-20

### Changed

- Bundle `omq-tokio` 0.30.0 and `omq-proto` 0.34.0 with adaptive Zstd
  levels, handshake flood limits, and wakeup and lifecycle fixes.

### Fixed

- A peer that resets a connection no longer terminates the Go program with
  SIGPIPE.

## [0.1.7] - 2026-10-16

### Changed

- Bundle `omq-tokio` 0.29.0 and `omq-proto` 0.33.0 with configurable PEER
  queue limits and corrected fan-out send readiness.

## [0.1.6] - 2026-10-15

### Changed

- Bundle `omq-tokio` 0.28.0 and `omq-proto` 0.32.0 with LZ4/Zstd arena
  compression for batches of small messages. Compressed peers require the
  updated transport revisions.


## [0.1.5] - 2026-10-14

### Changed

- Bundle `omq-tokio` 0.26.0 and `omq-proto` 0.30.0.

### Fixed

- `Send`, `SendTimeout`, `BoundSocket.Send`, `SendBlocking`, `RecvInto`, and
  `ReceiveAny` park until woken or canceled instead of retrying on 50 us to
  1 ms timers. An idle send ring no longer wakes its worker thread 20,000
  times per second.

## [0.1.4] - 2026-10-07

### Changed

- Bundle `omq-tokio` 0.25.0 and `omq-proto` 0.29.0 with bounded receive
  queues, ZMTP compliance fixes, and reconnect improvements.

## [0.1.3] - 2026-09-19

### Changed

- Bundle the current OMQ core release.

## [0.1.2] - 2026-09-04

- Pass the transport peer address to PLAIN authentication callbacks.
- Reject CURVE public keys that do not match the configured secret key.
- Bundle `omq-tokio` 0.22.0 and `omq-proto` 0.27.0.

## [0.1.1] - 2026-08-23

- Block scalar receives in native code instead of polling from Go.
- Reduce scalar request/reply latency.
- Preserve receives that complete at the timeout boundary.
- Preserve `SERVER` routing IDs across native receive and send calls.
- Bound shutdown and churn operations under backpressure.
- Add mixed transport, protocol, lifecycle, and resource soak coverage.

## [0.1.0] - 2026-08-16

- First release of the Go binding for OMQ.rs.
