# OMQ.Net Changelog

## [Unreleased]

## [0.3.7] - 2026-12-27

### Changed

- Bundle `omq-libzmq` 0.20.0 on `omq-tokio` 0.46.0, with all fixes since 0.14.0.
- `SendAsync(Message)` costs about as much as `SendAsync` of one frame when the
  socket has room. It always went through a task of the native library.

### Fixed

- Canceling `SendAsync` throws only when the message was not sent. When it was
  sent in the same moment, the call threw too, and a program that sent the
  message again sent it twice.
- `SendAsync(Message)` before the first `Bind` or `Connect` waits for a peer, and
  a send that fails has the error of `Send`, such as the one for a ROUTER without
  that peer. All of them failed as if the context had been closed (ETERM).
- A multipart `Send` or `TrySend` that fails leaves nothing behind. Its first
  frames came in front of the next message, for example after an XPUB with
  `XPubNoDrop` was full, or when a later frame was larger than the
  `MaxMessageSize` of the context. An empty `Message` throws; it was ignored.
- Blocking calls go on after a signal that .NET handles itself. They threw with
  errno 4, for example a `Receive` in the main thread when a child process ended.
- `Monitor.Dispose` after `Context.Shutdown` closes the monitor. It threw and left
  its socket open.
- A `Context` and its sockets that are not disposed no longer keep the process from
  exiting. The finalizer thread could wait for ever for the sockets that it had
  yet to close, and nothing else was finalized after that.
- `SendAsync` sends in the order of the calls. Calls that were not awaited in
  between overtook each other when the socket was full or not connected yet, or
  with `Message` at any time.
- `SendAsync` after `Send` with `more: true` ends that message also when it has to
  wait. It went out alone, and the first frames came in front of the next message.
- `Dispose` of a `Monitor` that a newer one of the same socket has replaced leaves
  the newer one alone. It ended that one too.
- `MonitorEventType` has `HandshakeFailedProtocol` and `HandshakeFailedAuth`. The
  monitor reported them as the numbers 8192 and 16384 without a name.
- A `Context` that is not disposed no longer keeps the finalizer thread from the
  other objects of the process while its sockets have messages for a peer that does
  not come. Such a context ends in a background thread.
- On macOS, `TrySend` and `TryReceive` return `false` when they would have to wait,
  and `SendAsync` and `ReceiveAsync` wait. All of them threw an `OmqException` with
  errno 35, because only the EAGAIN of Linux was known.

## [0.3.6] - 2026-11-28

### Changed

- Bundle `omq-libzmq` 0.14.0 on `omq-tokio` 0.40.0, with lz4rip 0.12.10
  and zrip 0.8.30.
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

- Bundle `omq-libzmq` 0.13.2 on `omq-tokio` 0.39.2.

### Fixed

- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  so a subscriber that kept up lost most of a burst of 64 KiB messages.
  They now drop only at the send HWM, as in libzmq, so a stalled subscriber
  can hold up to that many messages.
- A send on an inproc connection could stay blocked when the peer opened
  its receive queue just as the send began to wait.

## [0.3.4] - 2026-11-25

### Changed

- Bundle `omq-libzmq` 0.13.1 on `omq-tokio` 0.39.1. Queues start at 1024
  slots and grow toward the HWM, so idle sockets stay small. Received frames
  from 128 KiB through 8 MiB skip one copy. Adaptive `zstd+tcp://` picks
  better levels for senders that wait on replies.
- Build with zrip 0.8.27 and lz4rip 0.12.5. Zstd levels 3 and 4 write
  0.2-3.9% smaller output on inputs over 256 KiB, and level -7 compresses
  better but encodes slower. A Zstd dictionary whose repeat offsets exceed
  its content is rejected, as C zstd does. LZ4 with a dictionary compresses
  129-256 B messages 7-16% smaller and delivers about 11% more 256 B-16 KiB
  messages; without one, 256 KiB messages drop about 7%.

### Fixed

- A send or receive HWM of 0 means no limit, as in libzmq.
- Routing IDs may start with a zero byte, as in libzmq. Only the 9-byte form
  OMQ generates stays reserved.
- `tcp://` endpoints accept unbracketed IPv6 hosts, such as
  `tcp://::1:5555`, like libzmq. The port follows the last colon.
- Under steady input, an `shm://` connection lets other connections on its
  IO thread run.

## [0.3.3] - 2026-11-21

### Changed

- Build with zrip 0.8.24. Zstd level -7 encodes 4-25% faster, decoding is
  faster, and 64-256 B dictionary frames are 12-24% smaller.

### Fixed

- Bundle `omq-libzmq` 0.12.0 on `omq-tokio` 0.38.0. Zstd compression with a
  dictionary no longer panics or writes a frame the peer cannot decode.

## [0.3.2] - 2026-11-19

### Changed

- Build with zrip 0.8.18 (faster Zstd encoding and decoding) and lz4rip
  0.12.3 (same LZ4 output on every target).

### Fixed

- Bundle `omq-libzmq` 0.11.4 on `omq-tokio` 0.37.1. On Linux, an `shm://`
  sender closes a disconnected connection's lease table, eventfds, and peer
  pidfd once its leases complete. Before, every reconnect could leave four
  descriptors open.

## [0.3.1] - 2026-11-17

### Changed

- `ReceiveAsync` and `Monitor.ReceiveAsync` wait on `omq-libzmq`'s ready
  callback instead of 100 ms `zmq_poll` slices on thread-pool threads. A
  waiting receive holds no thread and no socket lock, so idle receives no
  longer delay others, and `Dispose` fails a pending receive at once.
- Receives return queue slots to a blocked sender in batches, at libzmq's
  low-water mark, so the sender wakes once per batch.

### Fixed

- Bundle `omq-libzmq` 0.11.3 on `omq-tokio` 0.37.0. An inproc connect to a
  bound endpoint, subscribe, unsubscribe, join and leave take effect
  before the publisher's next send, as in libzmq. Before, that send could
  miss them.
- Build with rustls 0.23.46 (RUSTSEC-2026-0285, -0346, -0348 and -0349),
  salsabox 0.1.1, zrip 0.8.17 and lz4rip 0.12.2.

## [0.3.0] - 2026-11-14

### Added

- `SocketOption.MaxMessageParts` and `SocketOption.MaxPeerSubscriptions`
  limit the parts of one received message and the prefixes or groups one
  peer may hold; `-1` removes the limit.

### Changed

- `Poller.Wait` and `Poller.WaitAsync` blocked when the context shuts down
  throw `OmqException` with `ETERM`. Before, they reported the socket as
  readable.
- Bundle `omq-libzmq` 0.11.0 on `omq-tokio` 0.36.0. Messages queued on a
  `connect()` route survive a reconnect, as in libzmq. A peer that sends
  more than 65,536 message parts is disconnected, and one peer holds at
  most 1,048,576 subscriptions or groups. An `ipc://` bind on a path with
  a live listener fails with `EADDRINUSE`.

## [0.2.14] - 2026-11-12

### Changed

- Bundle `omq-libzmq` 0.10.1 on `omq-tokio` 0.35.1. A connection driver
  with steady output pauses every 16 KiB, so other tasks and timers on its
  IO thread run on time.

## [0.2.13] - 2026-11-09

### Changed

- Bundle `omq-libzmq` 0.10.0 on `omq-tokio` 0.35.0. On Windows,
  socket creation fails when its wakeup events cannot be created,
  instead of returning a socket whose receives spin.

## [0.2.12] - 2026-11-04

### Changed

- Bundle `omq-tokio` 0.34.3. A silent peer is dropped once its announced
  PING TTL passes while a PING waits behind unsent output.

## [0.2.11] - 2026-11-03

### Changed

- Bundle `omq-libzmq` built on `omq-tokio` 0.34.2. Single-peer receives no
  longer allocate when a message arrives mid-receive.

## [0.2.10] - 2026-11-03

### Changed

- Bundle `omq-libzmq` 0.9.0. TCP REQ/REP round trips are faster.

## [0.2.9] - 2026-10-24

### Changed

- Bundle `omq-libzmq` 0.7.0.

## [0.2.8] - 2026-10-22

### Changed

- Bundle `omq-libzmq` 0.6.0. CURVE is faster and rejects low-order
  peer keys. RADIO over UDP sends large datagrams on macOS.

## [0.2.7] - 2026-10-22

### Changed

- Bundle `omq-libzmq` 0.5.27 with SHM send pool fixes. WSS connections no
  longer stall with the end of a burst buffered in TLS.

## [0.2.6] - 2026-10-20

### Changed

- Bundle `omq-libzmq` 0.5.26 with adaptive Zstd levels, `ZMQ_TCP_MAXRT`
  support, handle type checks, and atomic multipart sends across `EAGAIN`.

### Fixed

- `Monitor.ReceiveAsync` throws `OperationCanceledException` when `Dispose`
  stops the monitor mid-receive, instead of `OmqClosedException` from the
  closed reader.

## [0.2.5] - 2026-10-16

### Changed

- Bundle `omq-libzmq` 0.5.25 with STREAM routing fixes and configurable PEER
  queue byte limits.

## [0.2.4] - 2026-10-15

### Changed

- Bundle `omq-libzmq` 0.5.23 with LZ4/Zstd arena compression for batches of
  small messages. Compressed peers require the updated transport revisions.


## [0.2.3] - 2026-10-14

### Changed

- Bundle `omq-libzmq` 0.5.22 and avoid an extra managed copy on sends.

### Fixed

- `SendAsync(ReadOnlyMemory<byte>)` on a full queue parks in the native async
  send instead of spinning on a poller that always reports writable.

## [0.2.2] - 2026-10-07

### Changed

- Bundle `omq-libzmq` 0.5.21 with receive fairness, request/reply routing,
  and ZMTP compliance fixes.

## [0.2.1] - 2026-09-19

### Changed

- Bundle the current OMQ core release.

## [0.2.0] - 2026-09-04

### Added

- Fixed username/password policy for PLAIN servers through
  `ConfigurePlainServer`.

### Fixed

- Preserve SERVER routing IDs in asynchronous message sends.
- Make zero-duration asynchronous poll waits perform a nonblocking poll.
- Return the copied length when receiving a frame larger than the supplied
  `ReceiveInto` buffer.

### Changed

- Make `ReceiveInto` write directly into the caller's span and return the
  number of bytes copied, removing temporary payload allocations and copies.
- Require credentials when configuring a PLAIN server instead of enabling an
  allow-all mode.
- Bundle `omq-libzmq` 0.5.16.

## [0.1.3]

### Fixed

- Serialize managed socket migration and native handle leases across async
  operations and disposal.
- Return resolved endpoints from wildcard `bind()` calls.
- Preserve multipart messages in mixed protocol soak exchanges.
- Bound cancellation, churn, and shutdown paths under backpressure.

### Changed

- Add mixed transport, protocol, lifecycle, and resource soak coverage.
- Bundle `omq-libzmq` 0.5.15.

## [0.1.2]

### Added

- XML documentation for the public API, included in the NuGet package for
  IntelliSense.
- Contributor, test, benchmark, and packaging instructions in
  `DEVELOPMENT.md`.

### Changed

- Trim the README to installation, API, and performance context.
- Set the next package version to `0.1.2`.

## [0.1.1]

### Added

- First NuGet release of OMQ.Net.
- `net8.0` and `net10.0` managed assemblies with Linux, macOS, and Windows
  x64 native assets.
- Synchronous and cancellation-aware asynchronous socket operations.
- All OMQ socket types, multipart messages, polling, monitors, proxies,
  CURVE key helpers, PLAIN/CURVE configuration, and lifecycle tests.
