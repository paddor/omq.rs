# OMQ.zig Changelog

## [Unreleased]

## [0.2.7] - 2026-12-27

### Changed

- Bundle `omq-libzmq` 0.20.0 on `omq-tokio` 0.46.0, with all fixes since 0.14.0.

### Fixed

- `sendMultipart` sends the whole message or nothing. When the last part would
  have blocked or was too large, the parts before it went out in front of the
  next message. Without parts it returns `error.Invalid`, not success.
- `recvMultipartAlloc` no longer frees a part twice, which crashed the program,
  when the context is shut down between a part and the check for more parts. The
  message is returned.
- `plainUsernameAlloc` and `plainPasswordAlloc` return values of more than 63
  bytes. They failed with `error.Invalid`.
- `recvMultipartAlloc` and `recvMultipartFramesAlloc` drop the whole message when the
  allocator has no memory for it. The parts they had not read yet came as the next
  message.

## [0.2.6] - 2026-11-28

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

## [0.2.5] - 2026-11-25

### Changed

- Bundle `omq-libzmq` 0.13.2 on `omq-tokio` 0.39.2.

### Fixed

- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  so a subscriber that kept up lost most of a burst of 64 KiB messages.
  They now drop only at the send HWM, as in libzmq, so a stalled subscriber
  can hold up to that many messages.
- A send on an inproc connection could stay blocked when the peer opened
  its receive queue just as the send began to wait.

## [0.2.4] - 2026-11-25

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

## [0.2.3] - 2026-11-21

### Changed

- Build with zrip 0.8.24. Zstd level -7 encodes 4-25% faster, decoding is
  faster, and 64-256 B dictionary frames are 12-24% smaller.

### Fixed

- Bundle `omq-libzmq` 0.12.0 on `omq-tokio` 0.38.0. Zstd compression with a
  dictionary no longer panics or writes a frame the peer cannot decode.

## [0.2.2] - 2026-11-19

### Changed

- Build with zrip 0.8.18 (faster Zstd encoding and decoding) and lz4rip
  0.12.3 (same LZ4 output on every target).

### Fixed

- Bundle `omq-libzmq` 0.11.4 on `omq-tokio` 0.37.1. On Linux, an `shm://`
  sender closes a disconnected connection's lease table, eventfds, and peer
  pidfd once its leases complete. Before, every reconnect could leave four
  descriptors open.

## [0.2.1] - 2026-11-17

### Changed

- Receives return queue slots to a blocked sender in batches, at libzmq's
  low-water mark, so the sender wakes once per batch.

### Fixed

- Bundle `omq-libzmq` 0.11.3 on `omq-tokio` 0.37.0. An inproc connect to a
  bound endpoint, subscribe, unsubscribe, join and leave take effect
  before the publisher's next send, as in libzmq. Before, that send could
  miss them.
- A forked child can create a context and use it. On macOS it crashed
  (SIGTRAP) in its first blocking call if the parent had made one, and on
  every platform its first DNS lookup could hang.
- Build with rustls 0.23.46 (RUSTSEC-2026-0285, -0346, -0348 and -0349),
  salsabox 0.1.1, zrip 0.8.17 and lz4rip 0.12.2.

## [0.2.0] - 2026-11-14

### Added

- `setMaxMessageParts`/`maxMessageParts` and
  `setMaxPeerSubscriptions`/`maxPeerSubscriptions` limit the parts of one
  received message and the prefixes or groups one peer may hold; `-1`
  removes the limit.

### Changed

- Bundle `omq-libzmq` 0.11.0 on `omq-tokio` 0.36.0. Messages queued on a
  `connect()` route survive a reconnect, as in libzmq. A peer that sends
  more than 65,536 message parts is disconnected, and one peer holds at
  most 1,048,576 subscriptions or groups. An `ipc://` bind on a path with
  a live listener fails with `EADDRINUSE`.

## [0.1.14] - 2026-11-12

### Changed

- Bundle `omq-libzmq` 0.10.1 on `omq-tokio` 0.35.1. A connection driver
  with steady output pauses every 16 KiB, so other tasks and timers on its
  IO thread run on time.

## [0.1.13] - 2026-11-09

### Changed

- Bundle `omq-libzmq` 0.10.0 on `omq-tokio` 0.35.0.

## [0.1.12] - 2026-11-04

### Changed

- Bundle `omq-tokio` 0.34.3. A silent peer is dropped once its announced
  PING TTL passes while a PING waits behind unsent output.

## [0.1.11] - 2026-11-03

### Changed

- Bundle `omq-libzmq` built on `omq-tokio` 0.34.2. Single-peer receives no
  longer allocate when a message arrives mid-receive.

## [0.1.10] - 2026-11-03

### Changed

- Bundle `omq-libzmq` 0.9.0. TCP REQ/REP round trips are faster.

## [0.1.9] - 2026-10-24

### Changed

- `setCompressionLevel` accepts -7..=4. zrip dropped level -8.
- Bundle `omq-libzmq` 0.7.0.

## [0.1.8] - 2026-10-22

### Changed

- Bundle `omq-libzmq` 0.6.0. CURVE is faster and rejects low-order
  peer keys. RADIO over UDP sends large datagrams on macOS.

## [0.1.7] - 2026-10-22

### Changed

- Bundle `omq-libzmq` 0.5.27 with SHM send pool fixes. WSS connections no
  longer stall with the end of a burst buffered in TLS.

## [0.1.6] - 2026-10-20

### Changed

- Bundle `omq-libzmq` 0.5.26 with adaptive Zstd levels, `ZMQ_TCP_MAXRT`
  support, handle type checks, and atomic multipart sends across `EAGAIN`.

## [0.1.5] - 2026-10-16

### Changed

- Bundle `omq-libzmq` 0.5.25 with STREAM routing fixes and configurable PEER
  queue byte limits.

## [0.1.4] - 2026-10-15

### Changed

- Bundle `omq-libzmq` 0.5.23 with LZ4/Zstd arena compression for batches of
  small messages. Compressed peers require the updated transport revisions.


## [0.1.3] - 2026-10-14

### Changed

- Bundle `omq-libzmq` 0.5.22, including Linux shared-memory endpoints.

## [0.1.2] - 2026-10-07

### Changed

- Bundle `omq-libzmq` 0.5.21 with receive fairness, request/reply routing,
  and ZMTP compliance fixes.

## [0.1.1] - 2026-09-19

### Changed

- Bundle the current OMQ core release.

## [0.1.0] - 2026-09-04

- First release of the Zig 0.16 binding backed by `omq-libzmq`.
- Provide all 20 OMQ socket types, multipart and routed messages, socket
  options, polling, monitoring, proxies, context sharing, and CURVE helpers.
- Support fixed PLAIN server credentials and fail-closed standard ZAP
  semantics.
- Cover API parity, interoperability, soak workloads, and comparison
  benchmarks.
