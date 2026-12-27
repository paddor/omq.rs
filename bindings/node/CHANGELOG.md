# OMQ.node Changelog

## [Unreleased]

## [0.3.7] - 2026-12-27

### Changed

- Bundle `omq-tokio` 0.46.0 with lz4rip 0.12.23, with all fixes since 0.42.0.

### Fixed

- With two receives on one socket at once, `recv()` could wait forever although
  messages were there: the later receive had prefetched them for itself.
- A PUB, XPUB or RADIO over `ws://`, or over `tcp://` with CURVE, sends in order
  and keeps up to its send HWM of messages for a subscriber. A burst could
  arrive out of order, and drop messages although the queue had space.
- Messages of `send()` calls that were not awaited keep their order when the
  socket is full or has no peer yet. A later message could overtake the waiting
  ones. `sendSync()` follows them, too.
- `recvManySync()` returns the messages that an earlier receive had prefetched. It
  waited for one more, without a timeout for ever.
- A socket that is garbage collected with unsent messages and `lingerMs` no longer
  blocks the event loop, with `lingerMs: -1` for ever. It sends what is left in the
  background. `context.close()` and the end of the process still wait for it.
- A context forgets the sockets that are gone. It kept about 200 bytes for every
  socket until `context.close()`.

## [0.3.6] - 2026-12-04

### Added

- `xpubVerbose` and `xpubVerboser` socket options: XPUB reports every
  subscribe, or every subscribe and cancel.

### Changed

- Bundle `omq-tokio` 0.42.0 with lz4rip 0.12.14.
- Without a dictionary, `lz4+tcp://` writes JSON messages up to 5% smaller
  and compresses 1-64 KiB messages 6-10% faster.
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

## [0.3.5] - 2026-11-28

### Changed

- Bundle `omq-tokio` 0.40.0 with lz4rip 0.12.10.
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

## [0.3.4] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.2.

### Fixed

- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  so a subscriber that kept up lost most of a burst of 64 KiB messages.
  They now drop only at the send HWM, as in libzmq, so a stalled subscriber
  can hold up to that many messages.
- A send on an inproc connection could stay blocked when the peer opened
  its receive queue just as the send began to wait.

## [0.3.3] - 2026-11-25

### Changed

- Bundle `omq-tokio` 0.39.1. Receive rings, send pipes, and fan-out lanes
  start at 1024 slots and grow toward the HWM, so idle peers stay small.
- Build with lz4rip 0.12.5. LZ4 with a dictionary compresses 129-256 B
  messages 7-16% smaller and delivers about 11% more 256 B-16 KiB messages;
  without one, 256 KiB messages drop about 7%.

### Fixed

- ROUTER and PEER admit peers whose identity starts with a zero byte, as
  libzmq does. Only the 9-byte generated form stays reserved.
- A socket that stays readable no longer starves other sockets on its
  runtime worker. Under steady input, an `shm://` connection lets other
  connections on its IO thread run.

## [0.3.2] - 2026-11-19

### Changed

- Build with lz4rip 0.12.3 (same LZ4 output on every target).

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
  salsabox 0.1.1 and lz4rip 0.12.2.

## [0.3.0] - 2026-11-14

### Added

- `maxMessageParts` and `maxPeerSubscriptions` socket options. Negative
  means no limit.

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

## [0.2.12] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.2. Single-peer receives no longer allocate when a
  message arrives mid-receive.

## [0.2.11] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.0. TCP REQ/REP round trips are faster.

## [0.2.10] - 2026-10-24

### Changed

- Bundle `omq-tokio` 0.32.0.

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

- Bundle `omq-tokio` 0.30.0 and `omq-proto` 0.34.0 with handshake flood
  limits and wakeup and lifecycle fixes.

## [0.2.6] - 2026-10-16

### Changed

- Bundle `omq-tokio` 0.29.0 with configurable PEER queue limits and
  corrected fan-out send readiness.

## [0.2.5] - 2026-10-15

### Changed

- Bundle `omq-tokio` 0.28.0 with LZ4 arena compression for batches of small
  messages. LZ4 peers require the updated transport revision.


## [0.2.4] - 2026-10-14

### Changed

- Bundle `omq-tokio` 0.26.0, including Linux shared-memory endpoints.

## [0.2.3] - 2026-10-07

### Changed

- Bundle `omq-tokio` 0.25.0 and `omq-proto` 0.29.0 with bounded receive
  queues, ZMTP compliance fixes, and reconnect improvements.

## [0.2.2] - 2026-09-19

### Changed

- Bundle the current OMQ core release.

## [0.2.1] - 2026-09-04

- Keep generated platform package dependencies out of the checked-in root
  manifest and lockfile so release jobs can run `npm ci` before packaging.

## [0.2.0] - 2026-09-04

- Preserve SERVER routing IDs across receive and send operations.
- Reject the ineffective `lz4: true` option. LZ4 is selected by the endpoint
  scheme; the `lz4` option only configures a dictionary.
- Reject CURVE public keys that do not match the configured secret key.
- Bundle `omq-tokio` 0.22.0 and `omq-proto` 0.27.0.

## [0.1.3] - 2026-08-23

- Run asynchronous socket I/O on the shared Tokio runtime without blocking
  Node.js worker threads.
- Restore async send and receive throughput after the runtime migration.
- Use Linux abstract namespace endpoints for internal IPC.
- Add `sendGroup()` for RADIO messages.
- Bound shutdown paths under blocked sends and receives.
- Add mixed transport, protocol, lifecycle, and resource soak coverage.

## [0.1.2] - 2026-08-16

- Publish multi-platform npm packages with native addons.
