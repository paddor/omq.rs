# OMQ.java Changelog

## [Unreleased]

## [0.6.7] - 2026-12-27

### Changed

- Bundle `omq-tokio` 0.46.0 with lz4rip 0.12.23 and zrip 0.8.38, with all fixes
  since 0.42.0.

### Fixed

- `receiveAsync`, `recvFromAsync` and `OMQ.receiveAny` lost a message that
  arrived at the moment the future was canceled or timed out by `orTimeout` or
  `completeOnTimeout`. The message now stays in the socket. After
  `completeAsync`, they always took one more message, which was lost. A
  `sendAsync` given up at that moment could still send, although `cancel`
  returned true.
- `OMQ.receiveAny` hung on all sockets of the process while one call of it
  waited for a blocking `receive` of another thread on the same socket. Closing
  the other sockets of such a call hung too.
- A waiting `receiveAsync`, `recvFromAsync` or `OMQ.receiveAny` could wait on
  although messages were there, if a sync receive took them into its cache.
- `Socket.send(byte[])` on PUSH and SCATTER could wait forever with a body of
  8 to 16 MiB after a body of another size, although all earlier messages
  were gone.
- On PUSH and SCATTER, a multipart, timed, async, or oversized send after
  `Socket.send(byte[])` waited until the peer had received the earlier
  message if that was over 256 bytes, and `trySend` returned false. They now
  wait only until the socket has taken it.
- `receiveAsync`, `recvFromAsync`, `sendAsync` and `OMQ.receiveAny` never
  completed when another class loader than the system one had loaded OMQ.java,
  as in application servers and executable jars. Blocking receives on virtual
  threads waited forever too, and the authenticators of `plainServer` and
  `curveServer` rejected every client.
- Every message that `receiveAsync` and `OMQ.receiveAny` returned stayed in
  memory until the context closed.
- Callbacks on the futures of `sendAsync`, `receiveAsync`, `recvFromAsync` and
  `OMQ.receiveAny` ran on the I/O thread of the context. One that waited for
  another message or for room to send stopped the whole context, forever if it
  had no timeout. One that bound, connected or closed a socket failed with
  "native OMQ panic". Callbacks now run on the thread that waits for the
  future or on one of a pool.
- `Socket.close()` waited for a running `waitSubscribed`, and
  `Monitor.close()` for a running `Monitor.receive`, forever if that had no
  timeout. Both calls now end with a `ClosedException`.
- Closing the `Context` that `shareKey()` came from ended the native context
  for handles from `fromShareKey` too. Their calls failed with "native OMQ
  panic" and their waiting futures never completed. The native context now
  ends with its last handle.
- `Context.close()` left futures of `receiveAsync`, `recvFromAsync` and
  `OMQ.receiveAny` open forever, and blocking receives on virtual threads
  waiting, when many of them waited. They now all end with a
  `ClosedException`.
- A `Context` and its sockets that were dropped without `close` could print a
  native panic when they were collected.
- A socket that was dropped without `close` and lingered kept all sockets that
  were dropped later open.
- Closing dropped messages of `Socket.send(byte[])` and `send(String)` on
  PUSH and SCATTER that the socket had not taken yet, whatever the linger, for
  example all beyond the high water mark while no peer was there. The linger
  now covers them, also in `Context.close()`.
- `Context.close()` closed its sockets one after the other. The linger of one
  kept calls on the others waiting, forever if it had no limit, and all the
  lingers added up. It now closes them at once.
- `sendAsync` after `Socket.send(byte[])` on PUSH and SCATTER blocked its
  caller until the socket had taken all earlier messages: forever without a
  peer, because `connect` had to wait too. It now returns at once, and its
  future waits for the earlier messages.
- A blocking send on a virtual thread held its carrier thread while it waited.
  As many waiting sends as carriers, by default one per CPU, stopped all
  virtual threads of the process, also those that would have received the
  messages. Such a send now parks like a blocking receive.
- A timed send after `Socket.send(byte[])` on PUSH and SCATTER took up to
  twice its timeout.
- `receiveAsync`, `recvFromAsync` and `sendAsync` failed with a
  `ClosedException` while they waited if the garbage collector found that
  nothing else referred to their `Socket`. A waiting call now keeps it open.

## [0.6.6] - 2026-12-06

### Added

- `Socket.close(Duration linger)` closes with this linger instead of the
  configured one. `Duration.ZERO` drops queued sends.

## [0.6.5] - 2026-12-04

### Added

- `xpubVerbose` and `xpubVerboser` socket options: XPUB reports every
  subscribe, or every subscribe and cancel.

### Changed

- Bundle `omq-tokio` 0.42.0 with lz4rip 0.12.14 and zrip 0.8.34.
- Without a dictionary, `lz4+tcp://` writes JSON messages up to 5% smaller
  and compresses 1-64 KiB messages 6-10% faster. With a trained dictionary,
  `zstd+tcp://` frames of 64 B to 1 KiB JSON messages shrink 9-29%.
- `zstd+tcp://` follows the Zstd RFC (zeromq/rfc#201). A part above
  2^30 - 1 bytes goes out as several Zstandard frames, which OMQ.java 0.6.4
  cannot decode: it closes the connection. Trained dictionaries get a
  Dictionary_ID that takes 2 bytes per frame instead of 4.
- XPUB reports a prefix's first subscribe and last cancel among its peers,
  as libzmq does, instead of every one.
- `tcpKeepalive` takes a null `idle` or `interval`, or a `count` of -1, to
  keep the OS default for that setting.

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

## [0.6.4] - 2026-12-02

### Added

- `linux-aarch64` runtime classifier jar, built and tested on GitHub's
  `ubuntu-24.04-arm` runners.

### Changed

- Bundle `omq-tokio` 0.40.2 with lz4rip 0.12.12 and zrip 0.8.32. Queue
  rings start at 1024 slots and grow toward the HWM, so idle peers stay
  small. PUB, XPUB, and RADIO drop for a slow peer only at
  `sendHighWaterMark` messages, as in libzmq, not once 512 KiB is queued.
  Without `heartbeatTimeout`, a connection closes after three
  `heartbeatInterval`s of silence, not one.
- A Zstd dictionary whose repeat offsets exceed its content is rejected, as
  C zstd does.

### Fixed

- ROUTER and PEER accept identities that start with a zero byte, as libzmq
  does.
- A send waiting on an inproc connection no longer stays blocked when the
  peer opens its receive queue just as the wait begins.

## [0.6.3] - 2026-11-21

### Changed

- Build with zrip 0.8.24. Zstd level -7 encodes 4-25% faster, decoding is
  faster, and 64-256 B dictionary frames are 12-24% smaller.

### Fixed

- Bundle `omq-tokio` 0.38.0. Zstd compression with a dictionary no longer
  panics or writes a frame the peer cannot decode.

## [0.6.2] - 2026-11-19

### Changed

- Build with zrip 0.8.18 (faster Zstd encoding and decoding) and lz4rip
  0.12.3 (same LZ4 output on every target).

### Fixed

- Bundle `omq-tokio` 0.37.1. On Linux, an `shm://` sender closes a
  disconnected connection's lease table, eventfds, and peer pidfd once its
  leases complete. Before, every reconnect could leave four descriptors
  open.

## [0.6.1] - 2026-11-17

### Fixed

- Bundle `omq-tokio` 0.37.0. An inproc connect to a bound endpoint,
  subscribe, unsubscribe, join and leave take effect before the
  publisher's next send, as in libzmq. Before, that send could miss them.
- Build with rustls 0.23.46 (RUSTSEC-2026-0285, -0346, -0348 and -0349),
  salsabox 0.1.1, zrip 0.8.17 and lz4rip 0.12.2.

## [0.6.0] - 2026-11-14

### Added

- `maxMessageParts` / `noMaxMessageParts` and `maxPeerSubscriptions` /
  `noMaxPeerSubscriptions` on `Socket` and `SocketOptions.Builder`.

### Changed

- Bundle `omq-tokio` 0.36.0. Messages queued on a `connect()` route
  survive a reconnect, as in libzmq. A peer that sends more than 1024
  message parts is disconnected, and one peer holds at most 65,536
  subscriptions or groups. An `ipc://` bind on a path with a live
  listener fails.

## [0.5.9] - 2026-11-12

### Changed

- Bundle `omq-tokio` 0.35.1. A connection driver with steady output
  pauses every 16 KiB, so other tasks and timers on its IO thread run on
  time.

## [0.5.8] - 2026-11-09

### Changed

- Bundle `omq-tokio` 0.35.0.

### Fixed

- The native library builds with the `plain` or `curve` feature off.
  Disabled PLAIN and CURVE entry points throw a "support not enabled"
  error.

## [0.5.7] - 2026-11-04

### Changed

- Bundle `omq-tokio` 0.34.3. A silent peer is dropped once its announced
  PING TTL passes while a PING waits behind unsent output.

## [0.5.6] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.2. Single-peer receives no longer allocate when a
  message arrives mid-receive.

## [0.5.5] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.0. TCP REQ/REP round trips are faster.

## [0.5.4] - 2026-10-24

### Changed

- `compressionLevel` accepts -7..=4. zrip dropped level -8.
- Bundle `omq-tokio` 0.32.0. Monitors report subscribe and cancel
  messages from ZMTP 3.0 peers.

## [0.5.3] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.31.0. CURVE is faster and rejects low-order
  peer keys. RADIO over UDP sends large datagrams on macOS.

## [0.5.2] - 2026-10-22

### Changed

- Bundle `omq-tokio` 0.30.1 with SHM send pool fixes.

## [0.5.1] - 2026-10-20

### Changed

- Bundle `omq-tokio` 0.30.0 and `omq-proto` 0.34.0 with adaptive Zstd
  levels, handshake flood limits, and wakeup and lifecycle fixes.

## [0.5.0] - 2026-10-16

### Added

- ROUTER and PEER `recvFrom()` return owning identities with immutable peer
  authentication and diagnostics snapshots.

### Changed

- Bundle `omq-tokio` 0.29.0 and `omq-proto` 0.33.0.

## [0.4.1] - 2026-10-15

### Changed

- Bundle `omq-tokio` 0.28.0 and `omq-proto` 0.32.0 with LZ4/Zstd arena
  compression for batches of small messages. Compressed peers require the
  updated transport revisions.


## [0.4.0] - 2026-10-14

### Added

- QUIC TLS socket options and DART and SHM endpoint coverage.

### Changed

- Reuse native payload slots for 56-256 B `send(byte[])` bodies.

### Fixed

- Blocking and timed sends on a full queue, `receiveAny`, and the PUSH and
  SCATTER send ring park until woken instead of polling every 50 us to 1 ms.
  An idle send ring no longer wakes its worker thread 20,000 times per second.

## [0.3.6] - 2026-10-07

- Bundle `omq-tokio` 0.25.0 and `omq-proto` 0.29.0 with bounded receive
  queues, ZMTP compliance fixes, and reconnect improvements.

- Support Java 21 preview FFM and Java 22 or newer final FFM in one multi-release jar.
- Avoid monitor pinning during virtual-thread receives on Java 21.

## [0.3.5] - 2026-09-19

### Changed

- Bundle the current OMQ core release.

## [0.3.4]

- Pass the transport peer address to PLAIN and CURVE authentication callbacks.
- Reject CURVE public keys that do not match the configured secret key.
- Bundle `omq-tokio` 0.22.0 and `omq-proto` 0.27.0.

## [0.3.3]

- Unblock concurrent socket close when a PUSH or SCATTER sender is waiting for
  space in the native send ring.
- Wake blocked receivers during close without racing native ring teardown.
- Restore scalar receive throughput while preserving close synchronization.
- Preserve `SERVER` routing IDs across native receive and send calls.
- Add mixed transport, protocol, lifecycle, and resource soak coverage.
- Bundle `omq-tokio` 0.21.4 and `omq-proto` 0.26.1.

## [0.3.2]

- Re-run the OMQ.java release through a Maven Central workflow that publishes
  automatically after validation.

## [0.3.1]

- Use timed PUSH/PULL throughput samples for the OMQ.java performance chart
  instead of fixed message-count runs.
- Fix receive ring close races for both virtual-thread and platform-thread
  receive paths.
- Use ISC license metadata in Maven and native Cargo manifests.
- Bundle native backend updates from `omq-tokio` 0.21.2 and related crates.

## [0.3.0]

- Publish OMQ.java as a Java-only main jar plus platform classifier runtime jars.
- Build and test release native libraries on CI before Maven Central upload.
- Report the required Maven classifier when native loading fails.
- Tighten Java soak resource checks with FD tracking, RSS/FD slope gates, and
  post-GC heap cleanup checks.

## [0.2.0]

- Remove public batch send/receive APIs. Scalar receive methods still use the hidden native batch receive path.
- Add `SocketOptions` for reusable pre-I/O option sets.
- Add `Context.socket(SocketType, SocketOptions)`.
- Add explicit JPMS module descriptor: `io.omq`.
- Use native async receive for blocking receive calls made from Java virtual threads when cached ring data is empty.

## [0.1.1]

- First Maven Central release of OMQ.java.
- Provide Java 25 bindings backed by native `omq-tokio`.
- Include Linux x86_64, macOS x86_64, macOS aarch64, and Windows x86_64 native libraries in the jar.
