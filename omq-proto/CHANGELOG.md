# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Experimental feature `crypt` with the CRYPT mechanism of draft RFC 56 and
  the ZMTP 3.2 greeting of draft RFC 55. Peers negotiate a suite. OMQ has
  the post-quantum suite XWING-KEY, which uses X-Wing keys. Set it with
  `Options::crypt_server` and `Options::crypt_client`. Clients may be
  anonymous. Optional CURVE keys serve peers that lack CRYPT. Two peers that
  have both detect an attacker who makes them use CURVE.
- `PeerAuthentication` and `MechanismPeerInfo` name the suite of a CRYPT
  connection in `crypt_suite`.
- `MechanismPeerInfo::new` is public, and `MechanismSetup::dials_server` tells
  whether a peer key is that of the dialed server.

## [0.49.1] - 2026-12-30

### Fixed

- A peer's ZMTP ERROR reason can no longer put control characters into error
  messages and monitor events, and is shortened to 256 bytes there.
  `HandshakeRefusal::reason` keeps the raw text.

## [0.49.0] - 2026-12-28

### Breaking

- `IrohDiscovery::{dns, mdns, dht}` changed from `bool` to `IrohDiscoveryMode`
  (`true` -> `IrohDiscoveryMode::Active`, `false` -> `IrohDiscoveryMode::Off`).
- `IrohOptions::set_relay_url` and `set_connect_relay` now split on commas, so
  relay URLs in those fields cannot contain literal commas.

### Added

- `IrohDiscoveryMode::Passive` and `IrohDiscovery::PASSIVE` to resolve peers
  without publishing the local node's addresses.
- Comma-separated relay URL lists in `IrohOptions::set_relay_url` and
  `set_connect_relay`, with `relay_urls()` and `connect_relays()` iterators.

## [0.48.0] - 2026-12-27

### Breaking

- `Options` and `ConnectionConfig` have a new hidden field for the C library.
  Exhaustive struct literals need `..Options::default()`, and a
  `ConnectionConfig` comes from `ConnectionConfig::new()`.

## [0.47.1] - 2026-12-26

### Added

- `Connection::pongs_received` counts the PONGs a peer sent.
- `FrameBuffer::evict_oldest_unprotected_entry` hands over the bytes that it
  removes.
- `SubscriptionSet::remove_all` ends every subscription to a prefix.

### Fixed

- `generated_identity` has the form of libzmq's: a zero byte and 32 bits, five
  bytes in place of nine. `Options::identity` and a peer's READY may hold any
  identity of at most 255 bytes, also one of that form.
- Host names may hold underscores, as names of containers and services do.
  `tcp://my_service:5555` was an invalid endpoint.

## [0.47.0] - 2026-12-24

### Breaking

- Add `Error::AuthenticationFailed` and an optional `auth_status` field to `MonitorEvent::HandshakeFailed`. Update exhaustive error matches and event patterns.
- `Options` has new public fields: `probe_router`, `router_handover`,
  `reconnect_stop_handshake_failed` and `reconnect_after_refusal`. Exhaustive
  struct literals need them.

### Changed

- Expose `Options::probe_router` to request an initial empty routing probe.
- Add `RouterHandover` to control duplicate routing identities.
- Add an option to stop reconnecting after a handshake failure.
- Add `Options::reconnect_after_refusal` to keep reconnecting to a peer that
  refuses the handshake.
- Require lz4rip 0.12.23 and zrip 0.8.38. Zstd messages with a dictionary
  decode faster.

### Added

- Experimental Iroh endpoint syntax, identity, configuration and authenticated peer metadata.
- `MonitorEvent::BindFailed`, `AcceptFailed` and `EndpointClosed`.
  `MonitorFailure` carries the error kind, OS error and message.

## [0.46.0] - 2026-12-13

### Breaking

- `ConnectionStatus` has a new public field, `ended`. Exhaustive struct
  literals and patterns need it.

### Added

- `ConnectionStatus::ended`: the transport ended, and the socket lists the
  connection only until it has queued the connection's last messages.

## [0.45.1] - 2026-12-13

### Added

- `PayloadMut`: a payload that alone owns its bytes, open for writing.
  `Payload::try_into_mut` returns one without a copy for inline bytes,
  unshared heap chunks and owners that allow writes, and `Payload::from`
  turns it back.
- `PayloadOwner::bytes_mut` lets an owner allow writes through its last
  reference. `PayloadPool` heap slots allow them.
- `Message::into_payloads` moves a message's parts out as payloads.

## [0.45.0] - 2026-12-12

### Added

- `Options::backlog`: the listen backlog of TCP, WebSocket and IPC
  listeners, 1024 by default (`DEFAULT_BACKLOG`).

### Changed

- HWM 0 selects `MAX_QUEUE_CAPACITY` messages, libzmq's "no limit". It
  selected a queue of one message.
- Loom is an optional dependency behind a `loom` feature, so it no longer
  appears in dependent lockfiles.
- Require `smallvec` 1.13.2 instead of 1.16.3.

## [0.44.3] - 2026-12-12

### Changed

- MSRV is Rust 1.92.

## [0.44.2] - 2026-12-11

### Changed

- CURVE handshakes run X25519 once per key pair: three exchanges per side
  instead of six, and one instead of two before a server answers HELLO.
- CURVE wipes a connection's copies of the long-term and transient secrets
  once the handshake step that needs them is done, not when it closes.
- Require lz4rip 0.12.20. Its LZ4 block encoder and decoder run faster.
- Require zrip 0.8.35.

### Fixed

- CURVE rejects a MESSAGE whose nonce does not exceed the nonce of the
  peer's INITIATE or READY, as libzmq does.

## [0.44.1] - 2026-12-08

### Added

- `Message::discard_front` removes the first part without returning it.
- `Message::bound_storage_with` bounds opaque payloads with a caller-supplied
  copy, so a receiver can pack small copies into shared storage.

### Changed

- `Message::pop_front_payload` on a small two-part message leaves an inline
  single-part body without building a payload for it.
- `Options::peer_send_queue_capacity` defaults to 1024 instead of 64, like
  the default send HWM. Small queues stalled PEER fan-out to several peers.

## [0.44.0] - 2026-12-04

### Added

- `Options::xpub_verbose` and `Options::xpub_verboser` (`ZMQ_XPUB_VERBOSE`,
  `ZMQ_XPUB_VERBOSER`): XPUB reports every SUBSCRIBE, or every SUBSCRIBE
  and CANCEL.

### Changed

- `KeepAlive::Enabled` takes `Option`s for `idle`, `intvl` and `cnt`. A
  `None` knob keeps the OS default, as an unset libzmq knob does.

## [0.43.0] - 2026-12-03

### Changed

- `zstd` trains dictionaries with a Dictionary_ID from 32768 to 65535, so
  frames that use one name it in 2 bytes instead of 4.
- `zstd` receivers accept dictionaries up to 8192 bytes, as the Zstd RFC
  (zeromq/rfc#201) requires. `max_recv_dict_size` limits LZ4 only.
- `zstd` compresses a part above 2^30 - 1 bytes as several Zstandard
  frames, back to back, instead of sending it uncompressed. Receivers
  decode parts of several frames and charge each frame against
  `max_message_size` before decoding it.
- Require zrip 0.8.34. A `zstd` encoder no longer keeps an output buffer
  the size of its largest part, and with a dictionary no longer copies a
  part above 1 MiB after it.

### Deprecated

- `ZstdDecoder::with_max_recv_dict_size`. It has no effect.

### Fixed

- `zstd` decodes a frame without a Dictionary_ID without the installed
  dictionary. It decoded such frames with the dictionary, which gave wrong
  output or a checksum error.
- `zstd` closes the connection when a compressed part holds a skippable
  frame, a frame that declares no content, or stray bytes after its last
  frame, and when a compressed arena holds more than one frame.

## [0.42.6] - 2026-12-03

### Added

- `SocketType::sends_messages`: false for the receive-only types PULL, SUB,
  DISH and GATHER.
- `Connection::socket_type`: our socket type.

### Changed

- Require zrip 0.8.33. Trained dictionaries search FastCOVER's segment
  size and hold sequence tables trained on the samples. With the default
  2 KiB dictionary on JSON messages, frames shrink 9-13% at 64 B, 14-22%
  at 256 B and 20-29% at 1 KiB (`zstd`). Training takes about 25 ms
  instead of 8 ms on 100 KiB of samples, once per dictionary.
- Require lz4rip 0.12.14. `lz4` compresses with lz4rip's `Standard` profile
  instead of `Fast`. Without a dictionary, JSON messages come out up to 5%
  smaller, saturated links carry 2.5-7% more payload, and a sender bound by
  compression moves 6-10% more 1-64 KiB messages per second. With a 2 KiB
  dictionary, size and speed stay the same. Incompressible 16 KiB arenas
  compress at 6 GB/s instead of 10 GB/s.

## [0.42.5] - 2026-12-02

### Changed

- Require lz4rip 0.12.12 and zrip 0.8.32. LZ4 blocks without a dictionary
  decode short matches faster (`lz4`). Zstd messages compress faster with a
  dictionary, and short literal runs with no common byte stay raw without
  building a Huffman table first (`zstd`).

## [0.42.4] - 2026-11-29

### Changed

- Require zrip 0.8.31. The adaptive `zstd+tcp://` level walk is now zrip's
  `adaptive::LevelWalk`; levels adapt as before (`zstd`).

## [0.42.3] - 2026-11-28

### Added

- `Connection::supply_payload_frame_mut` takes a supplied frame the backend
  can still write, so a CURVE MESSAGE decrypts in place and the delivered
  payload views the same buffer.

### Changed

- Require lz4rip 0.12.10 and zrip 0.8.30. A kept LZ4 compressor clears its
  table for inputs over 512 B after one that compressed, so rotating 1 KiB
  messages compress faster, and incompressible LZ4 blocks decode without
  zero filling (`lz4`). Zstd levels 1-4 search inputs up to 256 KiB with C
  zstd's settings, blocks that save less than C zstd's minimum gain stay
  raw, small one-block messages decode faster, and a frame content size of
  `u64::MAX` reads as unknown, as in C zstd (`zstd`).

### Fixed

- `Options::max_message_size` documents that without a limit, `tcp://` and
  `ipc://` bodies over 8 MiB grow as they arrive, and that a limit lets each
  accepted body be allocated once.
- `Options::heartbeat_timeout` documents its default of three
  `heartbeat_interval`s.

## [0.42.2] - 2026-11-25

### Fixed

- `Options::transmit_slot_cap` documents its 512 KiB default and that fan-out
  sockets that drop for a full peer have no byte cap unless it is set.

## [0.42.1] - 2026-11-25

### Changed

- Require zrip 0.8.27. Zstd levels 3 and 4 search as C zstd does on inputs
  over 256 KiB, so their output is 0.2-3.9% smaller. Level -7 compresses
  better and encodes slower. A dictionary whose repeat offsets exceed its
  content is rejected, whether set locally or shipped by a peer, as C zstd
  does (`zstd`).

## [0.42.0] - 2026-11-24

### Changed

- Adaptive Zstd levels also follow the sender's input rate. A level that
  carries more than 5% less input per second than the best recent one counts
  as CPU-bound above it and output-bound below it; a level that carries more
  is kept. A window whose encoding kept up asks for ratio, since a saturated
  link can queue in the kernel send buffer without refusing bytes.
- Adaptive Zstd levels check level -4, or the nearest level in range, now
  and then. When one window there carries more input than the walk's level,
  the walk starts over at -4. Checks come 16 windows after the start, then
  every 64 to 256 windows, and within 16 windows of the walk settling at
  another level or rate. A best recent rate not measured for 32 windows
  gives way.
- `OutputWindow` no longer has `backlogged`.
- Require zrip 0.8.25. A step that adaptive Zstd levels revert again at the
  same level waits twice as long before its next try: 32, 64, 128, then 256
  windows (`zstd`).

## [0.41.3] - 2026-11-23

### Fixed

- Routing identities may start with a zero byte, as in libzmq, both in
  `Options::identity` and in a peer's READY. Only the 9-byte generated form
  stays reserved; `is_generated_identity` tells it apart.

## [0.41.2] - 2026-11-22

### Changed

- Require lz4rip 0.12.5. Saturated PUSH/PULL with a dictionary delivers
  about 11% more 256 B-16 KiB messages; without one, 256 KiB messages drop
  about 7% (`lz4`).

## [0.41.1] - 2026-11-22

### Changed

- Require lz4rip 0.12.4. Dictionary compression also matches within
  129-256 B messages, so they compress 7-16% smaller but take longer
  (`lz4`).

## [0.41.0] - 2026-11-21

### Added

- `Options::ip_allowlist` and `IpAllowlist`: exact remote IP addresses that
  listeners admit. `None` admits every peer; an empty list admits none.
  Entries parse as IP literals with `TryFrom<&[S]>`, and IPv4-mapped IPv6
  addresses match their IPv4 form.

### Changed

- Require zrip 0.8.24. Trained dictionaries carry a Huffman table, so
  64-256 B dictionary frames are 12-24% smaller and 1 KiB frames 4%
  smaller. Level -7 encodes 4-25% faster. Huffman literals decode faster,
  and builds without CPU flags use BMI2 and LZCNT when the CPU has them
  (`zstd`).

### Fixed

- Compression with a dictionary could panic or write a frame the peer
  cannot decode, on far matches or at level -7, which the adaptive level
  reaches under load (`zstd`).

## [0.40.2] - 2026-11-19

### Changed

- Require zrip 0.8.18: faster encoding and decoding, and Fast levels -6 to 2
  retuned for speed (`zstd`).
- Require lz4rip 0.12.3: 32-bit and big-endian targets compress like 64-bit
  little-endian ones, so output is the same on every target (`lz4`).

## [0.40.1] - 2026-11-17

### Changed

- Require salsabox 0.1.1, which no longer leaves the XSalsa20 subkey,
  Poly1305 key, or block-0 keystream on the stack (`curve`).
- Require zrip 0.8.17. Its decoder now keeps a dictionary reachable as RFC
  8878 allows, so C zstd frames with a dictionary no longer fail with
  `InvalidOffset` (`zstd`).
- Require lz4rip 0.12.2: faster dictionary compression, and no debug-build
  panic on frame checksums (`lz4`).

## [0.40.0] - 2026-11-14

### Added

- `Options::max_message_parts` and `ConnectionConfig::max_message_parts`
  limit the parts of one received message. The default is 1024; `None`
  removes the limit. `Lz4Decoder` and `ZstdDecoder` take the same limit for
  arena messages through `with_max_message_parts`.
- `Options::max_peer_subscriptions` limits the prefixes or groups one peer
  may hold on a PUB, XPUB or RADIO socket. The default is 65,536; `None`
  removes the limit. `MonitorEvent::JoinRejected` reports a JOIN over it.

### Changed

- `dart::Session::may_reserve_ahead` takes the fragment's sequence.
- A received message with more than 1024 parts is a protocol error by
  default. Before, only WebSocket connections had a part limit, so a peer
  could hold 64 bytes here for every two bytes it sent as empty parts.

### Fixed

- Reconnect jitter spreads evenly over +/-10% of the base delay, as
  documented. Before, it only added up to 10% and left about half of all
  delays without jitter.
- `tcp://[::1]:*` parses. A bracketed IPv6 host rejected the wildcard port
  that other hosts accept.
- `Options::validate` rejects a `handshake_timeout` that overflows the
  clock, such as `Duration::MAX`. Before, TCP and IPC sockets accepted it
  and then failed every dial attempt before any I/O, with no error.
- `FrameBuffer::drain` never splits a chunk group from `push_raw_message`.
  A capped drain could take the head of a message, and a later
  `pop_oldest_unprotected_entry` then removed its tail, which tore the
  message on the wire.
- A DART session no longer stalls when a FIRST fragment is lost and later
  FIRSTs have used up the reserve-ahead budget. The retransmitted FIRST
  was refused forever, because only its own delivery frees that budget.
- `Lz4Encoder::with_auto_train` does nothing after `with_send_dict`, as
  documented. It trained and shipped a second dictionary, which closes
  the connection on the peer.
- The adaptive batching check no longer overflows its batch counter. A
  debug build panicked and a release build wrapped after about 536
  million limited batches in one window.
- `ZstdEncoder` sends a part above the decoder's 1 GiB limit as
  plaintext. Before, it compressed the part, and the peer's decoder
  refused the frame and closed the connection.
- `Lz4Encoder` gives back compression scratch above 1 MiB once the part
  is encoded. Before, one large part left a buffer of its size in the
  encoder until the connection closed.
- The inbound buffer merges runs of small read chunks of an incomplete
  frame. Before, a peer that paced a large frame in tiny reads made the
  buffer hold one handle per read, many times the size of the frame.
- `Connection::handle_input` and `send_message` fail while the CURVE
  transform is out through `take_transform`. Before, the connection
  treated frames as plaintext until `restore_transform`, so a peer could
  inject unauthenticated frames in that window.

### Security

- `Authenticator::plain_credentials` compares user names and passwords in
  constant time and checks every allowlist entry. Before, the time taken
  depended on the matching prefix and on the entry that matched. The
  `plain` feature now depends on `subtle`.

## [0.39.1] - 2026-11-12

### Changed

- Option setters live in per-concern submodules. Public paths are unchanged.

## [0.39.0] - 2026-11-09

### Added

- `SocketType::recv_parts` reports the frame count each received message
  must have, if the socket type fixes one.

### Removed

- `TypeState::post_recv_req_direct`. Use `TypeState::post_recv` with
  `SocketType::Req`.

## [0.38.1] - 2026-11-04

### Added

- `Connection::peer_announced_ttl` keeps the TTL of the latest received
  PING through later input. A zero TTL withdraws it.

## [0.38.0] - 2026-11-03

### Added

- `Connection::has_messages` reports whether a decoded message waits for
  `poll_message`.

### Changed

- `FrameBuffer::frame_ws` takes a `WsRole` instead of a masking flag, and
  `proto::frame::encode_message_flat_ws` takes a `WsRole`. A client role
  masks. Both use the codec's WebSocket header encoder.
- `fan_out_frame::FanOutEncoder` replaces `build_fan_out_frame`,
  `encode_fan_out_message`, `finish_fan_out_frame` and `clear_fan_out_frame`.
  It owns the frame buffer and chunk list, and takes target count and copy
  budget as one `FanOutCost`.
- `Endpoint::without_compression` replaces `Endpoint::underlying_tcp` and
  `underlying_ws`; `Endpoint::rewrap` replaces `rewrap_tcp` and `rewrap_ws`.
  Both handle every carrier and need no `ws` feature.

### Removed

- `FrameBuffer::frame_rep` and `FrameBuffer::take_arena_bytes`. Nothing
  used them outside tests. `FrameBuffer::frame_prefixed_inline` and
  `frame_prefixed_gather` are private; call `frame_prefixed`.
- `FrameBuffer::put_back_unwritten`. Nothing used it outside tests.
- `proto::frame::encode_message_flat_ws_masked`. Call `encode_message_flat_ws`
  with `WsRole::Client`.

### Performance

- Small single-part messages are decoded straight into the receive queue
  slot. TCP 16 B PUSH/PULL is about 6% faster, PUB/SUB about 12%.

## [0.37.0] - 2026-10-29

### Breaking

- With `webtransport`, `QuicOptions` has two more public fields. Exhaustive
  struct literals need `..QuicOptions::default()`.

### Added

- `Message::into_bytes()` and `TryFrom<Message> for Bytes` move a single
  part out as `Bytes` without copying heap-backed data. Messages without
  exactly one part are returned unchanged. `Payload::into_bytes()` does the
  same for one payload.
- `webtransport` feature: `QuicOptions::webtransport_path` (default `/omq`)
  and `QuicOptions::allowed_origins` configure WebTransport on `quic://`
  listeners. `proto::web_address` is public with `ws` or `webtransport`.

### Changed

- `From<Payload> for Bytes` moves the payload's `Bytes` or shared owner out
  instead of cloning it.

## [0.36.0] - 2026-10-24

### Breaking

- `zstd+tcp://` compression levels are -7..=4. zrip dropped level -8, so
  `Options::validate` now rejects it.
- `MonitorEvent::SubscribeReceived` and `UnsubscribeReceived` carry the
  peer's `connection_id`. Patterns that list every field must add it.

### Added

- `MonitorEvent::SubscribeRejected` reports a SUBSCRIBE that
  `Options::subscription_admission` rejected, with the peer's
  `connection_id`.
- `PeerSubscriptions` pairs a ready peer's `PeerInfo` with its registered
  prefixes.
- `SubscriptionSet::iter` lists each subscribed prefix with its count.

## [0.35.0] - 2026-10-22

### Breaking

- `Options` has new public fields, so exhaustive struct literals must add
  them.

### Added

- `Options::monitor_capacity` sets the monitor event queue capacity.
  Default 256.
- `Options::subscription_admission` takes a callback that admits or rejects
  each SUBSCRIBE on PUB and XPUB. It sees a `SubscriptionRequest` with the
  prefix and the peer's READY properties, including its authentication.

### Changed

- CURVE seals each MESSAGE frame once, in place in the connection output
  buffer, and decrypts small frames into inline payloads. MESSAGE boxes use
  `salsabox`, a SIMD XSalsa20-Poly1305.
- CURVE handshake boxes and cookies use `salsabox` too. `crypto_box` and
  `crypto_secretbox` are no longer dependencies.
- CURVE rejects low-order peer keys when it derives each box key, in
  constant time and without a second X25519 operation.

## [0.34.0] - 2026-10-20

### Breaking

- `Options::compression_level_range` and `CompressionOptions::level_range`
  set the adaptive Zstd level range.
- `Options` gains `tcp_user_timeout`, `ConnectionConfig` gains
  `defer_authentication`, and `PeerAuthentication` gains `username`.
- DART session and fragment functions take grouped argument structs.

### Added

- `Options::tcp_user_timeout` sets `TCP_USER_TIMEOUT` on TCP streams on Linux
  and Android. It is off by default.
- `ConnectionConfig::defer_authentication` parks server authenticator calls
  as an `AuthenticationRequest` until `complete_authentication` supplies the
  decision.
- `Connection::accepts_input` exposes the input admission predicate shared by
  codec drivers.
- `Options::send_queue_capacity`, `Options::recv_queue_capacity`, and
  `options::queue_capacity` clamp HWM-sized allocations to 1..=1,048,576
  messages.

### Changed

- Zstd encoders adapt their level within -7..=4 through zrip's
  `AdaptiveLevel` unless `compression_level` fixes it.
- Compression arenas admit messages up to 8 KiB of inner frame bytes, up
  from 4 KiB.
- Require `lz4rip` 0.12.1 and `zrip` 0.8.13. LZ4 decodes fresh heap buffers
  with `decompress_append`.
- `Options::validate` rejects zero reconnect intervals. Use
  `ReconnectPolicy::Disabled` to turn reconnects off.
- READY decoding drops peer-supplied local-only properties such as `User-Id`
  and `Peer-Address` for every mechanism and caps READY at 256 properties.
  DART READY caps at 16 properties.
- DART answers a peer's first valid STATUS with its current STATUS, as the
  RFC now requires.

### Fixed

- Decoded messages have a finite budget, 1 GiB by default, even without
  `max_message_size`. LZ4B and LZ4M check expansion before reserving output.
- DART bodies reserved by out-of-order FIRST fragments are bounded to 64 MiB
  beyond one waiting body.
- Receive size limits allow CURVE frame overhead and heartbeat traffic
  without loosening decoded message limits.

## [0.33.0] - 2026-10-16

### Breaking

- `Options` gains configurable PEER queue and connection limits. `PeerInfo`
  and `PeerProperties` gain immutable authentication and diagnostics fields.

### Added

- Owning receive identities retain peer metadata after disconnect or handover.
- STREAM messages support raw routed data and connection identities.

## [0.32.1] - 2026-10-15

### Fixed

- Reject REQ replies and REP requests with a delimiter but no body frame.
  Empty body frames remain valid.

## [0.32.0] - 2026-10-14

### Breaking

- Zstd draft revision 2 adds bounded `ZSTA` arenas of complete messages.
  Decoders must drain `poll_message()` before accepting another wire message.

### Added

- Zstd arena compression with shared frame validation and receive cursors.

## [0.31.0] - 2026-10-14

### Breaking

- LZ4 draft revision 2 adds bounded `LZ4A` arenas of complete messages.
  Decoders must drain `poll_message()` before accepting another wire message.

### Added

- Aggregate LZ4 compression and validated shared receive storage, preserving
  multipart boundaries and per-message size limits.

## [0.30.0] - 2026-10-14

### Breaking

- `Options` gains DART, SHM memory, and receive-pool fields. Update exhaustive
  struct literals or construct options with `Default`.
- `FrameBuffer::drain` and `FrameBuffer::drain_owned` return `Drained`, the
  protected and drained entry counts, instead of the protected count.

### Added

- `PayloadPool` and `PayloadBuffer` provide reusable message storage.
- DART transport options configure reliable UDP delivery.
- `FrameBuffer::io_slices` and `FrameBuffer::advance` write queued frames
  without draining them, large payloads from their own buffers.
- `FrameBuffer::push_raw_message` queues one message's chunks as a group that
  eviction removes whole.
- `copy_stats` and the `copy-stats` feature count copied message bytes per
  data-path site.

## [0.29.0] - 2026-10-07

### Breaking

- Add receive-spin, WebSocket, and QUIC configuration fields to `Options`.
  Construct options with `Default` or update exhaustive struct literals.
- Extend connection and WebSocket upgrade configuration, and add the
  `ConnectStopped` monitor event.

### Added

- Structured fatal handshake refusals preserve the peer's security mechanism,
  ERROR reason, and optional status code. `ConnectStopped` monitor events report
  when such a refusal stops automatic connection attempts.
- Payload and message retained-storage accounting, including multipart table
  capacity, and bounded copies for payloads with opaque allocation backing.
- Shared payload owners can report their allocation bound. Supplied codec
  payloads can preserve their storage accounting through frame assembly.

### Fixed

- Enforce metadata bounds without 32-bit overflow. Reject oversized or
  reserved identities, malformed command names, and invalid greeting role
  flags.
- Derive greeting roles from the security mechanism, negotiate newer major
  versions correctly, and encode ZMTP 3.0 subscriptions as data frames.
- Count duplicate subscriptions and discard multipart input on single-frame
  sockets. Incompatible socket types receive ERROR before closure.
- Expose received PING TTL for transport timeout handling; further peer input
  clears it.

## [0.28.1] - 2026-09-27

### Changed

- Upgrade compression dependencies to `lz4rip` 0.11.8 and `zrip` 0.8.10.
- Require `lz4rip` 0.11.9 for its small-input compression performance fix.

## [0.28.0] - 2026-09-19

### Added

- Opt-in batched receive configuration for bulk consumers.

### Changed

- Reuse bounded message tables, shared payload owners, and identity storage to
  reduce allocation in the receive path.
- `Message` and related payload types no longer implement `UnwindSafe`.

### Breaking

- `Options` gained public receive-batching fields. Update downstream struct
  literals to include the new fields or construct options with `Default`.

## [0.27.0] - 2026-09-04

### Added

- Fixed username/password allowlists through
  `Options::plain_server_credentials()`.
- `Authenticator::new_with_result()` decisions with status, user ID, and
  metadata, plus peer address and PLAIN credentials in callback input.
- `MechanismSetup::NullServer` for NULL admission policies such as ZAP address
  filtering.

### Changed

- **Breaking:** `MechanismPeerInfo` and `ConnectionConfig` expose additional
  public `peer_address` fields.
- PLAIN client credentials are validated as RFC 24 ASCII VCHAR strings with
  the protocol's 255-byte limit.

### Fixed

- Reject CURVE configurations whose supplied public key does not match the
  secret key.

## [0.26.1] - 2026-08-23

### Added

- `Message::with_group()` for constructing RADIO messages without a temporary
  multipart collection.
- Routing metadata on `Message` through `with_routing_id()`, `routing_id()`,
  and `take_routing_id()` for SERVER/CLIENT exchanges.
- Optional per-connection and per-IP receive limits through
  `Options::recv_rate_limit()` and `Options::recv_ip_rate_limit()`.

### Fixed

- WebSocket decoding now accepts fragmented binary messages, including control
  frames interleaved between fragments.
- Require `lz4rip` 0.11.5 to prevent compressor epoch rollover panics after
  extended use.

## [0.26.0] - 2026-08-16

### Added

- `Message::part_slice()` for borrowing message parts without allocating
  `Bytes` for inline payloads.
- `Options::default_arena_threshold()` and `DEFAULT_ARENA_THRESHOLD` for
  restoring the default frame arena threshold after an override.
- WSS client trust configuration through `WssTls::trust_pem`,
  `WssTls::hostname`, and `WssTls::trust_system`.

### Changed

- **Breaking:** `WssTls` public struct literals must now include
  `trust_pem`, `hostname`, and `trust_system`. Prefer `WssTls::default()`
  for forward-compatible construction.
- WSS client TLS validation trusts the platform certificate store by default.
- Large receive docs now describe pooled medium-large buffers and one-shot
  owned buffers for larger frames.
- *(deps)* Bump `zrip` to 0.8.6.

## [0.25.1] - 2026-08-08

### Changed

- Add randomized coverage for chunked input buffer split, read, and advance
  behavior.

## [0.25.0] - 2026-07-31

### Added

- `zstd+tcp://` endpoint parsing and zstd frame transforms behind the
  `zstd` feature.
- `Options::compression_level()` for zstd transport compression levels.

### Security

- Remove `lz4+wss://`; compressed secure WebSocket is intentionally
  unsupported to avoid BREACH/CRIME-style misuse.

## [0.24.0] - 2026-07-27

### Added

- **Breaking:** Add `CurveServerOptions` for CURVE server configuration.
- Add `Options::max_pending_handshakes` to bound simultaneous inbound
  byte-stream handshakes. Lower values reduce pre-auth resource exposure but
  can reject legitimate connection bursts; higher values allow bigger bursts
  while consuming more memory/tasks.

### Changed

- **Breaking:** Replace the public CURVE server cookie keyring with a
  per-connection cookie key. `MechanismSetup::CurveServer` now stores
  `CurveServerOptions`, and `Options::curve_server_with_options()` accepts
  explicit CURVE server configuration.
- Encrypted mechanisms require `handshake_timeout`. Longer timeouts let slow
  peers complete authentication but also let stalled peers hold
  pending-handshake slots longer.
- Clarify that `Options::send_hwm` is a complete-message count, not a byte cap,
  and that native HWM is per outbound pipe/ring rather than one socket-wide
  cap.
- Clarify native zero-linger default and `linger_forever()` edge cases.

### Removed

- **Breaking:** Remove `CurveCookieKeyring`, `Options::authenticator()`, and
  `MechanismSetup::curve_cookie_keyring()` from the public API.

### Security

- Reject captured CURVE `HELLO` + `INITIATE` replays on fresh TCP
  connections. CURVE cookies are now bound to the connection that issued
  them and consumed when `INITIATE` is processed.

## [0.23.2] - 2026-07-23

### Added

- `Message::max_message_size_len()` for shared max-message-size accounting.

### Changed

- `Options::max_message_size` accounting now includes payload bytes plus one
  internal payload slot per part. This bounds zero-length multipart floods
  consistently across ZMTP and inproc transports.
- Clarify that native OMQ sockets default to zero linger.

## [0.23.1] - 2026-07-22

### Changed

- Remove the blanket 32-bit target rejection. 32-bit Linux targets with
  native 64-bit atomics are supported.
- Document and enforce platform allocation bounds for 64-bit ZMTP, WebSocket,
  and LZ4 declared lengths.

## [0.23.0] - 2026-07-19

### Added

- `Options::workload_profile` field for latency vs throughput tuning.
- `MechanismPeerInfo::identity` field exposes CURVE peer identity to
  the authenticator.
- `WorkloadProfile` enum.

### Removed

- **Breaking:** BLAKE3ZMQ mechanism removed entirely (experimental,
  non-standard). Use CURVE (RFC 26) instead. Removes the `blake3zmq`
  feature, all `Blake3Zmq*` types, `MechanismSetup::Blake3Zmq*`
  variants, `Options::blake3zmq_server`/`blake3zmq_client`, and the
  `MechanismName::BLAKE3` constant.
- **Breaking:** `Options::unbounded_send`/`unbounded_recv` removed.

### Fixed

- Bounded inproc backpressure: full rings apply backpressure instead
  of routing through a second producer path.

### Performance

- `Message` shrunk from 80 B to 64 B. Inline threshold reduced from
  71 to 55 bytes, trading 16 bytes of inline capacity for halved
  per-message memory on the hot path.
- `FrameBuffer` arena reduced from 256 KiB to 16 KiB (TCP/WS) and
  64 KiB (IPC). Lower per-connection memory footprint.
- Per-shard fan-out encoding: shard workers encode and compress
  independently, eliminating shared-encoder contention.
- Shared batch cap tuned from 1 MiB to 128 KiB.

### Changed

- **Breaking:** `FrameBuffer::with_arena_threshold` renamed to
  `FrameBuffer::with_config`. The user-facing `Options::arena_threshold`
  setter is unchanged.
- **Breaking:** `MechanismSetup` discriminant values changed due to
  removed BLAKE3ZMQ variants.
- *(deps)* Bump `lz4rip` 0.9 to 0.11.1.
- *(deps)* Bump `x25519-dalek` to 3.0.

## [0.21.0] - 2026-07-10

### Added

- Compile-time rejection of 32-bit targets. `omq-proto` is the root dependency, so the gate fires before crate-specific guards.
- `DrainBudget` type: caps every drain loop by message count and byte count, preventing unbounded drains from starving the async runtime.
- `DataSignal` type: coalesces producer-to-consumer wakeups. `mark()` fires `notify_one` only on the `false`-to-`true` transition; `clear()` before draining; `reschedule()` for budget-interrupted drains.
- `reconnect_stop_conn_refused` option: a connect endpoint stops reconnecting after a TCP connection-refused error instead of retrying indefinitely.

### Fixed

- Fix stale `arena_threshold` doc comments after the threshold was lowered.
- Suppress dictionary-shipment warning when building without `lz4`.

### Performance

- `Message` inline storage raised to 71 bytes (80-byte value, one cache line). Eliminates heap and refcount work for payloads up to 64 bytes.
- Arena threshold lowered from 96 KiB to 4 KiB. Messages at or above 4 KiB use zero-copy gather-write instead of copying the full payload into the arena.
- Arena peak capacity tracking: pre-reserve to the high-water mark after `split().freeze()`, eliminating the 256K/512K/1M/2M reallocation cascade.
- Wire slot cap lowered from 2 MiB to 512 KiB, closer to the kernel TCP send buffer. Reduces repeated partial `writev` calls.
- `FrameBuffer` direct-write path for arena-only batches: skip the per-batch `split`/`freeze`/`Bytes::slice`/drop cycle.
- Round-robin modulo elimination: wrapping comparison replaces integer division in `try_send`, `deactivate`, and `remove_peer`.
- Encode-once fan-out: distribute shared pre-encoded wire bytes to all PUB/XPUB/RADIO subscribers.
- Ship LZ4 fan-out dictionaries once per connection from a socket-level encoder.

### Changed

- Fan-out sockets (PUB/XPUB/RADIO) ignore `OnMute::Block`, matching libzmq behavior. `xpub_nodrop` remains direct-path only.
- Rename internal types: `EncodedQueue` to `FrameBuffer`, `FanOutBatch` to `FanOutFrame`, `DirectEncode` to `HandleFrame`, `WireSlot` to `PeerTransmitSlot`, `DropQueue` to `FallbackQueue`, `PeerSend` to `PeerOutbound`, `WireSlotCache` to `TransmitSlotCache`.
- Batch cap raised from 256 to 512 messages for small-message workloads.

## [0.20.0] - 2026-07-04

### Added

- IPC endpoint support on Windows (named pipes).

### Fixed

- Reconnect jitter truncation.
- Direct receive size guard hardening.
- Enforce message limits on codec fast paths.
- WebSocket handshake hardening.

### Removed

- `omq-compio` backend references.

## [0.19.0] - 2026-07-03

### Added

- `Payload` and `Message` now implement `PartialEq` and `Eq`.
- `Endpoint`, `Host`, and `IpcPath` now implement `Hash`.
- Shared `flow` and `direct_encode` modules for backend send-path policy.

### Fixed

- Cap pre-auth handshake and WebSocket frame input sizes.
- Reject LZ4M decompression bombs before allocation.

### Removed

- `InboundFrame::message()` constructor.

## [0.18.1] - 2026-06-27

### Fixed

- Validate PLAIN username/password length in `encode_hello`.
- LZ4M 2 GiB test slice bounds.

### Changed

- Use `as_chunks::<N>()` instead of `chunks_exact(N)` in Z85 and WS handshake.
- *(deps)* Bump `lz4rip` 0.8 to 0.9, `bytes` 1.11 to 1.12, `socket2` 0.6.3 to 0.6.4.

## [0.18.0] - 2026-06-26

### Added

- `lz4+ws://`, `lz4+wss://` compressed WebSocket endpoint variants.

### Fixed

- WS send bypass: encode as WS binary frames instead of raw ZMTP frames (caused silent message loss on bypass paths).
- WS upgrade: parse HTTP status code as integer instead of substring match.
- `clear_arena`: add `debug_assert` for external entries invariant.

### Changed

- `#![forbid(unsafe_code)]` crate-wide. Replace `MaybeUninit` arrays with `[0u8; N]`, `align_to_mut` with `as_chunks_mut` in WS masking.

### Removed

- `SocketType::is_draft()` method.

## [0.17.3] - 2026-06-22

### Fixed

- CURVE handshake nonce counter overflow now returns `Result` instead of panicking.

### Changed

- `EncodedQueue`: arena-only dispatch path for fan-out, writev delegation to `EncodedQueue::write_vectored`, IPC send/recv buffer sizing.
- Use `MaybeUninit::zeroed()` for inline message buffers.
- *(deps)* Upgrade `lz4rip` from 0.5.2 to 0.8.

## [0.17.2] - 2026-06-17

### Added

- `socket_ref` module: cross-platform `SocketRef` trait abstracting `AsFd` (Unix) and `AsSocket` (Windows) for socket option application.

### Fixed

- `Command::Error` encoding: truncate reason to 255 bytes instead of panicking on overlong reasons.
- Frame parser: reject frames exceeding `isize::MAX` allocation limit.
- CURVE handshake: detect and surface `ERROR` commands from the peer.

### Changed

- `Endpoint::Ipc` and `IpcPath` gated behind `#[cfg(unix)]` for Windows support.
- `Options::apply_socket_buffers` and `KeepAlive::apply` now take `impl SocketRef` instead of `impl AsFd`.
- `Options::compression_dict` setter no longer panics; validation deferred to `Options::validate()`.
- *(deps)* Upgrade `lz4rip` 0.4 to 0.5.2.

## [0.17.1] - 2026-06-12

### Added

- `Message::try_as_parts(&self) -> Option<(&[u8], &[u8])>`: zero-copy accessor that returns the first two frames as a tuple without allocating, or `None` if the message does not have exactly two parts.

### Changed

- `Options::compression_auto_train` now defaults to `false`. Auto-training adds per-connection overhead that only pays off for small structured records on bandwidth-constrained links. Enable explicitly with `.compression_auto_train(true)` when needed.

## [0.17.0] - 2026-06-12

### Added

- LZ4 auto-training: `Lz4Encoder` feeds outbound messages to `lz4rip::DictTrainer`, trains a dict after 100 messages, lowering the compression threshold from 512 B to 64 B. Controlled by `Options::compression_auto_train` (default: true).
- `TrySendError` enum in `omq_proto::error` for unified `try_send` error handling across backends.

### Removed

- **Breaking:** `zstd` feature and all associated types: `ZstdEncoder`, `ZstdDecoder`, `Endpoint::ZstdTcp`, `Options::compression_level`. `lz4+tcp://` with `lz4rip` (pure Rust, no C compiler) covers the compression use case with better small-message performance.

### Changed

- *(deps)* Upgrade `lz4rip` to 0.4.0. Tighten `subtle` to 2.6.

## [0.16.0] - 2026-06-10

### Added

- `EncodedQueue`: arena-based ZMTP frame encoder moved from backends to `omq-proto`. Entry-based arena (256 KiB capacity, 96 KiB `ARENA_THRESHOLD`), `encode_auto`/`encode_prefixed_auto` dispatch, `push_pre_encoded`/`push_shared_chunks` for encode-once fan-out, configurable `with_arena_threshold`.
- `InboundFrame`/`InprocPeerSnapshot` in `omq_proto::inproc` (unified across backends).
- `generated_identity()` in `omq_proto::message`, `supports_conflate()` in `omq_proto::routing`.
- `SendCategory::Exclusive` for PAIR/CHANNEL.
- `SubscriptionSet::is_subscribe_all()`.
- `Options::xpub_nodrop`, `Options::arena_threshold`, `Options::wire_slot_cap`, `Options::compression_offload_threshold`.
- Compression offload API: `MessageEncoder::can_offload`/`new_offload`/`sync_dict`.
- Monitor events: `SubscribeReceived`, `UnsubscribeReceived`, `JoinReceived`, `LeaveReceived`.
- `Connection::take_transform`/`restore_transform`/`emit_encrypted_frames` for per-peer encryption offload infrastructure.

### Fixed

- Frame size overflow DoS: saturating/checked arithmetic in `max_message_size` and `try_decode_frame`.
- BLAKE3ZMQ: wrap all DH intermediates in `Zeroizing<>`.
- CURVE: eliminate wasted entropy on state transitions (use `.take()` instead of `mem::replace` with throwaway `SecretKey`).
- Remove incorrect `unsafe impl Sync for Lz4Encoder`.
- `write_outbound_commands` propagates encrypt failures instead of silently dropping commands.
- WS: graceful close on mechanism start failure instead of panic.

### Performance

- `Message` inline threshold widened from 39 B to 55 B, `Payload` from 38 B to 62 B (both 64 B, one cache line). Eliminates 29% throughput cliff at 40 B.
- Arena capacity 128 KiB to 256 KiB.
- BLAKE3ZMQ: port to `chacha20-blake3` `Session20` API (stateful, no per-message KDF). Eliminate 5 `Vec` heap allocations per handshake.
- Eliminate per-message identity clone from inproc path.

### Changed

- Unify `MechanismConfig`/`MechanismSetup` into single `MechanismSetup` enum.
- LZ4: replace `lz4-sys` (C FFI) with `lz4rip` (pure Rust).
- Remove `priority` feature and `connect_opts` module.
- *(deps)* `lz4rip` 0.2.0, `chacha20-blake3` 0.10.0.

## [0.15.0] - 2026-05-30

### Added

- Configurable compression thresholds (`compression_level`, `compression_auto_train`).

### Fixed

- CURVE mechanism: carry the COMMAND flag in the encrypted inner byte.
- RFC 23 compliance violations in ZMTP greeting and property parsing.

### Performance

- Optimize 8 B TCP recv codec path.

### Changed

- *(deps)* Tighten `thiserror` to 2.0.18, `zeroize` to 1.8.0.

## [0.14.0] - 2026-05-25

### Added

- `routing` module: centralized socket-type-to-routing-strategy categorization (`SendCategory`, `RecvCategory`, `FanOutKind`).
- `Options::validate()` for ZMTP protocol-limit checks.
- `Message::prepend_empty_delimiter()` for REQ pre-send framing.
- `Error::Config` variant for configuration validation failures.

### Changed

- CURVE mechanism split into `CurveClient` and `CurveServer` for compile-time role enforcement.
- PLAIN mechanism split into `PlainClient` and `PlainServer`.
- Bypass per-message routing overhead on single-peer wire send.
- *(deps)* Upgrade `rand` 0.8 → 0.10.

## [0.13.0] - 2026-05-23

### Added

- Sans-I/O WebSocket codec (`WsCodec`): HTTP upgrade handshake, frame parser/encoder, mask key generation.
- `ZMQ_STREAM` socket type for raw TCP communication.
- WS `EncodedQueue` fast paths: server-side unmasked flat encode and client-side masked flat encode.
- Thread-local `SmallRng` for WS mask key generation (avoids per-message allocation).

### Fixed

- Skip ZMTP frame introspection APIs in WebSocket mode.

## [0.12.0] - 2026-05-21

### Added

- `Message::iter_parts` for allocation-free iteration over message parts.

### Changed

- `encode_message_flat` and `encode_message_prefixed_flat` use `iter_parts` instead of allocating a `Vec` via `parts_payload()`.

## [0.11.0] - 2026-05-21

### Changed

- CURVE mechanism hardened: server handshake is now stateless until the client cookie is verified, low-order public keys are rejected, and all key comparisons use constant-time equality.
- BLAKE3ZMQ: `SessionKeys` are zeroized on drop.
- *(deps)* `CurveSecretKey::derive_public()` added for pyomq `curve_public()`.

## [0.10.0] - 2026-05-20

### Added

- `Options::compression_level(i32)` to configure zstd compression level (default -3).
- `pub` visibility on `transform::zstd::DEFAULT_LEVEL`.

## [0.9.0] - 2026-05-19

### Added

- `SocketApi` trait formalizing the shared public API between compio and tokio backends.

### Changed

- `Connection` internals split into `connection/inbound.rs` and `connection/outbound.rs` for readability.

### Breaking

- `SocketApi::bind` returns `Result<Endpoint>` instead of `Result<()>`, providing the resolved endpoint (with actual port for wildcard binds) directly.

## [0.8.4] - 2026-05-18

### Added

- `Connection::transmit_chunks_capped`: like `transmit_chunks` but caps the number of iovecs returned, preventing `SmallVec` heap spill on large batches.

## [0.8.3] - 2026-05-18

### Fixed

- `Payload::from_slice`: fall back to heap allocation when an inline `Message` (39 B max) exceeds `Payload`'s inline limit (38 B). Previously panicked during compression transforms.

## [0.8.2] - 2026-05-17

### Changed

- *(deps)* Bump `socket2` to 0.6.

## [0.8.1] - 2026-05-17

### Added

- Doc comments on all public API items for docs.rs coverage.

## [0.8.0] - 2026-05-14

### Added

- `DisconnectReason::Handover` variant for ROUTER/SERVER identity handover.

## [0.7.0] - 2026-05-14

### Added

- PLAIN security mechanism (RFC 24): four-command handshake providing
  username/password authentication. Feature-gated behind `plain` with zero deps.

### Fixed

- Return error instead of panicking on overlong CURVE metadata properties.

## [0.6.0] - 2026-05-13

### Changed

- **Breaking:** `Connection::transmit_chunks()` returns `SmallVec<[IoSlice; 8]>`
  instead of `Vec<IoSlice>`, avoiding a heap allocation on typical flushes.
- **Breaking:** Post-handshake READY/ERROR commands are now rejected as protocol
  violations (ZMTP RFC 23), dropping the connection.
- REQ/REP `pre_send` uses `into_parts_payload()` to move payloads instead of
  double-cloning via `parts_payload()`.

### Fixed

- CURVE `cookie_key`, BLAKE3ZMQ `Keypair.secret`, and `CookieKeyring` keys are
  now zeroized on drop via `Zeroizing<[u8; 32]>`.
- `SessionKeys` `Debug` impl redacted — no longer prints session keys/nonces.

### Refactored

- BLAKE3ZMQ: replaced `Role` enum + `mem::replace` placeholder dance with flat
  `Option` fields, matching CURVE's pattern.

## [0.5.0] - 2026-05-13

### Changed

- **Breaking:** Rename `tcp_recv_buffer_size` / `tcp_send_buffer_size` to
  `recv_buffer_size` / `send_buffer_size` (they apply to IPC too).

## [0.4.0](https://github.com/paddor/omq.rs/compare/omq-proto-v0.3.2...omq-proto-v0.4.0) - 2026-05-12

### Changed

- **Breaking:** Remove `Deref<Target=[u8]>` and `From<Message> for Bytes`.
  Use `msg.get(i)` or `&msg[i]` for zero-copy `&[u8]` frame access;
  `msg.part_bytes(i)` for owned `Bytes`.
- **Breaking:** Remove `Payload` from public API. `PayloadInner::Multi`
  removed — all payloads are now guaranteed contiguous.
- `Payload::as_slice()` returns `&[u8]` (was `Option<&[u8]>`).
- `ChunkedInputBuf::split_to()` coalesces when spanning chunk boundaries
  instead of producing multi-chunk payloads.

### Added

- `Message::get(index) -> Option<&[u8]>` — checked zero-copy frame access.
- `impl Index<usize> for Message` — `&msg[0]` returns `&[u8]`, panics on OOB.

### Fixed

- Account for per-part overhead (`size_of::<Payload>()`) in `max_message_size`
  check. Zero-length MORE frames no longer bypass the limit.
- Reject oversized frames at header parse time instead of waiting for
  the full payload to arrive.
- `Options::authenticator` is now `#[track_caller]`; panics point to the
  call site instead of inside the library.

### Performance

- *(blake3zmq)* Stack-allocate 9-byte AAD buffer instead of `Vec` per frame.

### Security

- *(blake3zmq)* `Session` key and nonce are zeroized on drop via
  `ZeroizeOnDrop`. Key material no longer lingers in freed memory.

## [0.3.2](https://github.com/paddor/omq.rs/compare/omq-proto-v0.3.1...omq-proto-v0.3.2) - 2026-05-10

### Added

- *(lz4)* LZ4M multi-block encoding for parts larger than 1 GiB.
  The LZ4 block API caps a single call at ~2 GiB (`i32` parameters);
  LZ4M chunks the payload into 1 GiB blocks, each independently
  compressed and decompressed. Wire format: `LZ4M` sentinel
  (`4C 5A 34 4D`) + `u64 LE` total decompressed size + per-block
  `(u32 LE compressed_len | LZ4 block)` pairs. Parts at or below
  the block size continue to use the existing `LZ4B` single-block
  encoding. `Lz4Encoder` and `Lz4Decoder` gain `with_block_size()`
  to override the default for testing.

### Fixed

- *(curve)* Enforce monotonic nonce counter on incoming CURVE MESSAGE
  commands per RFC 26. Previously, any counter value was accepted,
  allowing replay of captured encrypted frames.

### Changed

- `Message::parts_payload()` returns `SmallVec<[Payload; 1]>` instead
  of `Vec<Payload>`, eliminating a per-send heap allocation for
  single-part messages (+8% on 8 B IPC throughput).

## [0.3.1](https://github.com/paddor/omq.rs/compare/omq-proto-v0.3.0...omq-proto-v0.3.1) - 2026-05-09

### Fixed

- *(blake3zmq)* raise `chacha20-blake3` floor to 0.9.12 (paddor/chacha20-blake3);
  fixes ARM CI (aarch64 build failure introduced in 0.9.11).

## [0.3.0](https://github.com/paddor/omq.rs/compare/omq-proto-v0.2.3...omq-proto-v0.3.0) - 2026-05-09

### Added

- `Options::large_message_threshold(n)` and
  `Options::disable_large_message_path()`: tune the wire-payload size at
  which compatible recv backends switch from a buffer-pool multi-shot
  read to a single sized one-shot read. Default: `Some(128 * 1024)`.
  Honoured by `omq-compio`; accepted but ignored on `omq-tokio` for API
  parity.
- New `Connection` API for direct-recv I/O backends:
  `peek_next_frame_payload_size`, `begin_supplied_payload`, and
  `supply_payload`. A backend that has decided to recv a large frame's
  payload directly into a sized buffer (instead of via the codec's
  inbound chunk queue) consumes the wire-frame header from the codec
  with `begin_supplied_payload`, recvs the payload bytes itself, and
  hands them back as one `Bytes` via `supply_payload`. The codec runs
  the same mechanism decrypt and demux path as it would on an
  in-buffer-assembled frame. Existing callers that never invoke the
  new methods are unaffected.

### Changed

- Codec inbound buffer replaced with a chunked queue (`ChunkedInputBuf`):
  received bytes are appended as owned `Bytes` chunks without copying,
  and the frame decoder slices into them directly. This eliminates the
  `BytesMut` reallocation chain that previously scaled as O(n log n) for
  large messages, cutting total copies to one per received chunk.
- `Connection::handle_input` now takes `Bytes` instead of `&[u8]`. Callers
  with a slice use `Bytes::copy_from_slice`; callers with an already-owned
  `Bytes` (e.g. from a buf-ring slot) pass it directly with no copy.
- `frame::try_decode_frame` and `greeting::try_decode` are now
  `pub(crate)` (they were never part of the stable public API).

## [0.2.3](https://github.com/paddor/omq.rs/compare/omq-proto-v0.2.2...omq-proto-v0.2.3) - 2026-05-05

### Fixed

- *(zstd)* dict shipment is now wire-compatible with `omq-zstd` Ruby.
  The encoder used to prepend `SENTINEL_DICT` ahead of a dict body that
  already begins with `ZDICT_MAGIC`, doubling the magic on the wire; the
  decoder then stripped 4 bytes, so Rust↔Rust round-tripped only by
  symmetric mistake. Ruby ships the dict raw (per RFC), so Ruby→Rust
  dict-aware decompress failed at the first compressed message after
  auto-train (~msg 256 at 100 KiB / 402 B). Encoder now ships
  `Message::single(dict)`, decoder stores the whole received bytes, and
  `ZstdEncoder::with_send_dict` requires the dict to start with
  `ZDICT_MAGIC` (mirrors Ruby's `install_send_dict`).

### Added

- *(zstd)* public `omq_proto::proto::transform::train_zdict(samples, capacity)`
  for callers that want to ship a static dict but only have a sample
  corpus to train from. Returns ZDICT-format bytes accepted directly by
  `Options::compression_dict` / `ZstdEncoder::with_send_dict`.

## [0.2.2](https://github.com/paddor/omq.rs/compare/omq-proto-v0.2.1...omq-proto-v0.2.2) - 2026-05-04

### Changed

- *(blake3zmq)* switch `chacha20-blake3` dep from a git-pinned fork to
  crates.io v0.9.11 (paddor/chacha20-blake3). The fork inlines the `chacha`
  subcrate and carries `#[target_feature(enable = "avx2/avx512")]`
  annotations; full AVX2 throughput (~1 GiB/s) requires
  `RUSTFLAGS="-C target-cpu=native"` at build time; scalar path runs
  ~55 MiB/s without it.

## [0.2.1](https://github.com/paddor/omq.rs/releases/tag/omq-proto-v0.2.1) - 2026-05-04

### Added

- add try_send / try_recv (non-blocking send/recv)

### Fixed

- Socket::drop cancels tasks; REQ/REP reset on disconnect; tier-1 tests
- *(clippy)* use is_multiple_of in z85 encode/decode guards
- *(curve)* wire-compatible with libzmq + pyzmq interop suite

### Other

- pre-release polish, American English, comprehensive test-all.sh
- tighten default size sweep to 128 B / 2 KiB / 8 KiB
- *(payload)* Phase C — as_bytes(), single-chunk transforms, PAYLOAD_INLINE_CHUNKS=1
- fix all clippy warnings across workspace (--all-features)
- *(transform)* split MessageTransform into MessageEncoder + MessageDecoder
- *(tokio)* FLAT_THRESHOLD 32 KiB — fix 2 KiB TCP regression; fix(compio): second codec_maybe_dirty race; bench: add 32B size, 8-peer column
- *(compio)* flat-buf encoding, drain-vec reuse, codec-skip guards, passthrough fast path
- *(proto)* O(1) pending_transmit_size via cached out_bytes_total
- cargo fmt --all (first-time sweep)
- *(benchmarks)* rerun at 0.5s/cell, MB/GB units, BLAKE3ZMQ audit caveat
- *(clippy)* silence all pedantic warnings across feature combos
- full Stage/Phase narrative sweep across all src/
- Rust ZMQ: omq-proto codec, omq-tokio/omq-compio backends, pyomq binding
