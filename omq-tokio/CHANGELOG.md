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
  anonymous. Optional CURVE keys serve peers that lack CRYPT.
  WebSocket endpoints use those CURVE keys, or fail with `Error::Config`.

## [0.47.2] - 2027-01-01

### Changed

- Require `fanring` 0.3.19 and `yring` 0.3.27, which are developed in this
  repository now.

## [0.47.1] - 2026-12-30

### Changed

- Require `omq-proto` 0.49.1 and `omq-shm` 0.17.1.

### Fixed

- Sanitize control characters and bound length in peer-influenced Iroh, QUIC,
  and WebTransport error strings before returning them in errors or monitor
  events.
- Errors of a lost Iroh or QUIC connection name the peer's close reason and
  code instead of only `connection lost`.

## [0.47.0] - 2026-12-28

### Breaking

- `IrohDiscovery::{dns, mdns, dht}` changed from `bool` to `IrohDiscoveryMode`
  (`true` -> `IrohDiscoveryMode::Active`, `false` -> `IrohDiscoveryMode::Off`).
- `IrohOptions::set_relay_url` and `set_connect_relay` now split on commas, so
  relay URLs in those fields cannot contain literal commas.

### Added

- `IrohDiscoveryMode::Passive` and `IrohDiscovery::PASSIVE` to resolve peers
  via DNS/Pkarr, mDNS, and Mainline DHT without publishing the local node's
  addresses.
- Multi-relay custom home relay pools (`RelayMode::custom`) and multi-relay
  connect hints via comma-separated URLs in `IrohOptions::set_relay_url` and
  `set_connect_relay`.
- `Socket::bind_listener` accepts connections on a TCP or Unix socket that
  already listens, for example one inherited from a supervisor.

### Changed

- Require `omq-proto` 0.49.0 and `omq-shm` 0.17.0.

### Fixed

- `Socket::wait_connected`, `wait_subscribed`, and `close` with a linger no
  longer panic when they are awaited outside a Tokio runtime.

## [0.46.0] - 2026-12-27

### Changed

- Require `omq-proto` 0.48.0 and `omq-shm` 0.16.0.
- Tokio's `parking_lot` feature is off again.

### Fixed

- A process that forks while it has an open context no longer breaks the sockets
  of its child. Since 0.40.0 the child could hang or crash in its own, new
  contexts once the parent had used logins, compression of large messages, or
  other blocking work.
- The port of a QUIC listener without connections is free when `unbind()` or
  `close()` returns, and a new `bind()` to it succeeds at once. Both could fail
  with `AddrInUse`, almost always with more than one IO thread on Linux.
- What a peer sends right behind its handshake arrives also if invalid input
  follows at once, as an oversized message. It was lost with the connection.
- A peer without an identity keeps the one that a connecting ROUTER generated for
  it when it reconnects, as in libzmq. It got a new one with each connection, and
  what the ROUTER sent to the old one was lost.
- What a ROUTER sends to a peer that it is connected to waits while the
  connection is lost, and goes out with the next one, as in libzmq and as with
  the other socket types. It was dropped, or failed with `Error::Unroutable`.
  `close()` with a linger time waits for these messages too. If the peer comes
  back through another connection instead, they are lost as before. A ROUTER with
  `WorkloadProfile::Latency` still has no such queue.
- A REQ no longer takes a message that it received before its request for the
  reply, as in libzmq. If its peer had sent two replies, each later request got
  the reply to the one before.
- `send` of a PUB, XPUB, or RADIO with `OnMute::DropNewest` or
  `OnMute::DropOldest` no longer hangs when it drops a message because an I/O
  thread is behind, and the owner of the payload uses the same socket when it is
  dropped. All other users of the socket hung, too.
- `close()` of a ROUTER, REP, SERVER, or STREAM without linger time no longer
  hangs, in rare cases, when messages still wait for a lost connection and the
  owner of a payload uses the same socket when it is dropped.

## [0.45.1] - 2026-12-26

### Changed

- Require `omq-proto` 0.47.1 and `omq-shm` 0.15.1.
- A REP drops a reply when `send_hwm` replies already wait for that client, as in
  libzmq. It waited instead, so a client that sent many requests and read no
  replies kept all others waiting. A client with at most `send_hwm` unanswered
  requests loses nothing. `send`, `try_send`, and `wait_send_ready` of a REP
  that has a request to answer never wait. As its queues hold `send_hwm` replies
  now, a REP takes more memory for each client.
- `send` of PUB, XPUB, and RADIO passes a message to the subscribers without a
  copy of its handle and without a wait when all of them have space. With
  one subscriber, messages of 16 B take about 20% less time over TCP and IPC and
  9% less over inproc.

### Fixed

- Once a `connect()` to a bound `inproc://` endpoint returns, both sockets can
  send to each other, as in libzmq. Until now only publishers and subscribers
  waited for that. A ROUTER lost what it sent to the new peer right away, and
  `try_send` of a bound PUSH, DEALER, PAIR, CHANNEL, SCATTER or SERVER failed.
- An XSUB sends a message that is no subscription to every XPUB, as in libzmq.
  `send` failed with `Error::Protocol`, and a `Proxy` between an XPUB and an
  XSUB ended with that error when a subscriber sent such a message.
- A SUB or XSUB that subscribed to a prefix several times keeps it until its last
  `unsubscribe()`, also with a libzmq PUB or XPUB. It sent a CANCEL each time, and
  libzmq ends the prefix with the first one, so all later messages were lost. An
  `unsubscribe()` of an unknown prefix sends nothing.
- A PUB or XPUB ends a prefix with one CANCEL, however often the peer subscribed
  to it, as in libzmq. It waited for as many as there were subscriptions, so
  a libzmq SUB that had subscribed twice got the messages for ever, and the XPUB
  never reported its unsubscribe. `PeerSubscriptions::prefixes` lists each prefix
  once. Update both sides if a SUB subscribes to the same prefix several times.
- A bind to `[::]` also takes IPv4 on Windows, as on the other systems.
- On Windows, `close()` returns once every `ipc://` peer has read everything. It
  took the whole linger time, or 10 seconds with unlimited linger, unless the
  peer closed too: a named pipe did not tell the peer that no more would come.
- On Windows, a `bind()` to an `ipc://` name in use fails with `AddrInUse`, as on
  the other systems. It failed with `PermissionDenied`.
- A STREAM connection that the application closes with an empty message stays
  closed, as in libzmq. A `connect()` dialed again at once, so the peer got a new
  connection for each one that was closed. The closing socket also no longer
  receives an empty message about it.
- Two ROUTER or two PEER sockets that connect to each other stay connected.
  When both connected at once, each could close the connection that the other
  one kept, and neither dialed again. A `connect()` whose connection was
  replaced by another one with the same identity now dials again once that one
  ends. Before, it never did. `ReconnectPolicy::Disabled` still means that such
  a `connect()` ends. Messages sent while two sockets connect to each other can
  still be lost, so let only one of them connect.
- A ROUTER or PEER with two connects to the same peer no longer swaps them for
  ever. When the peer closed the first connection before the socket had
  completed the second one's handshake, the first connect dialed again, took
  the identity back, and so on. Each swap could lose messages.
- Over `dart://`, two PEER sockets that connected to each other replaced each
  other's connections without end and used a full core.
- ROUTER sockets with `RouterHandover::Reject` that connect to each other over
  a slow link no longer refuse each other's connections again and again.
- A `connect()` that leads back to the socket itself stops after a few tries,
  with a `ConnectStopped` event.
- A `dart://` `connect()` whose connection the socket closes at once starts at
  most one handshake per 100 ms.
- A PEER socket that only sends takes new clients again after `peer_max_peers`
  clients, 128 by default, have come and gone. The empty receive queue of a
  departed client kept its place until the next receive, so the socket refused
  every later client.
- PEER keeps the unread messages of a peer that connects again under the same
  identity, as ROUTER does, and delivers them before the new ones. Before, the
  new connection made them vanish, also when the peer had closed cleanly and was
  started again. All connections of an identity share one receive queue, so
  together they have one place in `peer_max_peers`, one turn per receive round
  and one `recv_hwm`. The messages behind a claimed one no longer vanish either
  when the peer disconnects.
- A message that `unshift()` took back is no longer lost when its peer
  disconnects or connects again. PEER, PULL and GATHER then deliver it with
  their ordinary receives, before the other messages that the peer left unread.
- Several tasks that wait in `recv_with_receipt(None)` on one PEER sleep while a
  receipt holds back the only messages. They woke each other without end, used a
  full core, and could keep the runtime's thread from everything else.
- An answer to an `inproc://` client that has closed no longer costs the messages
  that this client had sent before. A PEER lost all that it had not yet taken in
  when it sent anything to such a client, also while it received all the time.
  Other sockets lost them when `probe_router` was set and the probe came too
  late.
- Two `inproc://` connections of one identity take over from each other in the
  order they were made. The older one could come last, end the newer one and
  lose its messages. This applies to ROUTER and PEER. Over other transports, the
  order in which the handshakes complete decides, and it can differ when a client
  connects again within a few milliseconds.
- A PEER client that sends, closes and starts again under its identity loses
  nothing, however often it does that and however far behind the application is.
  When a new connection replaced one that the socket had not read to its end, the
  rest was lost. The old connection now delivers it first. It ends when the
  client has closed it or has sent nothing for half a second, so a client that is
  still there delays the new connection by that. One that goes on sending is cut
  off after 30 seconds of waiting for its messages, or after 64 MiB. The latter
  takes long when the application receives slowly. A client that closes with too
  little linger still loses what it could not send in time. Over `dart://`, the
  old connection still ends at once, and what the socket had not taken in is
  lost.
- While `peer_max_peers` replaced PEER connections still deliver, a client that
  has more than one connection to end waits before it gets another one. The
  client is connected already, and its messages wait in the transport.
- `unbind()` keeps every connection that has completed its handshake, except over
  `dart://`. It closed one that the socket had not taken into use yet, and what
  the client had sent was lost.
- A socket under load no longer drops a new `inproc://` connection, and the
  messages sent on it, because too many others arrived at once.
- SUB, XSUB, PULL and GATHER sockets that are not receiving take new
  connections after 1024 earlier ones ended during the handshake, or after the
  application read all that departed peers had left. The limit on unread
  queues of departed peers counted their empty queues too, so the socket
  neither accepted nor dialed until the next receive.
- An inproc `connect` that crosses the close of the bound socket dials again. In
  a narrow race it waited for ever, also after the name was bound again, and a
  REQ never got its reply.
- Two inproc sockets with `probe_router` that close with full queues no longer
  wait for each other. With unlimited linger neither close returned, and what
  the connecting side still held did not reach the next partner.
- A `shm://` socket with a full receive queue notices that its partner left
  while a new shared region was still unacknowledged. The connection stayed
  open, so a close with unlimited linger never ended and the next partner on
  the endpoint got none of the queued messages.
- A protocol error that a closed socket has read, such as a message over
  `max_message_size`, ends the connection also behind a full receive queue. It
  waited for the queue to drain, so a close with unlimited linger could wait
  for ever and keep its queued messages from the next partner. While another
  handle of the socket can receive, the error waits until none did for 10 s. A
  socket still doesn't notice an error in input that it stopped reading before
  because its queue was full.
- Heartbeats find a dead peer behind the full receive queue of a closed socket.
  They were off as long as the queue was full, so a close with unlimited linger
  could wait for ever for a peer that hung. The socket drops a peer that takes
  no output for the heartbeat timeout, but at least 10 s, unless it finds the
  answer to its PING in the next 64 KiB of input. That can also hit a live peer
  that stops reading for so long. Messages on their way to it are then lost.
- With heartbeats and unlimited linger, a socket that is closed or dropped while
  output waits no longer waits for ever for a peer that hangs. No PING got past
  that output, so nothing told that the peer was dead. The socket now drops a
  peer that takes no output and sends nothing for the heartbeat timeout, but at
  least 10 s. A finite linger is left to run out as before.
- `engine::RecvSinkConfig::try_take_pending_consumer` returned `None` while a
  driver held its lock. An asyncio receive in PyOMQ could then sleep with a
  message queued after its peer had reconnected and left.
- XPUB reports the unsubscribes of a subscriber that it drops itself, with
  `disconnect_peer()` or `disconnect()`, like those of a lost one. Before, a
  proxy kept such subscriptions upstream forever.
- A message that a peer sends over `ws://` or `wss://` right before it closes is
  received. It was lost when the connection had just become ready, or when the
  application took more than 10 seconds for the messages before it. The
  connection now ends only when the application has received all of them, and
  the side that dialed connects again only after that. Until then its output
  waits, so go on receiving. Only a socket that has never received gives up its
  unread messages, once output has waited a minute for the next connection.
- A SUB, XSUB or DISH that subscribes or joins over `ws://` or `wss://` while the
  publisher closes receives the last messages. The connection ended with an
  error, and they were lost.
- A `ws://` or `wss://` connection whose peer has closed ends as soon as the
  application has every message, if nothing can be written any more, and at
  once if the socket is closed too. It took 10 seconds more, and so did the
  next connection. A close also no longer waits for its whole linger time when
  the peer closes too while this end still writes. It takes 10 seconds if neither
  gets on because both have full receive queues.
- A close with unlimited linger over `ws://` or `wss://` returns once everything
  is written and the peer has been silent for a minute. It never returned when
  the peer's application stopped receiving. It still waits for a peer that sends
  heartbeats or messages at least once a minute, until that one has read
  everything. A peer that is silent for longer can lose what it has not read.
- Any number of clones of a socket can send to one peer. The first 64 that sent
  to it each kept a queue there for as long as they lived, and no further clone
  got one. A REQ then waited in `send()` for ever, beside an empty queue. So did
  a DEALER, CLIENT, SERVER or ROUTER with the latency profile. A ROUTER without
  `router_mandatory` lost the message instead, and so did PUB, XPUB and RADIO to
  a peer over `ws://`, `wss://`, `udp://`, `dart://` or CURVE. A burst of clones
  that send one message each could use up the 64 places too. All further clones
  now share one queue per peer. PEER still limits its sending clones with
  `peer_max_senders`.
- PUB, XPUB and RADIO over `ws://` and `wss://` drop messages only for a
  subscriber that is a whole `send_hwm` behind. They dropped after 64 queued
  messages, whatever the option said. The same goes for RADIO over `udp://`, and
  for `OnMute::DropOldest` over `shm://`. Up to 64 clones of the socket have such
  a queue each, and all further ones share one. A queue takes 80 kB instead of
  5 kB from the first message on, and more only with a `send_hwm` and a backlog
  above 1024. A smaller `send_hwm` lowers that, and so does sending through one
  shared handle instead of many clones.
- PUB, XPUB and RADIO over `shm://` no longer lose the first messages for a new
  subscriber. Those sent right after `SubscribeReceived`, `JoinReceived` or
  `wait_subscribed` could be skipped, also with `xpub_nodrop`.
- A DISH that is connected over `shm://` or `dart://` and over another transport
  receives the messages of both. Those of the other transport were never
  delivered. An async receive then used a full core, and a timeout around it
  never fired.
- A socket whose last handle is dropped without `close()` sends what it has
  accepted, for as long as its linger allows, also when received messages are
  still unread. With a full receive queue the connection ended at once and lost
  the rest. A ROUTER, XPUB or STREAM could lose it while a peer was sending, and
  a PEER in any case.
- Over `shm://`, a socket whose last handle is dropped gives back the memory of
  its unread messages at once. The peer needs it to send. If that one sent before
  it received again, it waited for ever, and so did two sockets that were
  dropped with full queues and unlimited linger.
- Over `shm://`, a peer that sends before it reads gets the last messages of a
  socket that `close()` with unlimited linger. The unread messages of the closed
  socket held the memory that the peer needs to send. The socket now drops them
  once everything is written and nobody can receive any more.
- Two sockets that `close()` with full queues and unlimited linger no longer
  wait for each other for ever. Neither took what the other one sent. Once the
  peer has taken no output for 10 seconds, a closed socket now drops its unread
  messages and discards further input, unless another handle can still receive.
  A live peer that sends before it receives gets on then too.
- A `dart://` peer can send on after the other side has dropped its socket
  without a close. It waited until that one's linger was over.
- PUB, XPUB and RADIO close as soon as everything is sent, also while several
  peers go on sending subscriptions or joins without a pause. The close took the
  whole linger time, and never returned with unlimited linger.
- A STREAM socket that closes reads no more input while its output waits. The
  input of a busy peer could delay the output until the linger time was over.
  After the output, STREAM discards what the peer still sends until that closes
  too or has sent nothing for 200 ms, for the linger time but at most 10 seconds.
  It closed the connection with unread input, which could reset it and cost the
  peer the end of the output. As with libzmq, a client that writes a large
  request to the end before it reads can lose the reply when the socket closes.
- A ROUTER with the latency profile and without `router_mandatory` queues up to
  `send_hwm` messages for each peer. It silently dropped what came after 64
  waiting messages, or after a few megabytes. These queues take more memory too,
  as for PUB over `ws://`. With `router_mandatory`, `send()` still waits and
  `try_send()` still returns `Full` once 64 messages of a clone are queued for a
  peer. Other sockets with this profile do the same, except for REP. A ROUTER uses
  it only when it is set. Over `inproc://`, this applies to a ROUTER with
  `probe_router`. Others put their messages straight into the peer's queue.
- A peer that sends without a pause gets the messages that wait for it. With the
  latency profile, and for publishers over `ws://`, they waited until it paused.
- Several clones of a SUB or XSUB with inproc and network peers that receive at
  once all wake for their messages. Some slept on while messages waited, until
  the next one came.
- `recv_many` and its variants share a batch fairly when a SUB or XSUB has inproc
  and network peers, or a DISH has SHM or DART and other peers. While both kinds
  sent without a pause, one of them got a single message per call.
- PAIR and CHANNEL deliver what an earlier connection left unread before the
  messages of the next one. They took messages from both in turn.
- A PAIR or CHANNEL socket takes a peer that connects again right after its last
  connection ended. Before, it sometimes refused the new connection with "socket
  peer limit reached", and the first messages on it were lost. Over `ws://` and
  `wss://`, a connection ends only once the application has read everything.
- With `ReconnectPolicy::Disabled`, a `connect()` that the peer refuses reports
  `ConnectStopped` also when `Options::reconnect_after_refusal` is set.
- A CURVE server reached with `connect_with_curve_server_key` can connect back
  under the same identity when the socket's authenticator assigns user IDs.
  Before, it was refused as another principal for as long as the first
  connection lived.
- PAIR and CHANNEL sockets with a `RecvSinkConfig`, which omq-libzmq and PyOMQ
  use, hand over one receive ring per connection, in the order in which the
  peers became ready. The messages of the third and later connections came
  mixed with those of earlier ones when the application read late.
- A ROUTER without `router_mandatory` no longer loses its first messages to an
  inproc peer. Each side of the connection becomes ready on its own, and the
  ROUTER dropped what it sent before the peer was ready too, also after
  `wait_connected()` had returned or the monitor had reported
  `HandshakeSucceeded`. These messages now wait for the peer.
- The receiver of `RecvSink::authenticated` no longer loses a message that a
  peer sends right before its connection ends. In a narrow race the queue went
  away with the message in it.
- `Options::conflate(true)` works on PUB, XPUB, and RADIO. It had no effect
  there: the queue of a slow subscriber filled up and then lost the newest
  messages, so the subscriber ended on an old value. Now one message waits per
  subscriber, and the next one that matches its subscriptions replaces it,
  whatever the topic. The last message arrives, also when the publisher closes
  with linger right after it. `send_hwm`, `on_mute`, and `xpub_nodrop` have no
  effect together with it, because a send replaces instead of waiting. Over
  `udp://` and `dart://`, where a RADIO does not know the groups of a DISH, it
  keeps the latest message of each group, for up to 1000 groups per DISH. UDP
  can still lose datagrams.
- A RADIO that closes with linger sends the last datagram over UDP too. It could
  drop the one that it had just taken from the queue, above all while an egress
  rate limit held it back.
- Over inproc, a conflating PUSH, DEALER, or SCATTER no longer keeps thousands
  of old messages for a slow peer. They wait in the socket, where the next one
  replaces them.
- `Options::conflate(true)` works on a sending DEALER with
  `WorkloadProfile::Latency`. The socket queued up to `send_hwm` old messages,
  and then `send()` waited for the peer.
- `Options::conflate(true)` on a receiver keeps the latest message of each peer.
  It kept a single one for the whole socket, so a busy peer made the last message
  of a quiet one vanish. A socket with several peers can now get one message from
  each. They take turns, and `recv_many()` returns one message per call. The
  message of a peer that has left still arrives. An endpoint that the socket
  connects to stays the same peer when it reconnects.
- A conflating receiver no longer holds up its peers over `shm://`. The message
  that waited kept memory that the sender needs for the next ones. With a small
  send HWM, sends then waited for the next receive, or a PUB dropped its newest
  messages, and the receiver ended on an old one.
- `Options::conflate(true)` works on a DISH over every transport. It had an
  effect only over inproc and DART. Over the others, the DISH kept all messages,
  up to its HWM.
- A closed PUB, XPUB or RADIO frees the messages that it could not deliver. Some
  stayed in memory until the last handle of the socket was dropped.
- A socket no longer hangs when a payload uses it while it is freed. The owner
  given to `Bytes::from_owner` can send on the same socket when it is dropped,
  or wait for a thread that does. A send dropped messages while it held a lock
  of the socket: the one that a conflating socket replaced, the one that it had
  just written itself with the latency profile, and those of a peer that had
  closed. A close did so with unread messages, and `OnMute::DropOldest` with the
  oldest one.
- A subscriber of a PUB, XPUB or RADIO no longer gets publications twice when it
  comes back by a new connection while the publisher still has some queued. That
  could happen after a lost connection, after `disconnect()`, and when it moved
  between `ws://` or `inproc://` and another transport. A new connection now
  gets only what is published after it is ready, as with libzmq. If the
  publisher dialed a connection that is lost, the next one goes on with the
  queue.
- Each inproc connection that a monitor reports has its own `connection_id`.
  After a refused one, for example a second one to a PAIR, the next connection
  got the same ID.
- A DISH with a `RecvSink::authenticated` receives datagrams over `udp://`. They
  went to a queue that nobody reads then.
- What a process has sent over `shm://` still arrives when that process is
  killed or exits without closing its sockets, as over `tcp://` and `ipc://`. The
  receiver got only what it had already taken from the shared memory, 8 of 60
  messages with a `recv_hwm` of 8.
- A send on an XPUB with `xpub_nodrop` that meets a `close` tells what became of
  the message. `send` returned `Closed` for some that had arrived, and `try_send`
  returned `Ok` for a few that were lost, both mostly over inproc.
- The blocking API no longer hangs in a Tokio task. After 128 calls such as
  `subscribe` or `connect` in one poll of the task, the next one never returned,
  and neither did a `send` that waited for space. Such calls still hold up the
  thread, so `await` the async API there where you can.
- Blocking calls and `Context::shutdown` no longer panic on a thread whose
  thread-local storage is gone, for example in an exit handler of a C program.
- A ROUTER without `router_mandatory` queues `send_hwm` messages for an inproc
  peer also when that peer has a small `recv_hwm`, or when `send_hwm` is above
  2048. Messages that the peer had already received still took up places, so the
  ROUTER dropped some too early.
- Binding an inproc name in use fails with `Error::Io` of kind `AddrInUse`, like
  a TCP port in use. It was `Error::InvalidEndpoint`.
- A message for a client of an earlier ROUTER no longer reaches another client.
  Generated routing IDs started at 0 in each socket, so a late reply could go to
  whoever got the same ID after a broker had started again. They start at a
  random number, as in libzmq. They also have libzmq's five bytes, in place of
  nine, also for STREAM.
- An `Options::identity` of nine bytes with a leading zero byte is allowed, as
  any other of at most 255 bytes. A peer that declares an identity which the
  ROUTER generated for another peer is refused while that one is connected.
- An authenticator gets the IP address of a peer that this socket has dialed. It
  got the host and port of the endpoint, and `PeerInfo::peer_address` was
  `None`.
- Sockets that connected to an inproc name before its `bind` are connected as
  soon as it is bound. They tried again after the reconnect delay, or never with
  `ReconnectPolicy::Disabled`. As no attempt fails now, a monitor gets no
  `ConnectDelayed` events meanwhile.
- A monitor reports `HandshakeFailed` when a peer closes the connection during
  the handshake. After `Accepted` or `Connected`, nothing told of its end.
- A monitor reports `ConnectStopped` also when a dial fails that
  `ReconnectPolicy::Disabled` or `reconnect_stop_conn_refused` does not repeat.
  Nothing said that such a connect had failed.
- `Disconnected` has the reason `LocalClose` when the close of the socket ended
  the connection. It was `PeerClosed`.

## [0.45.0] - 2026-12-24

### Breaking

- Require `omq-proto` 0.47.0.
- Preserve authentication status in handshake failures and disconnect reasons. Update exhaustive matches for `AuthenticationFailed` and include `auth_status` or `..` in handshake failure patterns.
- `engine::PeerDriverCommand::ActivateWithRecvSink` holds a `Box<RecvSink>`.
- `engine::PeerDriverConfig` has a new field, `probe_router`, and
  `transport::Canceled` a new variant, `StoppedHandshakeFailed`.
  `engine::RingDrain::pop` is generic over the item type.
- `Context` no longer implements `UnwindSafe` and `RefUnwindSafe`.

### Added

- Experimental Iroh transport with shared context nodes, service ALPNs, discovery,
  relay configuration, verified peer admission, and per-endpoint option snapshots.
  It uses n0's public relays and publishes addresses through n0's DNS, mDNS and the
  Mainline DHT by default.
  An Iroh bind requires `IrohOptions::authenticator` when the socket has another
  authenticator or an IP allowlist, since Iroh applies neither.
- Monitors report failed binds, failed accepts and closed endpoints with
  `BindFailed`, `AcceptFailed` and `EndpointClosed`.
- `Socket::connect_with_curve_server_key` connects to a CURVE server with its
  own key, so one CURVE socket can reach servers with different keys, and a
  CURVE server socket can also connect to other servers.
- `Options::reconnect_after_refusal` keeps a socket reconnecting to a peer that
  refuses its handshake, for a server that learns of keys while it runs.

### Changed

- Send routing probes before application data using the endpoint options and transport encoder.
- Apply the configured handover policy to duplicate identities. The default still requires the same principal.
- Stop retries on handshake failure when configured. Local admission pressure remains retryable.
- ZAP receive queues now apply `recv_hwm` per peer, so total buffering grows with peer count. Receive rotates across peers instead of global arrival order. Metadata-capable inproc peers can deliver directly. Inproc still rejects authentication mechanisms.
- `ws` no longer builds `aws-lc`, so it needs no CMake. It already used `ring`.
- Box rare large items in the socket and peer control queues, so idle sockets
  and peers hold less memory.
- A PAIR or CHANNEL socket with one `connect()` queues sends from then on, as
  in libzmq. Before, sends waited and `try_send` returned `Full` until a peer
  was connected. With several `connect()` calls they still do, except with the
  latency profile, which queues them on all routes in turn as before.
- A waiting sender continues once the receiver has taken half of a queue below
  128 messages, as for larger queues. It waited until the queue was empty, or
  for 64 messages.
- Require `fanring` 0.3.16 and `yring` 0.3.25. They fix receives that slept
  through a message and senders that waited for free space after it was there.

### Fixed

- `RecvSinkConfig` sizes an inproc peer's ring for the peer's send HWM plus the
  receive HWM. It held only the receive HWM.
- Wait for Iroh node shutdown before terminating owned context runtimes.
- `Context::term` or dropping the last context on one of its own IO threads
  panicked, because the thread tried to join itself.
- A connection takes its handshake deadline, heartbeats, receive rate limit and
  large-message threshold from the options captured for its endpoint. It read
  the socket's options.
- A send that waits for space on a direct inproc route no longer hangs when
  another handle of the socket sends or checks readiness while the receiver
  frees the queue.
- A PUSH, DEALER, REQ, CLIENT or SCATTER send that waits for space no longer
  hangs when another handle of the socket sends while the connection drains a
  full send queue.
- `Socket::try_send` on a round-robin socket no longer returns `Full` while
  another connection has space, as `send_ready` reports it.
- A PUSH, DEALER, REQ, CLIENT, SCATTER, PAIR, CHANNEL or PEER send that
  races with a close from another handle no longer reports success for a
  message that the close then drops despite its linger.
- A latency-profile or REQ send that waits for space returns `Closed` when
  another handle closes the socket right before the wait starts. It stayed
  blocked until the linger deadline, forever with unlimited linger.
- A closing PUSH, DEALER, CLIENT, SCATTER or unsent REQ keeps its queue when
  the connection ends during linger, and dials again to deliver it. Before,
  `close` returned at once and dropped the queue.
- A closing socket with 1024 unread queues of departed peers delivers its
  remaining messages. It refused its own connections, so `close` lasted until
  the linger deadline and then dropped them.
- Messages queued on a connecting inproc socket are no longer lost when the
  bound socket refuses the connection, has a full setup mailbox, or closes
  before it takes them. They wait for the next connection, as on other
  transports.
- A closing socket dials again when a new connection turns out unusable, for
  example because the peer has an incompatible type. Before, a close with
  unlimited linger never ended.
- A closing PAIR or CHANNEL socket with several `connect()` calls disconnects
  a peer that has received everything while messages for another endpoint
  wait. Before, `close` waited for that peer to leave. With the latency profile
  it still does.
- A close no longer waits for a peer that connects after the socket asked its
  peers to end. A closing PUB, XPUB or RADIO with unlimited linger could hang
  when a subscriber reconnected at that moment.
- An inproc connection whose receive queue is full notices that its partner left
  once its socket closes. A close with unlimited linger could hang there instead
  of delivering its messages to the next partner. This needs `probe_router`.
- `bind`, `connect`, `close` and the other calls that wait for the socket return
  when another handle closes it at the same time. In a narrow race they never
  returned.
- A close that lingers no longer hangs when it ends an inproc connection that
  was just being set up.
- Closing an inproc socket no longer waits for the linger deadline when a
  late binder takes the last queued message at the same moment.
- `Context::term` wakes every blocked receive. A receive on a socket that
  still had a connection could sleep forever.
- `BlockingRecvCancel::cancel` wakes every receive that uses the handle. A
  cancelable call ended the registration of other receives, which then stayed
  blocked.
- Closing a socket or its context wakes every async receive when several
  handles receive at once. One that was about to wait could sleep forever if
  another handle saw the close first.
- A connecting PAIR or CHANNEL socket keeps its send queue when the connection
  ends and sends it after the reconnect. Before, the queue was dropped.
- A QUIC port can be bound again in the same context while closed connections
  of its last socket still drain. Before, `bind` failed with `AddrInUse`,
  often for more than 100 ms.
- Set `recv_buffer_size` and `send_buffer_size` before the TCP handshake, as
  libzmq does. A receive buffer below about 64 KiB that TCP learned of only
  afterward stalled each large message on loopback for hundreds of ms.

## [0.44.0] - 2026-12-13

### Breaking

- Require `omq-proto` 0.46.0. The re-exported `ConnectionStatus` has a new
  public field, `ended`.

### Added

- `Socket::connections` and `connection_info` mark an ended connection that
  is still listed with `ConnectionStatus::ended`. A later connection under
  the same routing identity can be listed beside it.

### Changed

- The connection generation also advances when a listed connection ends, so
  `connections_changed` returns at the end, not only at the removal.

### Fixed

- A connection whose handshake deadline passed before its task started
  failed with `transport setup timeout`; it now fails with `handshake
  timeout`, as when the deadline passes during the handshake.

## [0.43.1] - 2026-12-13

### Added

- Re-export `PayloadMut` and `IntoPayloads`.

### Changed

- Large TCP, IPC and DART bodies open with `Payload::try_into_mut` without
  a copy once the receiver holds the message alone. Pooled TCP and IPC
  bodies still return to their receive pool.

## [0.43.0] - 2026-12-12

### Added

- TCP, WebSocket and IPC listeners take their listen backlog from
  `Options::backlog`. It was 1024.

### Changed

- HWM 0 selects `MAX_QUEUE_CAPACITY` messages, libzmq's "no limit".
- Require `smallvec` 1.13.2 instead of 1.16.3. Loom no longer appears in
  dependent lockfiles.

### Fixed

- A receive HWM below 16 bounds the receive queue. It held at least 16
  messages, so a socket with `recv_hwm(1)` read 16 large messages ahead.

## [0.42.4] - 2026-12-12

### Changed

- MSRV is Rust 1.92.

### Fixed

- PUB, XPUB and RADIO with CURVE drop for a subscriber only once it is
  `send_hwm` messages behind, as with NULL. They dropped at 64 queued
  messages, so bursts lost most messages.

## [0.42.3] - 2026-12-11

### Fixed

- Connection drivers stop taking turns while more than 32 tasks woken from
  other threads wait on their IO thread. Tokio runs those tasks after its
  local queue, which the turns kept busy. PEER round trips with 128
  connections on one IO thread at 200k msg/s: p99 24 ms -> 7 ms.

## [0.42.2] - 2026-12-11

### Changed

- Require `omq-proto` 0.44.2 and `omq-shm` 0.12.2.
- Connection drivers with queued output on one IO thread take turns: each
  pauses for one turn after a write when another driver wrote before it or
  a task woken from another thread waits. One driver no longer keeps the
  thread for up to 1 ms while the send queues of the others fill.
- The blocking bench peer blocks on an empty receive queue instead of
  polling it, as the libzmq bench peer does.
- PEER receive publishes each connection's driver batch at once: one fanring
  cleanup handshake, ready mark and socket count update per batch instead of
  per message. Each source's message and byte budget is one atomic word, as
  on the PEER send side. Requires fanring 0.3.13.

## [0.42.1] - 2026-12-08

### Changed

- Require `omq-proto` 0.44.1 and `omq-shm` 0.12.1.
- A state change notifies waiters through tokio `Notify` only while a waiter
  is registered, so a change nobody waits for skips the waiter lock.
- PEER send pipes release their message and byte budget once per drained
  batch instead of once per message.
- Queued PEER messages carry no reference to their pipe, so sender and
  driver no longer update one shared reference count per message.
- PEER receives return delivered messages' budget per source in batches of
  up to a quarter of the limit (at most 64 messages), and always before
  reporting an empty queue.
- PEER sends publish to their queue without a per-message readiness update;
  the connection driver visits every sending handle's queue and takes
  messages in batches.
- Queued PEER receive messages name their source by queue. Only a
  connection's first message carries a reference to its source.
- With the default byte budget, a PEER connection admits a message to a
  nonempty send queue only within 1 MiB. One message may still use the
  whole budget.
- A drain that is already in progress skips the data signal's sequentially
  consistent fence on later passes.
- Each PEER socket handle caches the routes it sent to, keyed by identity,
  so a send skips the shared route table until its route is replaced or
  removed.
- PEER send queues count messages and bytes in one atomic word, so
  admission and release are one update each. Byte budgets above 1 TiB are
  capped there.
- PEER sends drop the identity frame without building a payload for it.
- PEER receives copy small payloads (up to 4 KiB) into per-connection slabs
  of up to 16 KiB instead of one allocation each. The IO thread and the
  application no longer contend in the allocator per message. Each copy is
  charged its own length; a message the application keeps keeps its slab.

## [0.42.0] - 2026-12-04

### Changed

- Require `omq-proto` 0.44.0 and `omq-shm` 0.12.0.
- XPUB reports a prefix's first SUBSCRIBE and last CANCEL among its peers,
  as libzmq does, instead of every one. A lost peer's unsubscribes cover
  the prefixes no other peer holds, once each. `xpub_verbose` reports every
  SUBSCRIBE, `xpub_verboser` every SUBSCRIBE and CANCEL and each prefix a
  lost peer held. ZMTP 3.0 message-form subscriptions count the same way.
- `KeepAlive::Enabled` takes `Option`s for `idle`, `intvl` and `cnt`. A
  `None` knob keeps the OS default.

## [0.41.0] - 2026-12-03

### Changed

- Require `omq-proto` 0.43.0 and zrip 0.8.34. `zstd+tcp://` follows the
  Zstd RFC (zeromq/rfc#201): a part above 2^30 - 1 bytes goes out as
  several Zstandard frames, and receivers refuse frames that declare more
  than 2^30 - 1 bytes, skippable frames, and stray bytes after the last
  frame. Receivers on `omq-tokio` 0.40 cannot decode a part of several
  frames and close the connection, so parts above 2^30 - 1 bytes need 0.41
  receivers.
- Require rustls 0.23.48. It deprecates its ring provider, which `wss://`
  and `quic://` keep using, for lacking post-quantum key exchange.

## [0.40.3] - 2026-12-03

### Changed

- Require `omq-proto` 0.42.6, which requires lz4rip 0.12.14 and zrip 0.8.33.
  Without a dictionary, `lz4` writes JSON messages up to 5% smaller and
  compresses 1-64 KiB messages 6-10% faster. With a trained dictionary,
  `zstd` frames of 64 B to 1 KiB JSON messages shrink 9-29%.
- A connection driver with steady output pauses it once it has kept its
  IO thread for 1 ms, instead of after every 16 KiB. Each pause costs a
  turn and a yield, so since 0.35.1 TCP PUSH/PULL at 1 KiB and 16 KiB ran
  7-9% slower.

### Fixed

- A `tcp://` or `ws://` dial to a free local port can get that same port as
  its source and connect to itself. The dial now drops that connection as
  refused and retries with backoff; `reconnect_stop_conn_refused` stops it.
  Before, PAIR, DEALER, ROUTER, CHANNEL, and PEER sockets completed the
  handshake with themselves and stayed connected to themselves. Exclusive
  sockets drop such connections too.
- A graceful close with linger keeps a TCP or IPC connection open after its
  output is flushed, reading until the peer closes too or the linger runs
  out (10 s with `linger_forever`). Closing right away made bytes the peer
  still sent, such as a heartbeat PING, reset the connection, and the kernel
  discarded what it hadn't sent yet. `Socket::close` now waits for the peer
  to read everything, within the linger.
- PULL, SUB, DISH and GATHER keep reading after a write fails, until the
  input ends. Before, a heartbeat PING to a peer that had closed dropped the
  connection with the peer's last messages still unread in the socket
  buffer.

## [0.40.2] - 2026-12-02

### Changed

- Require `omq-proto` 0.42.5, which requires lz4rip 0.12.12 and zrip 0.8.32.
  LZ4 blocks without a dictionary decode short matches faster, and Zstd
  compresses faster with a dictionary.
- `Socket::send` on PUSH, DEALER, CLIENT, SCATTER, PAIR, and CHANNEL queues a
  message that finds room without building the async send future and copying
  it into the caller's. 32 B PUSH/PULL is about 10% faster over TCP and IPC,
  inproc about 12%.

## [0.40.1] - 2026-11-29

### Changed

- Require `omq-proto` 0.42.4, which requires zrip 0.8.31. The adaptive
  `zstd+tcp://` level walk is now zrip's `adaptive::LevelWalk`; levels adapt
  as before.

## [0.40.0] - 2026-11-28

### Changed

- Tokio's `parking_lot` feature is on. Tokio's scheduler and wake locks spin
  before they sleep, which saves context switches when more threads are busy
  than there are cores. `MonitorStream` holds a Tokio broadcast receiver,
  so it is no longer `UnwindSafe` or `RefUnwindSafe`.
- Require `omq-proto` 0.42.3, which requires lz4rip 0.12.10 and zrip 0.8.30.
- A socket's connections share one pool of large-body receive buffers, which
  keeps at most 64 MiB per socket, not per connection. A body takes the
  smallest pooled buffer that holds it, so a reconnected or new peer reuses
  buffers too.
- CURVE frames from `large_message_threshold` up are read into the
  socket's receive pool and decrypted there, as plaintext frames are read.
  Each large CURVE message used to take two fresh allocations and copies,
  which with glibc often faulted in new pages: tcp throughput fell to about
  510 MB/s at 8 MiB and now holds 910-1000 MB/s from 256 KiB to 8 MiB.
- Without `heartbeat_timeout`, a connection closes after three
  `heartbeat_interval`s of silence that follow an unanswered PING, not one.
  A live peer whose PONG waits behind its own output, such as a SUB far
  behind a publisher, is no longer dropped and reconnected.

### Fixed

- A pooled receive buffer could hold a much smaller body, such as an 8 MiB
  buffer for a 128 KiB body, and receive byte budgets charged the whole
  buffer, so backpressure began far too early. A body now takes a pooled
  buffer only up to twice its size.
- Ready async sends also yield once a thread has queued about 2 MiB, not
  only every 4096 sends. A task doing CPU work between large sends on a
  single-worker runtime held back its socket's driver, which shares that
  worker, so the sends left in bursts. A socket whose only live peers are
  inproc has no driver to wait for and still yields by count alone.
- Without `max_message_size`, a `tcp://` or `ipc://` body over 8 MiB grew in
  doubling steps past its declared size, up to almost twice that size. Growth
  now stops at the declared size.

## [0.39.2] - 2026-11-25

### Fixed

- A send waiting on an inproc connection could stay blocked when the peer
  opened its receive queue just as the wait began, although the connect-side
  backlog had moved and the queue had room. Backlog delivery and fan-out
  fallback sends could miss the same wake.
- PUB, XPUB, and RADIO dropped for a peer once 512 KiB was queued for it,
  and dropped any message of 512 KiB or more behind a queued one. A
  subscriber that kept up lost most of a burst of 64 KiB messages. Unless
  `xpub_nodrop` or `Options::transmit_slot_cap` is set, they now drop only
  at `send_hwm` messages, as in libzmq, so a stalled subscriber can hold up
  to `send_hwm` messages. With `xpub_nodrop`, a large message behind a
  queued one no longer waits for the queue to empty.

## [0.39.1] - 2026-11-25

### Fixed

- Async receives and `Socket::message` streams spend the calling task's
  Tokio budget, like Tokio's channels. A receive loop over a socket that
  stays ready now yields instead of starving other tasks on its worker.
- A connection driver's output pause yields even when input is ready. Under
  steady input, a driver on QUIC or SHM wrote until the transport blocked
  without letting other tasks on its IO thread run.

## [0.39.0] - 2026-11-24

### Changed

- Adaptive `zstd+tcp://` picks better levels for senders that wait on
  replies. Over 1 Gbit/s, 8 closed-loop senders of ~90 KB messages that
  compress about 2x delivered 14-22% more messages; less compressible ones
  are unchanged.
- Adaptive `zstd+tcp://` falls back to level -4 when a check window there
  carries more input than the level it picked. A single closed-loop sender
  of ~90 KB messages over 1 Gbit/s delivered 7% more messages at 11% lower
  median latency; 8 senders are unchanged.
- Require `omq-proto` 0.42.0, which requires zrip 0.8.25. `OutputWindow` no
  longer has `backlogged`.

## [0.38.3] - 2026-11-23

### Changed

- Sockets built for omq-libzmq read each large body up to 8 MiB into an
  allocation of its own instead of the reusable receive pool, so the receiver
  owns it alone.

## [0.38.2] - 2026-11-23

### Fixed

- ROUTER and PEER admit peers whose identity starts with a zero byte, and
  sockets may set one, as libzmq allows. Only the 9-byte generated form
  stays reserved, so a declared identity never names another connection.

## [0.38.1] - 2026-11-22

### Changed

- Queue rings (receive rings, send pipes, fan-out lanes, fanring lanes)
  start at 1024 slots and grow toward the HWM as a backlog builds, instead
  of allocating the full HWM up front. Idle and lightly loaded peers stay
  small. A ring keeps its peak size, so memory follows the deepest backlog,
  bounded by the HWM as before. Requires yring 0.3.22 and fanring 0.3.12.

## [0.38.0] - 2026-11-21

### Added

- Listeners enforce `Options::ip_allowlist` once per connection. TCP
  (including STREAM and compressed TCP) and WS/WSS close other peers before
  TLS, HTTP, the ZMTP greeting, or a pending-handshake slot. QUIC refuses
  their Initials before Retry or TLS, DART ignores their handshakes, and UDP
  DISH drops their datagrams. Outbound connects, IPC, SHM, and inproc are
  unaffected.
- `Socket::set_ip_allowlist` and `blocking::Socket::set_ip_allowlist` replace
  the list for later binds. They fail while a TCP, WS, QUIC, DART, or UDP
  endpoint is bound or resolving.

### Changed

- Require `omq-proto` 0.41.0, which adds `Options::ip_allowlist` and requires
  zrip 0.8.24 (Zstd dictionary fixes, faster level -7 and decoding).

## [0.37.1] - 2026-11-19

### Fixed

- An `shm://` sender closes a disconnected connection's lease table,
  eventfds, and peer pidfd once its leases complete. Before, slots waiting
  for reuse kept them until the socket ran out of free slots, so every
  reconnect could leave four descriptors open.

### Changed

- Require `omq-proto` 0.40.2, which requires zrip 0.8.18 (faster Zstd
  encoding and decoding) and lz4rip 0.12.3 (same LZ4 output on every target).

## [0.37.0] - 2026-11-17

### Fixed

- Inproc setup is visible to the next publication, as in libzmq. `connect`
  to a bound inproc endpoint, `subscribe`, `unsubscribe`, `join` and `leave`
  return once the PUB, XPUB or RADIO peer applied them. Before, a send right
  after them could miss the new subscriber or topic. An XPUB whose
  application stopped reading its notifications does not hold them up.
- A forked child can use OMQ on a fresh context. On macOS, a thread that
  had blocked on a socket before the fork trapped (SIGTRAP) the next time
  it blocked: std's thread parking does not survive a fork there, so
  blocking calls park on their own condition variable. On every platform,
  the child's first DNS lookup hung on the parent's vanished resolver
  threads; a child now starts its own.

### Changed

- Require rustls 0.23.46 for `ws` and `quic`: RUSTSEC-2026-0285, -0346,
  -0348 and -0349.
- nix 0.32.
- `engine::PeerDriverCommand::Settle` and `engine::PeerEvent::Settled` carry
  the inproc settle marks. Other drivers ignore them.

## [0.36.1] - 2026-11-16

### Added

- `engine::RingDrain`: the receive-queue release policy, which returns
  consumed slots to the sender in batches. omq-libzmq uses it for its
  receives.

## [0.36.0] - 2026-11-14

### Changed

- A socket whose application stops reading refuses new stream connections
  once 1024 departed peers left receive queues it has not drained, about
  64 MiB at the default HWM. Monitors see `HandshakeFailed`, the peer
  redials with backoff, and it gets in once the application reads. Before,
  peers that connected, sent and left could fill memory without limit.
  Inproc and DART connections are not refused.
- XPUB surfaces a `\x00<prefix>` message for each subscription that a
  subscriber still held when it disconnected, as libzmq does. Before, a
  forwarder kept the subscriptions of every past subscriber upstream.
- A peer that sends a message with more than 1024 parts is disconnected.
  `Options::max_message_parts` changes the limit or removes it. Before, a
  peer could hold 64 bytes for every two bytes it sent as empty parts
  unless `max_message_size` was set. Inproc peers are not limited.
- One peer holds at most 65,536 distinct prefixes on a PUB or XPUB socket,
  or groups on a RADIO socket, and 64 bytes per permitted entry on average.
  A SUBSCRIBE or JOIN over the limit is not registered; monitors see
  `SubscribeRejected` or `JoinRejected`. `Options::max_peer_subscriptions`
  changes the limit or removes it. Before, a peer could add prefixes
  without end, and each stayed in memory until it disconnected.
- Only ROUTER and PEER hand an identity over to a new connection. REP and
  SERVER keep every peer, also peers that announce the same identity.
  Before, two such clients evicted each other on every reconnect, though
  neither socket type routes by identity.
- An `ipc://` bind replaces a socket file only when nobody listens on it.
  A path with a live listener fails with `AddrInUse`, and a file that is
  no socket is left alone. Before, the bind unlinked whatever was there,
  as libzmq does: a regular file was deleted, and a live listener stayed
  up but unreachable.
- Require `fanring` 0.3.11. Pausing or closing a fan-in peer lane right as
  a readiness poll is due no longer stops the poll for newly ready peers
  while another peer stays busy.

### Fixed

- A connection that fails before its handshake completes, for example to a
  proxy that accepts and closes while its backend is down, leaves the
  messages queued on its `connect()` route in place, and the redial sends
  them. A REQ request queued there still gets its reply. Before, up to
  `send_hwm` messages were dropped, but only when something had accepted
  the TCP connection; a refused connect kept them.
- Messages still queued on a `connect()` route when its connection drops
  are sent after the reconnect, as in libzmq. Only what the connection
  had already taken out of the queue is lost. Before, a peer restart
  dropped up to `send_hwm` messages. REQ keeps dropping a request sent on
  a lost connection, so its alternation can go on.
- Codec output such as a PING no longer lands inside another frame. A
  transmit slot batch could end between a frame header and its payload,
  and a compression offload result could be written ahead of the tail of
  a half-sent codec frame. Both corrupted the stream for the peer.
- With the `lz4` or `zstd` feature, an uncompressed PUB, XPUB or RADIO
  message that starts with `LZ4D` or the Zstandard dictionary magic is
  delivered. Before, the lane took it for a dictionary shipment: later
  such messages were lost, and new subscribers got a stale one.
- A fan-out subscriber fed through its inbox, such as a `ws://`
  subscriber, keeps receiving after a burst fills that inbox. Before, one
  overflow under `OnMute::DropNewest` muted it until it reconnected.
- A zero `heartbeat_interval` disables heartbeats, as in libzmq. Before,
  it closed every connection right after the handshake or sent PINGs in
  a busy loop.
- RADIO drops a message whose `udp://` datagram would exceed 65507 bytes.
  Before, under a `Context` egress limit such a datagram waited for a
  grant larger than the burst and blocked every sender on its IO thread.
- Connecting to an abstract `ipc://@name` listener whose accept backlog is
  full fails and retries with backoff. Before, the connect blocked the
  runtime thread without limit and stalled every socket on it.
- A TCP option that the OS rejects no longer skips the options after it.
  An invalid keepalive setting left `tcp_user_timeout` and the socket
  buffer sizes unset.
- A failed `TCP_NODELAY` on an accepted connection no longer makes the
  listener back off for 50 ms.
- A `dart://` session no longer stalls for good when a FIRST fragment is
  lost while later large messages are already buffered.
- Losing a peer redials only its own route. A socket connected twice to
  one endpoint lost the other route's dialer and its queued messages, so
  one of the two connections never came back.
- A connect route whose transport connected but produced no peer is
  redialed with backoff. Before, the route stayed dead: for example a
  `ws://` peer that sent bad bytes with its upgrade response, or a PAIR
  that connected a second endpoint while it had its one peer.
- With `ReconnectPolicy::Disabled`, a lost peer ends its connect route.
  Before, DEALER, SUB, PUB and REQ ignored a new `connect()` to that
  endpoint as a duplicate.
- Refusing a handshake at the socket's pending limit no longer leaves an
  entry per refused source address behind.
- `close()` on a clone while another clone's `close()` still lingers waits
  for that close. Before, it shut the send side down at once and
  discarded the messages the first close was still draining.
- PEER sockets without a configured identity connect over `dart://`. The
  generated identity started with 0x00, which peers reject, so the
  handshake never completed.
- `recv_many` and the other batch receives no longer allocate `max`
  message slots up front. A large `max` aborted on allocation, and
  `usize::MAX` panicked.
- `exclusive::Socket` no longer panics on a `heartbeat_interval` or a
  fixed reconnect delay beyond the clock range, such as `Duration::MAX`.
- `Proxy::run` returns a protocol error when neither direction can
  forward and there is no control socket, such as PULL to PULL. Before,
  it panicked.
- An `shm://` reference batch or multipart record no longer fails with
  "SHM batch region was not registered" when it names an old region
  together with new ones. The connection dropped and the batch was lost.
- A panic in a `Context::block_on` job unwinds the caller of `block_on`.
  Before, it killed the context's primary IO thread, and with it every
  socket on the context and every later `block_on`.
- `Context::term()` and dropping the last `Context` wake callers blocked
  on its sockets with `Error::Closed`. Before, a blocked receive on PULL,
  GATHER, SUB, XSUB or DISH hung forever.
- `wait_send_ready()` no longer misses a drain that lands while it checks
  an exactly full send pipe. The caller slept until another event woke
  it, with space available. ROUTER with `router_mandatory` shared the
  race.
- A peer driver takes protocol commands such as SUBSCRIBE and CANCEL in
  send order even when they overflow its command ring. A driver that was
  preempted right after it saw the ring empty could take an overflowed
  command ahead of older ones in the ring.
- A `tcp://`, `ws://` or `wss://` connect to a name with several
  addresses tries the next address after 250 ms without an answer.
  Before, a first address that dropped SYNs used up every attempt's
  deadline, and the socket never reached a working later address.
- A `wss://` connect that fails in TLS, for an untrusted certificate, a
  name mismatch or unusable trust settings, publishes
  `MonitorEvent::HandshakeFailed` with the reason. Before, the monitor
  showed only `ConnectDelayed`.
- A fan-out subscriber is no longer muted for good when its connection
  drains while the publisher is muting it for a full queue. This needed a
  publisher and a connection on different threads, as with
  `Context::current()` on a multi-thread runtime.
- `try_send_many` on a round-robin socket reports the messages it queued
  when the socket closes in the middle of the batch. Before, it returned
  `Closed` and the caller lost that count.
- A zero-linger `close()` ends a close that another clone started with a
  longer linger. Before, it returned at once and the other close kept
  lingering on a peer that had stopped reading.
- `Context::block_on` panics when called on the context's own primary IO
  thread, for example from inside another `block_on` future. Before, the
  whole context hung without a message.
- `Proxy::run` returns `ProxyExit::Closed` for a closed control socket in
  every case. Before, a PAIR control socket that closed between forwarding
  turns gave `ProxyExit::Terminated`.
- STREAM sockets publish `Disconnected` monitor events for raw peers, and
  `connections()` reports their peer info. Before, monitors saw raw peers
  arrive and never leave.
- `tcp_keepalive`, `tcp_user_timeout`, `recv_buffer_size` and
  `send_buffer_size` apply to `ws://` and `wss://` connections. Before,
  they were ignored there without an error.
- A `quic://` connect no longer waits out a resolved address where nothing
  answers. The next address is dialed alongside after 250 ms, as for
  TCP. Before, `quic://localhost` never connected to an IPv4-only listener
  when `::1` resolved first.
- The listener of a relative `ipc://` path removes its socket file on
  close after the process changed its working directory.
- `disconnect()` of a `udp://` endpoint connected by host name works.
  Before, it returned `Unroutable` and RADIO kept sending there, because
  the endpoint was stored under its resolved address.
- `unbind()` accepts the endpoint as it was passed to `bind()`, such as
  `tcp://*:5555` or a host name, as libzmq does. Before, only the
  resolved endpoint that `bind()` returned matched.
- A `dart://` connector ignores HELLO datagrams. Before, one HELLO from
  its target address replaced the connector's own handshake, and repeated
  ones kept it from connecting.
- A `quic://` peer that stops our liveness stream is closed with
  `CONTROL_ERROR`. Before, liveness ended without a word and the
  connection lived on with no dead-peer detection.
- `connect()` to a `quic://` endpoint fails for invalid client TLS
  settings, such as a malformed `quic.trust_pem` or `quic.server_name`.
  Before, it returned `Ok` and every dial attempt failed.
- A DISH bound to a multicast `udp://` address joins that group on the
  default interface, as libzmq does, and several DISH sockets of one host
  can share the port. Before, the socket bound the group address without
  joining it, so it received nothing and reported no error.
- A ROUTER, SERVER or PEER identity stays routable while a new connection
  takes it over. Before, the old connection was removed first, and a send
  from another thread in between got `Unroutable` under
  `router_mandatory` or was dropped without it.
- Messages that were complete in front of a bad or oversized frame are
  delivered before the connection closes. Before, a read that held ten
  valid messages and then a frame over `max_message_size` dropped all
  ten. Messages that arrive before the data plane is active are still
  dropped with such a frame.
- An `inproc://` peer that the socket refuses, for its peer limit or an
  incompatible socket type, is reported as `HandshakeFailed`. Before, the
  refusal left no monitor event.
- A `dart://` connector resends CONFIRM every 100 ms until the listener
  answers with session traffic. Before, it sent CONFIRM once more at
  most, and a lost one left it connected to a listener that had not
  admitted it, for the three seconds of its lease.
- A `dart://` connect whose socket has no ready peer slot left waits out
  its three second lease before the next attempt. Before, it started a
  new handshake on every pass: one HELLO and WELCOME per round trip for
  as long as the slot stayed taken.
- A lingering close of a WebTransport peer wakes when the peer
  acknowledges the end of the stream. Before, that wake was lost, and
  the close could wait out the whole linger, or forever without one.
- A WebTransport peer closed for a liveness timeout or a protocol
  violation loses its connection at once. Before, the close went out as
  a session capsule first, and a peer that did not acknowledge it stayed
  connected and routable for five more seconds.
- A lost connect-side peer is redialed at once, also while the application
  does not receive. Before, a ROUTER or REP socket kept such a peer until
  the application took its waiting messages, and did not reconnect until
  then.
- A new connection that announces the identity of a peer whose connection
  already ended no longer drops the messages of that peer which still
  wait for the application.
- An `shm://` receiver unmaps a region once its sender dropped it.
  Before, it kept every region until 64 newer ones were registered, so
  memory that a sender had reclaimed stayed resident in each receiver,
  up to many times `shm_max_memory`. No format change: older peers
  ignore the new header flag and keep the old behavior.
- A `dart://` listener keeps no state for a HELLO. It derives the WELCOME
  session from the HELLO's source and session with a secret and admits a
  CONFIRM that echoes it. Before, each HELLO took one of a fixed number
  of pending places for three seconds, so sources that never confirmed
  could keep real peers out. The wire format is unchanged.

## [0.35.1] - 2026-11-12

### Changed

- Depend on `omq-proto` 0.39.1 and `omq-shm` 0.7.1.

### Fixed

- A connection driver with steady output no longer holds its IO thread
  until the transport blocks. It pauses output every 16 KiB, so peer
  timers and QUIC tasks on the same thread run on time, and small-message
  QUIC throughput stays steady.

## [0.35.0] - 2026-11-09

### Changed

- Depend on `omq-proto` 0.39.0 and `omq-shm` 0.7.0.

## [0.34.3] - 2026-11-04

### Changed

- Depend on `omq-proto` 0.38.1.
- Require `fanring` 0.3.10 and `yring` 0.3.21. A receive receipt claim
  publishes its source's consumed slots, so a connection blocked on a full
  receive ring resumes reading without waiting for the release batch.

### Fixed

- A peer that stops reading and sending is dropped once its announced PING
  TTL passes while our own PING waits behind unsent output. Before, a
  stalled writer kept such a connection open until TCP gave up. Peers
  that announced no TTL are still treated as slow, not dead.

## [0.34.2] - 2026-11-03

### Fixed

- A receive from a single peer no longer moves a message through the
  staging queue, and allocates it, when the message arrives mid-receive.

## [0.34.1] - 2026-11-03

### Fixed

- Builds on macOS and Windows again. 0.34.0 called a Linux-only receive
  helper.

## [0.34.0] - 2026-11-03

### Changed

- Depend on `omq-proto` 0.38 and `omq-shm` 0.6.
- **Breaking:** `engine::ConnectionDriver::with_config` is replaced by the
  `with_driver_config` builder step after `ConnectionDriver::new`.
- **Breaking:** `Endpoint::without_compression` replaces
  `Endpoint::underlying_tcp` and `underlying_ws`; `Endpoint::rewrap` replaces
  `rewrap_tcp` and `rewrap_ws` (re-exported from omq-proto).

### Fixed

- A DART peer attaching after socket close or last-handle drop gets a
  closed receive queue, like wire peers, instead of filling an unread one.
- A blocking SERVER send no longer waits on a stale queue signal when the
  peer's send queue changes while it is full.
- A hostname that resolves to no addresses fails `bind`, and UDP or DART
  `connect`, with `Error::Io` like other DNS failures, instead of
  `Error::InvalidEndpoint`. Only `bind` and `connect` report it; reconnects
  keep retrying.

### Performance

- Connections with the latency workload profile (REQ and REP by default)
  yield after a received message only when more input is ready, instead of
  after every message. The idle control inbox check no longer locks, and
  cancellation is registered once per connection. TCP REQ/REP user CPU per
  round trip is about 10% lower.
- Connection drivers poll the control inbox and cancellation only after a
  wake, and keep the transmit-slot wait registered across turns. REP replies
  keep the compact delimited form instead of building a parts list. TCP
  REQ/REP round trips use about 12% fewer user instructions, and median
  latency is about 1.5 us lower.

## [0.33.0] - 2026-10-29

### Added

- `webtransport` feature: `quic://` listeners also accept WebTransport over
  HTTP/3 at `https://host:port/omq` on the same UDP port, dispatched by
  ALPN. Draft-02 (Chromium, Firefox) and draft-07 (Safari) are negotiated;
  draft-16 waits for `RESET_STREAM_AT` in Quinn. CONNECT path and Origin are
  checked against `quic.webtransport_path` and `quic.allowed_origins`. One
  session carries one ZMTP peer on two role-prefixed streams.

### Changed

- Depend on `omq-proto` 0.37 and `omq-shm` 0.5.

## [0.32.0] - 2026-10-24

### Added

- `Socket::disconnect_peer` closes one connection by `connection_id`. The
  peer heals as after any drop: a dialed peer redials and an accepted peer
  reconnects. A PUB can revoke admitted subscriptions this way, since the
  reconnect resubscribes through `Options::subscription_admission`. The
  blocking socket has it too.
- `Socket::monitor_with_subscriptions` on PUB and XPUB returns a new monitor
  stream and every ready peer's `PeerInfo` with its registered prefixes,
  taken in one actor step. The stream carries exactly the handshake,
  subscribe, cancel, and disconnect events after the snapshot, so a monitor
  that lagged can rebuild its subscription table. The blocking socket has it
  too.

### Changed

- PUB and XPUB report each rejected SUBSCRIBE to monitors as
  `MonitorEvent::SubscribeRejected`. Subscribe and cancel events carry the
  peer's `connection_id`.
- Depend on `omq-proto` 0.36 and `omq-shm` 0.4.

### Fixed

- PUB and XPUB report subscribe and cancel messages (the ZMTP 3.0 form) to
  monitors as `SubscribeReceived` and `UnsubscribeReceived`, like the
  commands. `wait_subscribed` counts them too.

## [0.31.0] - 2026-10-22

### Added

- `Socket::connections_generation` and `Socket::connections_changed` track
  changes to the ready connection set without the lossy monitor stream.
  The blocking socket has both, with a timeout on the wait.
- PUB and XPUB apply `Options::subscription_admission` to SUBSCRIBE commands
  and ZMTP 3.0 subscribe messages on every transport. A rejected
  subscription is not registered, counted, reported to monitors, or surfaced
  on XPUB receive.

### Changed

- The monitor event queue holds 256 events by default, up from 64, and
  follows `Options::monitor_capacity`.
- Depend on `omq-proto` 0.35 and `omq-shm` 0.3.

### Fixed

- RADIO over UDP sends datagrams larger than 9 KiB on macOS. The send buffer
  now fits the largest datagram, which BSD kernels require.

## [0.30.1] - 2026-10-22

### Changed

- The automatic SHM send pool rebalances size classes under budget pressure.
  Batch and multipart record classes take at most a quarter of the cap, and a
  full class below the send HWM grows when the budget allows, so classes
  created late are not starved of slots.
- SHM connections return completed lease credit from the front of the window
  instead of rescanning the whole window when credit runs out, which removes
  periodic tail-latency spikes.

### Fixed

- Connection drivers flush the transport once all output is written. WSS no
  longer leaves the tail of a burst or its CLOSE frame buffered in TLS after
  a partial socket write, which stalled delivery and linger.

## [0.30.0] - 2026-10-20

### Breaking

- Require `omq-proto` 0.34.0.
- `DartIo::try_send_segments` takes a grouped argument struct.

### Added

- `Context::set_network_rate_limits` shares ingress and egress byte budgets
  across owned IO lanes for TCP, compressed TCP, STREAM, UDP, DART, QUIC, and
  WebSocket.
- `Options::tcp_user_timeout` sets `TCP_USER_TIMEOUT` on TCP streams on Linux
  and Android.
- SHM accepts every socket type except STREAM. Messages with large envelopes
  travel as one multipart record.
- `Context::on_io_thread` reports whether the caller runs on an OMQ IO
  thread.

### Changed

- Zstd connections adapt their compression level to the sender's bottleneck:
  a blocked transport or idle input raises it, a full send queue or a backlog
  larger than one batch lowers it. Fan-out lanes keep a fixed level.
- The last large message of a batch compresses inline on the driver instead
  of on the compression pool.
- Handshake authenticators run on the blocking pool instead of the IO thread.
- ROUTER and PEER reject a new connection that claims a routing identity held
  by a different principal.
- Outbound dials have their own handshake admission pool, and one remote host
  may hold at most an eighth of the inbound slots. Loopback peers are exempt.
- QUIC listeners send Retry to unvalidated Initials once half of their setup
  slots are taken.
- The per-IP receive rate limit keys on the host: the IPv4 address or the
  IPv6 /64.
- SHM payload regions are write-sealed and the preface is `OMQSHM08`, so
  older SHM peers cannot connect. SHM binds replace only stale sockets.
- Windows TCP binds no longer set `SO_REUSEADDR`, and IPC named pipe binds
  fail when another server owns the name.
- DART RADIO/DISH honors the full send HWM and delivers small grouped
  messages inline.

### Fixed

- Owned IO threads block SIGPIPE. A peer that resets a connection during a
  write no longer terminates host processes that keep the default SIGPIPE
  action, such as Go programs.
- The socket actor never waits on a stalled peer. Protocol commands overflow
  in order, fan-out lane control never blocks, and `subscribe` and `join`
  backpressure the caller instead.
- Round-robin and exclusive senders wake on any usable pipe, concurrent async
  receivers hand wakes on, and queue ends and drivers wake their counterparts
  on every exit path.
- Full inproc routes publish space when their connect backlog clears.
- User receive wakers run after receive guards release, so a waker may call
  `try_recv`.
- PEER readiness matches what drains and admission accept.
- Close and unbind stop listener and UDP tasks and wait for them, so the
  address is free on return. Removed dialer entries stop their redial tasks.
- An IPC listener unlinks its socket file only while it still owns it.
- REQ resets alternation when the connect route holding its pending request
  is removed.
- Dropped compression offloads free their pool slot.
- Concurrent `Context::block_on` jobs run side by side.
- Named `udp://` connects resolve through the DNS workers instead of blocking
  the actor.
- The proxy loop yields during sustained input and polls its control socket.
- The DISH receive loop is budgeted and drops unjoined groups without
  copying.
- HWM values near `INT_MAX` no longer abort on huge queue allocations.
- Unconfirmed DART handshakes no longer hold ready slots or trigger repeated
  WELCOMEs, and a lost initial STATUS no longer stalls credit for a second.
- Exclusive sockets survive PING bursts, and a send dropped mid-write closes
  the connection instead of leaving a truncated frame.
- SHM senders tolerate hostile receivers. Batch tables are copied once on
  receive, only eventfds are accepted as notifiers, imported descriptors are
  closed after mapping, and local closes always wake credit waiters.

## [0.29.0] - 2026-10-16

### Breaking

- Rename receipt-based receives to `recv_with_receipt` and
  `try_recv_with_receipt` on `Socket` and `IdentitySocket`.
- Rename `ReceiveSource` to `ReceiveLane` and `ReceiveReceipt::source` to `lane`.
  `IdentitySocket::recv_from` remains the identity-and-body receive API.

### Added

- Routed receives expose owning identities with immutable peer snapshots.
- PEER queue sizes and connection limits are configurable.

### Fixed

- STREAM connection identities are available before transport establishment.
- Lossy fan-out sends that return `Full` wake waiters when queue space returns.

## [0.28.1] - 2026-10-15

### Fixed

- Accept REQ replies only from the connection selected for the request,
  including replies staged in binding receive queues.
- Release REQ send readiness when its selected peer disconnects, and reject
  that peer's queued replies after a new request starts.
- Reject REP requests with no body after the delimiter.

## [0.28.0] - 2026-10-14

### Breaking

- Zstd transports emit draft revision 2 arenas; both peers need arena support.

### Changed

- Drivers and fan-out lanes batch queued small Zstd messages without waiting.
  Receive cursors preserve ordering, message-level HWM, and fair scheduling.

## [0.27.0] - 2026-10-14

### Breaking

- LZ4 transports emit draft revision 2 arenas; both peers need arena support.

### Changed

- Drivers and fan-out lanes batch queued small LZ4 messages without waiting.
  Receive cursors preserve ordering, message-level HWM, and fair scheduling.

## [0.26.0] - 2026-10-14

### Breaking

- Re-exported `Options` gains fields for DART, SHM memory, and receive pools.
  Update exhaustive struct literals or construct options with `Default`.

### Added

- Linux `shm://` endpoints share message payloads across processes.
- Opt-in `dart://` provides reliable ordered UDP messages.
- `Socket::try_new` reports invalid options without panicking.
- `blocking::Socket::send_timeout` waits for queue space up to a deadline.
- `blocking::Socket::send_cancelable` waits for queue space until a
  `BlockingRecvCancel` fires.
- `blocking::Socket::register_recv_waker` forwards receive readiness to a
  `Waker` for external pollers.
- `Socket::send_ready` and `Socket::wait_send_ready` report libzmq
  `ZMQ_POLLOUT` readiness per socket type. `blocking::Socket::send_ready` and
  `blocking::Socket::register_send_waker` serve external pollers.
- The `copy-stats` feature and the `omq_copy_budget` test check copied bytes
  per message across socket types, peer counts, transports, and profiles.

### Changed

- Latency-profile peers frame messages of 4 KiB and more from their own
  buffers instead of copying them into the send arena. The caller-thread TCP
  write is vectored. 1 MiB REQ/REP round trips take ~22% less time, and RR
  throughput at 1 MiB and above rises 20-45%.

### Fixed

- Canceling a REQ or REP `send` no longer leaves the socket unable to send.
- `Proxy` waits in the target's send instead of retrying on a 1 ms timer. A
  muted `xpub_nodrop` target no longer spins the proxy.
- `wait_connected` waits for peer changes instead of polling every 5 ms.
- PUB, XPUB, and RADIO with `OnMute::DropOldest` no longer copy each
  message of 4 KiB or more once per peer.

## [0.25.0] - 2026-10-07

### Breaking

- Replace the public inproc transport queue types and engine receive item
  with bounded per-source queues. Update users of these internal modules.
- Extend peer driver commands and change driver auto-trait implementations.

### Added

- Native `quic://` transport with TLS 1.3 and ALPN `omq-zmtp/1`, configurable
  certificate verification, stream windows, and connection limits. Listener
  replacement and peer liveness preserve automatic reconnection.

- PEER, PULL, and GATHER support per-source backpressure through `recv_from`,
  `try_recv_from`, and `unshift`. Receives return a message and a receipt:
  keeping the receipt pauses its source; dropping it resumes drainage.
  Returning both holds one message for targeted retry while other sources
  continue. Claims preserve FIFO across socket clones and reject stale
  receipts after reconnect.

### Changed

- PULL/GATHER inproc ports enqueue directly into fanring lanes from the caller
  thread. Each lane keeps the combined sender and receiver HWM; wire lanes keep
  the receiver HWM. Plain receive slots still contain only `Message`.
- PEER receive admission charges retained allocation backing and multipart
  table capacity. Opaque byte owners are copied into bounded storage; known
  pooled receive buffers retain their capacity charge without copying.
- PEER, PULL, and GATHER receive bounds apply independently to each physical
  source. A paused source holds one message while its bounded ring fills,
  stopping transport reads and propagating backpressure without consuming
  other lanes' capacity or requiring application credits.

- Require `fanring` 0.3.9 and `yring` 0.3.20 for batched release wake hints.
- Native receive rings publish consumed slots at LWM and cached-window
  boundaries, waking full producers while the remaining window drains. Partial
  credits publish before receive parks or a bounded bulk drain returns.
- Blocking waits share signal-module machinery. Ready receives skip OS thread
  registration; parked calls retain independent waiters across socket clones.
- Yring receive sinks use queue wake hints for immediate, deferred, and
  full-queue retry flushes, preserving empty-queue waiter registration.

### Fixed

- Preserve duplicate subscriptions through cancellation and reconnect replay.
- Honor received PING TTL without disconnecting locally backpressured
  receivers; disable local PING traffic for ZMTP 3.0 peers.
- Use mechanism security roles independently of bind/connect and discard
  multipart wire input on CLIENT, SERVER, GATHER, and CHANNEL.

- Stop automatic reconnect after a peer's fatal handshake ERROR. Temporary
  authentication failures and transport failures retain automatic retry.
- Default ROUTER sends drop complete messages when the selected destination
  queue is full. Mandatory ROUTER sends retain backpressure and nonblocking
  `Full` results.
- Preserve decoded WebSocket messages preceding peer CLOSE while receive
  admission waits for space. Local close still bounds receive and wire drains.
- Compatibility polls can stage raw transport receives without admitting
  REQ/REP state. Routed send waits use REP peers and SERVER routing ids
  instead of interpreting an application body as an identity frame.

- Concurrent blocking receives cannot replace another clone's parked thread.
  Canceling, timing out, or closing one call preserves other active waiters.
- External receive sink replacement follows its owning peer. Queued messages
  in an unadopted replacement ring are retained across further disconnects.
- REP receive queues keep each complete request and its peer route together;
  reply admission occurs when the application receives it. Compatibility
  relays can forward complete items without advancing REQ/REP state.
- A muted REQ `try_send` returns the original application message, so retries
  prepend exactly one delimiter.

## [0.24.0] - 2026-09-27

### Breaking

- Remove `Socket::peer_recv_lanes`, `PeerRecvConfig`, and `PeerRecvLane`.
  PEER uses ordinary `recv` and bulk receive methods with one socket-owned
  fanring. Application code owns worker dispatch; per-connection fairness,
  reconnect fencing, and existing ordinary receive limits are preserved.

### Changed

- PEER receives use fanring ready-peer selection and batched space credits,
  preserving identity routing, reconnect fencing, and aggregate receive budgets.
- *(deps)* Bump `fanring` to 0.3.7 and `yring` to 0.3.18 for
  `try_recv_batch_into_while` and `pop_into_while`.
- *(deps)* Bump `omq-proto` to 0.28.1 for `lz4rip` 0.11.9 and
  `zrip` 0.8.10.
- `recv_batching` bulk receives move whole per-connection windows at once.

### Fixed

- Concurrent sends sharing one PEER socket handle no longer strand a sender
  when another caller observes ring capacity before its wake is delivered.
- Concurrent parked PEER receives hand off coalesced batch wakes, including
  cancellation, without per-message wakes on the single-consumer path.
- Receive admission failure no longer evicts the current PEER connection
  with the same identity.
- Stale PEER reconnect entries count toward message and byte drain limits;
  async cleanup yields when either limit is exhausted.
- Late wire connections racing socket close or last-handle drop no longer
  panic while registering a producer on the closed receive fan-in.
- Ordinary fan-in receives retain bounded slot-release batches instead of
  issuing a producer capacity wake after every message. Partial credits
  flush before receive parks; bulk receives still release slots on return.
- `xpub_nodrop` sends waiting for lane space wake up when the lane worker
  exits during close.
- `DataSignal` fences in `mark` and `begin_drain`, so a producer that skips
  its wake because the signal is pending cannot leave its message unseen by
  a consumer that then parks.

## [0.23.0] - 2026-09-19

### Added

- Opt-in fair, batched socket receives for bulk workloads.

### Changed

- Move queue ownership to fanring 0.3.6 and improve fair receive scheduling.
- Isolate cloned PEER senders and route PEER receive lanes per connection.
- Reuse receive buffers after large-frame parsing.

### Breaking

- Public socket and message types no longer implement `UnwindSafe`.
- Public enum additions require downstream exhaustive matches to add a
  wildcard arm.

## [0.22.2] - 2026-09-08

### Changed

- *(deps)* Bump `yring` to 0.3.16.

### Fixed

- Correct the local performance gate's warmup accounting and measurement
  windows; bound receive drains and send retries, and stop on the first
  failed gate. Add explicit Linux CPU placement and repeatable case selection
  with sample ranges and median results.

## [0.22.1] - 2026-09-05

### Changed

- *(deps)* Bump `yring` to 0.3.15.

## [0.22.0] - 2026-09-04

### Added

- Fixed PLAIN credential allowlists, peer addresses in authentication
  callbacks, and authenticated user metadata.
- Soak coverage for control responsiveness while peer writes are stalled.

### Changed

- **Breaking:** `RecvSink` adds the `Authenticated` variant.
- **Breaking:** `PeerDriverCommand` no longer carries `SendMessage` or
  `SendEncoded`; peer data uses its separate channel.
- Peer drivers use separate control and data channels, drain control first,
  and bound data encoding and write progress by messages, bytes, and time.

### Fixed

- Keep peer removal, shutdown, and other control work responsive under heavy
  traffic and stalled writes.
- Validate CURVE public/secret keypair consistency centrally.

## [0.21.4] - 2026-08-23

### Added

- Async and blocking `Socket::send_group()` helpers for RADIO sockets.
- Async and blocking SERVER `Socket::peer_info()` lookup for live routing IDs.
- Optional per-connection and per-IP receive token buckets that disconnect
  peers exceeding configured limits.

### Changed

- Direct TCP receives reuse bounded buffers through 8 MiB without zero-filling
  payload memory. Held messages keep exclusive buffer ownership, and idle pool
  memory is released when its connection closes.
- SERVER routing IDs use message metadata and bypass identity-frame allocation
  and the socket actor on receive.
- Multi-IO contexts reserve a separate internal runtime for control work, so
  every configured IO thread remains available to data-plane tasks.

### Fixed

- Send-pipe signaling no longer misses queued messages or sleeps on stale
  readiness notifications.
- Inproc sends remain safe when tasks migrate between runtime threads or cloned
  socket handles send concurrently.
- Socket and context shutdown cancel blocked work and bound peer-driver joins,
  including zero-linger close under saturated queues.
- Receive drains preserve fairness and complete producer batches without
  dropping the active ring slot.
- CLIENT, REP, and identity-routed sockets preserve routing state across peer
  disconnects and reply backpressure.
- WebSocket transport accepts fragmented binary messages, and LZ4 transport no
  longer panics after compressor epoch rollover.

## [0.21.3] - 2026-08-17

### Added

- Latency-profile routing now uses direct TCP writers for `DEALER`, `ROUTER`,
  `CLIENT`, `SERVER`, and `PAIR` sockets. The default throughput profile is
  unchanged.
- Latency-profile coverage now includes all supported public socket types,
  with connect-before-bind and long-running soak tests.

### Fixed

- Latency sends now wake when a direct transmit slot frees space, avoiding a
  stalled send after the slot drains.

## [0.21.2] - 2026-08-16

### Added

- `exclusive::Socket`, a caller-owned direct-I/O socket for latency-sensitive
  single-peer TCP workloads. It supports `PAIR`, `DEALER`, `ROUTER`, `REQ`,
  `REP`, `CLIENT`, and `SERVER` with caller-driven `send`, `recv`,
  `maintain`, reconnect, heartbeat, and lifecycle monitoring.
- Exclusive socket soak coverage for supported types, peer churn,
  `maintain()`-driven heartbeats, RSS, heap, and FD stability.
- `exclusive::Socket` `REQ`/`REP` benchmark peers and main latency chart
  coverage.
- Shared `ContextCore` import/export support for bindings that need one
  native context and `inproc://` namespace across language APIs.
- Rust zguide examples under `examples/zguide`.

### Changed

- Large direct receives now reuse bounded pooled buffers for medium-large
  frames and avoid zero-filling frames above the pool cap.
- `wss://` connections honor explicit trust PEM data, hostname overrides, and
  platform trust-store configuration.
- *(deps)* Bump `omq-proto` to 0.26.0 and `yring` to 0.3.14.

## [0.21.1] - 2026-08-08

### Added

- `blocking::Socket::recv_timeout()` for sync callers.
- Regression coverage for large payloads under fragmented reads, partial
  writes, and SPSC ring slot reuse.

### Fixed

- Large messages delivered through receive rings now keep payload bytes stable
  after producer slot reuse.
- Disconnected TCP peers now drop empty receive rings so reconnect-heavy
  sockets do not retain stale per-peer consumers.
- Long soak tests now account for allocator cleanup windows when checking live
  byte growth.

### Changed

- *(deps)* Bump `omq-proto` to 0.25.1 and `yring` to 0.3.13.

## [0.21.0] - 2026-08-02

### Added

- Receive-side `Options::conflate(true)` now keeps only the latest inbound
  message for conflate-capable sockets.

### Fixed

- Fair-queue receive order is preserved when multiple inbound peer rings are
  ready at once.
- Fan-out lane workers clear stale data readiness after empty drains, avoiding
  owned-runtime shutdown spins after zstd auto-training tests.
- zstd fan-out auto-training tests drain subscribers through the training tail
  before attaching late raw subscribers.

### Changed

- *(deps)* Bump `yring` to 0.3.12.

## [0.20.3] - 2026-07-31

### Added

- `zstd+tcp://` transport support behind the `zstd` feature, including
  zstd dictionary training for outgoing messages.

### Fixed

- Preserve trained dictionary ordering before compressed fan-out payloads.
- Close peer teardown without racing pending outbound driver state.

### Changed

- *(deps)* Bump `omq-proto` to 0.25.0 and `yring` to 0.3.11.

### Security

- Remove `lz4+wss://`; compressed secure WebSocket is intentionally
  unsupported to avoid BREACH/CRIME-style misuse.

## [0.20.2] - 2026-07-31

### Fixed

- Large byte-stream `PUB` fan-out messages now wake transmit drivers when the
  encoded frame exceeds the transmit slot byte cap. This fixes large
  `PUB`/`SUB` delivery over IPC and TCP.

## [0.20.0] - 2026-07-27

### Security

- Do not count pre-handshake TCP/IPC peers against data-plane peer limits.
  Pending handshakes no longer block PAIR/CHANNEL slots before authentication
  or ZMTP readiness.
- Add `Options::max_pending_handshakes` to cap simultaneous inbound
  byte-stream handshakes before peer driver allocation. Lower values reduce
  pre-auth resource exposure but can reject legitimate connection bursts;
  higher values allow bigger bursts while consuming more memory/tasks.
- Reject encrypted socket configurations that disable the ZMTP handshake
  timeout. Longer timeouts let slow peers complete authentication but also let
  stalled peers hold pending-handshake slots longer.

### Fixed

- `Socket::close()` with non-zero or forever linger now keeps bind/connect
  endpoints alive while queued connect-side pre-ready sends drain to late
  peers.
- Dropping the last socket handle now applies configured linger in the
  background instead of forcing zero-linger teardown.

### Changed

- Replace the shared round-robin no-peer fallback queue with connect-side
  pre-ready pipes allocated during `connect()`.
- Bound no-peer round-robin sends now mute like libzmq: async `send()` waits
  and `try_send()` returns `Full`.
- Document native no-peer, linger, and HWM edge cases against libzmq.
- *(deps)* Bump `omq-proto` to 0.24.0.

## [0.19.3] - 2026-07-23

### Added

- `StateSignal` for generation-based state change notification.
- Loom coverage for data readiness, space readiness, fallback activation, and
  send-pipe low-water races.
- Regression coverage for the PUSH/PULL stall from issue #186.
- Test coverage that keeps raw `tokio::sync::Notify` behind
  `engine::signal`.

### Fixed

- Lost wakeups in PUSH/PULL paths when producer notification races with drain
  clear, capacity release, or peer activation. Fixes issue #186.
- Inproc and TCP recv-bypass drains now preserve readiness across canceled
  waiters and stale empty reads.
- Send-pipe reactivation now rechecks occupancy when the low-water flag is
  stale.
- Max-message-size checks now use shared accounting for inproc and ZMTP
  receives.

### Changed

- Internal readiness primitives now use stateful signal types instead of raw
  `Notify`.
- Internal inproc SPSC recv notification names now use signal terminology.
- Gate the `loom` dev dependency to 64-bit targets.

## [0.19.2] - 2026-07-22

### Added

- `Proxy` helper for async message forwarding, with capture socket support
  and steerable `PAUSE`/`RESUME`/`TERMINATE`/`KILL` control.

### Changed

- 32-bit Linux targets with native 64-bit atomics are supported. Per-frame and
  per-message payloads remain bounded by platform allocation limits.

### Fixed

- PUSH fallback handoff and reactivation after peers appear.
- PUSH/PULL wakeups with bounded prefetch.
- Direct TCP write remainder flushing on partial writes.
- Socket close honors linger before driver shutdown.
- Reconnect and duplicate TCP connect tests now wait on handshakes instead of
  timing races.

### Performance

- Reduce idle TCP peer memory.
- Start TCP read buffers at 4 KiB and grow them under sustained larger reads.
- Map fan-out workers to IO lanes and restore PUB/SUB fast-path performance.

### Removed

- Unused `blume` dependency.

## [0.19.1] - 2026-07-19

### Fixed

- Duplicate connects to the same endpoint now match libzmq behavior:
  `DEALER`, `PUB`, `SUB`, and `REQ` treat the second connect as a no-op,
  while `PUSH` keeps separate weighted pipes.
- `Socket::disconnect()` closes every duplicate connection for a `PUSH`
  endpoint before later reconnects.
- Duplicate-connect behavior is covered for TCP and lz4+tcp transports.

## [0.19.0] - 2026-07-19

### Added

- `Context` API: `Context::new()`, `Context::with_config()`, and
  `Context::current()`. Each `Context` owns one or more
  `current_thread` tokio runtimes on dedicated OS threads.
  `Context::socket()` creates async sockets;
  `Context::blocking_socket()` creates sync sockets with background
  IO for callers with no async runtime.
- `Socket::dispatch()` for recv-loop multiplexing.
- Lazy and zero-thread context support: `ZMQ_IO_THREADS=0` for
  inproc-only operation.
- CURVE peer identity exposed to authenticator via
  `MechanismPeerInfo::identity`.

### Removed

- **Breaking:** `ConnectionDriver::with_recv_direct`. Replaced by
  the `yring` recv pipe.
- **Breaking:** BLAKE3ZMQ feature and support removed. Use CURVE.
- **Breaking:** `rt-multi-thread` feature removed. Multi-thread
  runtimes are now configured through `Context` IO thread count.
- **Breaking:** `transport::inproc::InprocSpsc` struct,
  `transport::inproc::connect`/`bind` functions removed (internal
  restructure).

### Fixed

- Fan-out LZ4 dict frame ordering when shard workers compress
  independently.
- Refresh fan-out encoders after dictionary training so late
  subscribers receive correct LZ4D frames.
- Bounded inproc backpressure: full rings apply backpressure instead
  of routing through a second producer path.
- Wake blocking inproc receivers on direct `yring` delivery.
- REP broker routing over byte-stream transports preserves all identity
  frames before the empty delimiter. Fixes multi-hop TCP and lz4+tcp
  replies.

### Performance

- Recv pipe: `yring`-based receive pipe replaces `async_channel`.
  Single writer (connection driver), single reader (socket handle).
  Eliminates async-channel overhead per message.
- Per-shard fan-out encoding: each shard worker encodes and compresses
  independently.
- Fan-out always routed through shard workers. Direct dispatch path
  removed for simpler code and consistent latency.
- `TransmitSlotCache` caller-side encode bypass removed. All sends
  flow through send pipes or shard workers.
- Reduce TCP read buffer and per-connection arena allocations.
- Reduce recv path allocations: merge `DrainState`, hoist channel
  future creation out of drain loop.
- Mutex-free inproc producer path via `ProducerOwner`.
- Coalesced inproc receive notifications via `DataSignal`.
- Fair receive source rotation prevents a busy peer from consuming
  the entire drain budget.
- Recv drains bounded by message size class.
- Timer-based queue wakeups removed; armed notifications with
  predicate rechecks replace them.

### Changed

- **Breaking:** `InprocConn` fields changed (`tx`/`rx` replace
  `spsc`).
- **Breaking:** `RecvSink` gains `Rep` variant.
- **Breaking:** `Socket` no longer implements `UnwindSafe`/
  `RefUnwindSafe`.
- *(deps)* Bump `omq-proto` to 0.23.0, `yring` to 0.3.8.

## [0.17.0] - 2026-07-10

### Added

- `Socket::wait_subscribed`: deterministic PUB/SUB subscription readiness check. Atomic counter shared between actor and socket handle, incremented after `peer_subscribe()`. No actor round-trip needed.
- `Socket::wait_connected`: polls the monitor stream until at least one peer completes the ZMTP handshake, with a configurable timeout.
- `Socket::disconnect` for live peers, matching libzmq semantics. Previously only worked for pending (not-yet-connected) endpoints.
- STREAM socket integration tests: bind/connect, raw TCP interop, identity-based routing, send to disconnected peer, multi-peer scenarios.
- `reconnect_stop_conn_refused` option: a connect endpoint stops reconnecting after a TCP connection-refused error.
- PUB/SUB churn soak test covering deterministic TCP peer-count phases under sustained load.

### Fixed

- `RecvSink::Yring` livelock on consumer drop: the yring recv-bypass path looped forever with 10 ms sleeps when the consumer was dropped. Check `is_consumer_dropped()` after the first failed push.
- `Exclusive::Submitter` livelock on shutdown: `send()` looped forever polling for a peer that would never appear. An `AtomicBool` closed flag now short-circuits to `Err(Closed)`.
- Fan-out shard tests updated for reduced `DIRECT_SHARD_PEER_CAP`.
- PUB/SUB churn soak gap window: reset per-subscriber sequence baselines when the measured phase starts.
- Single-thread PUB/SUB fan-out scheduling: correctly detect `current_thread` runtime and use cooperative yielding for shard workers.
- `blume` receiver ordering for large messages: deferred fan-out throughput collapsed because `blume` delivered in LIFO order when the internal buffer wrapped.

### Performance

- Reuse per-connection `BytesMut` for large-frame receives. `BytesMut::zeroed(plen)` allocated via `mmap` for payloads at or above 128 KiB, causing kernel page zeroing and page faults on every message. PUSH/PULL throughput at 256 KiB recovered from 1.4 GB/s to 4.7 GB/s.
- Multi-peer PUSH throughput: arena direct-write, round-robin modulo elimination, batch cap raised to 512. +3-9% on 8-peer TCP fan-out for 16 B to 2 KiB messages.
- Swap-to-back deactivation for round-robin send: eliminates O(n) shifts on peer deactivation/reactivation.
- Coalesced PUSH send-pipe wakeups: wake once while data is pending, rearm after drain.
- Sharded PUB fan-out with bounded worker tasks. Gradual shard ramp-up, direct path for first peers, capped at 8 workers per socket. Deferred compression for large sharded LZ4 sends.
- `DrainBudget` enforcement on transmit slot, send pipe, fallback queue, and deferred fan-out worker drain loops.
- `DataSignal` coalescing replaces ad-hoc atomic+Notify patterns across all producer-to-consumer signaling.

### Changed

- Route PUSH through `yring` send pipes. Per-peer pipe ownership; the shared fallback queue is only for pre-peer buffered sends.
- Fan-out sockets (PUB/XPUB/RADIO) ignore `OnMute::Block`, matching libzmq. Sharded fan-out drops muted peers with bounded drain work.
- Rename internal types (see omq-proto 0.21.0 changelog).
- *(deps)* Bump `omq-proto` to 0.21.0, `blume` to 0.4.5, `yring` to 0.3.6.

## [0.16.0] - 2026-07-04

### Added

- Windows named pipes support for IPC transport. Named pipes handle Windows-specific buffer management and connection lifecycle. All 20 socket types available over IPC on Windows.
- `reconnect_stop_conn_refused` option.

### Fixed

- Inproc receiver size limit propagation.
- Identity `try_send` backpressure reporting.
- Reject UDP datagrams with reserved flags.
- Timeout and DNS connect edge case hardening.

### Changed

- *(deps)* Bump `omq-proto` to 0.20.0, `blume` to 0.4.4, `yring` to 0.3.5.

### Removed

- `omq-compio` backend references and cross-runtime interop crate.

## [0.15.0] - 2026-07-03

### Fixed

- Multi-peer PUSH uses per-peer round-robin wire slots.
- `wait_for_targets_space` enables the `Notify` future before polling.
- Test sender lifetimes in `req_rep` and random-size coverage.

### Performance

- Rework send path and teardown cleanup.
- Route PUB through `dispatch_to_targets` and remove the dead fan-out pump.
- Extract recv mux, peer lifecycle, and wire-slot cache helpers from socket actor code.

### Changed

- Soak tests can select the tokio runtime flavor.
- *(deps)* Bump `omq-proto` to 0.19.0, `blume` to 0.4.3, `yring` to 0.3.4.

## [0.14.6] - 2026-06-27

### Fixed

- XPUB `nodrop` yield spin replaced with notify-based wait.

### Changed

- *(deps)* Bump `omq-proto` to 0.18.1, `bytes` 1.11 to 1.12, `socket2` 0.6.3 to 0.6.4.

## [0.14.5] - 2026-06-26

### Added

- `lz4+ws://`, `lz4+wss://` compressed WebSocket transport.
- Windows support (contributed by @MatthieuDartiailh).

### Fixed

- WS send bypass: encode as WS binary frames instead of raw ZMTP frames.

### Changed

- `#![forbid(unsafe_code)]` crate-wide. Replace `libc::setsockopt` with `socket2::SockRef`.
- *(deps)* Bump `omq-proto` to 0.18.0, `yring` to 0.3.2.

## [0.14.4] - 2026-06-22

### Fixed

- Wire-slot drain stall under sustained throughput.
- `FanOut` arena path bypassing `xpub_nodrop` backpressure.
- REQ send/recv alternation TOCTOU under concurrent senders.
- Driver select priority: heartbeat first-tick timeout fired immediately instead of after the configured interval.

### Performance

- Fan-out: adaptive yield interval scales with peer count and copy budget.
- Fan-out: batched `data_ready` signals reduce per-peer wakeup overhead.
- Fan-out: writev delegation to `EncodedQueue::write_vectored`, arena-only dispatch.

### Changed

- *(deps)* Bump `omq-proto` to 0.17.3.

## [0.14.3] - 2026-06-17

### Fixed

- Connection churn: tolerate small message reordering between wire slot bypass and driver inbox paths during reconnection.

### Performance

- PUB/SUB fan-out: shared `FanOutArena` + `fan_out_pump` task. Encode once into a shared arena, pump distributes pre-encoded bytes to all subscribers. Eliminates per-peer encode on the send path.
- Cached multi-peer dispatch: `Submitter` caches target list and encoder across generations, avoiding lock acquisition on every send when the peer set is stable.
- Dynamic yield interval: scale with peer count instead of fixed 256-message interval.
- Disable 10ms safety timeout polling in connection driver, eliminating ~6400 spurious wakeups/sec at 64 peers.

### Changed

- *(deps)* Bump `omq-proto` to 0.17.2, `yring` to 0.3.1.

## [0.14.2] - 2026-06-12

### Fixed

- lz4+tcp fan-out: PUB/XPUB/RADIO with lz4 compression now encodes once and distributes the compressed bytes to all subscribers via `push_pre_encoded`. Previously the fan-out path framed messages without applying the lz4 transform, causing subscribers to reject frames with "unknown lz4 sentinel" and reset connections (~150x throughput loss at 2+ subscribers).

### Changed

- *(deps)* Bump `omq-proto` to 0.17.1.

## [0.14.1] - 2026-06-12

### Removed

- `zstd` feature: `zstd+tcp://` transport removed in favor of `lz4+tcp://`.

### Changed

- *(deps)* Bump `omq-proto` to 0.17.0. Tighten `rustls-pki-types` to 1.14.

## [0.14.0] - 2026-06-10

### Added

- `PeerWireSlot`: per-peer encode buffer (`std::sync::Mutex`, nanosecond hold time) replaces `DirectIo`'s `Mutex<Writer>`. Handle encodes, driver flushes via `data_ready` select arm.
- `PeerSend` enum (`Wire`/`Inbox`): unified dispatch for fan-out, identity, and exclusive routing. Eliminates pump tasks for all strategies.
- `Exclusive` routing strategy for PAIR/CHANNEL (single slot, no queue).
- Encode-once PUB/SUB fan-out via `push_pre_encoded`.
- Subscription elision: skip per-peer filtering when all peers have `subscribe_all`.
- `RecvSink::Yring`: `ConnectionDriver` pushes decoded messages directly into a yring, bypassing the `async_channel` relay for single-peer TCP/IPC.
- `CompressionPool`: `spawn_blocking` offload for large messages with warm `MessageEncoder` reuse.
- `last_bound_endpoint()`.
- `Options::xpub_nodrop` support: `FanOut` pre-checks wire slots and returns `Full(msg)` when capacity is reached.
- 10 ms safety-net timers on notification-based await points.
- Fair-share batch limiting for shared-queue send.

### Fixed

- `PeerSend::Wire` falls back to driver inbox for crypto/compression-ineligible messages (was silently dropping).
- Dead `PeerWireSlot` no longer surfaces `Err(Closed)` to `send()`: falls through to `SendSubmitter` queue.
- SPSC and recv-yring fast paths recover after peer churn (were one-shot).
- Lost-wakeup race in `SpscAwareRecv::recv()`.
- Silent message loss in `encode_msg` (was `unwrap_or_default()`).
- WSS cert panic: return `Err` when no system certs found.
- REQ: set `req_awaiting_reply` after successful send, not before. Loop to skip malformed messages in `try_recv`.
- `Exclusive::send()` awaits peer instead of returning error before connect.
- Flush encode slot on cancel (was losing pending data).
- `SO_REUSEADDR` on TCP listener sockets.

### Performance

- PeerWireSlot: handle encodes under nanosecond Mutex, driver flushes. Replaces DirectIo async Mutex.
- Fan-out: encode once, push pre-encoded bytes to all subscribers.
- Batch yring consumer pops, defer Release store.

### Changed

- Remove `priority` feature.
- Remove `DirectIo`, `SharedWriter`, `DirectIoSlot`.
- *(deps)* Bump `omq-proto` to 0.16.0, `chacha20-blake3` to 0.10.0.

## [0.13.0] - 2026-05-30

### Added

- Direct I/O bypass for single-peer connections.

### Fixed

- DirectIo misrouting when multiple peers connect.

### Changed

- Refactor direct I/O to keep driver alive after handoff.
- *(deps)* Bump `omq-proto` to 0.15.0. Tighten `concurrent-queue` to 2.5.0, `rustc-hash` to 2.1.0, `thiserror` to 2.0.18, `tokio` to 1.52.0.

## [0.12.0] - 2026-05-25

### Added

- Zero-copy read path with `BytesMut`.
- recv-direct bypass for REQ sockets.
- Bypass actor for REQ/REP send (latency optimization).
- Atomic REQ alternation flag, bypass Mutex on hot path.

### Fixed

- Drain codec events before propagating `handle_input` error.

### Changed

- Use `FxHashMap`/`FxHashSet` for internal maps.
- *(deps)* Bump `omq-proto` to 0.14.0, `yring` to 0.2.2. Upgrade `rand` 0.8 → 0.10.

## [0.11.1] - 2026-05-23

### Changed

- *(deps)* Bump `yring` to 0.2.1.

## [0.11.0] - 2026-05-23

### Added

- WebSocket transport (`ws://` / `wss://`).
- `ZMQ_STREAM` socket type for raw TCP communication.
- WS `EncodedQueue` fast paths (server-side and client-side).

### Fixed

- WS driver: large-message bypass, leftover bytes, and encode path correctness.
- REQ socket state machine reset race on reconnect.

### Changed

- Drop `tungstenite` / `tokio-tungstenite` dependencies.
- *(deps)* Bump `omq-proto` to 0.13.0.

## [0.10.0] - 2026-05-21

### Changed

- Replace `flume` send queue with `concurrent-queue` + `tokio::sync::Notify`.
- Batch semaphore permit release in `DropQueue`: one `add_permits(N)` per batch instead of N individual calls. 128B 1-PUSH/8-PULL TCP: 559 -> 940 MB/s (+68%).
- Remove unused `blume` dependency.
- *(deps)* Bump `omq-proto` to 0.12.0.

### Fixed

- Dead-code errors when building with `feature = "priority"`.

## [0.9.0] - 2026-05-21

### Changed

- *(deps)* Bump `omq-proto` to 0.11.0.

## [0.8.1] - 2026-05-20

### Changed

- Route compression encoder output through `EncodedQueue` for batched vectored writes. lz4+tcp 32B: 142k -> 2.3M msg/s; lz4+tcp 512B: 140k -> 1.5M msg/s.
- Sub-threshold messages on compression transports take a sentinel-prefix fast path that bypasses the encoder entirely.

## [0.8.0] - 2026-05-20

### Changed

- *(deps)* Bump `omq-proto` to 0.10.0.

## [0.7.0] - 2026-05-20

### Fixed

- Flaky `inproc_strict_precedence` priority test: replaced monitor-event polling with `connections()` polling to ensure the routing table is populated before sending.

### Changed

- Bench warmup: time-bound prime phase (500 ms cap) and start calibration at small iteration counts. Large-message cells no longer spend 30+ seconds in warmup.

## [0.6.1] - 2026-05-19

### Fixed

- Priority-mode message loss during reconnect storms: close the peer inbox and cancel the driver token on EOF so concurrent senders see the peer as dead immediately. Before: 67.9% delivery at 300 s; after: 99.6% delivery at 120 s.

## [0.6.0] - 2026-05-19

### Added

- `impl SocketApi for Socket` for compile-time API parity with omq-compio.

### Changed

- `bind()` returns `Result<Endpoint>` instead of `Result<()>`.
- `actor.rs` split into `actor/endpoints.rs` and `actor/peer.rs` for readability.

## [0.5.5] - 2026-05-18

### Added

- `EncodedQueue`: port of omq-compio's unified flat+gather encoding queue. Replaces the separate `flat_buf` and codec write paths with a single drain-based flush that reuses a `Vec<Bytes>` across iterations.
- Configurable batch byte cap via `OMQ_BATCH_BYTES` env var (default 1 MiB, up from hard-coded 512 KiB).

### Changed

- `FLAT_THRESHOLD` raised from 48 KiB to 64 KiB.
- `flush_once` now uses `transmit_chunks_capped(128)` to bound iovec count.
- *(deps)* Bump `omq-proto` to 0.8.4.

### Fixed

- Exclude PAIR from inproc SPSC eligibility: both sides receive, so concurrent recv would compete for messages from the same ring.

## [0.5.4] - 2026-05-18

### Added

- `soak` Cargo feature gating 12 long-running leak-detection scenarios.

## [0.5.3] - 2026-05-17

### Changed

- *(deps)* Bump `flume` to 0.12, `socket2` to 0.6.

## [0.5.2] - 2026-05-17

### Changed

- *(deps)* Bump `omq-proto` to 0.8.1, `blume` to 0.2.1.

## [0.5.1] - 2026-05-17

### Changed

- *(deps)* Bump `yring` to 0.2.0.

## [0.5.0] - 2026-05-17

### Changed

- *(deps)* Replace `blume::spsc` with standalone `yring` crate.
- *(deps)* Bump `blume` to 0.2.0.

## [0.4.0] - 2026-05-14

### Added

- ROUTER/SERVER identity handover: when a new connection claims an identity
  already held by an existing peer, the old connection is evicted.

### Changed

- *(deps)* Bump `omq-proto` to 0.8.0.

## [0.3.0] - 2026-05-14

### Added

- PLAIN security mechanism support via `plain` feature flag.
- PLAIN interop tests against libzmq via pyzmq.

### Fixed

- *(test)* Fix interop_ruby TCP port collisions (AddrInUse).

### Changed

- *(deps)* Bump `omq-proto` to 0.7.0.

## [0.2.8] - 2026-05-13

### Changed

- *(deps)* Bump `omq-proto` to 0.6.0.
- Post-handshake READY/ERROR commands now drop the connection (protocol
  violation per ZMTP RFC 23). Test updated accordingly.

## [0.2.7](https://github.com/paddor/omq.rs/compare/omq-tokio-v0.2.6...omq-tokio-v0.2.7) - 2026-05-12

### Changed

- *(deps)* Bump `omq-proto` to 0.4.0.

## [0.2.6](https://github.com/paddor/omq.rs/compare/omq-tokio-v0.2.5...omq-tokio-v0.2.6) - 2026-05-09

### Changed

- *(deps)* replace `compio` git dev-dep with `version = "0.19.0-rc.1"` to
  match omq-compio's registry dep; avoids duplicate compio-runtime instances
  that caused TLS mismatch panics in interop_compio tests. No library change.

## [0.2.5](https://github.com/paddor/omq.rs/compare/omq-tokio-v0.2.4...omq-tokio-v0.2.5) - 2026-05-09

### Fixed

- *(test)* `inproc_equal_priorities_round_robin`: wait for all 3 handshakes
  before sending. Without the barrier, messages sent before a peer registered
  in the routing table skewed the distribution, causing a spurious
  "tier round-robin starved" failure. No library behavior change.

## [0.2.4](https://github.com/paddor/omq.rs/compare/omq-tokio-v0.2.3...omq-tokio-v0.2.4) - 2026-05-09

### Added

- `Options::large_message_threshold(n)` /
  `Options::disable_large_message_path()` are accepted on tokio for
  API parity with omq-compio. They have no effect: tokio's recv path
  does not use buf-rings, so the multi-shot vs one-shot switch the
  knob controls only matters on omq-compio. Code that compiles
  against the compio backend stays compiling against tokio.

### Changed

- The codec inbound buffer (from `omq-proto`) is now a chunked queue. For
  tokio, the read path still copies from the stack buffer into `Bytes` once
  per read (same as before), but the codec no longer reallocates as
  messages grow: each received slice is appended as a fixed chunk rather
  than into a growing `BytesMut`. Large messages see one copy per read
  instead of O(n log n) copies from repeated doubling.

## [0.2.3](https://github.com/paddor/omq.rs/compare/omq-tokio-v0.2.2...omq-tokio-v0.2.3) - 2026-05-05

### Fixed

- *(tokio)* keep race-arrived peers spawned during `begin_close()` linger
  drain. When a TCP handshake completed after `closing = true` was set,
  the actor's `Connected`/`Accepted` arms used to drop the peer entirely,
  leaving messages already in the outbound queue unsent (incl. zstd dict
  shipments). Now the peer is spawned whenever the send-strategy queue
  is non-empty; teardown still cancels it once drained or linger expires.

### Changed

- *(deps)* require `omq-proto = 0.2.3` for the wire-compatible zstd dict
  shipment (see omq-proto CHANGELOG 0.2.3).

## [0.2.2](https://github.com/paddor/omq.rs/compare/omq-tokio-v0.2.1...omq-tokio-v0.2.2) - 2026-05-04

### Fixed

- *(tokio)* sync reconnect test on second handshake under priority — the
  `peer_drop_mid_send_is_handled_cleanly` test was racing the disconnect
  with its post-reconnect send, surfacing under `--features priority`
  because the per-pipe inbox can't survive its peer's exit. Test-only
  change; no library behavior change. The standard ZMQ "messages queued
  for a vanished peer are lost" semantic is now documented in the
  priority-mode block of `routing/round_robin.rs`.

## [0.2.1](https://github.com/paddor/omq.rs/releases/tag/omq-tokio-v0.2.1) - 2026-05-04

### Added

- add try_send / try_recv (non-blocking send/recv)

### Fixed

- *(priority)* correct strict-precedence routing; unblock REQ/REP under priority
- *(compio,tokio)* resolve REQ/REP deadlocks and tier-1 test regressions
- Socket::drop cancels tasks; REQ/REP reset on disconnect; tier-1 tests
- reconnect after mid-session drop + close() listener/dialer teardown
- *(clippy)* collapse nested if-let chains (collapsible_if, new in 1.93)
- *(curve)* wire-compatible with libzmq + pyzmq interop suite
- XPUB honors legacy ZMTP 3.0 0x01-prefix message subscribes

### Other

- optimize flat-buf threshold and update benchmarks
- pre-release polish, American English, comprehensive test-all.sh
- tighten default size sweep to 128 B / 2 KiB / 8 KiB
- *(payload)* Phase C — as_bytes(), single-chunk transforms, PAYLOAD_INLINE_CHUNKS=1
- *(tokio)* bypass actor on hot send/recv paths; add zmq.rs bench
- fix all clippy warnings across workspace (--all-features)
- median-of-3 runs; default 3 sizes; --all-sizes flag
- *(transform)* split MessageTransform into MessageEncoder + MessageDecoder
- *(tokio)* FLAT_THRESHOLD 32 KiB — fix 2 KiB TCP regression; fix(compio): second codec_maybe_dirty race; bench: add 32B size, 8-peer column
- *(tokio)* 64 KiB read buffer, direct shared-queue arm, eliminate pump tasks
- *(compio)* flat-buf encoding, drain-vec reuse, codec-skip guards, passthrough fast path
- cargo fmt --all (first-time sweep)
- parity fixes, new tests, and pyomq monitor/connections API
- *(benchmarks)* rerun at 0.5s/cell, MB/GB units, BLAKE3ZMQ audit caveat
- *(clippy)* silence all pedantic warnings across feature combos
- CURVE + BLAKE3ZMQ across the strategy buckets
- full Stage/Phase narrative sweep across all src/
- drop Stage/Phase narrative from hot files
- integrate Ruby OMQ wire-interop test
- socket-type x transport coverage + cross-runtime interop
- Rust ZMQ: omq-proto codec, omq-tokio/omq-compio backends, pyomq binding
