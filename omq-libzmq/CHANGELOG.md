# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.21.2] - 2027-01-01

### Changed

- Require `omq-tokio` 0.47.2 and `yring` 0.3.27.

## [0.21.1] - 2026-12-30

### Changed

- Require `omq-tokio` 0.47.1.

## [0.21.0] - 2026-12-28

### Changed

- Require `omq-tokio` 0.47.0.

## [0.20.0] - 2026-12-27

### Added

- `zmq_sendiov`, which failed with `ENOTSUP`. With `ZMQ_SNDMORE` it sends all
  buffers as the frames of one message, or none of them.

### Changed

- Require `omq-tokio` 0.46.0.

### Fixed

- On Windows, `zmq_poll` with more than 64 sockets and events wakes for each of
  them. A message for one of the later ones went unnoticed until the timeout, or
  for ever without one.
- A process that forks while it has an open context no longer breaks the sockets
  of its child, which could hang or crash in its own, new contexts.
- `omq_socket_send_async` before the first `zmq_bind` or `zmq_connect` waits for a
  peer, as `zmq_send` does. It failed with `ETERM`. A send that fails gives the
  callback the errno of `zmq_send`, such as `EHOSTUNREACH` or `EFSM`, not `ETERM`
  for everything.
- Messages of a peer to which the socket connected stay in their order when that
  peer restarts, also on sockets that use ZAP. When several connections had
  messages waiting there, `zmq_recv` took one from each in turn.
- `zmq_proxy` forwards the rest of a message whose first parts the application has
  read, also from a socket that uses ZAP. It left these parts out.
- Several threads may use one `ZMQ_CLIENT`, `ZMQ_SERVER`, `ZMQ_RADIO`,
  `ZMQ_DISH`, `ZMQ_SCATTER`, `ZMQ_GATHER`, `ZMQ_PEER` or `ZMQ_CHANNEL` at once,
  as in libzmq, and `ZMQ_THREAD_SAFE` reads 1 for them. Threads that received on
  the same socket got messages twice or crashed the process, and blocking sends
  could hang. A `zmq_close` ends the calls of the other threads with `ENOTSOCK`,
  and a signal handler no longer ends a blocking send or receive with `EINTR`.
- When messages of several peers wait, a socket takes one from each peer in turn,
  as in libzmq. Every second receive took one of the peer that had connected
  first. With five busy peers and small messages, receives are also 60 to 80%
  faster. Only `ZMQ_ROUTER`, `ZMQ_DISH`, `ZMQ_XPUB` and `ZMQ_CLIENT` still take
  messages from the network in the order in which they came.
- `zmq_msg_gets` returns `NULL` with `EINVAL` when it does not know a property. For
  `Socket-Type`, `Identity`, `Routing-Id` and `Peer-Address` it returned an empty
  string, which passed for the value of the peer. The properties are still known
  only on sockets that use ZAP.
- Over inproc, a socket with several peers has a message as soon as `zmq_send`
  returns, as with one peer. Only `ZMQ_ROUTER`, `ZMQ_DISH`, `ZMQ_XPUB` and sockets
  with `ZMQ_CONFLATE` can still get it a moment later.
- `ZMQ_XPUB_NODROP` works at any time, as in libzmq. A PUB, XPUB, or RADIO that
  set it after `zmq_bind` or `zmq_connect` went on dropping messages for slow
  subscribers, without an error.
- `ZMQ_ROUTER_MANDATORY` works at any time, as in libzmq. Set after `zmq_bind` or
  `zmq_connect`, it had no effect, and messages to unknown peers were lost.
- `ZMQ_XPUB_VERBOSE`, `ZMQ_XPUB_VERBOSER`, `ZMQ_ROUTER_HANDOVER`, and
  `ZMQ_PROBE_ROUTER` also work when set after `zmq_bind`, as in libzmq, for the
  subscriptions and peers that come later. They had no effect.
- `zmq_bind` and `zmq_connect` use the options that the socket has at that time,
  as in libzmq. `ZMQ_MAXMSGSIZE`, `ZMQ_SNDHWM`, `ZMQ_RCVHWM`, `ZMQ_ROUTING_ID`,
  `ZMQ_IMMEDIATE`, and the options for reconnects, heartbeats, and TCP had no
  effect after the first bind, connect, send, or receive, without an error.
- The PLAIN, CURVE, ZAP, and WSS options can also change between two calls of
  `zmq_bind` or `zmq_connect`, as in libzmq, so that each endpoint has its own
  security. They failed with `EBUSY`. `ZMQ_PLAIN_USERNAME` or `ZMQ_PLAIN_PASSWORD`
  without a value ends PLAIN for the next connects; it failed with `EINVAL`.
- `ZMQ_CONFLATE`, `OMQ_ON_MUTE`, and `OMQ_WORKLOAD_PROFILE` fail with `EBUSY` when
  they change after the first bind, connect, send, or receive. They had no effect
  there, without an error, so a slow receiver still got all old messages.
- `zmq_setsockopt()` fails with `EINVAL` for `ZMQ_METADATA`, and for
  `ZMQ_ROUTER_RAW` with a value other than 0. OMQ has neither, and accepted them
  without effect.
- With `ZMQ_STREAM_NOTIFY` set to 0, a STREAM receives no empty messages when a
  peer connects or closes. The option was accepted without effect.
- `ZMQ_XSUB_VERBOSE_UNSUBSCRIBE` works. It was accepted without effect. An XPUB
  also reports an unsubscribe for a topic that the peer had not subscribed to.
- `ZMQ_XPUB_MANUAL` and `ZMQ_XPUB_MANUAL_LAST_VALUE` work, with `ZMQ_SUBSCRIBE`
  and `ZMQ_UNSUBSCRIBE` on the XPUB. They were accepted without effect, so peers
  were subscribed to what they asked for, and not to what the application chose.
- `ZMQ_ROUTER_NOTIFY` works: a ROUTER receives an empty message from a peer that
  connects or is lost. It was accepted without effect.
- `ZMQ_CONNECT_ROUTING_ID` works on ROUTER and STREAM: the next connect gives its
  peer that ID, and messages to it wait for the connection. It was accepted, and
  messages to that ID were lost.
- `ZMQ_INVERT_MATCHING` works on PUB and XPUB: they publish to the peers that have
  no matching subscription. It was accepted, and they went on as without it.
- `ZMQ_XPUB_WELCOME_MSG` works as in libzmq: a PUB or XPUB sends it to each new
  subscriber. It was accepted, but no subscriber ever got the message.
- `ZMQ_HELLO_MSG`, `ZMQ_DISCONNECT_MSG` and `ZMQ_HICCUP_MSG` work as in libzmq,
  over all transports. They were accepted, but no message was ever sent or
  received. They are for the endpoints that a program binds or connects later.
- `ZMQ_TOPICS_COUNT` returns the number of distinct topics that a SUB or XSUB
  subscribed to, or that the subscribers of a PUB or XPUB did. It always read 0.
  Other sockets fail with `EINVAL`, as in libzmq.
- The ZAP handler is an ordinary REP or ROUTER socket, as in libzmq. Other
  sockets of the program can connect to `inproc://zeromq.zap.01`, for example to
  stop the handler, and it can bind and connect other endpoints too. These calls
  failed with `EINVAL`. A `zmq_proxy` or a monitor on the handler works.
- **Security:** `ZMQ_TCP_ACCEPT_FILTER`, `ZMQ_IPC_FILTER_UID`,
  `ZMQ_IPC_FILTER_GID` and `ZMQ_IPC_FILTER_PID` refuse other peers, as in libzmq.
  They were accepted without an error, and everybody could connect. Bad values
  fail with `EINVAL`, and so does reading these options.
- **Security:** `ZMQ_BINDTODEVICE` binds TCP, WS and UDP sockets to the network
  interface, on Linux. It was accepted without an error, and the socket listened
  on every interface. Other systems refuse it with `EINVAL`.
- A `ZMQ_REP` answers a request before it receives the next one, as in libzmq:
  until then `zmq_recv` fails with `EFSM`, and `zmq_poll`, `ZMQ_EVENTS` and
  `ZMQ_FD` report no input. A program that received on `ZMQ_POLLIN` and replied
  later sent the reply to the wrong client, and the first one waited for ever.
- `ZMQ_POLLOUT` of a REQ or REP waits until all parts of the last message are
  received, as in libzmq. A send fails with `EFSM` before that.
- `ZMQ_MAXMSGSIZE` limits the bytes of each frame, as in libzmq, and has no effect
  over inproc. OMQ added up all frames and some bytes for each, so messages of
  exactly that size, and larger ones in several frames, ended the connection.
- A REQ drops what it has received when it sends a request, as in libzmq. With
  `ZMQ_REQ_RELAXED`, it took the late reply to its last request for the one to the
  new request, and could not send before it had read all parts of a reply.

## [0.19.1] - 2026-12-26

### Changed

- Require `omq-tokio` 0.45.1.
- `ZMQ_REP` drops a reply when `ZMQ_SNDHWM` replies already wait for that client,
  as in libzmq. `zmq_send` waited instead, or failed with `EAGAIN`, so a client
  that read no replies kept all others waiting.
- A receiver that is awake no longer costs its senders a system call for each
  empty queue. Over inproc, messages of 16 B take 20-30% less time for PUSH/PULL,
  PAIR, and ROUTER, and 57% less for PUB/SUB. Sockets whose `ZMQ_FD` or ready
  callback is in use are signaled as before.

### Fixed

- `zmq_send` on a `ZMQ_XSUB` sends a message that starts with neither 0x01 nor
  0x00 to every XPUB, as in libzmq. It became a subscription to the whole frame,
  and an empty frame failed with `EPROTONOSUPPORT`. `zmq_proxy` ended with that
  error when a subscriber sent an empty or multipart message.
- A `ZMQ_SUB` or `ZMQ_XSUB` that subscribed to a topic several times keeps it
  until its last unsubscribe, also with a libzmq publisher, which lost it with
  the first one. An unsubscribe of an unknown topic sends nothing.
- A `ZMQ_PUB` or `ZMQ_XPUB` ends a topic of a libzmq subscriber with its one
  unsubscribe message, however often that had subscribed. Before, it went on
  sending, and the XPUB did not report the unsubscribe.
- A `ZMQ_STREAM` connection that the application closes with an empty frame stays
  closed, as in libzmq. A `zmq_connect` dialed again at once, so the server got a
  new connection for each one that was closed. The closing socket also no longer
  receives an empty message about it.
- With `ZMQ_IPV6`, a wildcard bind like `udp://*:5555` also listens on IPv6 for
  UDP, WebSocket, QUIC and the compressed transports, not only for plain TCP. A
  DISH lost every message to an IPv6 address without an error. A host without
  IPv6 binds the IPv4 wildcard, as in libzmq, and does not fail with
  `EAFNOSUPPORT`. `zmq_unbind` takes the wildcard too.
- `zmq_bind` and `zmq_connect` fail with `ENOCOMPATPROTO` when the socket type
  does not fit the transport: a RADIO that binds `udp://`, a DISH that connects
  to it, any other type there, or a STREAM without TCP. They gave
  `EPROTONOSUPPORT`, as for an unknown transport.
- `zmq_join` fails with `EINVAL` for a group that the DISH has joined already,
  `zmq_leave` for one that it has not joined, and both for a name of more than
  255 bytes, as in libzmq. They returned 0. A name does not have to be UTF-8,
  and on other sockets both fail with `ENOTSUP`, not `EPROTONOSUPPORT`.
- `ZMQ_SNDMORE` fails with `EINVAL` on CLIENT, SERVER, SCATTER, CHANNEL and
  RADIO sockets, as in libzmq. Before, the frame was kept and the final frame
  failed instead, or the RADIO took the first frame for the group. On a DISH
  it fails with `ENOTSUP`.
- `ZMQ_PAIR` and `ZMQ_CHANNEL` return the messages of successive connections in
  order. When the application read late, the messages of the third and later
  connections came mixed with those of earlier ones. With ZAP the second
  connection was enough.
- A `ZMQ_ROUTER` without `ZMQ_ROUTER_MANDATORY` no longer loses its first
  messages to an inproc peer that is not ready yet when the ROUTER's monitor
  already reported the connection.
- `zmq_close` sends what the socket has accepted, for as long as
  `ZMQ_LINGER` allows, also when received messages are still unread. With a
  full receive queue the connection ended at once and lost the rest. When both
  sides closed that way with unlimited linger, `zmq_ctx_term` could wait for
  ever. A closing socket now drops what it still receives, and over `shm://` the
  peer gets the memory of those messages back. As before, unlimited linger waits
  for the next peer when the last one left without taking everything.
- With `ZMQ_HEARTBEAT_IVL` and unlimited linger, `zmq_ctx_term` no longer waits
  for ever when a peer hangs while a closed socket still has output for it. The
  socket drops a peer that takes no output and sends nothing for the heartbeat
  timeout, but at least 10 seconds.
- `zmq_close` and `zmq_ctx_term` no longer take the whole linger time, or for
  ever with unlimited linger, while several peers of a PUB, XPUB or RADIO go on
  sending subscriptions or joins without a pause.
- A closing `ZMQ_STREAM` reads no more input while its output waits. The input of
  a busy peer could delay the output until the linger time was over. After the
  output, it discards what the peer still sends until that closes too or has sent
  nothing for 200 ms, for the linger time but at most 10 seconds. A reset could
  cost the peer the end of the output, as with libzmq. As there, a client that
  writes a large request to the end before it reads can lose the reply when the
  socket closes.
- A message that a peer sends over `ws://` or `wss://` right before it closes is
  received. It was lost when the application took more than 10 seconds for the
  messages before it. The connection now ends only when the application has
  received all of them, and a socket that dialed connects again only after that.
  Until then its output waits, for ever if the application does not go on
  receiving. Go on receiving also where only the output matters.
- A SUB, XSUB or DISH that subscribes or joins over `ws://` or `wss://` while the
  publisher closes receives the last messages. They were lost.
- `ZMQ_CONFLATE` has an effect only on DEALER, PULL, PUSH, PUB and SUB, as in
  libzmq, and on the draft types RADIO, DISH, SCATTER and GATHER. An XSUB
  with the option kept only the latest message. For a PAIR, REQ, REP,
  ROUTER or STREAM, the first `zmq_bind` or `zmq_connect` aborted the process.
- With ZAP, a message that a peer sends right before its connection ends is no
  longer lost in a narrow race.
- `ZMQ_CONFLATE` works on a `ZMQ_PUB`, as in libzmq: a slow subscriber gets the
  last message that matches its subscriptions. The option had no effect there,
  so the subscriber ended on an old message once its queue was full.
- `ZMQ_CONFLATE` on a receiver keeps only the last message of each peer, as in
  libzmq, also when messages come one by one, over inproc, or from peers that
  ZAP let in. The receiver got all of them, up to its HWM, except for some that
  arrived together. Of those, it could lose the last message of a peer.
- `zmq_send` of a subscription on a `ZMQ_XSUB` heeds `ZMQ_DONTWAIT` and
  `ZMQ_SNDTIMEO`. Over inproc it waited for ever behind a few thousand
  subscriptions that the XPUB had not received. Now it goes on until the XPUB is
  a whole `ZMQ_SNDHWM` of them behind. Then it waits like any send, and `EAGAIN`
  means that nothing has changed. After that, the socket reports `ZMQ_POLLOUT`
  only once there is room. The same goes, with `ZMQ_SNDTIMEO`, for
  `zmq_join`, `zmq_leave`, and `ZMQ_SUBSCRIBE` and `ZMQ_UNSUBSCRIBE` on a
  `ZMQ_SUB`.
- A `ZMQ_DISH` with a `ZMQ_ZAP_DOMAIN` receives datagrams over `udp://`. It got
  none of them.
- Messages over `shm://` still arrive when the process that sent them is killed
  or exits without closing its sockets.
- Calls from a task of the application's own Tokio runtime always return. After
  128 calls such as `zmq_setsockopt` or `zmq_connect` in one task, the next one
  hung. On Windows, a `zmq_send` that had to wait aborted the process.
- On Windows, `zmq_errno` returns the numbers of `<errno.h>`, as libzmq does. For
  `ENOTSUP`, `ENOTSOCK`, `EMSGSIZE` and others it returned the replacements that
  `zmq.h` has for systems without them, and for failed calls of the system the
  number of Windows, such as 10048 for `EADDRINUSE`. A program that compared with
  these names never found them.
- On Windows, `zmq_ctx_term` returns once every `ipc://` peer has read everything.
  It took the whole `ZMQ_LINGER` time, or 10 seconds with unlimited linger, unless
  the peer closed too: a named pipe did not tell the peer that no more would come.
- A socket may be passed on to another thread in debug builds, too. They aborted
  the process when a second thread used a socket, although libzmq allows it, and
  release builds do as well.
- Exit handlers can use and close sockets, as with libzmq. `exit()` destroys
  thread-local storage before it runs them, and the first bind, connect, close or
  blocking call after that aborted the process. The destructors of pthread keys
  had the same problem.
- A `ZMQ_CURVE_SERVER` without `ZMQ_ZAP_DOMAIN` asks the bound ZAP handler, as
  in libzmq. It asked nobody, so an allowlist of client keys let every client
  in. A `ZMQ_PLAIN_SERVER` without a domain asks it too; `zmq_bind` failed with
  `EINVAL`.
- `ZMQ_SUBSCRIBE`, `zmq_join` and their counterparts no longer fix the options
  of a socket. Those set between them and the first `zmq_connect` or `zmq_bind`
  apply, as in libzmq. `ZMQ_CONFLATE` or the HWMs had no effect there, and CURVE,
  PLAIN and ZAP options failed with `EBUSY`.
- `zmq_socket_monitor` with a null address stops the monitor and publishes
  `ZMQ_EVENT_MONITOR_STOPPED`, and a second call replaces the first monitor, as
  in libzmq. The old monitor went on until the socket was closed.
- `zmq_socket_monitor` no longer fixes the options of the socket. Those set after
  it and before the first `zmq_connect` or `zmq_bind` apply, as in libzmq.
- `zmq_getsockopt` fails with `ETERM` after `zmq_ctx_shutdown` or
  `zmq_ctx_term`, as in libzmq. `ZMQ_EVENTS` read as 0 while `ZMQ_FD` stayed
  readable, so an event loop used a whole core and never closed its socket, and
  `zmq_ctx_term` waited for ever.
- `ZMQ_FD` is no longer readable for nothing, so that an event loop used a whole
  core. It stayed readable on a ZAP handler after its first request, on a
  receiver that took a message before the sender had signaled it (until the next
  message), and on a sender that got `EAGAIN` again without a read of
  `ZMQ_EVENTS`.
- `zmq_recv` on a `ZMQ_REQ` without an open request fails with `EFSM`, and on a
  `ZMQ_PUSH`, `ZMQ_PUB`, `ZMQ_RADIO` or `ZMQ_SCATTER` with `ENOTSUP`, as in
  libzmq. A blocking call waited for ever, a nonblocking one said `EAGAIN`. A
  second reply to a request no longer makes `zmq_poll` report `ZMQ_POLLIN`.
- `ZMQ_REQ_RELAXED` and `ZMQ_REQ_CORRELATE` work, as in libzmq. They were stored
  and read back, but a second `zmq_send` before the reply failed with `EFSM`,
  and a late reply to an earlier request counted as the reply to the next one.
- A `ZMQ_ROUTER` that sends a routing ID without `ZMQ_SNDMORE` sends nothing, as
  in libzmq. The peer got an empty message.
- These errors have the errno of libzmq: `EADDRINUSE` for an inproc name in use,
  `ENOENT` for `zmq_unbind` and `zmq_disconnect` of an unknown endpoint,
  `EPROTONOSUPPORT` for an unknown transport, `ENOTSUP` for `zmq_send` on a
  socket that only receives. A `ZMQ_REP` without a request refuses already the
  first frame of a reply.
- `zmq_msg_gets` returns the IP address of the peer as `Peer-Address` on sockets
  with ZAP, as in libzmq. It returned an empty string.
- Generated routing IDs have five bytes, as in libzmq, on `ZMQ_STREAM` and
  `ZMQ_ROUTER`. They had nine, so a program with room for five got a cut one and
  reached nobody. They also start at a random number: a late reply no longer
  reaches another client after a broker has started again.
- `ZMQ_ROUTING_ID` takes every identity of at most 255 bytes. One of nine bytes
  with a leading zero byte failed with `EINVAL`.
- `zmq_setsockopt` fails with `EINVAL` where libzmq does: for values out of range
  or of the wrong size, read-only options, and options of another socket type.
  It returned 0 and ignored them, or took a timeout of -2 as no timeout.
  `ZMQ_SUBSCRIBE` on such a socket failed with `EPROTONOSUPPORT`.
- The `ZMQ_GSSAPI_*` options and `ZMQ_SOCKS_PROXY` fail with `EINVAL`. OMQ has
  neither, and accepted them: a program that asked for this security ran
  without any, and one that asked for a proxy connected directly.
- Messages of 2 GiB and more can be sent and received. A send failed with
  `EMSGSIZE`, and so did a receive, which lost the message. As in libzmq, the
  calls return `INT_MAX` for them; `zmq_msg_size` has the length.
- The ZAP handler gets the IP address of the peer when the CURVE or PLAIN server
  is the side that connects. The address was empty, so a handler that checks it
  refused every client.
- `zmq_proxy` and `zmq_proxy_steerable` send every message to the capture
  socket. They dropped the copy while a `ZMQ_PUSH`, `ZMQ_DEALER` or `ZMQ_PAIR`
  had no peer yet or had reached `ZMQ_SNDHWM`. As in libzmq, the proxy now waits.
- `zmq_timers_timeout` rounds up, so a timer is due when it returns 0. It
  returned 0 up to a millisecond early: `zmq_timers_execute` then ran nothing,
  and a program that waits with this timeout used a whole core for that time.
- `zmq_timers_execute` runs the callbacks of several due timers in the order of
  their deadlines, as in libzmq, not in the order in which they were added.
- `zmq_poll` without an item that can become ready, such as `zmq_poll(NULL, 0,
  -1)`, blocks until a signal with a negative timeout, as documented. It
  returned 0 at once, so a loop around it used a whole core. A signal and the
  shutdown of a socket's context end such a poll with any timeout.
- `zmq_poll` and the poller report `ZMQ_POLLPRI` on file descriptors. An item
  that asked for urgent data, such as a GPIO interrupt, never became ready.
- `zmq_poller_wait` returns 0 when it has an event, as documented. It returned
  1. On failure it blanks the event, and `zmq_poller_wait_all` blanks the
  entries that it does not fill, so that no event of an earlier wait is left.
- `zmq_poller_wait` and `zmq_poller_wait_all` with nothing to wait for take the
  whole timeout before they fail with `EAGAIN`, and fail with `EFAULT` when the
  timeout is negative, as documented. They failed with `EAGAIN` at once, so a
  loop around them used a whole core until the first socket was added.
- `zmq_poller_add` and `zmq_poller_modify`, also for file descriptors, fail with
  `EINVAL` for unknown event flags, and with `ENOTSOCK` for a pointer that is no
  socket. They accepted both, and the next wait failed or never returned.
  `zmq_poller_modify_fd` and `zmq_poller_remove_fd` fail with `EBADF` for -1.
- `zmq_errno` returns 0 after a program has set `errno` to 0. It returned the
  error of an earlier call, so code that resets `errno` and then looks at
  `zmq_errno` alone saw a failure in a call that had succeeded.
- `zmq_ctx_get` reads 65535 for `ZMQ_SOCKET_LIMIT`, the largest number that
  `ZMQ_MAX_SOCKETS` takes, and `INT_MAX` for `ZMQ_MAX_MSGSZ` by default. It read
  the current `ZMQ_MAX_SOCKETS`, so a program that raises its limit to
  `ZMQ_SOCKET_LIMIT` stayed at 1023 sockets, and -1, which means an error.
- `zmq_ctx_set` refuses negative values, and 0 for `ZMQ_MAX_SOCKETS`, with
  `EINVAL`. It stored them: a program could open no socket after the latter.
  `zmq_init` returns null for a negative number of IO threads.
- `zmq_has` returns 1 for `WS`, `WSS` and `draft`, as libzmq spells them. Those
  transports and the draft functions were there, but a program that asks first
  did not use them.
- `zmq_msg_send` fails with `ETERM` after `zmq_ctx_shutdown` or `zmq_ctx_term`,
  as `zmq_send` does. It went on to succeed, so a thread that only sends never
  closed its socket, and `zmq_ctx_term` waited for ever.
- Sends and receives on a null socket fail with `ENOTSOCK`, as documented, not
  with `EFAULT`.
- `zmq_msg_more` still works after `zmq_msg_close`, as documented. It returned 0
  there, so a loop that closes each part before it asks took the rest of a
  multipart message for new messages.
- `zmq_msg_set_routing_id` refuses the routing ID 0 with `EINVAL`, as in libzmq.
- `zmq_z85_decode` refuses an empty string with `EINVAL`, as in libzmq. It
  reported success and wrote nothing, so a missing CURVE key went unnoticed.
- `zmq_strerror` has the text of libzmq for `EHOSTUNREACH`, which a mandatory
  ROUTER reports, and for `EMTHREAD`.
- A blocking send of a STREAM identity frame returns `EINTR` when a signal
  handler interrupts it, like every other blocking send.
- A `ZMQ_ROUTER` with `ZMQ_ROUTER_MANDATORY` refuses the routing ID itself with
  `EHOSTUNREACH` or `EAGAIN`, as in libzmq. It took the ID and failed at the last
  frame, so programs that check only the first one lost the error.
- `zmq_ctx_term` returns `EINTR` when a signal handler interrupts it, as
  documented for libzmq. It went on waiting, so a program that catches Ctrl-C
  could not leave while a message had no peer to go to.
- `zmq_ctx_set` takes `ZMQ_IO_THREADS` and `ZMQ_THREAD_NAME_PREFIX` also once
  there are sockets, without effect, as in libzmq. It failed with `EINVAL`.
- `zmq_proxy_steerable` answers `STATISTICS` with the message and byte counts of
  both sides, as in libzmq. It sent nothing, so a program that asked waited for
  ever.
- `zmq_socket` takes the same time however many sockets are open. It slowed down
  with each one, which was felt from about 10,000 sockets on.
- A forked child can close the sockets and the context of its parent, as in
  libzmq. `zmq_ctx_term` waited there for ever. So did calls on the parent's
  sockets, such as `zmq_unbind` or a blocking `zmq_recv`, which now fail with
  `ETERM`. `zmq_bind` or `zmq_connect` on one not used before aborted the child.
- Two inproc sockets are connected when `zmq_connect` and `zmq_bind` have both
  returned, in either order, as in libzmq. The connection came up a little later,
  or after the reconnect delay when the bind came second. A `zmq_send` with
  `ZMQ_DONTWAIT` right after failed with `EAGAIN`, a PUB or ROUTER sent its first
  messages to nobody, and with `ZMQ_RECONNECT_IVL` -1 no connection came at all.
- `zmq_ctx_term` no longer waits for ever when a closed socket with unlimited linger
  still has messages for an inproc name that nobody has bound, or whose socket
  has closed. They are dropped, as in libzmq.
- With `ZMQ_IMMEDIATE` 1, a socket with several endpoints sends only to those that
  are connected, as in libzmq. As soon as one was, messages also went in turn to
  the others, where they waited, for ever if the endpoint never came up. The
  option now also works on `ZMQ_PAIR` and `ZMQ_CHANNEL`, and no longer keeps an
  inproc socket from sending before the bind.
- `zmq_socket_monitor` accepts only `inproc://` addresses. Any other transport
  fails with `EPROTONOSUPPORT`, as in libzmq. It published the events there. An
  event mask with more than 16 bits fails with `EINVAL`.
- `zmq_bind` and `zmq_connect` fail with `ENAMETOOLONG` for an `ipc://` path that
  no Unix socket address can hold, as in libzmq. `zmq_bind` failed with `EIO`.
  `zmq_connect` returned 0, and the socket never connected.
- `ZMQ_HEARTBEAT_TTL` is cut to tenths of a second and refuses values above
  6553599 with `EINVAL`, as documented by libzmq. Such a value was accepted, and
  `zmq_bind` or `zmq_connect` then failed.
- Monitor events have the order and values of libzmq. `ZMQ_EVENT_DISCONNECTED`
  follows a failed handshake, so programs that count connections no longer have
  too many. A client that the server refused gets
  `ZMQ_EVENT_HANDSHAKE_FAILED_AUTH` with the status, and a timeout or a closed
  connection is `ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL` with the errno; all were
  `ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL` with the value 0. A failed dial is
  `ZMQ_EVENT_CONNECT_DELAYED`, `ZMQ_EVENT_CLOSED` and `ZMQ_EVENT_CONNECT_RETRIED`,
  a lost connection only the last. A connection that the socket itself ends is
  not reported as disconnected.
- A ZAP reply keeps its status when a user ID comes with a status other than 200,
  or when the user ID or the status text is not ASCII, as in libzmq. Such a reply
  counted as status 500: a client stopped trying after a 300, and one with such a
  user ID was refused.
- A PUB, XPUB, XSUB, ROUTER, STREAM, SERVER, RADIO or PEER socket is writable
  before its first `zmq_bind` or `zmq_connect`, as in libzmq. It reported no
  `ZMQ_POLLOUT` although it took messages, so an event loop that waits for that
  before it sends hung.
- `zmq_close` frees the endpoints of a socket before it returns, so another one
  can bind them at once. While output lingered, `zmq_bind` failed there with
  `EADDRINUSE`, for ever if a peer took nothing. Without output this could still
  happen for a moment.
- `zmq_bind` gives `ipc://*` a path of its own in the directory for temporary
  files, as libzmq does, and `ZMQ_LAST_ENDPOINT` tells it. Other users cannot
  connect to it. It bound a file with the name `*` in the working directory, so
  only one socket could do that.
- `ZMQ_SNDBUF` and `ZMQ_RCVBUF` read back as -1 while they are not set, as in
  libzmq, not 0.
- A client tries again while the ZAP handler of the server is not bound yet, is
  gone, does not answer or answers rubbish, as with libzmq. The server refused
  it with status 500, and then the client gave up for ever: it never connected
  if the handler started a moment later, and `zmq_send` could block for good.
- `zmq_connect` to a `tcp://` host name that does not resolve yet returns 0 and
  keeps trying, as in libzmq. It failed with `EIO`, so a program could not start
  before the host of its peer. Where the name has to resolve at once, the error
  is `EINVAL` (`zmq_connect` over WS or UDP) or `ENODEV` (`zmq_bind`). With the
  new option `OMQ_CONNECT_RESOLVE`, `zmq_connect` still reports a failed lookup.
- Host names may hold underscores, as names of containers and services do.
  `tcp://my_service:5555` was an invalid endpoint.
- A peer that leaves in the middle of a message no longer fails the last frame of
  a `ZMQ_STREAM` or a mandatory `ZMQ_ROUTER` with `EHOSTUNREACH`. As in libzmq,
  only the routing ID reports a missing peer; the rest is dropped.
- A `ZMQ_SERVER` refuses a message without a routing ID with `EHOSTUNREACH`, as
  in libzmq, not with `EPROTONOSUPPORT`.

## [0.19.0] - 2026-12-24

### Breaking

- Report local authentication rejections as `ZMQ_EVENT_HANDSHAKE_FAILED_AUTH` with the status code. Update monitors that previously handled only generic handshake failures.

### Added

- Monitors report `ZMQ_EVENT_CLOSED`, `ZMQ_EVENT_BIND_FAILED` and
  `ZMQ_EVENT_ACCEPT_FAILED` with the errno, and `ZMQ_EVENT_CONNECT_RETRIED` with
  the retry delay in milliseconds.

### Changed

- Require `omq-tokio` 0.45.0.
- Honor `ZMQ_PROBE_ROUTER`, including on compressed and shared-memory transports.
- Honor `ZMQ_ROUTER_HANDOVER`. Zero rejects duplicate identities. Positive values and the default allow handover only for the same principal.
- Honor the handshake failure flag in `ZMQ_RECONNECT_STOP` and report terminal stops.
- The build no longer includes `aws-lc` and needs no CMake.
- ZAP sockets now apply `ZMQ_RCVHWM` per peer, so total buffering grows with peer count. Receive rotates across peers instead of global arrival order. Metadata-capable inproc peers can deliver directly. Inproc still rejects authentication mechanisms.

### Fixed

- An inproc pipe holds `ZMQ_SNDHWM` plus `ZMQ_RCVHWM` messages, as in libzmq,
  rounded up to a power of two. It ignored the sender's HWM, so a sender with
  HWM 100 got `EAGAIN` after 16 messages to a receiver with HWM 1.
- A `ZMQ_PAIR` or `ZMQ_CHANNEL` socket with one `zmq_connect` queues messages
  from then on and keeps its queue when the connection ends, as in libzmq.
  Before, `zmq_send` returned `EAGAIN` without a peer, and a reconnect lost
  the queue.
- `ZMQ_RCVHWM` below 16 bounds the receive queue. The C sockets still held at
  least 16 messages.
- `ZMQ_FD` stays readable when a message arrives on a new peer's receive ring
  while the application drains the previous one.
- A monitor that falls behind keeps reporting later events. It stopped.

## [0.18.0] - 2026-12-13

### Changed

- Require `omq-tokio` 0.44.0.

## [0.17.1] - 2026-12-13

### Changed

- Require `omq-tokio` 0.43.1.

## [0.17.0] - 2026-12-12

### Changed

- Require `omq-tokio` 0.43.0.

### Fixed

- `ZMQ_BACKLOG` sets the listen backlog. It was stored but not applied.
  It defaults to 1024 and rejects negative values.
- `ZMQ_RCVHWM` below 16 bounds the receive queue.

## [0.16.4] - 2026-12-12

### Changed

- MSRV is Rust 1.92.
- Require `omq-tokio` 0.42.4: PUB, XPUB and RADIO with CURVE drop for a
  subscriber only once it is `ZMQ_SNDHWM` messages behind.

## [0.16.3] - 2026-12-11

### Changed

- Require `omq-tokio` 0.42.3: connection drivers stop taking turns while
  many tasks woken from other threads wait on their IO thread.

## [0.16.2] - 2026-12-11

### Changed

- Require `omq-tokio` 0.42.2: CURVE checks MESSAGE nonces against the
  handshake, connection drivers on one IO thread take turns, and PEER
  receives publish once per driver batch.

## [0.16.1] - 2026-12-08

### Changed

- Require `omq-tokio` 0.42.1, with faster PEER sends and receives.

## [0.16.0] - 2026-12-04

### Changed

- Require `omq-tokio` 0.42.0.
- `ZMQ_XPUB_VERBOSE` applies, and `ZMQ_XPUB_VERBOSER` is supported. As in
  libzmq, XPUB reports a prefix's first subscribe and last cancel among
  its peers without them.
- With `ZMQ_TCP_KEEPALIVE` 1, unset `ZMQ_TCP_KEEPALIVE_IDLE`, `_INTVL` and
  `_CNT` keep the OS defaults, as in libzmq, instead of 60 s, 10 s and 6.

## [0.15.0] - 2026-12-03

### Changed

- Require `omq-tokio` 0.41.0. `zstd+tcp://` parts above 2^30 - 1 bytes go
  out as several Zstandard frames, which 0.14 peers cannot decode.

## [0.14.3] - 2026-12-03

### Changed

- Require `omq-tokio` 0.40.3, which requires lz4rip 0.12.14 and zrip 0.8.33.

## [0.14.2] - 2026-12-02

### Changed

- Require `omq-tokio` 0.40.2, which requires lz4rip 0.12.12 and zrip 0.8.32.
- Require `windows` 0.101 on Windows.

## [0.14.1] - 2026-11-29

### Changed

- Require `omq-tokio` 0.40.1, which requires zrip 0.8.31.

## [0.14.0] - 2026-11-28

### Changed

- Require `omq-tokio` 0.40.0, which requires lz4rip 0.12.10 and zrip
  0.8.30. A socket's connections share one pool of large-body receive
  buffers, and large CURVE messages decrypt in place, which holds tcp
  throughput at 910-1000 MB/s from 256 KiB to 8 MiB instead of about
  510 MB/s at 8 MiB.
- With `ZMQ_HEARTBEAT_TIMEOUT` unset, a connection closes after three
  `ZMQ_HEARTBEAT_IVL`s of silence that follow an unanswered PING. libzmq
  waits one interval, which drops live peers whose PONG waits behind their
  own output.

## [0.13.2] - 2026-11-25

### Changed

- Require `omq-tokio` 0.39.2. `ZMQ_PUB`, `ZMQ_XPUB`, and `ZMQ_RADIO` drop for
  a peer only at `ZMQ_SNDHWM` messages, as in libzmq, instead of once 512 KiB
  was queued for it.

## [0.13.1] - 2026-11-25

### Changed

- Require `omq-tokio` 0.39.1, which requires zrip 0.8.27. Zstd level -7
  compresses better and encodes slower. A zstd dictionary whose repeat
  offsets exceed its content is rejected, as C zstd does.

## [0.13.0] - 2026-11-24

### Changed

- Require `omq-tokio` 0.39.0, which requires zrip 0.8.25. Adaptive
  `zstd+tcp://` levels follow the sender's input rate and fall back to level
  -4 when it carries more, so senders that wait on replies deliver more.

## [0.12.3] - 2026-11-23

### Changed

- `zmq_msg_data` returns received frames from 128 KiB through 8 MiB in place
  instead of copying them, since they now arrive in storage the message owns
  alone. Receivers that read frames through `zmq_msg_data` save one copy per
  frame.

### Fixed

- `ZMQ_SNDHWM` and `ZMQ_RCVHWM` accept 0, which libzmq reads as no limit, and
  read it back. It sets the largest bound, 1,048,576 messages. Queues grow with
  the backlog, so the bound reserves no memory.

## [0.12.2] - 2026-11-23

### Fixed

- `ZMQ_ROUTING_ID` accepts identities that start with a zero byte, as
  libzmq does, except the 9-byte form OMQ generates.

## [0.12.1] - 2026-11-22

### Changed

- Receive rings start at 1024 slots and grow toward `ZMQ_RCVHWM` as a
  backlog builds, and keep their peak size. Requires yring 0.3.22.

### Fixed

- Accept unbracketed IPv6 hosts in `tcp://` endpoints, such as `tcp://::1:5555`,
  like libzmq. The port follows the last colon.

## [0.12.0] - 2026-11-21

### Changed

- Require `omq-tokio` 0.38.0, which requires zrip 0.8.24. Zstd compression
  with a dictionary no longer panics or writes a frame the peer cannot
  decode, and level -7 and decoding are faster.

## [0.11.4] - 2026-11-19

### Fixed

- An `shm://` sender closes a disconnected connection's lease table,
  eventfds, and peer pidfd once its leases complete. Before, every
  reconnect could leave four descriptors open.

### Changed

- Require `omq-tokio` 0.37.1, which requires zrip 0.8.18 (faster Zstd
  encoding and decoding) and lz4rip 0.12.3 (same LZ4 output on every target).

## [0.11.3] - 2026-11-17

### Fixed

- Inproc `zmq_connect` to a bound endpoint and `ZMQ_SUBSCRIBE`,
  `ZMQ_UNSUBSCRIBE`, `zmq_join` and `zmq_leave` take effect before the
  publisher's next send, as in libzmq. Before, that send could miss them.
- A forked child can create a context and use it. On macOS it crashed
  (SIGTRAP) in its first blocking call if the parent had made one, and on
  every platform its first DNS lookup could hang.

### Changed

- Require omq-tokio 0.37.0, which requires rustls 0.23.46 (RUSTSEC-2026-0285,
  -0346, -0348 and -0349) and salsabox 0.1.1.

## [0.11.2] - 2026-11-16

### Fixed

- Builds on Windows again. 0.11.1 did not compile there.

## [0.11.1] - 2026-11-16

### Added

- `omq_socket_set_ready_callback()`: the push form of `ZMQ_FD`. Registering
  and each `ZMQ_EVENTS` read arm the callback; it then runs once, on any
  thread, when `ZMQ_FD` would be signaled. No call runs or follows once a
  clearing call or `zmq_close()` returns.
- `omq_recv_into()`: `zmq_recv()` without truncation. A frame that fits is
  copied into the caller buffer; a larger one goes whole into an overflow
  `zmq_msg_t`. `omq_frame_info_t` reports the more flag, SERVER routing ID,
  and DISH group.
- `recv_frame_with()`, for Rust bindings that link this crate: receives one
  frame like `zmq_msg_recv()` and lends it to a closure with its more flag,
  without a `zmq_msg_t`.
- GitHub releases carry prebuilt `libomq_zmq` for x86_64 and aarch64 Linux
  (glibc 2.28 or later), x86_64 and aarch64 macOS, and x86_64 Windows, with
  `zmq.h` and `SHA256SUMS`.

### Changed

- Receives return queue slots to the sender in batches, at libzmq's
  low-water mark, so a sender blocked on a full queue wakes once per batch.
  `zmq_msg_recv()` shares the storage of large frames instead of copying
  them; `zmq_msg_send()` copies the payload only for RADIO and SERVER.

### Fixed

- Builds on Windows with `-D warnings` again. A Unix-only `ZMQ_FD` helper
  was compiled there unused.

## [0.11.0] - 2026-11-14

### Added

- `OMQ_MAX_MESSAGE_PARTS` (1020) and `OMQ_MAX_PEER_SUBSCRIPTIONS` (1021):
  `int` socket options for the two limits that were fixed before. The
  defaults stay 65,536 parts and 1,048,576 prefixes or groups; -1 removes
  a limit. Set them before the first bind or connect; later they fail
  with `EBUSY`.

### Changed

- PLAIN, CURVE, ZAP and WSS trust options fail with `EBUSY` once the
  socket has started: after its first bind, connect, `ZMQ_SUBSCRIBE`,
  `zmq_join` or `zmq_socket_monitor`. Before, they returned 0 and did not
  apply, so a SUB that subscribed before setting its CURVE keys ran
  without encryption.
- On Unix, `ENOTSUP`, `EPROTONOSUPPORT`, `ENOBUFS`, `ENETDOWN`,
  `EADDRINUSE`, `EADDRNOTAVAIL`, `ECONNREFUSED`, `EINPROGRESS`,
  `ENOTSOCK` and `EMSGSIZE` are reported with their system values, which
  is what `zmq.h` resolves these names to there. Before, the library
  returned the HAUSNUMERO fallbacks, so `zmq_errno() == ENOTSOCK` never
  matched in C.
- A blocking `zmq_recv` or `zmq_msg_recv` returns `EINTR` when a signal
  handler interrupts it and no message arrived, as libzmq does. Before, it
  kept waiting, so a handler for Ctrl-C could not end the receive. Unix
  only; blocking sends are unchanged.
- A received message may have at most 65,536 parts. A peer that sends more
  is disconnected. libzmq has no such limit and no option for one.
- One peer holds at most 1,048,576 distinct subscription prefixes or
  groups. A subscription or join over that is ignored. libzmq has no such
  limit and no option for one.
- `zmq_bind` on an `ipc://` path with a live listener fails with
  `EADDRINUSE`, and it does not delete a file that is no socket. libzmq
  unlinks the path in both cases.
- A blocking `zmq_send` or `zmq_msg_send` returns `EINTR` when a signal
  handler interrupts it before the socket accepted the message, as libzmq
  does. The message is not queued, and frames staged with `ZMQ_SNDMORE`
  stay staged, so the caller retries the same call. Before, the send
  kept waiting. Unix only.

### Fixed

- A CURVE server keeps a `ZMQ_CURVE_SECRETKEY` set before
  `ZMQ_CURVE_SERVER`, the order czmq uses. Before, the role change reset
  the key to zeros and no client could connect. Setting
  `ZMQ_CURVE_PUBLICKEY` on a server no longer turns it into a client.
- A failed call sets the C `errno` on Linux, Android, macOS, iOS and
  FreeBSD, as libzmq does. Before, only `zmq_errno()` reported the
  error, so C code testing `errno == EAGAIN` or `errno == ETERM` saw a
  stale value.
- ZAP authentication works over `ipc://`. The handler gets an empty
  address frame for a peer without an IP address, as in libzmq. Before,
  no request was sent and every IPC peer was denied.
- A multipart send whose final frame returns `EAGAIN` because the peer
  left can be restarted from its first frame. Before, the frames staged
  by the failed attempt stayed in front, and the peer got them twice.
- `zmq_poll` and `zmq_poller_wait` report a ready descriptor item with a
  zero timeout, and in the same call that reports a ready socket. Before,
  a descriptor was only checked once no socket was ready, so an always
  writable socket hid it for good. Unix only.
- `zmq_poller_*` and `zmq_timers_*` return `EFAULT` for a handle of
  another type or a destroyed handle, as libzmq does. Before, they read
  the memory as a poller or timer set.
- `zmq_msg_close` calls the free function of a `zmq_msg_init_data` message
  with a null buffer, so its hint is released.
- `zmq_z85_decode` returns `EINVAL` for text that is not UTF-8. Before, it
  returned success without writing anything.
- `ZMQ_SNDHWM` and `ZMQ_RCVHWM` read 1000 on a socket that never set
  them, the value that applies. Before, they read 0.
- Socket notification descriptors, `ZMQ_FD` among them, are close-on-exec.
- A `zmq_poll` timeout beyond the range of `poll()` no longer wraps to a
  short wait that spins until the deadline.
- `zmq_send`, `zmq_recv`, `zmq_msg_send` and `zmq_msg_recv` on a socket
  that has not bound or connected yet behave as on a socket without peers:
  `EAGAIN` or a wait for round-robin and receive calls, a drop for PUB.
  Before, they failed with `ETERM`, which callers read as a terminated
  context. The first such call now fixes the options that bind and
  connect fix.
- `ZMQ_FD` of a ZAP-authenticated socket is no longer readable once its
  queue is empty. Before, it stayed readable after the first message, so
  an event loop on the descriptor spun at full CPU.
- `ZMQ_FD` turns readable when a socket that could not send can send
  again, as in libzmq. The wake is armed when a send returns `EAGAIN` or
  `ZMQ_EVENTS` reports no `ZMQ_POLLOUT`, and reading `ZMQ_EVENTS` consumes
  it. Before, the descriptor followed incoming messages only, so an event
  loop that waited on it to send, for example on a PUSH socket, never woke.
- `zmq_poll` blocked when its context shuts down fails with `ETERM`, as in
  libzmq. Before, it reported `ZMQ_POLLIN` for a socket with nothing to
  receive.
- `zmq_poll` with a zero timeout reports `ZMQ_POLLIN` for a ZAP handler
  socket with a pending request. Before, it saw the request only after a
  wait.
- `zmq_bind` of a DISH socket on a multicast `udp://` address joins that
  group on the default interface. Before, the socket received nothing.
  The libzmq form with an interface, `udp://interface;group:port`, is not
  supported.
- `zmq_close` after `zmq_ctx_shutdown`, or while `zmq_ctx_term` waits,
  honors `ZMQ_LINGER`: queued messages are still sent and term waits for
  them, as in libzmq. Before, such a close dropped the queue.
- `zmq_msg_group` returns the group of a message received on a DISH
  socket. Before, `zmq_msg_recv` dropped it and the group was always
  empty.
- `zmq_msg_set_group` accepts a group of up to `ZMQ_GROUP_MAX_LENGTH`
  (255) bytes. Before, it failed with `EINVAL` above 11 bytes.
- `ZMQ_CURVE_PUBLICKEY` read on a CURVE server returns the public key
  that the server presents, derived from its secret key. Before, it
  returned zeros.

## [0.10.1] - 2026-11-12

### Changed

- Require `omq-tokio` 0.35.1. A connection driver with steady output pauses
  every 16 KiB, so timers and QUIC tasks on its IO thread run on time.

## [0.10.0] - 2026-11-09

### Changed

- Require `omq-tokio` 0.35.0.

### Fixed

- On Windows, `zmq_socket` fails with `EMFILE` when it cannot create its
  wakeup events. Before, it returned a socket whose blocking receives spun
  and whose `zmq_poll` entries never fired.

## [0.9.2] - 2026-11-04

### Changed

- Require `omq-tokio` 0.34.3, which drops a silent peer once its announced
  PING TTL passes while our PING waits behind unsent output.
- Require `yring` 0.3.21.

## [0.9.1] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.2. Single-peer receives no longer allocate when a
  message arrives mid-receive.

## [0.9.0] - 2026-11-03

### Changed

- Bundle `omq-tokio` 0.34.0.

## [0.8.0] - 2026-10-29

### Added

- `webtransport` feature: `OMQ_QUIC_ALLOWED_ORIGINS` (1017) and
  `OMQ_QUIC_WEBTRANSPORT_PATH` (1019) configure WebTransport on `quic://`
  listeners. `zmq_has("webtransport")` reports it.

### Changed

- Bundle `omq-tokio` 0.33.0.

## [0.7.0] - 2026-10-24

### Added

- `zmq_disconnect_peer` closes one SERVER peer by routing id. Unknown ids
  fail with `EHOSTUNREACH`. PEER sockets still return `ENOTSUP`.

### Changed

- `OMQ_COMPRESSION_LEVEL` accepts -7..=4. zrip dropped level -8, which now
  fails with `EINVAL`.
- Bundle `omq-tokio` 0.32.0.

## [0.6.0] - 2026-10-22

### Changed

- `zmq_curve_public` and CURVE server setup derive public keys through
  `CurveSecretKey::derive_public`. `crypto_box` is no longer a dependency.
- Bundle `omq-tokio` 0.31.0.

## [0.5.27] - 2026-10-22

### Fixed

- WSS connections no longer stall with the end of a burst buffered in TLS.
- Bundle `omq-tokio` 0.30.1.

## [0.5.26] - 2026-10-20

### Added

- `ZMQ_TCP_MAXRT` sets the TCP user timeout instead of being ignored.

### Fixed

- Context and socket handles carry libzmq's tags, so passing the wrong handle
  type fails with `ENOTSOCK` or `EFAULT` instead of corrupting memory.
- `zmq_ctx_term` frees the context handle only after it completes and waits
  for lingering closes and async send callbacks.
- Blocking calls return `ETERM` when the context shuts down and fail with
  `EDEADLK` on an OMQ IO thread.
- Multipart sends stay atomic across `EAGAIN`, so retrying the final frame
  delivers the whole message.
- `zmq_timers_execute` skips timers cancelled by an earlier callback.
- Received message storage is writable on demand, and async sends complete
  when the context shuts down.
- `ZMQ_SNDHWM` and `ZMQ_RCVHWM` near `INT_MAX` no longer abort bind or
  connect.
- ZAP handlers run off the IO thread, so a slow handler no longer stalls other
  connections.
- Bundle `omq-tokio` 0.30.0 and `omq-proto` 0.34.0.

## [0.5.25] - 2026-10-16

### Added

- PEER send and receive queue byte caps are configurable socket options.

### Fixed

- STREAM routes raw data frames by connection identity and reports connects
  before transport establishment.
- Bundle `omq-tokio` 0.29.0 with corrected fan-out send readiness.

## [0.5.24] - 2026-10-15

### Fixed

- Bundle `omq-tokio` 0.28.1 and `omq-proto` 0.32.1 with REQ reply-source
  validation and rejection of REQ/REP messages without a body frame.

## [0.5.23] - 2026-10-15

### Changed

- Bundle `omq-tokio` 0.28.0 and `omq-proto` 0.32.0 with LZ4/Zstd arena
  compression for batches of small messages. Compressed peers require the
  updated transport revisions.


## [0.5.22] - 2026-10-14

### Changed

- Bundle `omq-tokio` 0.26.0, including Linux `shm://` endpoints.

### Fixed

- `zmq_poll` and `ZMQ_EVENTS` report `ZMQ_POLLOUT` only when a nonblocking
  send would be accepted, as libzmq does, and `zmq_poll` wakes when a socket
  becomes writable. It reported every socket writable, so poll-then-send
  loops spun on muted sockets.
- `zmq_proxy` waits for a muted target without polling on a 1 ms timer, and
  keeps serving the other direction and the control socket meanwhile.
- Blocking sends with `ZMQ_IMMEDIATE` and no ready peer wait for one instead of
  polling every 5 ms.

## [0.5.21] - 2026-10-07

### Fixed

- Reject identities beginning with NUL without changing the previous identity.
  Wire receives inherit ZMTP bounds, version, subscription, multipart, and
  heartbeat fixes.

- Busy direct receive queues no longer starve queued fallback messages.
- A fallback peer disconnect no longer replaces a live direct receive ring.
  Pending replacement rings survive churn, and polling/`ZMQ_EVENTS` adopt
  replacement consumers before reporting readiness.
- REP replies retain the correct request route when multiple peers queue
  requests before the application replies. Peer, envelope, body, and ZAP
  properties stay associated through direct and relayed receives.
- REQ receive relays no longer unlock the send state before application
  receive. Malformed replies are discarded, empty body frames are retained,
  and incomplete multipart receives reject sends with `EFSM`.

### Changed

- Require `yring` 0.3.20 for batched release wake hints.
- Inproc REQ/REP uses the C receive sink directly when available, avoiding
  receive relay scheduling on the single-peer path.
- Direct receive sinks signal only when yring wake hints request it;
  streaming inproc receives avoid an eventfd write for each message.
- `ZMQ_IO_THREADS` set to 0 runs one IO thread instead of a PUSH/PULL-only
  mode. Every socket type and transport works on such a context; `zmq_bind`
  and `zmq_connect` no longer return `ENOTSUP` for it.
- Inproc PUSH/PULL uses the bundled `omq-tokio` inproc rings. The separate
  byte ring (`inproc_bypass`) is removed.

## [0.5.20] - 2026-09-27

### Changed

- Bundle `omq-tokio` 0.24.0 with PEER fanring receives, batched receive
  credits, and signaling/shutdown wake fixes. The C API is unchanged.
- Require published `yring` 0.3.18 instead of a sibling checkout.

## [0.5.19] - 2026-09-19

### Changed

- Update the queue runtime used by the bundled tokio backend.

## [0.5.18] - 2026-09-08

### Changed

- *(deps)* Bump `omq-tokio` to 0.22.2 and `yring` to 0.3.16.

## [0.5.17] - 2026-09-05

### Changed

- *(deps)* Bump `omq-tokio` to 0.22.1 and `yring` to 0.3.15.

## [0.5.16] - 2026-09-04

### Added

- RFC 27 ZAP authentication over `inproc://zeromq.zap.01` for NULL, PLAIN,
  and CURVE using REP or ROUTER handlers.
- `omq_socket_set_plain_server_credentials()` for high-level bindings that
  need one fixed PLAIN credential pair.
- C options for on-mute policy, compression, and workload profile selection.

### Changed

- `ZMQ_PLAIN_SERVER` enables the mechanism and delegates policy to ZAP; it
  fails closed when no ZAP handler is available.
- REQ/REP sockets use the latency workload profile by default.
- *(deps)* Bump `omq-tokio` to 0.22.0 and `omq-proto` to 0.27.0.

### Fixed

- Reject mismatched CURVE public and secret keys.
- Drain stale receive notifier state after wakeups.

## [0.5.15] - 2026-08-23

### Added

- Native asynchronous send, cancellation, and task-release extensions used by
  managed bindings.
- `omq_socket_allow_thread_migration()` for bindings that serialize socket
  access while managed tasks move between OS threads.
- SERVER routing metadata through `zmq_msg_routing_id()` and
  `zmq_msg_set_routing_id()`.

### Changed

- *(deps)* Bump `omq-tokio` to 0.21.4 and `omq-proto` to 0.26.1.

## [0.5.14] - 2026-08-17

### Changed

- *(deps)* Bump `omq-tokio` to 0.21.3.

## [0.5.13] - 2026-08-16

### Added

- Wider `zmq.h` compatibility surface for modern bindings, including exported
  symbols, draft constants, message property names, poller and timer APIs, and
  `zmq_fd_t`.
- `omq_ctx_share_key()` and `omq_ctx_from_share_key()` for sharing one native
  context core inside a process.
- WSS TLS socket options: `ZMQ_WSS_TRUST_PEM`, `ZMQ_WSS_HOSTNAME`, and
  `ZMQ_WSS_TRUST_SYSTEM`.
- `OMQ_ARENA_THRESHOLD` for tuning the outbound frame arena threshold through
  the C API.
- Compatibility packaging files, C zguide examples, and cppzmq examples.
- ABI, poller, message ownership, socket option torture, cppzmq, and zguide
  compatibility tests.

### Changed

- Receive hot paths use the newer backend direct/yring paths and tighter host
  teardown.
- *(deps)* Bump `omq-tokio` to 0.21.2 and `yring` to 0.3.14.

### Fixed

- Context shutdown, inproc close, and cross-thread inproc bypass wakeups now
  wake waiters reliably.
- Poller and `zmq_poll` edge cases now match libzmq more closely, including
  empty poll sets and platform-specific fd layout.
- Deadline arithmetic now avoids overflow for long timeout values.
- Windows poll constants and ARMv7 churn tests are guarded for their target
  platforms.

## [0.5.12] - 2026-08-08

### Changed

- *(deps)* Bump `omq-tokio` to 0.21.1 and `yring` to 0.3.13.

## [0.5.11] - 2026-08-02

### Changed

- *(deps)* Bump `omq-tokio` to 0.21.0 and `yring` to 0.3.12.

## [0.5.10] - 2026-07-31

### Added

- Enable `zstd+tcp://` transport through the C API.

### Changed

- *(deps)* Bump `omq-tokio` to 0.20.3 and `yring` to 0.3.11.

## [0.5.9] - 2026-07-31

### Changed

- *(deps)* Bump `omq-tokio` to 0.20.2.

## [0.5.7] - 2026-07-27

### Fixed

- Bound no-peer `PUSH` sends now match libzmq: blocking sends wait for a
  route, while nonblocking or zero-timeout sends return `EAGAIN` instead of
  entering a native pre-ready connect pipe.
- `ZMQ_IMMEDIATE=1` now mutes connected no-peer round-robin sends until a peer
  completes handshaking, matching libzmq.
- `ZMQ_RECONNECT_IVL` now defaults to 100 ms, matching libzmq. The previous
  disabled default could remove connect-side pre-ready pipes after an initial
  `ECONNREFUSED`.

### Changed

- *(deps)* Bump `omq-tokio` to 0.20.0.

## [0.5.6] - 2026-07-23

### Fixed

- Context shutdown and socket close paths wake waiters through stateful
  signals instead of raw notifications. This closes related lost-wakeup races
  from issue #186.
- `LocalCell` now binds app-facing socket access to the first calling thread
  and panics before cross-thread mutation.
- `ZMQ_LINGER` now reports libzmq-compatible default linger forever while
  explicit `ZMQ_LINGER=0` still maps to zero-linger native close.
- XPUB/XSUB libzmq tests now use finite linger and nonblocking negative
  receives, avoiding Windows hangs.

### Changed

- *(deps)* Bump `omq-tokio` to 0.19.3 and `yring` to 0.3.10.

## [0.5.5] - 2026-07-22

### Added

- `ZMQ_MSG_T_SIZE` support through `zmq_ctx_get`.

### Changed

- `zmq_msg_t` storage now matches libzmq's 64-byte, pointer-aligned ABI on
  both 64-bit and 32-bit targets.
- Inproc bypass cursors now use 64-bit atomics so 32-bit targets do not alias
  at the 4 GiB cursor boundary.
- `zmq_proxy` and `zmq_proxy_steerable` now forward complete messages through
  libzmq-compatible queues, with capture, control, and backpressure handling.

### Fixed

- Context shutdown and inproc close races now wake waiters reliably.
- Socket close honors linger before final driver shutdown.

## [0.5.4] - 2026-07-19

### Fixed

- Duplicate endpoint connects now follow libzmq-compatible behavior through
  `omq-tokio` 0.19.1.

### Changed

- *(deps)* Bump `omq-tokio` to 0.19.1.

## [0.5.3] - 2026-07-19

### Added

- Lazy and zero-thread context support.

### Fixed

- Bounded inproc backpressure in the C API layer.
- REP broker envelopes through byte-stream ROUTER/DEALER proxies preserve
  all routing frames via `omq-tokio` 0.19.0.

### Changed

- Deny `unsafe_op_in_unsafe_fn` lint. All unsafe function bodies now
  require explicit `unsafe` blocks.
- Port to `Context` API. Force throughput workload profile to avoid
  REP latency recv sink.
- *(deps)* Bump `omq-tokio` to 0.19.0, `yring` to 0.3.8.

## [0.5.1] - 2026-07-10

### Fixed

- Skip `malloc(0)` for zero-length frames: `malloc(0)` is implementation-defined and may return NULL. Guard `malloc` + `memcpy` behind `sz > 0` in `zmq_msg_recv` and `zmq_msg_copy`.
- Crash on `recv_drain` mutex poison instead of silent hang: `stash_remaining_parts` silently swallowed a poisoned mutex, causing every subsequent `zmq_recv` to re-enter the drain path and hang.

### Performance

- Remove unconditional `thread::yield_now()` on send success. The old code yielded every 64 messages, causing extreme run-to-run variance (CV 50-76%). Spin-yield on queue-full reduced from 64 to 8 iterations with `spin_loop` hints for the first 4.
- Zero-alloc `zmq_recv` fast path: borrow first frame via `msg.get()` instead of `part_bytes()` which allocated on every message.
- `zmq_msg_recv` uses single `malloc` (`KIND_HEAP`) instead of `Bytes::copy_from_slice` + `Box::new` (2 allocations) for frames up to 128 bytes.

### Changed

- *(deps)* Bump `omq-tokio` to 0.17.0, `yring` to 0.3.6.

## [0.5.0] - 2026-07-04

### Added

- IPC support on Windows (named pipes).

### Fixed

- Harden message property setters, socket option edge cases, and C API boundary checks.
- Timeout and DNS connect edge case hardening.

### Changed

- *(deps)* Bump `omq-tokio` to 0.16.0, `yring` to 0.3.5.

## [0.4.10] - 2026-07-03

### Fixed

- `zmq_msg_send` clones borrowed message data instead of stealing it.
- Clamp proxy control-frame slices to the received byte count.
- `zmq_sleep` rejects negative seconds.
- Fan-out send errors propagate correctly through the C API.

### Changed

- *(deps)* Bump `omq-tokio` to 0.15.0 and `yring` to 0.3.4.

## [0.4.9] - 2026-06-27

### Fixed

- Null dangling pointer and size in `zmq_msg_send` after `Box` reclaim.
- `PollWaiter` `ready_count` to count items, not event types.
- Return `EINVAL` for null/short `optval` in `zmq_setsockopt`.

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.6, `bytes` 1.11 to 1.12.

## [0.4.8] - 2026-06-26

### Added

- Windows support: platform-specific notification module, `PollWaiter` implementation (contributed by @MatthieuDartiailh).

### Fixed

- Inproc bypass: move sender unpark from `peek()` to `advance()`.

### Changed

- `LocalCell<T>` pattern for `OmqSocket` fields (`send_accum`, `bypass_send`, `bypass_recv`, `recv_cons`, `send_yield`), eliminating ~15 inline unsafe blocks.
- Remove `Mutex` from `PollWaiter` hot path.
- *(deps)* Bump `omq-tokio` to 0.14.5, `yring` to 0.3.2.

## [0.4.7] - 2026-06-22

### Fixed

- Heap buffer overflow in inproc bypass `WRAP_SENTINEL` write.
- `write_string` now returns `EINVAL` when the caller buffer is too small instead of silently truncating.
- `send_fd` eventfd initialized with 0 instead of `DEFAULT_HWM`.

### Changed

- Remove unsound `unsafe impl Sync for OmqMsgRepr`.
- Narrow `parse_endpoint_args`/`parse_group_args` lifetime from `'static` to `'a`.
- Use `Duration::from_secs` for `ZMQ_HANDSHAKE_IVL`.
- *(deps)* Bump `omq-tokio` to 0.14.4.

## [0.4.6] - 2026-06-17

### Added

- Complete `zmq_setsockopt`/`zmq_getsockopt` coverage: all 124 libzmq option constants defined. Unknown options now return `EINVAL` instead of silently succeeding.
- `ZMQ_IPV4ONLY` get/set support (inverse of `ZMQ_IPV6`).
- `ZMQ_BLOCKY`, `ZMQ_STREAM_NOTIFY` getsockopt stubs.

### Changed

- Deduplicate blocking recv logic (`block_recv` helper) and stale bypass cleanup (`clear_stale_bypass`).
- *(deps)* Bump `omq-tokio` to 0.14.3, `yring` to 0.3.1.

## [0.4.5] - 2026-06-12

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.2.

## [0.4.4] - 2026-06-12

### Removed

- `zstd` feature: `zstd+tcp://` transport removed (follows `omq-tokio`).

### Changed

- *(deps)* Bump `omq-tokio` to 0.14.1. Tighten `tokio` to 1.52.

## [0.4.3] - 2026-06-10

### Changed

- Port from `omq-compio` to `omq-tokio` backend.
- Eliminate recv-pump relay: `RecvSink::Yring` for single-peer TCP/IPC. Inproc byte ring eliminates per-message heap allocation. TCP throughput stabilized at 5.5M msg/s (was 0.1-5M).
- Yield every 64 messages or 1 MiB sent to prevent starving the tokio worker.
- `send_accum` `Mutex` replaced with `UnsafeCell`, `send_ring` `RwLock` replaced with `AtomicBool` guard.
- Reduce `worker_threads` from 2 to 1.
- *(deps)* Bump `omq-tokio` to 0.14.0.

### Added

- `ZMQ_XPUB_NODROP` option.

### Fixed

- Inproc bypass recv hang on multipart messages.
- SPSC and recv-yring fast paths recover after peer churn.
- Harden FFI layer against panics: `lock_overlay!` macro, `OmqContext::new` returns `Option`, `run_on` returns `Result`.
- `zmq_poll`: reject negative `nitems`.
- Use `ptr::read/write_unaligned` for FFI int access.
- Stacked Borrows UB in inproc bypass: `Box<[UnsafeCell<u8>]>` for `RingBuf.buf`.

## [0.4.2] - 2026-05-30

### Changed

- *(deps)* Bump `omq-compio` to 0.12.0. Tighten `rustc-hash` to 2.1.0.

## [0.4.1] - 2026-05-25

### Changed

- *(deps)* Bump `omq-compio` to 0.11.0.

## [0.4.0] - 2026-05-25

### Fixed

- `drain_eventfds` on non-Linux: loop until pipe is empty.
- Set `O_NONBLOCK` on pipe fds in non-Linux `NotifyFd`.

### Changed

- Use `FxHashMap` for internal maps.
- *(deps)* Bump `omq-compio` to 0.11.0, `yring` to 0.2.2.

## [0.3.1] - 2026-05-23

### Changed

- *(deps)* Bump `yring` to 0.2.1.

## [0.3.0] - 2026-05-23

### Added

- `ZMQ_STREAM` socket type for raw TCP communication.

### Fixed

- Portable `errno` access in `zmq_poll`: use `libc::__errno_location()` via the `libc` crate rather than a direct extern declaration.

### Changed

- *(deps)* Bump `omq-compio` to 0.10.0.

## [0.2.0] - 2026-05-21

### Changed

- *(breaking)* Package renamed from `omq-zmq` to `omq-libzmq`. Library name
  (`omq_zmq`) and output filenames (`libomq_zmq.so` etc.) unchanged.
- 7 socket options that returned `ENOTSUP` (`ZMQ_BACKLOG`, `ZMQ_IMMEDIATE`,
  `ZMQ_CONNECT_TIMEOUT`, `ZMQ_PROBE_ROUTER`, `ZMQ_REQ_CORRELATE`,
  `ZMQ_REQ_RELAXED`, `ZMQ_XPUB_NODROP`) now store and round-trip their values.
- 13 rarely-used socket options (`ZMQ_AFFINITY`, `ZMQ_RATE`, etc.) are now
  explicitly accepted as no-ops instead of silently ignored by the wildcard arm.
- `zmq_msg_get`: returns routing ID for property 5, returns -1/EINVAL for
  unknown properties (matching libzmq).
- `zmq_msg_gets`: returns empty string for known property names (`Socket-Type`,
  `Identity`, `Routing-Id`, `Peer-Address`) instead of always failing.
- `zmq_ctx_set`/`zmq_ctx_get`: accept `ZMQ_SOCKET_LIMIT` (3) and `ZMQ_IPV6` (42).
- `zmq_socket` enforces `ZMQ_MAX_SOCKETS`; returns `EMFILE` when exceeded.
- `zmq_send` enforces `ZMQ_MAX_MSGSZ`; returns `EMSGSIZE` for oversized frames.
- `ZMQ_CONNECT_TIMEOUT` wired to backend handshake timeout.
- *(deps)* Bump `omq-compio` to 0.9.0.

## [0.1.4] - 2026-05-20

### Changed

- *(deps)* Bump `omq-compio` to 0.8.0.

## [0.1.3] - 2026-05-17

### Changed

- *(deps)* Bump `flume` to 0.12.

## [0.1.2] - 2026-05-17

### Changed

- *(deps)* Bump `omq-compio` to 0.5.2.

## [0.1.1] - 2026-05-17

### Changed

- *(deps)* Bump `yring` to 0.2.0.

## [0.1.0] - 2026-05-17

Initial release: libzmq-compatible C interface backed by omq-compio.
