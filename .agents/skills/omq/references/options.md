# Transports and options

## Transports

The endpoint URI picks the transport; socket code stays the same.

| URI | Use | Cargo feature |
| --- | --- | --- |
| `tcp://host:port` | Network. Bind `tcp://*:port` for all interfaces, port `0` for a free port | default |
| `ipc:///path` | Local processes (Unix sockets, Windows named pipes); `ipc://@name` is a Linux abstract socket | default |
| `inproc://name` | Threads in one process, same `Context`; no serialization | default |
| `shm://name` | Local processes over shared memory (Linux) | default |
| `udp://host:port` | RADIO/DISH datagrams; a DISH bound to a multicast address joins the group | default |
| `ws://`, `wss://` | WebSocket, optionally TLS; browsers can connect | `ws` |
| `quic://host:port` | QUIC with TLS 1.3 | `quic` |
| `https://` (browser side) | WebTransport to a `quic://` listener | `webtransport` |
| `dart://host:port` | Reliable ordered messages over UDP | `dart` |
| `lz4+tcp://`, `zstd+tcp://` | Compressed TCP; both ends use the same scheme | `lz4`, `zstd` |

Security mechanisms: PLAIN (`plain`) authenticates with a username and
password in clear text; CURVE (`curve`) authenticates and encrypts. Both
sides must use the same mechanism, or the handshake fails. OMQ rejects
compression combined with CURVE, because compressed sizes leak plaintext.

## Options

`Options::default()` plus builder methods, for example
`Options::default().send_hwm(10_000).linger(Duration::from_secs(1))`.
A few settings are plain fields, set with struct update syntax:
`Options { xpub_nodrop: true, ..Options::default() }`.

| Option | Default | Notes |
| --- | --- | --- |
| `send_hwm`, `recv_hwm` | 1000 | Messages per peer, not bytes. Queues grow toward the HWM only as a backlog builds. 0 selects the largest bound, `MAX_QUEUE_CAPACITY` |
| `backlog(n)` | 1024 | Listen backlog of TCP, WebSocket and IPC listeners |
| `linger(d)`, `linger_forever()` | zero | Time `close()` spends draining queued sends. Zero drops them |
| `on_mute(OnMute::..)` | `Block` | Round-robin and exclusive sockets at HWM: `Block`, `DropNewest`, or `DropOldest`. Fan-out ignores it |
| `xpub_nodrop` (field) | false | PUB/XPUB/RADIO `try_send` returns `Full` instead of dropping for a full subscriber |
| `conflate(true)` | false | Keep only the newest message per peer when sending, per socket when receiving; for latest-value feeds. PUB/XPUB/RADIO keep one per subscriber whatever the topic, so use one topic per subscriber. Over UDP and DART, RADIO keeps one per group |
| `reconnect(ReconnectPolicy::..)` | `Fixed(100 ms)` | `Exponential { min, max }` or `Disabled` |
| `reconnect_stop_conn_refused(true)` | false | Stop retrying when the remote refuses the connection |
| `heartbeat_interval(d)` | off | ZMTP PING interval. Detects dead peers and half-open TCP |
| `heartbeat_timeout(d)` | three intervals | Silence after a PING before the connection closes |
| `handshake_timeout(d)` | 10 s | Peers that do not finish the handshake are dropped |
| `max_message_size(n)` | unlimited | Set it on sockets that accept untrusted peers |
| `identity(bytes)` | none | Stable ROUTER address across reconnects |
| `router_mandatory(true)` | false | ROUTER sends to unknown identities fail instead of dropping |
| `workload_profile(options::WorkloadProfile::..)` | none | `Latency` hands messages to the application promptly; `Throughput` batches |
| `tcp_keepalive(..)` | OS default | Kernel keepalive; heartbeats usually serve better |

Do not reach for these to fix a hang or loss without a diagnosis. Larger
HWMs only hide a slow consumer, and heartbeats never fix one.
