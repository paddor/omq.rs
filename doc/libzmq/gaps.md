# libzmq v4.3.5 vs omq.rs: Error Handling Gap Analysis

Compares error/edge-case handling in libzmq v4.3.5 against what omq.rs
implements today. See `errors.md` for the full libzmq catalog and
`semantics.md` for no-peer send, linger, and HWM behavior.

## Legend

- **=** parity (same or equivalent handling)
- **~** partial / different-but-adequate approach
- **X** not handled in omq.rs
- **N/A** not applicable (architecture differs)

---

## 1. Low-Level I/O

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| EAGAIN/EWOULDBLOCK/EINTR | Explicit normalize + return 0 | Implicit via async runtime | **~** runtime handles it |
| ECONNRESET/EPIPE/ETIMEDOUT | Return -1 (peer failure) | Fatal, driver exits -> reconnect | **=** |
| Partial writes | Advance pointer, retry on POLLOUT | `FrameBuffer::advance` / `PendingWrite::advance` keep the unwritten tail | **=** |
| Clean close (read=0) | Set `errno=EPIPE`, return -1 | `UnexpectedEof`, driver exits | **=** |
| WSAENOBUFS on send (Windows) | Return 0 (transient, KB201213) | Not handled | **X** |
| FreeBSD close() ECONNRESET | Silently accepted in destructor | Not handled | **X** |
| iOS EBADF excluded from assert | Platform-specific carve-out | Not handled | **X** |
| Write error asymmetry | Write fail != teardown; wait for read-side error | Write fail = driver exit | **~** different design; omq.rs reconnects instead |

omq.rs delegates low-level errno wrangling to tokio. The Windows
`WSAENOBUFS` and FreeBSD close quirks are platform bugs that could bite on
those platforms. The write-error asymmetry is a deliberate design
difference: libzmq keeps the engine alive to drain inbound; omq.rs tears
down and reconnects.

---

## 2. TCP Connect

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| Async connect + SO_ERROR | Manual non-blocking + getsockopt | Runtime-native `TcpStream::connect` | **=** equivalent |
| EINTR during connect | Normalize to EINPROGRESS | Runtime handles | **~** |
| Connect timeout | Separate timer (`connect_timeout`) | Handshake timeout (10s default) covers it | **~** combined timeout |
| ECONNREFUSED + stop flag | `RECONNECT_STOP_CONN_REFUSED` -> no retry | `reconnect_stop_conn_refused` / `ZMQ_RECONNECT_STOP` | **=** |
| Solaris ENOPROTOOPT compat | Treat as errno=0 | Not handled | **X** niche |

---

## 3. TCP Accept

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| Accept error classification | Per-platform acceptable errno lists; abort on unknown | Any accept error backs off 50 ms and retries | **~** less granular; no event |
| EMFILE/ENFILE | In acceptable list (but TODO: no special handling) | Backoff and retry through generic accept error path | **=** |
| Post-accept tune failure | Emit EVENT_ACCEPT_FAILED, skip engine | `AcceptFailed`, connection dropped; accept loop retries | **=** |
| accept4(SOCK_CLOEXEC) | Used where available | Set by mio on accept | **=** |
| SO_EXCLUSIVEADDRUSE (Windows) | Yes (not SO_REUSEADDR) | Not set, OS default | **X** |
| SO_REUSEADDR (POSIX) | Explicit | Set before bind via socket2 | **=** |
| TCP accept filters (allowlist) | Address-based accept filtering | Not implemented | **X** |

---

## 4. Socket Options

| Option | libzmq | omq.rs | Gap? |
|--------|--------|--------|------|
| TCP_NODELAY | Yes | Yes | **=** |
| SO_SNDBUF / SO_RCVBUF | Yes, via `assert_success_or_recoverable` | Yes, via socket2 | **=** |
| Keepalive (time/interval/retries) | Yes, platform-specific | Yes, via socket2 `TcpKeepalive` | **=** |
| TCP_USER_TIMEOUT (Linux) | Yes | Yes, opt-in `tcp_user_timeout` / `ZMQ_TCP_MAXRT` | **=** |
| TCP_MAXRT (Windows) | Yes | No | **X** |
| SO_NOSIGPIPE (macOS/BSD) | Yes | No | **~** OMQ IO threads block SIGPIPE |
| SO_BUSY_POLL (Linux) | Yes | No | **X** |
| SIO_LOOPBACK_FAST_PATH (Win) | Yes | No | **X** |
| SOCK_CLOEXEC / FD_CLOEXEC | Yes | Set by socket2 and mio | **=** |
| SO_BINDTODEVICE (Linux) | Yes | No | **X** |
| TOS / IP priority | Yes | No | **X** |

---

## 5. IPC Transport

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| Path length validation | `>= sizeof(sun_path)` -> ENAMETOOLONG | Delegated to OS bind/connect | **~** |
| Abstract sockets (Linux) | `@` prefix -> `\0` in sun_path | Yes, via `from_abstract_name()` | **=** |
| Peer credential filtering | SO_PEERCRED, UID/GID/PID checks | Not implemented | **X** |
| Socket file cleanup on close | unlink + rmdir, EVENT_CLOSE_FAILED on error | Drop handler removes file | **=** |
| Wildcard IPC address | Temp dir + generated path | Not implemented | **X** |

---

## 6. Reconnection

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| Exponential backoff | Double each attempt, cap at max | Exponential with +/-10% jitter | **=** better (jitter) |
| Fixed interval + jitter (no max) | base + random % base | `Fixed(d)` with +/-10% jitter | **=** |
| Overflow guard | INT_MAX cap | Duration arithmetic; no overflow risk | **=** |
| RECONNECT_STOP_CONN_REFUSED | Stop on ECONNREFUSED | `reconnect_stop_conn_refused` | **=** |
| RECONNECT_STOP_HANDSHAKE_FAILED | Reclassify as protocol_error | A peer's fatal handshake ERROR stops redial (`ConnectStopped`) unless `reconnect_after_refusal` is set; local protocol, timeout, and IO errors retry | **~** similar effect |
| RECONNECT_STOP_AFTER_DISCONNECT | Stop after zmq_disconnect() | CancellationToken on disconnect | **=** equivalent |
| Resubscription on reconnect | Hiccup pipe -> SUB/XSUB/DISH resend subs | Subscriptions re-sent on new connection | **=** |
| STREAM routing ID after a reconnect | A connecting socket keeps the ID | Each connection has a new ID. `ZMQ_ROUTING_ID` reads the last one | **~** |

---

## 7. Engine I/O Loop

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| Write error != teardown | Disable POLLOUT, wait for read error | Driver exits, reconnect | **~** different design |
| Backpressure (input_stopped) | reset_pollin, restart_input | Bounded channel back-pressure | **=** equivalent |
| Speculative write | out_event() called immediately on restart_output | Async runtime schedules writes | **~** |
| Recv throttling | Tick counter limits command processing | No equivalent; async runtime schedules | **~** |

---

## 8. Pipe Layer / HWM

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| HWM enforcement | per-pipe complete-message credits | Per-pipe/ring message caps; transmit slots separate, so effective capacity can exceed one `send_hwm` | **~** |
| LWM re-activation at half | (hwm+1)/2 triggers activate_write | Receive rings return consumed slots at the same LWM; send pipes resume below theirs | **=** |
| Round-robin HWM exceeded | Blocks / EAGAIN to user | Block / DropNewest / DropOldest | **=** superset |
| PUB/XPUB mute | Drop on HWM (`XPUB_NODROP` excepted) | Drop on HWM (`xpub_nodrop` excepted) | **=** |
| Subscriptions far ahead of the publisher | Dropped above HWM, never blocks | Kept. A whole `ZMQ_SNDHWM` behind, `zmq_send` on XSUB, `ZMQ_SUBSCRIBE` and `zmq_join` wait for `ZMQ_SNDTIMEO`, then `EAGAIN` | **~** |
| User messages on XSUB | To every connected XPUB, in order with the subscriptions | To every XPUB, dropped above HWM. A later subscription can overtake them. In a multipart message XSUB subscribes with the first frame only, and XPUB and PUB take no frame of it for a subscription | **~** |
| PUB/XPUB subscription match | On send | Mostly in the fan-out lane. A new connection gets nothing older, but another subscription of a connected peer can match queued older messages | **~** |
| Pipe termination FSM | 6-state machine with delimiter protocol | Channel close + CancellationToken | **~** simpler |
| Multi-part rollback on pipe death | unwrite() loop, _dropping mode in lb | Whole messages are queued; no mid-message rollback | **N/A** |
| Conflate mode | One message per pipe, whatever the topic; HWM=-1 (unlimited) | One message per peer, when sending and when receiving, whatever the topic; never full | **=** superset: the native API has it for XPUB, XSUB, RADIO, DISH, SCATTER, and GATHER too |
| Lock-free queue | ypipe (SPSC, CAS flush) | yring (SPSC, batched flush/prefetch) | **=** equivalent design |

---

## 9. Routing Strategies

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| LB round-robin (PUSH/DEALER) | Index-based, skip full pipes; no ready bound pipe mutes sends; connect pipes can queue before READY | Active per-peer pipes plus connect-side pre-ready pipes; bound no-pipe sends mute. A new peer takes a random place in the order, not the last one | **~** |
| FQ round-robin (PULL/ROUTER recv) | Index-based, assert on mid-msg pipe death | Per-peer drivers feed bounded recv queue | **~** |
| PUB fan-out: slow sub blocks all | No; slow sub mutes and drops | Per-sub independent queues; slow sub drops | **=** |
| PUB fan-out: ref counting | Manual rm_refs on failure | Bytes Arc clone | **=** equivalent |
| ROUTER mandatory | EHOSTUNREACH | Error::Unroutable | **=** |
| ROUTER, REP: peer at its HWM | Drop the message | Drop the message; a mandatory ROUTER waits | **=** |
| ROUTER handover | Reassign old conn integral ID | Enabled by default for the same principal, configurable; evict old peer, `Disconnected(Handover)` | **=** better (no opt-in needed) |
| ROUTER anonymous pipes | Separate set until identified | Not mentioned | **~** |
| lb _dropping mode (mid-msg pipe death) | Silently consume remaining frames | Different architecture (whole-message queuing) | **N/A** |

---

## 10. Security Mechanisms

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| NULL | READY exchange + optional ZAP filtering | Same | **=** |
| PLAIN | Username/password in HELLO, policy through ZAP | Same | **=** |
| CURVE (RFC 26) | Full, with optional ZAP policy | Same; native API also supports inline authenticators | **=** |
| ZAP protocol | Context-local inproc REP/ROUTER handler | Same application-facing protocol | **=** |
| Socket type compat check | 18-type matrix | 19-type matrix (STREAM has no ZMTP) | **=** |
| Mechanism mismatch | EVENT + protocol_error | Error::HandshakeFailed | **=** |
| CURVE nonce replay check | nonce <= previous -> INVALID_SEQUENCE | nonce <= previous -> `Error::Protocol` | **=** |
| ZAP "300" silent disconnect | No ERROR sent to peer | Same | **=** |
| Security options over inproc | Ignored | Bind and connect fail with `EINVAL`, also with only a ZAP domain | **~** stricter |

---

## 11. Protocol Error Detection

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| Reserved flag bits | Abort on set | Error::Protocol | **=** |
| COMMAND + MORE | Abort | Error::Protocol | **=** |
| Malformed commands | Per-command size checks | Per-command size + content checks | **=** |
| PING missing TTL | Error | Error::Protocol | **=** |
| PING context >16 bytes | Cut to 16 bytes | Error::Protocol | **~** stricter |
| ERROR reason not UTF-8 | Not checked (binary) | Error::Protocol | **=** stricter |
| READY property truncated | Error | Error::Protocol | **=** |
| Data frame during handshake | Not explicitly checked | Error::HandshakeFailed | **=** |
| Max message size | Not built-in (app-level) | Error::MessageTooLarge | **=** better |

---

## 12. Monitor Events

| libzmq Event | omq.rs Equivalent | Gap? |
|-------------|-------------------|------|
| CONNECTED | `Connected` | **=** |
| CONNECT_DELAYED | `ConnectDelayed` (with retry_in + attempt) | **=** better |
| CONNECT_RETRIED | `ConnectDelayed` | **=** merged |
| LISTENING | `Listening` | **=** |
| BIND_FAILED | `BindFailed` | **=** |
| ACCEPTED | `Accepted` | **=** |
| ACCEPT_FAILED | `AcceptFailed` | **=** |
| CLOSED | `EndpointClosed` | **=** |
| CLOSE_FAILED | Not emitted | **X** |
| DISCONNECTED | `Disconnected` (with reason enum) | **=** better |
| MONITOR_STOPPED | `Closed` | **=** |
| HANDSHAKE_FAILED_NO_DETAIL | `HandshakeFailed` (with reason string) | **=** better |
| HANDSHAKE_SUCCEEDED | `HandshakeSucceeded` (with full PeerInfo) | **=** better |
| HANDSHAKE_FAILED_PROTOCOL | `HandshakeFailed` (unified) | **~** no separate code |
| HANDSHAKE_FAILED_AUTH | `HandshakeFailed` with `auth_status` | **=** |
| none | `PeerCommand` (ERROR + unknown cmds) | **=** omq-only |
| none | `ConnectStopped` (no further dial: a fatal handshake refusal, a configured stop, or no reconnects) | **=** omq-only |

---

## 13. Heartbeat

| Area | libzmq | omq.rs | Gap? |
|------|--------|--------|------|
| PING/PONG | ZMTP 3.1, auto-answer | ZMTP 3.1, auto-answer | **=** |
| heartbeat_ivl | Timer to send PING | heartbeat_interval | **=** |
| heartbeat_ttl | Advertised to peer | heartbeat_ttl (advisory) | **=** |
| heartbeat_timeout | No PONG -> timeout_error | No bytes received -> Timeout | **~** byte-level vs PONG |
| Handshake timeout | Separate timer, 30s default | One setup deadline through DNS/transport/ZMTP, 10s default | **~** intentional default and scope difference |

---

## Gaps Worth Considering

### Subscriptions

- **Repeated subscriptions:** RFC 23 asks for one CANCEL for each SUBSCRIBE. OMQ
  does what libzmq does: a SUB sends one CANCEL when its last subscription to a
  prefix ends, and a PUB ends the prefix with the first CANCEL.
- **Queued messages after an unsubscribe:** libzmq filters a SUB again when the
  application receives. OMQ filters at the publisher only, so messages of the
  topic that are queued or on their way when `ZMQ_UNSUBSCRIBE` returns are still
  received, up to the high-water marks. Skip them in the application.

### Platform-specific

- **WSAENOBUFS transient handling (Windows):** libzmq returns 0 (retry)
  instead of -1. Workaround for Windows kernel bug KB201213. omq.rs would
  treat this as a fatal write error on Windows.
- **SO_EXCLUSIVEADDRUSE (Windows):** libzmq sets this on listeners instead
  of SO_REUSEADDR. Prevents port hijacking on Windows.
- **TCP_MAXRT (Windows):** Caps kernel-level retransmit time. omq.rs sets
  `TCP_USER_TIMEOUT` on Linux and Android only.
- **SO_BUSY_POLL, SIO_LOOPBACK_FAST_PATH, TOS/priority:** Performance
  knobs. Low priority.

### Features

- **IPC peer credential filtering (SO_PEERCRED):** Cannot restrict IPC
  connections by UID/GID/PID.
- **IPC wildcard address:** Cannot auto-generate a unique IPC path.
- **TCP accept filter socket option:** `ZMQ_TCP_ACCEPT_FILTER` is unsupported;
  use a NULL ZAP domain for address-based admission policy.
- **`ZMQ_IO_THREADS` set to 0:** Runs one IO thread anyway for connection
  setup, the control plane, and receive relay tasks. Direct inproc paths
  stay on the calling threads, including REQ/REP with the direct receive
  sink. Additional peers can use IO-thread receive relays. libzmq starts
  no IO thread in this mode but always runs its
  reaper thread.
- **ROUTER handover:** Implemented. Enabled by default. Setting
  `ZMQ_ROUTER_HANDOVER` to zero rejects duplicates. Positive values enable
  same-principal handover. Negative values return `EINVAL`. Unconditional
  replacement is available only through the native Rust API. Old connection is evicted with
  `DisconnectReason::Handover`. Applies to ROUTER and SERVER. A peer
  authenticated as a different principal (PLAIN username, CURVE key, or
  authenticator user ID) is rejected while the identity is in use.
