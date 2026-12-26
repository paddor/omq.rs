# OMQ.java Architecture

OMQ.java is a Java API over Rust `omq-tokio`.

- Java owns API shape, lifetime wrappers, argument validation, Java exceptions, and FFM views of native rings.
- Rust owns contexts, sockets, routing, queues, transports, ZMTP, reconnect, auth, compression, peer metadata, and I/O threads.

## Runtime

```text
Java caller thread
  -> serialized Socket method
  -> JNI control path or FFM data path
  -> omq_tokio::blocking::Socket
  -> OMQ context runtime thread(s)
  -> connection tasks and transport I/O
```

- `Context` owns a native `omq_tokio::Context`; the native context owns runtime threads, endpoint state, inproc registry, and sockets.
- `Socket` owns one native socket handle; a reentrant lock serializes API calls, while socket semantics live in Rust.
- Native handles are atomic; close is idempotent. `Cleaner` is only a leak fallback.
- `Context.shareKey()` exposes a process-local opaque `UUID` for the native `u128` context key.
- `Context.fromShareKey(UUID)` imports another Java handle to the same native context core. Closing a handle closes the sockets it created. The core ends with its last handle and socket, in whichever order `Cleaner` threads release dropped ones.
- Rust materializes the real blocking socket lazily on first `bind`, `connect`, `send`, `receive`, async receive, or wait.
- Socket options are pre-materialization setup; protocol or transport setters fail after materialization.

## Source Map

- `src/main/java/io/omq/Context.java`: context ownership and sharing
- `src/main/java/io/omq/Socket.java`: public socket API and lifecycle
- `src/main/java/io/omq/SocketOptions.java`: reusable pre-I/O option sets
- `src/main/java/io/omq/Native.java`: JNI declarations
- `src/main/java/io/omq/NativeFfm.java`: FFM downcalls
- `src/main/java/io/omq/RecvRing.java`, `SendRing.java`: Java ring views
- `native/src/`: JNI/FFM bridge to `omq-tokio`, split by concern (`socket/`, `ring/`, `auth.rs`)
- `src/main/java/module-info.java`: JPMS module descriptor

## Native Boundary

| Path | Role |
| --- | --- |
| JNI | lifecycle, endpoints, options, monitors, auth callbacks, multipart send, timeout send, async setup, error translation |
| FFM | scalar sync receive batches, small single-part `PUSH`/`SCATTER` sends |

The FFM ABI is Java-specific. It is not `omq-libzmq`. Java never encodes ZMTP or drives transport readiness.

## Ring Mechanics

The FFM rings are `yring`-style SPSC queues in native memory, but not the exact
libzmq three-shared-pointer layout. Shared state is two padded atomic cursors:
`head` and `tail`. `closed` is send-only. Each side keeps local cached cursors
to avoid rereading the opposite atomic on every message.

Descriptors live in a power-of-two ring. Payload bytes live in a separate
power-of-two arena. The producer writes payload bytes and descriptor, then
release-stores `tail`. The consumer acquire-loads `tail`, drains descriptors,
then release-stores `head` when slots are reusable.

Receive direction is Rust producer / Java consumer. Send direction is Java
producer / Rust consumer. Large payloads that do not fit the arena leave the
ring path and use native owned storage or JNI fallback.

## Receive Path

- Each socket lazily creates a native off-heap receive ring.
- Receive descriptors retain optional owning identities until reclamation. `recvFrom` transfers an owner to Java; `PeerInfo` is read lazily from that snapshot without consulting live connections.
- Java identities retain metadata only. Their native owners are released by a `Cleaner`; application-held snapshots survive socket closure.
- When Java's cache is empty, Rust fills descriptors and payload storage with `recv_many_into()` and reuses one internal `Vec<Message>`.
- Java drains cached descriptors through `MemorySegment` views.
- Blocking scalar receives use this hidden batch path. Timed and try receives drain cached descriptors before reading directly through JNI.
- On virtual threads, blocking receives drain cached ring data first; if empty, they wait through native async receive so the JVM can park the virtual thread. Blocking sends likewise use the ring or a native try first, then native async send.

## Send Path

- Small single-part `PUSH` and `SCATTER` sends copy bytes into an off-heap SPSC send ring.
- A native worker drains descriptors and submits OMQ messages on the same Rust path as JNI sends.
- Multipart, large, timeout, async, and non-`PUSH`/`SCATTER` sends use JNI.
- JNI sends first wait until the socket has taken queued FFM sends, so blocking, timed and try sends preserve call order.
- Closing hands over the queued FFM sends before it closes the native socket. One linger covers both.
- The native task of `sendAsync` waits for those queued FFM sends too. It has its place in that order only once its future has completed. Until then, a later send can overtake it.

## Async Path

- `sendAsync`, `receiveAsync`, and `OMQ.receiveAny` return `CompletableFuture`. No Java thread waits for the native work.
- JNI creates a global ref, clones the native async socket, and spawns a Rust future on the OMQ runtime.
- Completion attaches the runtime thread to the JVM as a daemon and calls the future, which fetches the result through JNI. Only in a call from Java does native code see the class loader of OMQ.java, and only its return frees local references. The thread that waits for the future does that, or one of a cached pool: a callback that blocks on the I/O thread would stop the context. Authenticators get their `PeerInfo` the same way.
- Canceling or externally completing the Java future gives up the native task. The task is polled under a lock, so either it finishes and the future gets its result, or it takes or sends no message.
- Async receive first drains any message already cached in the FFM receive ring. While one waits, sync receives put no further messages in the ring, because it would not see them.
- Blocking sends and receives on virtual threads wait for native futures while holding the API lock, without holding a Java monitor.

## Java Runtime Compatibility

The multi-release jar contains Java 21 preview FFM classes at its root and
Java 22 final FFM classes under `META-INF/versions/22`. The versioned classes
are generated from the same ring and downcall sources. The native ABI and
public Java API are shared across both implementations.

## Inproc

`inproc://` belongs to the Rust context core. Separate contexts have separate inproc namespaces. Handles imported with `fromShareKey` share the same native context core and therefore the same inproc namespace. Java has no private inproc registry.

## Native Features

Compression, PLAIN, and CURVE are native OMQ features exposed through Java options and endpoint schemes. Rust performs negotiation, key generation, authentication, compression, and peer metadata extraction.
