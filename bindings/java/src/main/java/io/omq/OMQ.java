package io.omq;

import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Static entry points for OMQ.java. */
public final class OMQ {
    private OMQ() {
    }

    /** Opens a context with one native I/O thread. */
    public static Context context() {
        return Context.open();
    }

    /** Opens a context with the requested native I/O thread count. */
    public static Context context(int ioThreads) {
        return Context.open(ioThreads);
    }

    /** Imports a context handle by an opaque process-local share key. */
    public static Optional<Context> contextFromShareKey(UUID key) {
        return Context.fromShareKey(key);
    }

    /** Generates a CURVE Z85 public/secret key pair in native OMQ. */
    public static CurveKeypair curveKeypair() {
        String[] keypair = Native.curveKeypair();
        return new CurveKeypair(keypair[0], keypair[1]);
    }

    /** Derives the CURVE Z85 public key for a Z85 secret key. */
    public static String curvePublic(String secretKey) {
        return Native.curvePublic(secretKey);
    }

    /** Receives the next message from any distinct supplied socket on the native runtime. */
    public static CompletableFuture<ReceiveEvent> receiveAny(Socket... sockets) {
        NativeFuture<ReceiveEvent> future = NativeFuture.create(null);
        startReceiveAny(checkedSockets(sockets), future, future::complete,
                (copy, handles) -> Native.receiveAnyAsync(copy, handles, future));
        return future;
    }

    /** Receives from any supplied socket before the timeout, or completes with empty. */
    public static CompletableFuture<Optional<ReceiveEvent>> receiveAny(Duration timeout, Socket... sockets) {
        Objects.requireNonNull(timeout, "timeout");
        Socket[] checked = checkedSockets(sockets);
        long timeoutMillis = Socket.millis(timeout);
        NativeFuture<Optional<ReceiveEvent>> future = NativeFuture.create(null);
        startReceiveAny(checked, future, cached -> future.complete(Optional.of(cached)),
                (copy, handles) -> Native.receiveAnyAsyncOptional(copy, handles, timeoutMillis, future));
        return future;
    }

    /**
     * Completes {@code future} with a cached message, or starts the native receive. It never holds
     * a lock of one socket while it waits for another one, which may be busy for long.
     */
    private static void startReceiveAny(
            Socket[] sockets, NativeFuture<?> future, Consumer<ReceiveEvent> complete, ReceiveAny receive) {
        try {
            for (Socket socket : sockets) {
                Optional<ReceiveEvent> cached = socket.takeCachedOrLeaveMessagesTo(future);
                if (cached.isPresent()) {
                    complete.accept(cached.orElseThrow());
                    return;
                }
            }
            long[] handles = new long[sockets.length];
            int inUse = 0;
            try {
                for (; inUse < sockets.length; inUse++) {
                    handles[inUse] = sockets[inUse].use();
                }
                future.setNativeTask(receive.start(sockets, handles));
            } finally {
                while (inUse > 0) {
                    sockets[--inUse].endUse();
                }
            }
        } catch (OMQException error) {
            future.completeExceptionally(error);
        }
    }

    private static Socket[] checkedSockets(Socket[] sockets) {
        Objects.requireNonNull(sockets, "sockets");
        if (sockets.length == 0) {
            throw new IllegalArgumentException("at least one socket is required");
        }
        Socket[] copy = sockets.clone();
        Set<Socket> unique = Collections.newSetFromMap(new IdentityHashMap<>());
        for (int i = 0; i < copy.length; i++) {
            Objects.requireNonNull(copy[i], "socket " + i);
            if (!unique.add(copy[i])) {
                throw new IllegalArgumentException("sockets must be distinct");
            }
        }
        return copy;
    }

    @FunctionalInterface
    private interface ReceiveAny {
        long start(Socket[] sockets, long[] handles);
    }
}
