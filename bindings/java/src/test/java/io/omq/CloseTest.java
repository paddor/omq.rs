package io.omq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** What becomes of calls and messages when a socket or monitor closes. */
final class CloseTest {
    private static final Duration LONG = Duration.ofSeconds(60);

    private record WaitingCall(SocketType type, Consumer<Socket> call) {
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeEndsWaitingCalls(boolean virtual) throws Exception {
        Map<String, WaitingCall> calls = waitingCalls();
        Map<String, CompletableFuture<String>> ends = new LinkedHashMap<>();
        Map<String, AutoCloseable> open = new LinkedHashMap<>();
        try (Context context = OMQ.context()) {
            calls.forEach((name, waiting) -> {
                Socket socket = context.socket(waiting.type());
                open.put(name, socket);
                ends.put(name, start(virtual, () -> waiting.call().accept(socket)));
            });
            Socket monitored = context.socket(SocketType.PULL);
            Monitor monitor = monitored.monitor();
            open.put("monitor", monitor);
            ends.put("monitor", start(virtual, monitor::receive));

            // Most calls wait by now. The others find the socket closed.
            Thread.sleep(200);
            Map<String, CompletableFuture<String>> closes = new LinkedHashMap<>();
            open.forEach((name, closeable) -> closes.put(name, start(false, () -> close(closeable))));

            for (String name : ends.keySet()) {
                assertEquals("ClosedException", ends.get(name).get(10, TimeUnit.SECONDS), name);
                assertEquals("returned", closes.get(name).get(10, TimeUnit.SECONDS), name);
            }
            monitored.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"close", "close with linger", "context"})
    void lingerCoversMessagesInTheSendRing(String how) throws Exception {
        String endpoint = TestSupport.unboundTcpEndpoint();
        // More than the high water mark: the socket can't take them before the close.
        int messages = 3000;
        try (Context receiving = OMQ.context(); Socket pull = receiving.socket(SocketType.PULL)) {
            Context sending = OMQ.context();
            Socket push = sending.socket(SocketType.PUSH);
            if (!how.equals("close with linger")) {
                push.linger(LONG);
            }
            push.connect(endpoint);
            for (int i = 0; i < messages; i++) {
                push.send(Integer.toString(i));
            }

            CompletableFuture<String> closed = start(false, () -> {
                switch (how) {
                    case "close" -> push.close();
                    case "close with linger" -> push.close(LONG);
                    default -> sending.close();
                }
            });
            pull.bind(endpoint);

            for (int i = 0; i < messages; i++) {
                assertEquals(Integer.toString(i),
                        pull.receive(Duration.ofSeconds(5)).map(Message::text).orElse("nothing"));
            }
            assertEquals("returned", closed.get(10, TimeUnit.SECONDS));
            sending.close();
        }
    }

    @Test
    void contextCloseEndsCallsWhileASocketLingers() throws Exception {
        String endpoint = TestSupport.unboundTcpEndpoint();
        try (Context receiving = OMQ.context(); Socket pull = receiving.socket(SocketType.PULL)) {
            Context context = OMQ.context();
            List<Socket> lingering = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                Socket push = context.socket(SocketType.PUSH).linger(LONG);
                push.connect(endpoint);
                push.send("lingers");
                lingering.add(push);
            }
            List<CompletableFuture<String>> ends = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                Socket waiting = context.socket(SocketType.PULL);
                ends.add(start(false, waiting::receive));
            }

            CompletableFuture<String> closed = start(false, context::close);

            for (CompletableFuture<String> end : ends) {
                assertEquals("ClosedException", end.get(10, TimeUnit.SECONDS));
            }
            assertFalse(closed.isDone());
            pull.bind(endpoint);
            for (int i = 0; i < 3; i++) {
                assertEquals("lingers",
                        pull.receive(Duration.ofSeconds(5)).map(Message::text).orElse("nothing"));
            }
            assertEquals("returned", closed.get(10, TimeUnit.SECONDS));
            lingering.forEach(Socket::close);
        }
    }

    @Test
    void droppedSocketThatLingersDoesNotKeepOthersOpen() throws Exception {
        String lingering = TestSupport.unboundTcpEndpoint();
        String endpoint = TestSupport.inprocEndpoint("java-dropped");
        try (Context context = OMQ.context()) {
            drop(() -> {
                Socket push = context.socket(SocketType.PUSH).linger(LONG).connect(lingering);
                push.send("lingers");
                return push;
            });
            drop(() -> {
                Socket bound = context.socket(SocketType.PULL);
                bound.bind(endpoint);
                return bound;
            });

            Socket pull = context.socket(SocketType.PULL);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!binds(pull, endpoint)) {
                assertTrue(System.nanoTime() < deadline, "a dropped socket stays bound");
                Thread.sleep(5);
            }
            pull.bind(lingering);
            assertEquals("lingers",
                    pull.receive(Duration.ofSeconds(5)).map(Message::text).orElse("nothing"));
        }
    }

    /** Returns once the socket has been collected. */
    private static void drop(Supplier<Socket> create) throws InterruptedException {
        WeakReference<Socket> socket = new WeakReference<>(create.get());
        while (socket.get() != null) {
            System.gc();
            Thread.sleep(5);
        }
    }

    private static boolean binds(Socket socket, String endpoint) {
        try {
            socket.bind(endpoint);
            return true;
        } catch (OMQException inUse) {
            return false;
        }
    }

    private static Map<String, WaitingCall> waitingCalls() {
        Map<String, WaitingCall> calls = new LinkedHashMap<>();
        calls.put("receive", new WaitingCall(SocketType.PULL, Socket::receive));
        calls.put("receive timed", new WaitingCall(SocketType.PULL, s -> s.receive(LONG)));
        calls.put("receiveInto", new WaitingCall(
                SocketType.PULL, s -> s.receiveInto(ByteBuffer.allocate(8))));
        calls.put("recvFrom", new WaitingCall(SocketType.ROUTER, Socket::recvFrom));
        calls.put("recvFrom timed", new WaitingCall(SocketType.ROUTER, s -> s.recvFrom(LONG)));
        calls.put("send", new WaitingCall(SocketType.DEALER, s -> s.send("x")));
        calls.put("send timed", new WaitingCall(SocketType.DEALER, s -> s.send("x", LONG)));
        calls.put("send, full ring", new WaitingCall(SocketType.PUSH, s -> {
            while (true) {
                s.send(new byte[1024]);
            }
        }));
        calls.put("send after ring", new WaitingCall(SocketType.PUSH, s -> {
            s.send("x");
            s.send(Message.text("y"));
        }));
        calls.put("waitConnected", new WaitingCall(SocketType.PUSH, s -> s.waitConnected(1, LONG)));
        calls.put("waitSubscribed", new WaitingCall(SocketType.PUB, s -> s.waitSubscribed(1, LONG)));
        return calls;
    }

    /** Runs {@code call} in a thread. The result tells how it ended. */
    private static CompletableFuture<String> start(boolean virtual, Runnable call) {
        CompletableFuture<String> end = new CompletableFuture<>();
        Runnable body = () -> {
            try {
                call.run();
                end.complete("returned");
            } catch (Throwable error) {
                end.complete(error.getClass().getSimpleName());
            }
        };
        if (virtual) {
            Thread.startVirtualThread(body);
        } else {
            Thread.ofPlatform().daemon().start(body);
        }
        return end;
    }

    private static void close(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception error) {
            throw new IllegalStateException(error);
        }
    }
}
