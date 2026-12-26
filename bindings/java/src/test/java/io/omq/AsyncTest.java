package io.omq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

final class AsyncTest {
    @Test
    void receiveAsyncCompletesWhenMessageArrives() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            CompletableFuture<Message> received = pull.receiveAsync();
            assertFalse(received.isDone());
            push.send("async");

            assertEquals("async", received.get(5, TimeUnit.SECONDS).text());
        }
    }

    @Test
    void receiveAsyncReadsNextMessageAfterSyncReceive() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://receive-async-cached-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));
            push.send("one");
            push.send("two");

            assertEquals("one", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
            CompletableFuture<Message> next = pull.receiveAsync();

            assertEquals("two", next.get(5, TimeUnit.SECONDS).text());
        }
    }

    @Test
    void sendAsyncCompletesOnNativeRuntime() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            push.sendAsync("async-send").get(5, TimeUnit.SECONDS);

            assertEquals("async-send", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void receiveAsyncTimeoutCompletesExceptionally() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            pull.bind("tcp://127.0.0.1:0");

            CompletableFuture<Message> received = pull.receiveAsync(Duration.ofMillis(20));
            ExecutionException error = assertThrowsExecution(received);

            assertInstanceOf(TimeoutException.class, error.getCause());
        }
    }

    @Test
    void canceledReceiveAsyncDoesNotConsumeNextMessage() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            CompletableFuture<Message> received = pull.receiveAsync();
            assertTrue(received.cancel(true));
            Thread.sleep(50);

            push.send("after-cancel");

            assertEquals(
                    "after-cancel", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"tcp://127.0.0.1:0", "inproc://give-up-receives"})
    void receivesThatAreGivenUpLoseNothing(String endpoint) throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind(endpoint));
            push.waitConnected(1, Duration.ofSeconds(5));
            List<String> sent = IntStream.range(0, 10_000).mapToObj(Integer::toString).toList();
            CompletableFuture<Void> sender = CompletableFuture.runAsync(() -> {
                for (String body : sent) {
                    push.send(body);
                    LockSupport.parkNanos(ThreadLocalRandom.current().nextLong(50_000));
                }
            });

            List<String> received = new ArrayList<>();
            long end = Long.MAX_VALUE;
            for (int i = 0; received.size() < sent.size() && System.nanoTime() < end; i++) {
                Message message = receiveBriefly(pull, i);
                if (message != null) {
                    received.add(message.text());
                }
                if (message != null || !sender.isDone()) {
                    end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                }
            }
            sender.join();

            assertEquals(sent, received);
        }
    }

    private static Message receiveBriefly(Socket pull, int way) throws Exception {
        long micros = ThreadLocalRandom.current().nextLong(100);
        CompletableFuture<Message> future = pull.receiveAsync();
        switch (way % 3) {
            case 0:
                return future.orTimeout(micros, TimeUnit.MICROSECONDS)
                        .exceptionally(error -> null).join();
            case 1:
                return future.completeOnTimeout(null, micros, TimeUnit.MICROSECONDS).join();
            default:
                LockSupport.parkNanos(micros * 1_000);
                return future.cancel(true) ? null : future.join();
        }
    }

    @Test
    void sendsThatAreGivenUpAreNotSent() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind("inproc://give-up-sends"));
            push.waitConnected(1, Duration.ofSeconds(5));
            CompletableFuture<List<String>> sender = CompletableFuture.supplyAsync(() -> {
                List<String> sent = new ArrayList<>();
                for (int i = 0; i < 10_000; i++) {
                    long micros = ThreadLocalRandom.current().nextLong(100);
                    CompletableFuture<Void> future = push.sendAsync(Integer.toString(i));
                    LockSupport.parkNanos(micros * 1_000);
                    if (!future.cancel(true)) {
                        future.join();
                        sent.add(Integer.toString(i));
                    }
                }
                return sent;
            });

            List<String> received = new ArrayList<>();
            while (!sender.isDone()) {
                pull.receive(Duration.ofMillis(100)).map(Message::text).ifPresent(received::add);
            }
            Optional<Message> rest = pull.receive(Duration.ofMillis(100));
            while (rest.isPresent()) {
                received.add(rest.orElseThrow().text());
                rest = pull.receive(Duration.ofMillis(100));
            }

            assertEquals(sender.join(), received);
        }
    }

    @Test
    void syncReceiveLeavesMessagesToWaitingAsyncReceives() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind("inproc://waiting-async-receives"));
            push.waitConnected(1, Duration.ofSeconds(5));
            for (int round = 0; round < 3_000; round++) {
                CompletableFuture<Message> one = pull.receiveAsync();
                CompletableFuture<ReceiveEvent> any = OMQ.receiveAny(pull);
                for (int i = 0; i < 4; i++) {
                    push.send("message");
                }

                pull.receive();
                one.get(5, TimeUnit.SECONDS);
                any.get(5, TimeUnit.SECONDS);
                pull.receive();
            }
        }
    }

    @Test
    void receiveAnyCanReadFromMultipleSockets() throws Exception {
        try (Context context = OMQ.context();
             Socket pull1 = context.socket(SocketType.PULL);
             Socket pull2 = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            pull1.bind("tcp://127.0.0.1:0");
            String endpoint2 = pull2.bind("tcp://127.0.0.1:0");
            push.connect(endpoint2);
            push.waitConnected(1, Duration.ofSeconds(5));

            CompletableFuture<ReceiveEvent> either = OMQ.receiveAny(pull1, pull2);
            push.send("second");

            ReceiveEvent event = either.get(5, TimeUnit.SECONDS);
            assertEquals(pull2, event.socket());
            assertEquals("second", event.message().text());
        }
    }

    @Test
    void receiveAnyReadsNextMessageAfterSyncReceive() throws Exception {
        try (Context context = OMQ.context();
             Socket pull1 = context.socket(SocketType.PULL);
             Socket pull2 = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            pull1.bind("inproc://receive-any-cached-unused-" + UUID.randomUUID());
            String endpoint = pull2.bind("inproc://receive-any-cached-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));
            push.send("one");
            push.send("two");

            assertEquals("one", pull2.receive(Duration.ofSeconds(5)).orElseThrow().text());
            CompletableFuture<ReceiveEvent> either = OMQ.receiveAny(pull1, pull2);

            ReceiveEvent event = either.get(5, TimeUnit.SECONDS);
            assertEquals(pull2, event.socket());
            assertEquals("two", event.message().text());
        }
    }

    @Test
    void receiveAnyDoesNotConsumeLosingSocket() throws Exception {
        for (int attempt = 0; attempt < 20; attempt++) {
            try (Context context = OMQ.context();
                 Socket pull1 = context.socket(SocketType.PULL);
                 Socket pull2 = context.socket(SocketType.PULL);
                 Socket push1 = context.socket(SocketType.PUSH);
                 Socket push2 = context.socket(SocketType.PUSH)) {
                String endpoint1 =
                        pull1.bind("inproc://receive-any-loser-1-" + UUID.randomUUID());
                String endpoint2 =
                        pull2.bind("inproc://receive-any-loser-2-" + UUID.randomUUID());
                push1.connect(endpoint1);
                push2.connect(endpoint2);
                push1.waitConnected(1, Duration.ofSeconds(5));
                push2.waitConnected(1, Duration.ofSeconds(5));

                CompletableFuture<ReceiveEvent> either = OMQ.receiveAny(pull1, pull2);
                push1.send("one-" + attempt);
                push2.send("two-" + attempt);

                ReceiveEvent event = either.get(5, TimeUnit.SECONDS);
                Socket loser = event.socket() == pull1 ? pull2 : pull1;
                String expected = event.socket() == pull1 ? "two-" + attempt : "one-" + attempt;

                assertEquals(expected, loser.receive(Duration.ofSeconds(5)).orElseThrow().text());
            }
        }
    }

    @Test
    void receiveAnyOnABusySocketHoldsUpNoOtherSocket() throws Exception {
        try (Context context = OMQ.context();
             Socket idle = context.socket(SocketType.PULL);
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH);
             Socket busy = context.socket(SocketType.PULL)) {
            push.connect(pull.bind(TestSupport.inprocEndpoint("java-receive-any-busy")));
            CompletableFuture.runAsync(busy::receive);
            Thread heldUp;
            do {
                // Waits for the receive, if that has begun.
                heldUp = Thread.ofPlatform().daemon().start(() -> OMQ.receiveAny(idle, busy));
                heldUp.join(100);
            } while (!heldUp.isAlive());

            CompletableFuture<ReceiveEvent> event =
                    CompletableFuture.supplyAsync(() -> OMQ.receiveAny(pull).join());
            push.send("message");
            assertEquals("message", event.get(5, TimeUnit.SECONDS).message().text());
            CompletableFuture.runAsync(idle::close).get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void receiveAnyDurationCompletesWithMessage() throws Exception {
        try (Context context = OMQ.context();
             Socket pull1 = context.socket(SocketType.PULL);
             Socket pull2 = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            pull1.bind("tcp://127.0.0.1:0");
            String endpoint2 = pull2.bind("tcp://127.0.0.1:0");
            push.connect(endpoint2);
            push.waitConnected(1, Duration.ofSeconds(5));

            CompletableFuture<Optional<ReceiveEvent>> either =
                    OMQ.receiveAny(Duration.ofSeconds(5), pull1, pull2);
            push.send("timed-any");

            ReceiveEvent event = either.get(5, TimeUnit.SECONDS).orElseThrow();
            assertEquals(pull2, event.socket());
            assertEquals("timed-any", event.message().text());
        }
    }

    @Test
    void receiveAnyDurationCompletesEmptyOnTimeout() throws Exception {
        try (Context context = OMQ.context();
             Socket pull1 = context.socket(SocketType.PULL);
             Socket pull2 = context.socket(SocketType.PULL)) {
            pull1.bind("tcp://127.0.0.1:0");
            pull2.bind("tcp://127.0.0.1:0");

            CompletableFuture<Optional<ReceiveEvent>> either =
                    OMQ.receiveAny(Duration.ofMillis(20), pull1, pull2);

            assertTrue(either.get(5, TimeUnit.SECONDS).isEmpty());
        }
    }

    @Test
    void canceledReceiveAnyDoesNotConsumeNextMessage() throws Exception {
        try (Context context = OMQ.context();
             Socket pull1 = context.socket(SocketType.PULL);
             Socket pull2 = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            pull1.bind("tcp://127.0.0.1:0");
            String endpoint2 = pull2.bind("tcp://127.0.0.1:0");
            push.connect(endpoint2);
            push.waitConnected(1, Duration.ofSeconds(5));

            CompletableFuture<ReceiveEvent> either = OMQ.receiveAny(pull1, pull2);
            assertTrue(either.cancel(true));
            Thread.sleep(50);

            push.send("after-cancel");

            assertEquals(
                    "after-cancel", pull2.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void receiveAnyRejectsDuplicateSockets() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            assertThrows(IllegalArgumentException.class, () -> OMQ.receiveAny(pull, pull));
        }
    }

    @Test
    void receiveAnyRejectsEmptyAndNullSockets() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            assertThrows(IllegalArgumentException.class, () -> OMQ.receiveAny(new Socket[0]));
            assertThrows(NullPointerException.class, () -> OMQ.receiveAny(pull, null));
            assertThrows(NullPointerException.class, () -> OMQ.receiveAny((Socket) null, pull));
        }
    }

    @Test
    void asyncOperationsOnClosedSocketCompleteExceptionally() throws Exception {
        try (Context context = OMQ.context()) {
            Socket pull = context.socket(SocketType.PULL);
            Socket push = context.socket(SocketType.PUSH);
            pull.close();
            push.close();

            assertInstanceOf(ClosedException.class,
                    assertThrowsExecution(pull.receiveAsync()).getCause());
            assertInstanceOf(ClosedException.class,
                    assertThrowsExecution(push.sendAsync("closed")).getCause());
        }
    }

    @Test
    void sendAsyncDoesNotWaitForEarlierSends() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            // Without a peer, the socket takes neither message.
            push.send("one");
            CompletableFuture<CompletableFuture<Void>> call =
                    CompletableFuture.supplyAsync(() -> push.sendAsync("two"));
            CompletableFuture<Void> sent = call.get(5, TimeUnit.SECONDS);
            assertFalse(sent.isDone());

            push.connect(pull.bind(TestSupport.inprocEndpoint("java-send-async-order")));

            assertEquals("one", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
            assertEquals("two", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
            sent.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void messagesStayAfterCompleteAsync() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind(TestSupport.inprocEndpoint("java-complete-async")));
            Message instead = Message.text("instead");
            for (int i = 0; i < 100; i++) {
                CompletableFuture<Message> received =
                        pull.receiveAsync().completeAsync(() -> instead);
                assertEquals(instead, received.get(5, TimeUnit.SECONDS));
                push.send("kept " + i);

                assertEquals("kept " + i,
                        pull.receive(Duration.ofSeconds(5)).map(Message::text).orElse("nothing"));
            }
        }
    }

    @Test
    void waitingReceiveKeepsItsSocketOpen() throws Exception {
        try (Context context = OMQ.context();
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = TestSupport.inprocEndpoint("java-dropped-socket");
            CompletableFuture<Message> received = receiveWithoutSocket(context, endpoint);
            for (int i = 0; i < 10; i++) {
                System.gc();
                Thread.sleep(20);
            }

            push.connect(endpoint);
            push.send("still open");

            assertEquals("still open", received.get(5, TimeUnit.SECONDS).text());
        }
    }

    private static CompletableFuture<Message> receiveWithoutSocket(
            Context context, String endpoint) {
        Socket pull = context.socket(SocketType.PULL);
        pull.bind(endpoint);
        return pull.receiveAsync();
    }

    @Test
    void receivedMessagesAreCollected() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind(TestSupport.inprocEndpoint("java-collected")));
            List<WeakReference<Message>> received = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                push.send("message");
                received.add(new WeakReference<>(pull.receiveAsync().get(5, TimeUnit.SECONDS)));
                push.send("message");
                received.add(new WeakReference<>(
                        OMQ.receiveAny(pull).get(5, TimeUnit.SECONDS).message()));
            }

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (received.stream().anyMatch(message -> message.get() != null)) {
                assertTrue(System.nanoTime() < deadline, "received messages stay reachable");
                System.gc();
            }
        }
    }

    @Test
    void callbackCanWaitForAnotherMessage() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind("tcp://127.0.0.1:0"));
            CountDownLatch waiting = new CountDownLatch(1);
            CompletableFuture<String> second = pull.receiveAsync().thenApply(first -> {
                waiting.countDown();
                return pull.receive(Duration.ofSeconds(5)).map(Message::text).orElse("nothing");
            });

            push.send("one");
            assertTrue(waiting.await(5, TimeUnit.SECONDS));
            push.send("two");

            assertEquals("two", second.get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void callbackCanCloseSocketsAndContext() throws Exception {
        Context context = OMQ.context();
        try {
            Socket pull = context.socket(SocketType.PULL);
            Socket push = context.socket(SocketType.PUSH);
            push.connect(pull.bind("tcp://127.0.0.1:0"));
            CompletableFuture<Void> closed = pull.receiveAsync().thenAccept(message -> {
                pull.close();
                context.close();
            });

            push.send("last");

            closed.get(5, TimeUnit.SECONDS);
        } finally {
            context.close();
        }
    }

    @Test
    void callbackDoesNotHoldUpAWaitingThread() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind(TestSupport.inprocEndpoint("java-callback-wait")));
            CompletableFuture<Message> received = pull.receiveAsync();
            CountDownLatch joined = new CountDownLatch(1);
            CompletableFuture<Boolean> callback = received.thenApply(message -> {
                try {
                    return joined.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    return false;
                }
            });
            CompletableFuture<Void> sent = CompletableFuture.runAsync(() -> push.send("one"));

            assertEquals("one", received.join().text());
            joined.countDown();

            assertTrue(callback.get(10, TimeUnit.SECONDS));
            sent.get(5, TimeUnit.SECONDS);
        }
    }

    private static ExecutionException assertThrowsExecution(CompletableFuture<?> future)
            throws InterruptedException, java.util.concurrent.TimeoutException {
        try {
            future.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException error) {
            return error;
        }
        throw new AssertionError("future completed successfully");
    }
}
