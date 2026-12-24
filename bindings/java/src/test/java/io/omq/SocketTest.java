package io.omq;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

final class SocketTest {
    @Test
    void pushPullRoundTrip() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));
            push.send("hello");

            Message received = pull.receive(Duration.ofSeconds(5)).orElseThrow();
            assertEquals("hello", received.text());
        }
    }

    @Test
    void multipartRoundTrip() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            push.send(Message.multipart(
                    "route".getBytes(StandardCharsets.UTF_8),
                    "body".getBytes(StandardCharsets.UTF_8)));

            Message received = pull.receive(Duration.ofSeconds(5)).orElseThrow();
            assertEquals(2, received.partCount());
            assertArrayEquals("route".getBytes(StandardCharsets.UTF_8), received.part(0));
            assertArrayEquals("body".getBytes(StandardCharsets.UTF_8), received.part(1));
        }
    }

    @Test
    void receiveBytesReturnsSinglePartBody() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            push.send("bytes");

            assertArrayEquals(
                    "bytes".getBytes(StandardCharsets.UTF_8),
                    pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow());
        }
    }

    @Test
    void sendBytesCopiesBeforeCallerCanMutate() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));
            byte[] body = new byte[128];
            body[0] = 7;
            body[127] = 9;

            push.send(body);
            body[0] = 42;
            body[127] = 43;

            byte[] received = pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow();
            assertEquals(128, received.length);
            assertEquals(7, received[0]);
            assertEquals(9, received[127]);
        }
    }

    @Test
    void sendBytesFastPathPreservesEmptyAndOrder() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            push.send(new byte[0]);
            for (int i = 0; i < 64; i++) {
                byte[] body = new byte[128];
                body[0] = (byte) i;
                body[127] = (byte) (255 - i);
                push.send(body);
            }

            assertEquals(0, pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow().length);
            for (int i = 0; i < 64; i++) {
                byte[] received = pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow();
                assertEquals(128, received.length);
                assertEquals((byte) i, received[0]);
                assertEquals((byte) (255 - i), received[127]);
            }
        }
    }

    @Test
    void sendBytesLargeFallbackPreservesOrderAndRingReuse() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://send-large-fallback-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));
            byte[] large = new byte[17 * 1024 * 1024 + 3];
            large[0] = 7;
            large[large.length - 1] = 9;

            push.send("before");
            push.send(large);
            push.send("after");

            assertEquals("before", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
            byte[] received = pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow();
            assertEquals(large.length, received.length);
            assertEquals(7, received[0]);
            assertEquals(9, received[received.length - 1]);
            assertEquals("after", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void sendBytesReusesRingForLargeBodiesOfAnySize() {
        int mib = 1024 * 1024;
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://send-large-sizes-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            for (int size : new int[] {9 * mib, 12 * mib, 1_000, 16 * mib, 10 * mib}) {
                byte[] body = new byte[size];
                body[0] = 7;
                body[size - 1] = 9;
                assertTimeoutPreemptively(Duration.ofSeconds(5), () -> push.send(body));
                assertArrayEquals(body, pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow());
            }
        }
    }

    @Test
    void sendBytesFastPathOrdersBeforeMultipartSend() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://send-mixed-order-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            push.send("first");
            push.send(Message.multipart(utf8("route"), utf8("body")));
            push.send("last");

            assertEquals("first", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
            Message multipart = pull.receive(Duration.ofSeconds(5)).orElseThrow();
            assertEquals(2, multipart.partCount());
            assertArrayEquals(utf8("route"), multipart.part(0));
            assertArrayEquals(utf8("body"), multipart.part(1));
            assertEquals("last", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void sendsPastTheRingNeedNoReceiverForEarlierBytes() {
        Message multipart = Message.multipart(utf8("route"), utf8("body"));
        // Too large for a copy, so it keeps its ring slot until it is received.
        byte[] kept = new byte[1_000];
        byte[] large = new byte[16 * 1024 * 1024 + 1];
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind("inproc://send-past-ring-" + UUID.randomUUID()));
            push.waitConnected(1, Duration.ofSeconds(5));

            List<Runnable> sends = List.of(
                    () -> push.send(multipart),
                    () -> assertTrue(push.send(multipart, Duration.ofSeconds(5))),
                    () -> trySendUntilAccepted(push, multipart),
                    () -> push.sendAsync(multipart).join(),
                    () -> push.send(large));
            for (Runnable send : sends) {
                push.send(kept);
                assertTimeoutPreemptively(Duration.ofSeconds(5), send::run);
            }

            for (int i = 0; i < sends.size(); i++) {
                assertArrayEquals(kept, pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow());
                Message received = pull.receive(Duration.ofSeconds(5)).orElseThrow();
                assertEquals(i < sends.size() - 1 ? 2 : 1, received.partCount());
            }
        }
    }

    @Test
    void trySendStaysBehindBytesOfMutedSocket() {
        for (int round = 0; round < 20; round++) {
            String endpoint = "inproc://send-muted-order-" + UUID.randomUUID();
            try (Context context = OMQ.context();
                 Socket pull = context.socket(SocketType.PULL);
                 Socket push = context.socket(SocketType.PUSH)) {
                push.bind(endpoint);
                push.send("first");
                CompletableFuture<Void> second = CompletableFuture.runAsync(
                        () -> trySendUntilAccepted(push, Message.multipart(utf8("route"), utf8("body"))));
                pull.connect(endpoint);

                assertEquals("first", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
                assertEquals(2, pull.receive(Duration.ofSeconds(5)).orElseThrow().partCount());
                second.join();
            }
        }
    }

    private static void trySendUntilAccepted(Socket socket, Message message) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!socket.trySend(message)) {
            assertTrue(System.nanoTime() < deadline, "trySend was never accepted");
            Thread.onSpinWait();
        }
    }

    @Test
    void sendBytesPoolExhaustionAndReusePreserveVariableBodies() {
        int count = 4_000;
        int[] sizes = {0, 16, 55, 56, 64, 127, 128, 255, 256, 257};
        for (SocketType sender : new SocketType[] {SocketType.PUSH, SocketType.SCATTER}) {
            SocketType receiver = sender == SocketType.PUSH ? SocketType.PULL : SocketType.GATHER;
            try (Context context = OMQ.context();
                 Socket pull = context.socket(receiver).receiveHighWaterMark(count);
                 Socket push = context.socket(sender).sendHighWaterMark(count)) {
                push.connect(pull.bind("inproc://send-pool-" + UUID.randomUUID()));
                push.waitConnected(1, Duration.ofSeconds(5));
                for (int round = 0; round < 3; round++) {
                    // Retain more pooled bodies than the pool can hold before receiving.
                    for (int i = 0; i < count; i++) {
                        byte[] body = new byte[sizes[i % sizes.length]];
                        Arrays.fill(body, (byte) (i + round));
                        if (body.length > 0) {
                            body[0] = (byte) (i >>> 8);
                        }
                        push.send(body);
                        Arrays.fill(body, (byte) 0x5a);
                    }
                    for (int i = 0; i < count; i++) {
                        byte[] expected = new byte[sizes[i % sizes.length]];
                        Arrays.fill(expected, (byte) (i + round));
                        if (expected.length > 0) {
                            expected[0] = (byte) (i >>> 8);
                        }
                        assertArrayEquals(expected, pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow());
                    }
                    // The JNI overload must follow the final ring send, including inline bodies.
                    push.send(new byte[16]);
                    push.send(Message.text("last"));
                    assertArrayEquals(new byte[16], pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow());
                    assertEquals("last", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
                }
            }
        }
    }

    @Test
    void receiveBytesRejectsMultipart() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            push.send(Message.multipart("a".getBytes(), "b".getBytes()));

            assertThrows(
                    IllegalStateException.class,
                    () -> pull.receiveBytes(Duration.ofSeconds(5)));
        }
    }

    @Test
    void receiveBytesHandlesMessageLargerThanFfmPayloadRing() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://receive-large-external-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));
            byte[] body = new byte[5 * 1024 * 1024 + 17];
            body[0] = 7;
            body[body.length - 1] = 9;

            push.send(body);
            byte[] received = pull.receiveBytes(Duration.ofSeconds(5)).orElseThrow();

            assertEquals(body.length, received.length);
            assertEquals(7, received[0]);
            assertEquals(9, received[received.length - 1]);
        }
    }

    @Test
    void tryReceiveBytesReturnsEmptyWhenNoMessageAvailable() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            pull.bind("tcp://127.0.0.1:0");

            assertFalse(pull.tryReceiveBytes().isPresent());
        }
    }

    @Test
    void receiveIntoFillsHeapByteBufferAndAdvancesPosition() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://receive-into-heap-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            byte[] storage = "xx.......yy".getBytes(StandardCharsets.UTF_8);
            ByteBuffer destination = ByteBuffer.wrap(storage);
            destination.position(2);
            destination.limit(9);
            push.send("payload");

            OptionalInt count = pull.receiveInto(destination, Duration.ofSeconds(5));

            assertEquals(7, count.orElseThrow());
            assertEquals(9, destination.position());
            assertEquals("xxpayloadyy", new String(storage, StandardCharsets.UTF_8));
        }
    }

    @Test
    void receiveIntoFillsDirectByteBuffer() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://receive-into-direct-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            ByteBuffer destination = ByteBuffer.allocateDirect(16);
            destination.position(1);
            push.send("direct");

            assertEquals(6, pull.receiveInto(destination));
            assertEquals(7, destination.position());
            destination.flip();
            destination.position(1);
            byte[] out = new byte[6];
            destination.get(out);
            assertArrayEquals("direct".getBytes(StandardCharsets.UTF_8), out);
        }
    }

    @Test
    void receiveIntoTimeoutReturnsEmptyAndKeepsPosition() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            pull.bind("inproc://receive-into-timeout-" + UUID.randomUUID());
            ByteBuffer destination = ByteBuffer.allocate(8);
            destination.position(3);

            assertTrue(pull.receiveInto(destination, Duration.ofMillis(10)).isEmpty());
            assertTrue(pull.tryReceiveInto(destination).isEmpty());
            assertEquals(3, destination.position());
        }
    }

    @Test
    void receiveIntoRejectsTooSmallDestination() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://receive-into-overflow-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            ByteBuffer destination = ByteBuffer.allocate(3);
            push.send("toolong");

            assertThrows(
                    BufferOverflowException.class,
                    () -> pull.receiveInto(destination, Duration.ofSeconds(5)));
            assertEquals(0, destination.position());
        }
    }

    @Test
    void receiveIntoRejectsReadOnlyDestination() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://receive-into-read-only-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            ByteBuffer destination = ByteBuffer.allocate(8).asReadOnlyBuffer();
            push.send("readonly");

            assertThrows(
                    ReadOnlyBufferException.class,
                    () -> pull.receiveInto(destination, Duration.ofSeconds(5)));
            assertEquals(0, destination.position());
        }
    }

    @Test
    void receiveIntoRejectsMultipart() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://receive-into-multipart-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            push.send(Message.multipart("a".getBytes(), "b".getBytes()));

            assertThrows(
                    IllegalStateException.class,
                    () -> pull.receiveInto(ByteBuffer.allocate(8), Duration.ofSeconds(5)));
        }
    }

    @Test
    void virtualThreadReceiveWaitsThroughAsyncPath() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://virtual-receive-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            CompletableFuture<Message> received = new CompletableFuture<>();
            Thread thread = Thread.ofVirtual().start(() -> {
                try {
                    received.complete(pull.receive());
                } catch (Throwable error) {
                    received.completeExceptionally(error);
                }
            });

            try {
                Thread.sleep(50);
                push.send("loom");
                assertEquals("loom", received.get(5, TimeUnit.SECONDS).text());
            } finally {
                thread.join(5_000);
            }
        }
    }

    @Test
    void virtualThreadReceiveTimeoutReturnsEmpty() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            pull.bind("inproc://virtual-receive-timeout-" + UUID.randomUUID());

            CompletableFuture<Optional<Message>> received = new CompletableFuture<>();
            Thread thread = Thread.ofVirtual().start(() -> {
                try {
                    received.complete(pull.receive(Duration.ofMillis(20)));
                } catch (Throwable error) {
                    received.completeExceptionally(error);
                }
            });

            try {
                assertTrue(received.get(5, TimeUnit.SECONDS).isEmpty());
            } finally {
                thread.join(5_000);
            }
        }
    }

    @Test
    void virtualThreadReceiveUnblocksWhenSocketCloses() throws Exception {
        Context context = OMQ.context();
        Socket pull = context.socket(SocketType.PULL);
        pull.bind("inproc://virtual-receive-close-" + UUID.randomUUID());

        CompletableFuture<Throwable> received = new CompletableFuture<>();
        Thread receiver = Thread.ofVirtual().start(() -> {
            try {
                pull.receive();
                received.complete(null);
            } catch (Throwable error) {
                received.complete(error);
            }
        });

        Thread.sleep(50);
        CompletableFuture<Void> closed = new CompletableFuture<>();
        Thread closer = Thread.ofPlatform().daemon().start(() -> {
            try {
                pull.close();
                closed.complete(null);
            } catch (Throwable error) {
                closed.completeExceptionally(error);
            }
        });

        boolean closeCompleted = false;
        try {
            closed.get(1, TimeUnit.SECONDS);
            closeCompleted = true;
            Throwable error = received.get(1, TimeUnit.SECONDS);
            assertTrue(error instanceof ClosedException, "receive should fail with ClosedException");
            receiver.join(5_000);
            closer.join(5_000);
        } finally {
            if (closeCompleted) {
                context.close();
            }
        }
    }

    @Test
    void platformThreadReceiveUnblocksWhenSocketCloses() throws Exception {
        Context context = OMQ.context();
        Socket pull = context.socket(SocketType.PULL);
        pull.bind("inproc://platform-receive-close-" + UUID.randomUUID());

        CompletableFuture<Throwable> received = new CompletableFuture<>();
        Thread receiver = Thread.ofPlatform().daemon().start(() -> {
            try {
                pull.receive();
                received.complete(null);
            } catch (Throwable error) {
                received.complete(error);
            }
        });

        Thread.sleep(50);
        CompletableFuture<Void> closed = new CompletableFuture<>();
        Thread closer = Thread.ofPlatform().daemon().start(() -> {
            try {
                pull.close();
                closed.complete(null);
            } catch (Throwable error) {
                closed.completeExceptionally(error);
            }
        });

        boolean closeCompleted = false;
        try {
            closed.get(1, TimeUnit.SECONDS);
            closeCompleted = true;
            Throwable error = received.get(1, TimeUnit.SECONDS);
            assertTrue(error instanceof ClosedException, "receive should fail with ClosedException");
            receiver.join(5_000);
            closer.join(5_000);
        } finally {
            if (closeCompleted) {
                context.close();
            }
        }
    }

    @Test
    void platformThreadReceiveCloseRace() throws Exception {
        try (Context context = OMQ.context()) {
            for (int i = 0; i < 100; i++) {
                Socket pull = context.socket(SocketType.PULL);
                pull.bind("inproc://platform-receive-close-race-" + UUID.randomUUID());
                CountDownLatch start = new CountDownLatch(1);
                CompletableFuture<Throwable> received = new CompletableFuture<>();
                CompletableFuture<Void> closed = new CompletableFuture<>();

                Thread receiver = Thread.ofPlatform().daemon().start(() -> {
                    try {
                        start.await();
                        pull.receive();
                        received.complete(null);
                    } catch (Throwable error) {
                        received.complete(error);
                    }
                });
                Thread closer = Thread.ofPlatform().daemon().start(() -> {
                    try {
                        start.await();
                        pull.close();
                        closed.complete(null);
                    } catch (Throwable error) {
                        closed.completeExceptionally(error);
                    }
                });

                start.countDown();
                closed.get(1, TimeUnit.SECONDS);
                Throwable error = received.get(1, TimeUnit.SECONDS);
                assertTrue(
                        error instanceof ClosedException,
                        "receive should fail with ClosedException");
                receiver.join(5_000);
                closer.join(5_000);
            }
        }
    }

    @Test
    void blockedSendUnblocksWhenSocketCloses() throws Exception {
        blockedSendUnblocksWhenSocketCloses(64 * 1024);
    }

    @Test
    void blockedPooledSendUnblocksWhenSocketCloses() throws Exception {
        blockedSendUnblocksWhenSocketCloses(64);
    }

    private static void blockedSendUnblocksWhenSocketCloses(int size) throws Exception {
        Context context = OMQ.context();
        Socket push = context.socket(SocketType.PUSH)
                .sendHighWaterMark(1)
                .transmitSlotCapacity(1_024);
        push.bind("inproc://blocked-send-close-" + UUID.randomUUID());
        byte[] body = new byte[size];
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Throwable> sent = new CompletableFuture<>();
        Thread sender = Thread.ofPlatform().daemon().start(() -> {
            try {
                started.countDown();
                while (true) {
                    push.send(body);
                }
            } catch (Throwable error) {
                sent.complete(error);
            }
        });

        assertTrue(started.await(1, TimeUnit.SECONDS));
        Thread.sleep(100);
        assertFalse(sent.isDone(), "send should be blocked before close");
        CompletableFuture<Void> closed = new CompletableFuture<>();
        Thread closer = Thread.ofPlatform().daemon().start(() -> {
            try {
                push.close();
                closed.complete(null);
            } catch (Throwable error) {
                closed.completeExceptionally(error);
            }
        });

        boolean closeCompleted = false;
        try {
            closed.get(1, TimeUnit.SECONDS);
            closeCompleted = true;
            Throwable error = sent.get(1, TimeUnit.SECONDS);
            assertTrue(error instanceof ClosedException, "send should fail with ClosedException");
            sender.join(5_000);
            closer.join(5_000);
        } finally {
            if (closeCompleted) {
                context.close();
            }
        }
    }

    @Test
    void timedSendSucceedsBeforeTimeout() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("inproc://timed-send-" + UUID.randomUUID());
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            assertTrue(push.send("timed", Duration.ofSeconds(5)));

            assertEquals("timed", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void timedSendReturnsFalseOnTimeout() {
        try (Context context = OMQ.context();
             Socket push = context.socket(SocketType.PUSH)) {
            push.bind("inproc://timed-send-timeout-" + UUID.randomUUID());

            assertFalse(push.send("blocked", Duration.ofMillis(10)));
        }
    }

    @Test
    void byteBufferSendDoesNotAdvancePosition() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            ByteBuffer buffer = ByteBuffer.wrap("xxpayloadyy".getBytes(StandardCharsets.UTF_8));
            buffer.position(2);
            buffer.limit(9);
            push.send(buffer);

            assertEquals("payload", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
            assertEquals(2, buffer.position());
            assertEquals(9, buffer.limit());
        }
    }

    @Test
    void trySendReturnsTrueWhenMessageAccepted() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            String endpoint = pull.bind("tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));

            assertTrue(push.trySend("try"));
            assertEquals("try", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void trySendReturnsFalseWhenNoPeerCanAccept() {
        try (Context context = OMQ.context();
             Socket push = context.socket(SocketType.PUSH)) {
            push.bind("tcp://127.0.0.1:0");

            assertFalse(push.trySend("mute"));
        }
    }

    @Test
    void requestReplyRoundTrip() {
        try (Context context = OMQ.context();
             Socket rep = context.socket(SocketType.REP);
             Socket req = context.socket(SocketType.REQ)) {
            String endpoint = rep.bind("tcp://127.0.0.1:0");
            req.connect(endpoint);
            req.waitConnected(1, Duration.ofSeconds(5));

            req.send("ping");
            assertEquals("ping", rep.receive(Duration.ofSeconds(5)).orElseThrow().text());
            rep.send("pong");
            assertEquals("pong", req.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void receiveTimeoutReturnsEmptyOptional() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            pull.bind("tcp://127.0.0.1:0");
            assertFalse(pull.receive(Duration.ofMillis(20)).isPresent());
        }
    }

    @Test
    void optionsCannotChangeAfterMaterialization() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL)) {
            pull.bind("tcp://127.0.0.1:0");
            assertThrows(OMQException.class, () -> pull.sendHighWaterMark(1));
        }
    }

    @Test
    void closeIsIdempotent() {
        Context context = OMQ.context();
        Socket pull = context.socket(SocketType.PULL);

        pull.close();
        pull.close();
        context.close();
        context.close();

        assertThrows(ClosedException.class, () -> pull.bind("tcp://127.0.0.1:0"));
        assertThrows(ClosedException.class, () -> context.socket(SocketType.PULL));
    }

    @Test
    void contextCloseClosesOpenSockets() {
        Context context = OMQ.context();
        Socket pull = context.socket(SocketType.PULL);

        context.close();

        assertThrows(ClosedException.class, () -> pull.bind("tcp://127.0.0.1:0"));
    }

    @Test
    void lz4TcpRoundTrip() {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL).compressionAutoTrain(true);
             Socket push = context.socket(SocketType.PUSH).compressionAutoTrain(true)) {
            String endpoint = pull.bind("lz4+tcp://127.0.0.1:0");
            push.connect(endpoint);
            push.waitConnected(1, Duration.ofSeconds(5));
            push.send("{\"kind\":\"json\",\"value\":42}");

            assertEquals("{\"kind\":\"json\",\"value\":42}",
                    pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
        }
    }

    @Test
    void closeWithZeroLingerDropsQueuedSendsAtOnce() {
        String endpoint = TestSupport.unboundTcpEndpoint();
        try (Context context = OMQ.context()) {
            Socket push = context.socket(SocketType.PUSH).linger(Duration.ofSeconds(30));
            push.connect(endpoint);
            push.send(Message.multipart(utf8("dropped"), utf8("message")));

            // close() would wait out the 30 s linger for a peer.
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> push.close(Duration.ZERO));

            try (Socket pull = context.socket(SocketType.PULL)) {
                pull.bind(endpoint);
                assertTrue(pull.receive(Duration.ofMillis(500)).isEmpty());
            }
        }
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
