package io.omq;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** {@code send(byte[])} on PUSH, which goes through a ring in native memory. */
final class SendRingTest {
    private static final int RING_BYTES = 16 << 20;

    @Test
    void bodiesOfAllSizesArriveUnchanged() throws Exception {
        int[] sizes = {
            0, 1, 0, 255, 256, 257, RING_BYTES / 2 + 1, RING_BYTES, RING_BYTES + 1, 0, RING_BYTES - 1, 3
        };
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL);
             Socket push = context.socket(SocketType.PUSH)) {
            push.connect(pull.bind("tcp://127.0.0.1:0"));
            CompletableFuture<Void> sent = CompletableFuture.runAsync(() -> {
                for (int i = 0; i < 2 * sizes.length; i++) {
                    push.send(body(sizes[i % sizes.length], i));
                }
            });

            for (int i = 0; i < 2 * sizes.length; i++) {
                assertArrayEquals(body(sizes[i % sizes.length], i),
                        pull.receiveBytes(Duration.ofSeconds(10)).orElseThrow());
            }
            sent.get(5, TimeUnit.SECONDS);
        }
    }

    private static byte[] body(int size, int value) {
        byte[] body = new byte[size];
        Arrays.fill(body, (byte) value);
        return body;
    }

    @Test
    void timeoutCoversTheWaitForEarlierSends() throws Exception {
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL).receiveHighWaterMark(1);
             Socket push = context.socket(SocketType.PUSH).sendHighWaterMark(1)) {
            push.connect(pull.bind(TestSupport.inprocEndpoint("java-timeout-ring")));
            while (push.send("fill", Duration.ofMillis(20))) {
                // Until the queues are full.
            }
            push.send("in the ring");
            CompletableFuture<Void> room = CompletableFuture.runAsync(
                    () -> pull.receive(Duration.ZERO),
                    CompletableFuture.delayedExecutor(1800, TimeUnit.MILLISECONDS));

            long start = System.nanoTime();
            boolean sent = push.send("late", Duration.ofSeconds(2));
            long millis = (System.nanoTime() - start) / 1_000_000L;

            assertFalse(sent);
            assertTrue(millis < 3500, "took " + millis + " ms");
            room.get(5, TimeUnit.SECONDS);
        }
    }
}
