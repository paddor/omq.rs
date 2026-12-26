package io.omq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

final class VirtualThreadTest {
    @Test
    void waitingSendsLeaveCarriersToOtherVirtualThreads() throws Exception {
        int senders = 2 * Runtime.getRuntime().availableProcessors();
        int messages = 20;
        CountDownLatch started = new CountDownLatch(senders);
        List<String> endpoints = new ArrayList<>();
        List<CompletableFuture<Void>> sends = new ArrayList<>();
        try (Context context = OMQ.context()) {
            for (int i = 0; i < senders; i++) {
                String endpoint = TestSupport.inprocEndpoint("java-virtual-send");
                endpoints.add(endpoint);
                Socket socket = context.socket(SocketType.DEALER).sendHighWaterMark(1);
                socket.connect(endpoint);
                sends.add(startVirtual(() -> {
                    started.countDown();
                    // Without a peer, most of these wait.
                    for (int message = 0; message < messages; message += 2) {
                        socket.send("sent");
                        assertTrue(socket.send("sent", Duration.ofSeconds(60)));
                    }
                }));
            }

            assertTrue(started.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < senders; i++) {
                assertFalse(sends.get(i).isDone());
                try (Socket peer = context.socket(SocketType.DEALER)) {
                    peer.bind(endpoints.get(i));
                    for (int message = 0; message < messages; message++) {
                        assertEquals("sent",
                                peer.receive(Duration.ofSeconds(5)).orElseThrow().text());
                    }
                }
                sends.get(i).get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void sendsKeepTheirOrder() throws Exception {
        int messages = 20_000;
        try (Context context = OMQ.context();
             Socket pull = context.socket(SocketType.PULL).receiveHighWaterMark(16);
             Socket push = context.socket(SocketType.PUSH).sendHighWaterMark(16)) {
            push.connect(pull.bind(TestSupport.inprocEndpoint("java-virtual-order")));
            CompletableFuture<Void> sent = startVirtual(() -> {
                for (int i = 0; i < messages; i++) {
                    String body = Integer.toString(i);
                    if (i % 1000 == 999) {
                        push.send(Message.multipart(body.getBytes(), new byte[0]));
                    } else if (i % 1000 == 499) {
                        assertTrue(push.send(body, Duration.ofSeconds(60)));
                    } else {
                        push.send(body);
                    }
                }
            });

            for (int i = 0; i < messages; i++) {
                byte[] body = pull.receive(Duration.ofSeconds(5)).orElseThrow().part(0);
                assertEquals(Integer.toString(i), new String(body));
            }
            sent.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void timedSendGivesUp() throws Exception {
        try (Context context = OMQ.context();
             Socket push = context.socket(SocketType.PUSH)) {
            push.send("waits for a peer");
            CompletableFuture<Void> given = startVirtual(() -> {
                assertFalse(push.send("late", Duration.ofMillis(20)));
                assertFalse(push.send("late", Duration.ZERO));
            });
            given.get(5, TimeUnit.SECONDS);

            try (Socket pull = context.socket(SocketType.PULL)) {
                push.connect(pull.bind(TestSupport.inprocEndpoint("java-virtual-timeout")));
                push.send("next");
                assertEquals("waits for a peer",
                        pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
                assertEquals("next", pull.receive(Duration.ofSeconds(5)).orElseThrow().text());
            }
        }
    }

    private static CompletableFuture<Void> startVirtual(Runnable body) {
        CompletableFuture<Void> end = new CompletableFuture<>();
        Thread.startVirtualThread(() -> {
            try {
                body.run();
                end.complete(null);
            } catch (Throwable error) {
                end.completeExceptionally(error);
            }
        });
        return end;
    }
}
