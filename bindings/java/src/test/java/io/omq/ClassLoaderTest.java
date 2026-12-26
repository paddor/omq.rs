package io.omq;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.URL;
import java.net.URLClassLoader;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * OMQ.java in a class loader other than the system class loader, as in an application server or an
 * executable jar.
 */
final class ClassLoaderTest {
    @Test
    void nativeThreadsUseTheClassesOfTheirSocket() throws Exception {
        URL[] paths = {location(Socket.class), location(ClassLoaderTest.class)};
        try (URLClassLoader loader = new OwnClasses(paths)) {
            Object calls = loader.loadClass(Calls.class.getName())
                    .getDeclaredConstructor()
                    .newInstance();

            assertEquals(
                    List.of("async", "any", "from", "sent", "authenticated"),
                    ((Callable<?>) calls).call());
        }
    }

    private static URL location(Class<?> type) {
        return type.getProtectionDomain().getCodeSource().getLocation();
    }

    /** Loads OMQ.java itself instead of asking its parent. */
    private static final class OwnClasses extends URLClassLoader {
        OwnClasses(URL[] paths) {
            super(paths);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.startsWith("io.omq.")) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                return loaded != null ? loaded : findClass(name);
            }
        }
    }

    /** Runs in the other class loader. */
    public static final class Calls implements Callable<List<String>> {
        @Override
        public List<String> call() throws Exception {
            try (Context context = OMQ.context();
                 Socket pull = context.socket(SocketType.PULL);
                 Socket push = context.socket(SocketType.PUSH);
                 Socket router = context.socket(SocketType.ROUTER);
                 Socket dealer = context.socket(SocketType.DEALER)) {
                push.connect(pull.bind("inproc://class-loader"));
                dealer.connect(router.bind("inproc://class-loader-router"));

                var async = pull.receiveAsync();
                push.send("async");
                String first = async.get(5, TimeUnit.SECONDS).text();
                var any = OMQ.receiveAny(pull);
                push.send("any");
                String second = any.get(5, TimeUnit.SECONDS).message().text();
                var from = router.recvFromAsync();
                dealer.sendAsync("from").get(5, TimeUnit.SECONDS);
                String third = from.get(5, TimeUnit.SECONDS).message().text();
                push.sendAsync("sent").get(5, TimeUnit.SECONDS);
                String fourth = pull.receive(Duration.ofSeconds(5)).orElseThrow().text();
                return List.of(first, second, third, fourth, authenticate(context));
            }
        }

        private static String authenticate(Context context) {
            try (Socket server = context.socket(SocketType.PULL)
                         .plainServer(peer -> "user".equals(peer.username().orElseThrow()));
                 Socket client = context.socket(SocketType.PUSH).plainClient("user", "secret")) {
                client.connect(server.bind("tcp://127.0.0.1:0"));
                client.waitConnected(1, Duration.ofSeconds(5));
                return "authenticated";
            }
        }
    }
}
