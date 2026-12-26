package io.omq;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

/**
 * The result of a native task. Completing it from elsewhere, also by a timeout
 * or {@code cancel}, gives up the task, which then takes or sends no message.
 * If the task has finished before, its result counts.
 *
 * <p>The I/O thread that ran the task only hands over the result. A callback
 * that blocks there, or closes a socket, would wait for what only that thread
 * can do. So a thread that waits for this future completes it, or else a thread
 * of a pool.
 */
final class NativeFuture<T> extends CompletableFuture<T> {
    private static final AtomicLong THREADS = new AtomicLong();
    private static final Executor POOL = Executors.newCachedThreadPool(NativeFuture::newThread);

    private final Object lock = new Object();
    /** Whether only OMQ.java itself waits for this future, without callbacks. */
    private final boolean internal;
    /** Kept from being collected until this future is completed. */
    private Object open;
    /** Completed with the task's result, or once this future is completed from elsewhere. */
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private int waiting;
    private int ownDependents;
    private long task;
    private long result;
    private boolean finished;

    private NativeFuture(boolean internal, Object open) {
        this.internal = internal;
        this.open = open;
    }

    /**
     * A future for the application. The native task refers to it, and it refers to {@code socket}.
     * So the socket of a waiting call is not collected and closed.
     */
    static <T> NativeFuture<T> create(Socket socket) {
        return new NativeFuture<>(false, socket);
    }

    /** A future that the calling method waits for. */
    static <T> NativeFuture<T> internal() {
        return new NativeFuture<>(true, null);
    }

    private static Thread newThread(Runnable work) {
        Thread thread = new Thread(work, "omq-callback-" + THREADS.incrementAndGet());
        thread.setDaemon(true);
        thread.setContextClassLoader(NativeFuture.class.getClassLoader());
        return thread;
    }

    /** Runs {@code action}, which must not block, once this future is completed. */
    void whenDone(Runnable action) {
        synchronized (lock) {
            ownDependents++;
        }
        whenComplete((value, error) -> action.run());
    }

    void setNativeTask(long handle) {
        synchronized (lock) {
            task = handle;
        }
        if (isDone()) {
            giveUp();
        }
    }

    /** Called by the native task on an I/O thread when it has finished. */
    private void taskFinished(long nativeResult) {
        boolean awaited;
        synchronized (lock) {
            result = nativeResult;
            awaited = internal || waiting > 0;
        }
        ready.complete(null);
        if (!awaited) {
            deliverFromPool();
        }
    }

    private void deliverFromPool() {
        runInPool(this::deliver);
    }

    /** Runs work that may block on a thread of the pool, or on this one without memory for that. */
    static void runInPool(Runnable work) {
        try {
            POOL.execute(work);
        } catch (OutOfMemoryError noThread) {
            work.run();
        }
    }

    /** Completes this future with the task's result, unless another thread does. */
    @SuppressWarnings("unchecked")
    private void deliver() {
        long taken;
        synchronized (lock) {
            taken = result;
            result = 0;
        }
        if (taken == 0) {
            return;
        }
        try {
            super.complete((T) Native.asyncTaskResult(taken));
        } catch (Throwable error) {
            super.completeExceptionally(error);
        }
        giveUp();
    }

    private void startWaiting() {
        synchronized (lock) {
            waiting++;
        }
    }

    /** Leaves no result behind: the I/O thread may have counted on this thread. */
    private void stopWaiting() {
        boolean arrived;
        boolean callbacks;
        synchronized (lock) {
            waiting--;
            arrived = result != 0;
            callbacks = getNumberOfDependents() > ownDependents;
        }
        if (arrived && callbacks) {
            deliverFromPool();
        } else if (arrived) {
            deliver();
        }
    }

    @Override
    public T join() {
        if (!isDone()) {
            startWaiting();
            try {
                ready.join();
            } finally {
                stopWaiting();
            }
            awaitCompletion();
        }
        return super.join();
    }

    /**
     * Waits for the moment until another thread has completed this future. A wait in
     * {@code CompletableFuture} would run callbacks on this thread, and they may block.
     */
    private void awaitCompletion() {
        for (int i = 0; !isDone(); i++) {
            if (i < 100) {
                Thread.yield();
            } else {
                LockSupport.parkNanos(this, 50_000);
            }
        }
    }

    @Override
    public T get() throws InterruptedException, ExecutionException {
        if (!isDone()) {
            startWaiting();
            try {
                ready.get();
            } finally {
                stopWaiting();
            }
            awaitCompletion();
        }
        return super.get();
    }

    @Override
    public T get(long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        if (!isDone()) {
            startWaiting();
            try {
                ready.get(timeout, unit);
            } catch (TimeoutException timedOut) {
                // Thrown below, unless the result has arrived now.
            } finally {
                stopWaiting();
            }
            if (ready.isDone()) {
                awaitCompletion();
            }
        }
        return super.get(0, TimeUnit.NANOSECONDS);
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
        return giveUp() ? super.cancel(mayInterruptIfRunning) : awaitTask();
    }

    @Override
    public boolean complete(T value) {
        return giveUp() ? super.complete(value) : awaitTask();
    }

    @Override
    public CompletableFuture<T> completeAsync(Supplier<? extends T> supplier, Executor executor) {
        Objects.requireNonNull(supplier, "supplier");
        executor.execute(() -> {
            try {
                complete(supplier.get());
            } catch (Throwable error) {
                completeExceptionally(error);
            }
        });
        return this;
    }

    @Override
    public boolean completeExceptionally(Throwable ex) {
        return giveUp() ? super.completeExceptionally(ex) : awaitTask();
    }

    @Override
    public void obtrudeValue(T value) {
        giveUp();
        super.obtrudeValue(value);
    }

    @Override
    public void obtrudeException(Throwable ex) {
        giveUp();
        super.obtrudeException(ex);
    }

    /** Returns false if the task has finished and its result completes this future. */
    private boolean giveUp() {
        synchronized (lock) {
            open = null;
            if (task != 0) {
                finished = !Native.asyncTaskCancel(task);
                task = 0;
            }
            if (finished) {
                return false;
            }
        }
        ready.complete(null);
        return true;
    }

    private boolean awaitTask() {
        try {
            join();
        } catch (CancellationException | CompletionException ignored) {
            // The caller sees it in this future.
        }
        return false;
    }
}
