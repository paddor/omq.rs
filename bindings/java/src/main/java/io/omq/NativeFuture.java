package io.omq;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

/**
 * The result of a native task. Completing it from elsewhere, also by a timeout
 * or {@code cancel}, gives up the task, which then takes or sends no message.
 * If the task has finished before, its result counts.
 */
final class NativeFuture<T> extends CompletableFuture<T> {
    private final Object lock = new Object();
    private long task;
    private boolean finished;

    void setNativeTask(long handle) {
        synchronized (lock) {
            task = handle;
        }
        if (isDone()) {
            giveUp();
        }
    }

    /** Called by the native task when it has finished. */
    @SuppressWarnings("unchecked")
    private void taskFinished(long result) {
        try {
            super.complete((T) Native.asyncTaskResult(result));
        } catch (Throwable error) {
            super.completeExceptionally(error);
        }
        giveUp();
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

    /** Returns false if the task has finished and is about to complete this future. */
    private boolean giveUp() {
        synchronized (lock) {
            if (task != 0) {
                finished = !Native.asyncTaskCancel(task);
                task = 0;
            }
            return !finished;
        }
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
