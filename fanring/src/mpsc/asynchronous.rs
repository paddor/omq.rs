//! Runtime-independent futures over the synchronous MPSC rings.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::teardown::{Deferred, Teardown};

use super::receiver::{AdmitAll, ItemOnly, ReceiveOutput, WithLaneIds};
use super::{LaneId, LaneReceiver, Receiver, RecvError, SendError, Sender, TryRecvError};

impl<T, P: Teardown> Sender<T, P> {
    /// Wait asynchronously for capacity and publish one value.
    ///
    /// Success publishes immediately, as with `try_send`. No unpublished
    /// batch can prevent the receiver from making progress. Canceling before
    /// completion drops the unsent value and releases the waker registration;
    /// it consumes no capacity. Returns the value if the receiver disconnects.
    pub fn send_async(&mut self, value: T) -> SendFuture<'_, T, P> {
        SendFuture {
            sender: self,
            value: Some(value),
        }
    }

    /// Poll this sender's capacity without reserving a slot.
    ///
    /// Publishes a pending [deferred](Self::try_send_deferred) batch first,
    /// so the receiver can free the capacity it waits for.
    /// Registers only this producer's waker. A subsequent poll replaces the
    /// previous registration; `&mut self` excludes simultaneous send futures.
    /// Use [`cancel_send_wait`](Self::cancel_send_wait) when abandoning a
    /// manual poll. Returns `Err` when the receiver has disconnected.
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), SendError<()>>> {
        if self.producer.has_batch() {
            self.flush_batch();
        }
        if !self.is_disconnected() && self.producer.is_full() {
            // Unsignaled values can fill the lane, as in `before_wait`.
            self.flush();
            self.space_wait
                .register(&self.signal.space_waiter, cx.waker());
            if !self.is_disconnected() && self.producer.is_full() {
                return Poll::Pending;
            }
        }
        self.cancel_send_wait();
        Poll::Ready(if self.is_disconnected() {
            Err(SendError(()))
        } else {
            Ok(())
        })
    }

    /// Remove the waker retained by a pending manual `poll_ready` call.
    pub fn cancel_send_wait(&mut self) {
        self.space_wait.cancel(&self.signal.space_waiter);
    }
}

/// Future returned by [`Sender::send_async`].
pub struct SendFuture<'a, T, P: Teardown = Deferred> {
    sender: &'a mut Sender<T, P>,
    value: Option<T>,
}

impl<T, P: Teardown> std::fmt::Debug for SendFuture<'_, T, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SendFuture")
            .field("pending_value", &self.value.is_some())
            .finish_non_exhaustive()
    }
}

// No field is structurally pinned; values move into the ring on completion.
impl<T, P: Teardown> Unpin for SendFuture<'_, T, P> {}

impl<T, P: Teardown> Future for SendFuture<'_, T, P> {
    type Output = Result<(), SendError<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.sender.poll_ready(cx).is_pending() {
            return Poll::Pending;
        }
        let value = this.value.take().expect("send polled after completion");
        Poll::Ready(
            this.sender
                .try_send(value)
                .map_err(|error| SendError(error.into_inner())),
        )
    }
}

impl<T, P: Teardown> Drop for SendFuture<'_, T, P> {
    fn drop(&mut self) {
        self.sender.cancel_send_wait();
    }
}

/// Cancels the receiver's waker registration when a receive future drops.
struct CancelRecvWait<'a, T, P: Teardown>(&'a mut Receiver<T, P>);

impl<T, P: Teardown> Drop for CancelRecvWait<'_, T, P> {
    fn drop(&mut self) {
        self.0.cancel_recv_wait();
    }
}

impl<T, P: Teardown> Receiver<T, P> {
    /// Receive one value asynchronously.
    ///
    /// Consumed slots are released in batches, as with [`recv`](Self::recv),
    /// and before waiting. Use [`release_consumed`](Self::release_consumed) or
    /// [`recv_batch_into_async`](Self::recv_batch_into_async) to release them
    /// immediately.
    ///
    /// Cancellation before completion consumes no value and removes the
    /// receiver's waker. Final disconnect is reported only after all rings drain.
    pub async fn recv_async(&mut self) -> Result<T, RecvError> {
        self.recv_async_output::<ItemOnly>().await
    }

    async fn recv_async_output<O: ReceiveOutput<T, P>>(&mut self) -> Result<O::Item, RecvError> {
        let guard = CancelRecvWait(self);
        poll_fn(|cx| guard.0.poll_recv_output::<O>(cx)).await
    }

    /// Poll a receive, registering the channel's single receiver waker.
    ///
    /// Releases consumed slots in batches and before waiting, as
    /// [`recv_async`](Self::recv_async) does. When abandoning a manual poll,
    /// call [`cancel_recv_wait`](Self::cancel_recv_wait).
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvError>> {
        self.poll_recv_output::<ItemOnly>(cx)
    }

    fn poll_recv_output<O: ReceiveOutput<T, P>>(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<O::Item, RecvError>> {
        let mut result = self.try_recv_output::<O>();
        if matches!(result, Err(TryRecvError::Empty)) {
            self.release_paused();
            self.data_wait
                .register(&self.shared.data_waiter, cx.waker());
            result = self.try_recv_output::<O>();
        }
        match result {
            Ok(value) => {
                self.cancel_recv_wait();
                Poll::Ready(Ok(value))
            }
            Err(TryRecvError::Disconnected) => {
                self.release_consumed();
                self.cancel_recv_wait();
                Poll::Ready(Err(RecvError))
            }
            Err(TryRecvError::Empty) => Poll::Pending,
        }
    }

    /// Remove the waker retained by a pending manual `poll_recv` call.
    pub fn cancel_recv_wait(&mut self) {
        self.data_wait.cancel(&self.shared.data_waiter);
    }

    /// Append at most `limit` values, waiting only for the first value.
    ///
    /// Values already published are moved in bulk with the same lane rotation
    /// and per-lane FIFO order as [`recv_batch_into`](Self::recv_batch_into).
    /// Releases consumed slots in batches, including before returning. A zero
    /// limit succeeds even after disconnect. Reserve output capacity to avoid
    /// allocations while receiving. Cancellation before the first value leaves
    /// `output` unchanged; after that value this future completes without waiting.
    pub async fn recv_batch_into_async(
        &mut self,
        output: &mut Vec<T>,
        limit: usize,
    ) -> Result<usize, RecvError> {
        if limit == 0 {
            self.release_consumed();
            return Ok(0);
        }
        let mut received = self.drain_into(output, limit, &mut AdmitAll).received;
        if received == 0 {
            match self.recv_async().await {
                Ok(first) => {
                    output.push(first);
                    received = 1 + self.drain_into(output, limit - 1, &mut AdmitAll).received;
                }
                Err(error) => {
                    self.release_consumed();
                    return Err(error);
                }
            }
        }
        self.release_consumed();
        Ok(received)
    }
}

impl<T, P: Teardown> LaneReceiver<'_, T, P> {
    /// Receive a value and its source lane asynchronously.
    /// See [`Receiver::recv_async`] for capacity release and cancellation.
    pub async fn recv_async(&mut self) -> Result<(LaneId, T), RecvError> {
        self.receiver.recv_async_output::<WithLaneIds>().await
    }

    /// Poll a value and its source lane, using the receiver's single waker.
    /// See [`Receiver::poll_recv`] for capacity release and cancellation.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(LaneId, T), RecvError>> {
        self.receiver.poll_recv_output::<WithLaneIds>(cx)
    }

    /// Cancel the waker retained by a pending manual [`poll_recv`](Self::poll_recv).
    pub fn cancel_recv_wait(&mut self) {
        self.receiver.cancel_recv_wait();
    }
}
