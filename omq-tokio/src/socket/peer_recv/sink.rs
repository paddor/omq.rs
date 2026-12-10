//! Connection-owned receive producer. A full queue pauses only reading; the
//! connection driver still services replies, control commands and cancellation.

use std::task::{Context, Waker};

use super::slab::CopySlab;
use super::{Arc, Coordinated, Message, Ordering, QueueState, RecvItem, RecvShared, mpsc};

#[derive(Debug)]
pub(crate) struct PeerRecvSink {
    producer: Option<mpsc::Sender<RecvItem, Coordinated>>,
    waker: Waker,
    state: Arc<QueueState>,
    shared: Arc<RecvShared>,
    pending: Option<Message>,
    /// Messages sent since the last flush, at most one driver batch.
    unflushed: u32,
    /// The receiver has this lane's source state.
    announced: bool,
    slab: CopySlab,
}

impl PeerRecvSink {
    pub(super) fn new(
        producer: mpsc::Sender<RecvItem, Coordinated>,
        state: Arc<QueueState>,
        shared: Arc<RecvShared>,
    ) -> Self {
        Self {
            producer: Some(producer),
            waker: Waker::from(state.clone()),
            state,
            shared,
            pending: None,
            unflushed: 0,
            announced: false,
            slab: CopySlab::default(),
        }
    }

    fn alive(&self) -> bool {
        self.state.current()
            && self
                .producer
                .as_ref()
                .is_some_and(|producer| !producer.is_disconnected())
    }

    pub(crate) fn blocked(&self) -> bool {
        self.pending.is_some()
    }

    #[cfg(feature = "dart")]
    pub(crate) fn take_pending(&mut self) -> Option<Message> {
        let message = self.pending.take();
        if let Some(message) = &message
            && self.producer.as_mut().is_some_and(|producer| {
                producer
                    .poll_ready(&mut Context::from_waker(&self.waker))
                    .is_ready()
            })
            && self.state.budget.room(super::Budget::charge(message))
        {
            self.state.space.notify_changed();
        }

        message
    }

    #[cfg(feature = "dart")]
    pub(crate) fn dart_forward_to(&self, signal: &Arc<crate::engine::signal::DataSignal>) {
        self.state.space.dart_forward_to(signal);
        self.state.budget.space.dart_forward_to(signal);
    }

    pub(crate) fn push(&mut self, mut message: Message) -> bool {
        assert!(
            self.pending.is_none(),
            "drain must stop at a full PEER queue"
        );
        // Keep unknown byte owners from pinning arbitrarily large backing
        // allocations behind a small visible frame. Known buffers stay shared.
        message.bound_storage_with(&mut |src| self.slab.copy(src));

        if !self.alive() || self.state.budget.oversize(&message) {
            return false;
        }

        // Socket close stops application admission immediately, but outbound
        // messages may still drain during linger. Receiver drop cancels the
        // peer separately; merely starting socket close must not do that.
        if self.shared.closed.load(Ordering::Acquire) {
            return true;
        }

        let producer = self.producer.as_mut().expect("live receive producer");
        if producer.is_full() {
            self.pending = Some(message);
            return true;
        }

        let Some(bytes) = self.state.budget.reserve(&message) else {
            self.pending = Some(message);
            return true;
        };

        // The lane's first item tells the receiver its source.
        let announce = (!self.announced).then(|| self.state.clone());
        match producer.try_send_deferred(RecvItem {
            message,
            bytes,
            announce,
        }) {
            Ok(()) => {
                self.announced = true;
                self.unflushed += 1;
            }
            Err(mpsc::TrySendError::Full(item)) => {
                // fanring published the batch so far. Its receiver may release
                // those messages before the flush counts them: the socket
                // count then wraps for a moment and reads nonempty, the safe
                // side for its only use.
                self.pending = Some(item.message);
                self.state.budget.cancel(bytes);
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                self.state.budget.cancel(bytes);
                return false;
            }
        }

        true
    }

    pub(crate) fn retry_pending(&mut self) -> bool {
        if !self.alive() {
            return false;
        }

        if let Some(message) = self.pending.take() {
            if !self.push(message) {
                return false;
            }

            self.flush();
        }

        true
    }

    pub(crate) fn flush(&mut self) {
        if self.unflushed != 0 {
            // One socket count update, one fanring publication and one
            // external mark per driver batch, never per push. Relaxed: the
            // publication orders the add before any release of these
            // messages.
            self.shared.messages.fetch_add(
                std::mem::take(&mut self.unflushed) as usize,
                Ordering::Relaxed,
            );
            if let Some(producer) = &mut self.producer {
                producer.flush();
            }
            self.shared.mark();
            self.state.data.notify_changed();
        }
    }

    pub(crate) async fn ready(&mut self) {
        self.flush();
        let seen = self.state.space.generation();
        let budget_seen = self.state.budget.space.generation();

        if self.shared.closed.load(Ordering::Acquire) || !self.alive() {
            return;
        }

        if self
            .producer
            .as_mut()
            .expect("live receive producer")
            .poll_ready(&mut Context::from_waker(&self.waker))
            .is_pending()
        {
            self.state.space.changed_after(seen).await;
        } else if let Some(message) = &self.pending
            && !self.state.budget.room(super::Budget::charge(message))
        {
            self.state.budget.space.changed_after(budget_seen).await;
        }
    }
}

impl Drop for PeerRecvSink {
    fn drop(&mut self) {
        self.flush();
        // Publish disconnect before the external wake, so receive can retire
        // an empty ring without needing another connection to send data.
        self.producer.take();
        // Release the unqueued payload before waking the application.
        self.pending.take();

        if self.state.disconnect() {
            self.shared.source_changed();
        }

        self.state.data.notify_changed();
        self.state.space.notify_changed();
        self.shared.mark();
    }
}
