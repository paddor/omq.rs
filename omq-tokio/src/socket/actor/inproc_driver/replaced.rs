//! The end of a connection whose PEER identity went over to a new one.

use super::{InprocChannels, InprocRelay};
use crate::Message;
use crate::engine::RecvSink;
use crate::engine::last_input::LastInput;
use omq_proto::flow::DrainBudget;
use std::task::Poll;
use tokio_util::sync::CancellationToken;

/// What a replaced connection still has to deliver. A client that closed and
/// started again can connect before its last messages left the relay.
pub(super) struct ReplacedInput {
    sink: RecvSink,
    /// The output stays open, though unused: a partner that is still closing
    /// would drop the rest of its messages at the end of its input.
    channels: InprocChannels,
    last: LastInput,
    until: CancellationToken,
    max_message_size: Option<usize>,
}

impl InprocRelay {
    /// The undelivered input, if a newer connection ended this one.
    pub(super) fn into_replaced_input(mut self) -> Option<ReplacedInput> {
        if !self.cancel.is_cancelled() || self.closing.requested || !self.open.receive {
            return None;
        }

        // The activation always arrives before the replacement.
        if !self.data_plane_active
            && let Ok(command) = self.channels.inbox.try_recv()
        {
            let _ = self.on_command(Some(command));
        }

        let sink = self.receive.recv_sink?;
        let until = sink.finishes_until()?;
        self.settle.close();

        Some(ReplacedInput {
            sink,
            channels: self.channels,
            last: LastInput::new(),
            until,
            max_message_size: self.max_message_size,
        })
    }
}

impl ReplacedInput {
    /// Deliver ahead of the new connection, which waits for this, until the
    /// partner is gone or [`LastInput`] ends the wait for more. Ends early once
    /// the socket receives nothing more.
    pub(super) async fn deliver(mut self) {
        let until = self.until.clone();
        tokio::select! {
            biased;
            () = until.cancelled() => {}
            () = self.deliver_all() => {}
        }
    }

    async fn deliver_all(&mut self) {
        let mut budget = DrainBudget::new(64, 64 * 1024);
        loop {
            while self.sink.peer_blocked() {
                self.sink.receive_space_ready().await;
                if !self.sink.retry_peer_pending() {
                    return;
                }
            }

            let Some(message) = self.next().await else {
                return;
            };
            let size = message.max_message_size_len();
            if self.max_message_size.is_some_and(|max| size > max)
                || self.sink.try_deliver(message).is_err()
                || self.last.used_up()
            {
                return;
            }

            if !budget.account(size) {
                self.channels.in_rx.data.release_consumed();
                tokio::task::yield_now().await;
                budget.reset();
            }
        }
    }

    async fn next(&mut self) -> Option<Message> {
        let Self { channels, last, .. } = self;
        let message = std::future::poll_fn(|cx| match channels.in_rx.data.poll_recv(cx) {
            Poll::Pending => last.poll_end(cx).map(|()| None),
            ready @ Poll::Ready(_) => ready,
        })
        .await;
        last.received(message.as_ref().map_or(0, Message::max_message_size_len));

        message
    }
}
