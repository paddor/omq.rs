//! The end of a connection whose PEER identity went over to a new one.

use super::{
    AuthenticatedPermit, ControlPermit, DriverWrite, PacedIo, Session, Waits, WakeGate,
    control_inbox,
};
use crate::engine::RecvSink;
use crate::engine::last_input::LastInput;
use crate::network_limit::PacedRead;
use omq_proto::error::Result;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::sync::CancellationToken;

impl Session<'_> {
    /// Run the data plane. If the end is that another connection took over the
    /// identity, this one still delivers what its client sent: one that closed
    /// and started again can be back before its last messages were read.
    pub(super) async fn serve_to_the_end<'e, 'x, R, W, D, F, G, A, H, S>(
        &mut self,
        io: &mut PacedIo<R, W>,
        waits: &mut Waits<'_, D, F, G, A, H, S>,
    ) -> Result<()>
    where
        R: AsyncRead + Unpin,
        W: DriverWrite,
        D: Future<Output = Result<()>>,
        F: Future<Output = ControlPermit<'e>>,
        G: Fn() -> F,
        A: Future<Output = AuthenticatedPermit<'x>>,
        H: Fn() -> A,
        S: Future<Output = ()>,
    {
        self.serve(io, waits).await?;
        let Some(until) = self.finishes_until() else {
            return Ok(());
        };

        let _commands = self.only_read(io, waits, &until);
        self.serve(io, waits).await
    }

    /// Fires when a replaced connection can deliver nothing more. `None` if it
    /// was not replaced or has nothing to deliver.
    pub(super) fn finishes_until(&self) -> Option<CancellationToken> {
        if self.control.discard_receive {
            return None;
        }

        self.delivery
            .sink
            .as_ref()
            .and_then(RecvSink::finishes_until)
    }

    /// Turn a replaced connection into one that only reads, until its client
    /// has closed or [`LastInput`] ends the wait for more. The actor and the
    /// senders have let go of it. It writes nothing, but leaves the transport
    /// open: a client that is still closing would drop the rest of its output
    /// at the end of its input.
    ///
    /// Returns the other end of the empty command inbox, to hold on to.
    fn only_read<R, W, D, F, G, A, H, S>(
        &mut self,
        io: &mut PacedIo<R, W>,
        waits: &mut Waits<'_, D, F, G, A, H, S>,
        until: &CancellationToken,
    ) -> control_inbox::Sender {
        self.mark_slot_dead();
        self.transmit_slot = None;
        self.output.abandon();
        io.reader.last = Some(LastInput::new());

        self.cancel = until.child_token();
        waits.cancelled.set(self.cancel.clone().cancelled_owned());

        let (commands, inbox) = control_inbox::channel(1);
        self.inbox = inbox;
        waits.inbox_gate = WakeGate::new();

        commands
    }
}

/// The reader of an active connection. After [`Session::only_read`], it reports
/// the end of the input also when a wait for more is no longer worth it.
pub(super) struct Input<R> {
    reader: PacedRead<R>,
    last: Option<LastInput>,
}

impl<R> Input<R> {
    pub(super) fn new(reader: PacedRead<R>) -> Self {
        Self { reader, last: None }
    }

    /// Whether a network limit holds back the next read.
    pub(super) fn blocked(&self) -> bool {
        self.reader.blocked()
    }

    pub(super) fn cancel_wait(&mut self) {
        self.reader.cancel_wait();
        if let Some(last) = &mut self.last {
            last.pause();
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Input<R> {
    #[inline]
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let Self { reader, last } = self.get_mut();
        let Some(last) = last else {
            return Pin::new(reader).poll_read(cx, buf);
        };

        if last.used_up() {
            return Poll::Ready(Ok(()));
        }

        let filled = buf.filled().len();
        let result = Pin::new(&mut *reader).poll_read(cx, buf);
        if result.is_ready() {
            last.received(buf.filled().len() - filled);
        } else if reader.blocked() {
            last.pause();
        } else {
            return last.poll_end(cx).map(Ok);
        }

        result
    }
}
