//! The transport of an active connection.

use super::replaced::Input;
use crate::engine::driver::DriverWrite;
use crate::network_limit::{Lane, PacedRead, PacedWrite};
use futures::FutureExt;
use std::io;
use tokio::io::AsyncWriteExt;

/// Stream halves after activation, paced by the context's network limits.
/// The writer is declared first so it drops first, as the old locals did.
pub(super) struct PacedIo<R, W> {
    pub(super) writer: PacedWrite<W>,
    pub(super) reader: Input<R>,
    /// The peer waits for the writer to shut down.
    pub(super) owes_shutdown: bool,
}

impl<R, W: DriverWrite> PacedIo<R, W> {
    pub(super) fn new(reader: R, writer: W, network: &Lane) -> Self {
        Self {
            writer: PacedWrite::new(writer, network.egress()),
            reader: Input::new(PacedRead::new(reader, network.ingress())),
            owes_shutdown: false,
        }
    }

    /// Close the transport. `end_output` flushed the writer, so that one poll
    /// shuts it down. Without a wait, the actor cannot abort the task before.
    pub(super) fn close(mut self) {
        if self.owes_shutdown {
            let _ = self.writer.shutdown().now_or_never();
        }
    }
}

/// End the output. A peer that closed first waits for the shutdown of the
/// writer. That one only follows in [`PacedIo::close`].
pub(super) async fn end_output<W: DriverWrite>(
    writer: &mut PacedWrite<W>,
    peer_closed_first: bool,
) -> io::Result<()> {
    if peer_closed_first {
        writer.flush().await
    } else {
        writer.shutdown().await
    }
}
