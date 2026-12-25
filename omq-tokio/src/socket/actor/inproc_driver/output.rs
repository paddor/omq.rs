//! What the relay sends to its partner.

use super::{InprocRelay, inproc_command_size};
use crate::transport::inproc::RelayControl;
use tokio::sync::mpsc;

impl InprocRelay {
    /// The partner is gone. Drop what is on the way to it, and give the queue
    /// back to its route. The relay goes on until the partner's own messages
    /// are delivered.
    pub(super) fn drop_output(&mut self) {
        self.pending.command = None;
        self.pending.outbound.clear();
        self.send.send_pipe_rx = crate::engine::SendPipeLease::default();
    }

    /// Send the held command to the partner. False if the partner is gone.
    pub(super) fn flush_command(&mut self) -> bool {
        let command = self.pending.command.take().unwrap();
        if let RelayControl::Command(command) = &command {
            let _ = self.budget.account(inproc_command_size(command));
        }

        match self.channels.out.control.try_send(command) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(command)) => self.pending.command = Some(command),
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        }

        true
    }

    /// Send the next queued message to the partner. False if it is gone.
    pub(super) fn flush_data(&mut self) -> bool {
        let message = self.pending.outbound.pop_front().unwrap();
        let _ = self.budget.account(message.byte_len());

        match self.channels.out.data.try_send(message) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(message)) => {
                self.pending.outbound.push_front(message);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        }

        true
    }

    pub(super) fn on_data(&mut self, data: Option<crate::engine::PeerDriverData>) {
        use crate::engine::PeerDriverData;

        match data {
            Some(PeerDriverData::SendMessage(message)) => {
                let _ = self.budget.account(message.byte_len());
                self.pending.outbound.push_back(message);
            }
            // Encoded wire bytes are for ZMTP peers. Inproc has no wire.
            Some(PeerDriverData::SendEncoded(_)) => {}
            None => self.open.data_inbox = false,
        }
    }

    /// Move one batch from the send pipe to `pending_out`. False once the
    /// pipe's producers are gone.
    pub(super) fn drain_send_pipe(&mut self) -> bool {
        let send_pipe_rx = self.send.send_pipe_rx.get_mut().unwrap();
        let drained = send_pipe_rx.drain_into(
            &mut self.send.send_pipe_batch,
            crate::routing::OUTBOUND_BATCH_MAX_MSGS,
            omq_proto::flow::max_batch_bytes(),
        );

        if drained == 0 {
            return !send_pipe_rx.is_disconnected();
        }

        for message in self.send.send_pipe_batch.drain(..) {
            let _ = self.budget.account(message.byte_len());
            self.pending.outbound.push_back(message);
        }

        true
    }
}
