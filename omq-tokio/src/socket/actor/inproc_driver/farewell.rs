//! The message that a socket receives when the partner of a connection is gone.

use super::{InprocRelay, partner_left};
use crate::engine::peer_completion::CompletionProgress;
use omq_proto::TrySendError;

impl InprocRelay {
    /// Deliver the farewell behind what the partner sent, if the partner ended
    /// this connection. Waits for space as other messages do, unless this
    /// socket ends the connection now.
    pub(super) async fn deliver_farewell(&mut self, completion: &mut CompletionProgress) {
        let partner_gone = !self.open.control && !self.open.receive;
        let closing = self.closing.requested || self.closing.discard_receive;
        let farewell = self.messages.farewells.pop_front();
        let Some(mut farewell) = farewell.filter(|_| partner_gone && !closing) else {
            return;
        };

        loop {
            match self.try_deliver(farewell, completion) {
                Err(TrySendError::Full(message)) => farewell = message,
                Ok(()) | Err(_) => return,
            }

            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return,
                space = async {
                    if self.receive.actor_only() {
                        self.peer_out.ready().await.is_ok()
                    } else {
                        let gone = partner_left(&self.channels.out, None);
                        self.receive.space_ready(gone).await
                    }
                } => {
                    if !space {
                        return;
                    }
                }
            }
        }
    }
}
