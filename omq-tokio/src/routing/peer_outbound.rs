use std::sync::Arc;

use crate::engine::drop_later::discard;
use crate::engine::send_pipe::SendPreparation;
use crate::engine::signal::StateSignal;
use crate::engine::transmit_slot::{PeerTransmitSlot, TryFrameResult};
use crate::engine::{ActorPeerDriverHandle, PeerDriverData, SendPipeError};
use omq_proto::message::Message;

#[derive(Debug, Clone)]
pub(crate) enum PeerOutbound {
    Wire {
        slot: Arc<PeerTransmitSlot>,
        inbox: crate::engine::data_inbox::Sender,
        direct: Option<Arc<crate::socket::direct_writer::DirectTcpWriter>>,
    },
    Inbox(crate::engine::data_inbox::Sender),
    /// Direct delivery into an inproc peer's receive queue.
    Inproc(crate::transport::inproc::InprocSender),
}

impl PeerOutbound {
    pub(crate) fn watch_close(&self, progress: &Arc<StateSignal>) {
        match self {
            Self::Wire { slot, inbox, .. } => {
                slot.data_signal.watch_idle(progress);
                inbox.watch_close(progress);
            }
            Self::Inbox(inbox) => inbox.watch_close(progress),
            Self::Inproc(sender) => sender.watch_close(progress),
        }
    }

    #[cfg(feature = "dart")]
    pub(crate) fn validate_dart(
        &self,
        message: &Message,
        identity_prefix: bool,
    ) -> omq_proto::Result<()> {
        match self {
            Self::Wire { inbox, .. } | Self::Inbox(inbox) => {
                inbox.validate_dart(message, identity_prefix)
            }
            Self::Inproc(_) => Ok(()),
        }
    }

    pub(crate) fn bind(&self, lanes: &crate::engine::data_inbox::SenderLanes) -> Self {
        match self {
            Self::Wire {
                slot,
                inbox,
                direct,
            } => Self::Wire {
                slot: slot.clone(),
                inbox: lanes.bind(inbox),
                direct: direct.clone(),
            },
            Self::Inbox(inbox) => Self::Inbox(lanes.bind(inbox)),
            Self::Inproc(sender) => Self::Inproc(sender.clone()),
        }
    }

    pub(crate) fn from_handle(handle: &ActorPeerDriverHandle) -> Self {
        if let Some(sender) = &handle.routes.inproc {
            return Self::Inproc(sender.clone());
        }

        match handle.routes.transmit_slot {
            Some(ref slot) => Self::Wire {
                slot: slot.clone(),
                inbox: handle.data_inbox.clone(),
                direct: handle.routes.direct_tcp_writer.clone(),
            },
            None => Self::Inbox(handle.data_inbox.clone()),
        }
    }

    pub(crate) fn try_encode(&self, msg: &Message) -> TryFrameResult {
        match self.try_send(msg.clone()) {
            Ok(()) => TryFrameResult::Ok,
            Err(SendPipeError::Full(_)) => TryFrameResult::Full,
            Err(SendPipeError::Closed(_)) => TryFrameResult::Dead,
            #[cfg(feature = "dart")]
            Err(SendPipeError::Invalid(_)) => TryFrameResult::Dead,
        }
    }

    pub(crate) fn try_send(&self, msg: Message) -> Result<(), SendPipeError> {
        self.try_send_prepared(msg, SendPreparation::Plain)
    }

    pub(crate) fn try_send_prepared(
        &self,
        msg: Message,
        preparation: SendPreparation,
    ) -> Result<(), SendPipeError> {
        self.try_send_through(None, msg, preparation)
    }

    /// Send through this socket clone's inbox lane. Unlike [`Self::bind`], it
    /// copies only the lane handle.
    pub(crate) fn try_send_in(
        &self,
        lanes: &crate::engine::data_inbox::SenderLanes,
        msg: Message,
        preparation: SendPreparation,
    ) -> Result<(), SendPipeError> {
        self.try_send_through(Some(lanes), msg, preparation)
    }

    fn try_send_through(
        &self,
        lanes: Option<&crate::engine::data_inbox::SenderLanes>,
        msg: Message,
        preparation: SendPreparation,
    ) -> Result<(), SendPipeError> {
        #[cfg(feature = "dart")]
        self.validate_dart(&msg, matches!(preparation, SendPreparation::StripIdentity))
            .map_err(SendPipeError::Invalid)?;

        let (inbox, direct) = match self {
            Self::Wire {
                slot,
                inbox,
                direct,
            } => (inbox, direct.as_ref().map(|writer| (slot, writer))),
            Self::Inbox(inbox) => (inbox, None),
            Self::Inproc(sender) => return sender.try_send_prepared(msg, preparation),
        };

        let bound;
        let inbox = match lanes {
            Some(lanes) => {
                bound = lanes.bind(inbox);
                &bound
            }
            None => inbox,
        };

        let direct = direct.map(|(slot, writer)| (slot, writer.lock()));
        // OPTIMIZE: a direct write takes and returns an inbox permit only to
        // count as accepted work against graceful close. Counting it in the
        // inbox admission alone would skip the lane lock and lane counters.
        if direct.as_ref().is_some_and(|(_, state)| state.is_closed()) {
            return Err(SendPipeError::Closed(msg));
        }

        let permit = match inbox.try_reserve() {
            Ok(permit) => permit,
            Err(tokio::sync::mpsc::error::TrySendError::Full(())) => {
                return Err(SendPipeError::Full(msg));
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(())) => {
                return Err(SendPipeError::Closed(msg));
            }
        };

        let message = preparation.prepare(msg);
        if let Some((slot, mut state)) = direct {
            if state.try_send(slot, &message) == TryFrameResult::Ok {
                // Release reserved producer capacity before the payload's
                // destructor can call a binding buffer owner.
                drop(permit);
                discard(message);

                return Ok(());
            }

            state.queued();
            permit.send(PeerDriverData::SendMessage(message));
        } else {
            permit.send(PeerDriverData::SendMessage(message));
        }

        Ok(())
    }

    /// Whether a send can drop a message other than by returning it: one that
    /// it replaces, or one that it wrote itself. A caller that holds locks
    /// needs a [`DropLater`](crate::engine::drop_later::DropLater) then.
    pub(crate) fn discards(&self) -> bool {
        match self {
            Self::Wire { direct, .. } => direct.is_some(),
            Self::Inbox(_) => false,
            Self::Inproc(sender) => sender.discards(),
        }
    }

    pub(crate) fn is_alive(&self) -> bool {
        match self {
            Self::Wire { inbox, direct, .. } => {
                !inbox.is_closed()
                    && direct
                        .as_ref()
                        .is_none_or(|writer| !writer.lock().is_closed())
            }
            Self::Inbox(inbox) => !inbox.is_closed(),
            Self::Inproc(sender) => sender.is_alive(),
        }
    }

    /// Whether `try_send_in` would admit a message now.
    pub(crate) fn can_accept_in(&self, lanes: &crate::engine::data_inbox::SenderLanes) -> bool {
        match self {
            Self::Wire { inbox, .. } | Self::Inbox(inbox) => {
                self.is_alive() && lanes.bind(inbox).send_ready()
            }
            Self::Inproc(sender) => {
                sender.admission() == crate::transport::inproc::Admission::Ready
            }
        }
    }

    pub(crate) fn send_ready(&self) -> bool {
        let inbox = match self {
            Self::Wire { inbox, .. } | Self::Inbox(inbox) => inbox,
            Self::Inproc(sender) => return sender.has_space(),
        };

        !self.is_alive() || inbox.send_ready()
    }

    pub(crate) async fn wait_capacity(&self) {
        let inbox = match self {
            Self::Wire { inbox, .. } | Self::Inbox(inbox) => inbox,
            Self::Inproc(sender) => return sender.wait_space().await,
        };

        // The permit is only a wake condition; routing is retried afterward.
        // reserve() registers and rechecks capacity, including inproc inboxes.
        inbox.wait_capacity().await;
    }

    pub(crate) fn requires_per_peer_encoding(&self) -> bool {
        matches!(self, Self::Wire { slot, .. } if slot.has_transform)
    }

    pub(crate) fn is_wire(&self) -> bool {
        matches!(self, Self::Wire { .. })
    }

    #[cfg(feature = "ws")]
    pub(crate) fn is_ws(&self) -> bool {
        match self {
            Self::Wire { slot, .. } => slot.is_ws(),
            Self::Inbox(_) | Self::Inproc(_) => false,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Wire { slot, inbox, .. } => slot.is_empty() && inbox.is_empty(),
            Self::Inbox(tx) => tx.is_empty(),
            Self::Inproc(sender) => sender.is_empty(),
        }
    }

    pub(crate) fn inbox_space(&self) -> Option<Arc<StateSignal>> {
        match self {
            Self::Wire { inbox, .. } | Self::Inbox(inbox) => inbox.space(),
            Self::Inproc(sender) => Some(sender.space()),
        }
    }

    pub(crate) fn space_available(&self) -> Option<Arc<StateSignal>> {
        match self {
            Self::Wire { slot, inbox, .. } => {
                inbox.space().or_else(|| Some(slot.space_available.clone()))
            }
            Self::Inbox(inbox) => inbox.space(),
            Self::Inproc(sender) => Some(sender.space()),
        }
    }
}

#[cfg(test)]
mod tests;
