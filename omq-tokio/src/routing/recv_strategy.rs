//! Where the actor sends incoming messages.

use bytes::Bytes;

use omq_proto::message::Message;
use omq_proto::proto::SocketType;
use omq_proto::routing::{RecvCategory, recv_category};

use super::IdentityRecv;

/// Recv-side policy.
#[derive(Debug)]
pub(crate) enum RecvStrategy {
    None,
    FairQueue,
    Identity(IdentityRecv),
}

impl RecvStrategy {
    pub(crate) fn for_socket_type(t: SocketType) -> Self {
        match recv_category(t) {
            RecvCategory::None => Self::None,
            RecvCategory::Identity => Self::Identity(IdentityRecv::new()),
            RecvCategory::FairQueue => Self::FairQueue,
        }
    }

    pub(crate) fn connection_added(&mut self, peer_id: u64, peer_identity: Bytes) {
        match self {
            Self::None | Self::FairQueue => {}
            Self::Identity(ir) => ir.connection_added(peer_id, peer_identity),
        }
    }

    pub(crate) fn admitted(&mut self, peer_id: u64, identity: omq_proto::Identity) {
        if let Self::Identity(receiver) = self {
            receiver.admitted(peer_id, identity);
        }
    }

    pub(crate) fn connection_removed(&mut self, peer_id: u64) {
        match self {
            Self::None | Self::FairQueue => {}
            Self::Identity(ir) => ir.connection_removed(peer_id),
        }
    }

    /// Prepare an actor-routed receive: prepend the sender identity for
    /// identity routing, pass fair-queued messages through, or discard on
    /// send-only sockets. REQ/REP admission belongs to the socket handle.
    pub(crate) fn prepare_message(&self, peer_id: u64, msg: Message) -> Option<Message> {
        match self {
            Self::None => None,
            Self::FairQueue => Some(msg),
            Self::Identity(ir) => Some(ir.wrap(peer_id, msg)),
        }
    }
}
