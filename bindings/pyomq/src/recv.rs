//! Direct external receive queue and bounded fallback admission.

use std::sync::Arc;

use omq_tokio::Message;
use omq_tokio::engine::{LatestReceiver, PeerRings, RecvSinkConfig};

pub(crate) struct RecvConsumers {
    rings: PeerRings,
    /// With `CONFLATE`. No ring gets a message then.
    latest: Option<LatestReceiver>,
}

impl RecvConsumers {
    pub(crate) fn new(rings: PeerRings, latest: Option<LatestReceiver>) -> Self {
        Self { rings, latest }
    }

    /// Move on to the next ring once a departed peer's is empty. PAIR and
    /// CHANNEL connections all have a ring, and some stay empty.
    pub(crate) fn refresh(&mut self, config: Option<&Arc<RecvSinkConfig>>) {
        self.rings.refresh(config);
    }

    /// The flag reports that a producer waits for space and must be woken, also
    /// without a message.
    pub(crate) fn try_pop(&mut self) -> (Option<Message>, bool) {
        let (message, wake) = self.rings.try_pop();
        let message = message.or_else(|| {
            let (message, _) = self.latest.as_ref()?.try_recv()?;
            Some(message)
        });
        (message, wake)
    }

    /// As [`Self::has_data`], without asking for a signal if there is nothing.
    pub(crate) fn has_message(&self) -> bool {
        let latest = self.latest.as_ref();
        self.rings.has_message() || latest.is_some_and(|latest| !latest.is_empty())
    }

    pub(crate) fn has_data(&mut self) -> bool {
        let latest = self.latest.as_ref();
        !self.rings.is_empty() || latest.is_some_and(|latest| !latest.is_empty())
    }
}
