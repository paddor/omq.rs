//! Direct external receive queue and bounded fallback admission.

use std::sync::Arc;

use omq_tokio::Message;
use omq_tokio::engine::{LatestReceiver, RecvSinkConfig};

pub(crate) struct RecvConsumers {
    fast: yring::Consumer<Message>,
    pump: yring::Consumer<Message>,
    prefer_pump: bool,
    /// With `CONFLATE`. No ring gets a message then.
    latest: Option<LatestReceiver>,
}

impl RecvConsumers {
    pub(crate) fn new(
        fast: yring::Consumer<Message>,
        pump: yring::Consumer<Message>,
        latest: Option<LatestReceiver>,
    ) -> Self {
        Self {
            fast,
            pump,
            prefer_pump: false,
            latest,
        }
    }

    /// Move on to the next ring once a departed peer's is empty. PAIR and
    /// CHANNEL connections all have a ring, and some stay empty.
    pub(crate) fn refresh(&mut self, config: Option<&Arc<RecvSinkConfig>>) {
        while self.fast.is_disconnected()
            && let Some(consumer) = config.and_then(|config| config.try_take_pending_consumer())
        {
            self.fast = consumer;
        }
    }

    #[expect(
        clippy::len_zero,
        reason = "length only chooses the source; failed pops register waiters"
    )]
    pub(crate) fn try_pop(&mut self) -> Option<(Message, bool)> {
        if self.prefer_pump && self.pump.len() > 0 {
            self.prefer_pump = false;
            return self.pump.prefetch_and_pop_with_full();
        }
        if let Some(message) = self.fast.prefetch_and_pop_with_full() {
            self.prefer_pump = true;
            return Some(message);
        }
        self.prefer_pump = false;
        self.pump.prefetch_and_pop_with_full().or_else(|| {
            let (message, _) = self.latest.as_ref()?.try_recv()?;
            Some((message, false))
        })
    }

    pub(crate) fn has_data(&self) -> bool {
        // Check both: each empty check registers its own producer wake.
        let fast_empty = self.fast.is_empty();
        let pump_empty = self.pump.is_empty();
        let latest = self.latest.as_ref();
        !fast_empty || !pump_empty || latest.is_some_and(|latest| !latest.is_empty())
    }
}
