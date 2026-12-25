//! Source claims, one held message per source, and targeted receive waits.

use super::{
    Arc, Budget, Bytes, Error, GivenBack, Message, Ordering, PausedSource, PeerReceiver,
    QueueState, ReceiveCell, RecvShared, Result, Weak, mpsc,
};

/// Opaque receive lane used for selective backpressure and retries.
/// A replacement peer gets a different lane even with the same logical identity.
/// Obtain a handle through [`ReceiveReceipt::lane`].
#[derive(Clone)]
pub struct ReceiveLane {
    inner: SourceOwner,
}

#[derive(Clone)]
enum SourceOwner {
    Peer(PeerSource),
    Fanin(super::super::fanin::Source),
}

#[derive(Clone)]
struct PeerSource {
    state: Arc<QueueState>,
    shared: Weak<RecvShared>,
}

impl PartialEq for ReceiveLane {
    fn eq(&self, other: &Self) -> bool {
        match (&self.inner, &other.inner) {
            (SourceOwner::Peer(a), SourceOwner::Peer(b)) => Arc::ptr_eq(&a.state, &b.state),
            (SourceOwner::Fanin(a), SourceOwner::Fanin(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for ReceiveLane {}

impl std::hash::Hash for ReceiveLane {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match &self.inner {
            SourceOwner::Peer(source) => {
                std::hash::Hash::hash(&0_u8, state);
                std::hash::Hash::hash(&Arc::as_ptr(&source.state), state);
            }
            SourceOwner::Fanin(source) => {
                std::hash::Hash::hash(&1_u8, state);
                std::hash::Hash::hash(source, state);
            }
        }
    }
}

impl std::fmt::Debug for ReceiveLane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.inner {
            SourceOwner::Peer(source) => f
                .debug_struct("ReceiveLane")
                .field("identity", &source.state.identity)
                .finish_non_exhaustive(),
            SourceOwner::Fanin(source) => source.fmt(f),
        }
    }
}

impl ReceiveLane {
    fn peer(&self) -> Result<&PeerSource> {
        match &self.inner {
            SourceOwner::Peer(source) => Ok(source),
            SourceOwner::Fanin(_) => Err(Error::Protocol(
                "receive lane belongs to another socket".into(),
            )),
        }
    }

    pub(in crate::socket) fn fanin(&self) -> Result<&super::super::fanin::Source> {
        match &self.inner {
            SourceOwner::Fanin(source) => Ok(source),
            SourceOwner::Peer(_) => Err(Error::Protocol(
                "receive lane belongs to another socket".into(),
            )),
        }
    }
}

/// Owns a lane's FIFO claim, and for PEER the claimed message's receive memory
/// charge. Drop after admitting or discarding the message to resume that lane.
/// The claim ends with its connection. Until then, all other receive calls skip
/// the lane. PULL and GATHER use their bounded lane storage plus this one
/// claimed message.
#[derive(Debug)]
pub struct ReceiveReceipt {
    lane: Option<ReceiveLane>,
    identity: Option<omq_proto::Identity>,
    /// Charge of the claimed message. `None` if this claims no lane.
    claimed_bytes: Option<usize>,
}

impl ReceiveReceipt {
    /// Claimed receive lane, when supported. ROUTER receipts have no lane.
    pub fn lane(&self) -> Option<&ReceiveLane> {
        self.lane.as_ref()
    }

    /// Logical peer identity, when supplied by an identity-routing socket.
    pub fn identity(&self) -> Option<&[u8]> {
        self.identity.as_ref().map(AsRef::as_ref)
    }

    /// Clone the logical peer identity without copying its allocation.
    pub fn identity_bytes(&self) -> Option<Bytes> {
        self.identity.as_ref().map(omq_proto::Identity::to_bytes)
    }

    /// Original sender snapshot, independent of current routing and lane lifetime.
    pub fn peer_identity(&self) -> Option<&omq_proto::Identity> {
        self.identity.as_ref()
    }

    pub(in crate::socket) fn take_identity(&mut self) -> Option<omq_proto::Identity> {
        self.identity.take()
    }

    pub(in crate::socket) fn inert(identity: Option<omq_proto::Identity>) -> Self {
        Self {
            lane: None,
            identity,
            claimed_bytes: None,
        }
    }

    pub(in crate::socket) fn from_fanin(source: super::super::fanin::Source, bytes: usize) -> Self {
        Self {
            lane: Some(ReceiveLane {
                inner: SourceOwner::Fanin(source),
            }),
            identity: None,
            claimed_bytes: Some(bytes),
        }
    }

    pub(in crate::socket) fn fanin_claim(&self) -> Result<(&super::super::fanin::Source, usize)> {
        let source = self.lane.as_ref().ok_or_else(|| {
            Error::Protocol("unshift requires a receipt with a lane claim".into())
        })?;

        Ok((source.fanin()?, self.claimed_bytes.unwrap_or(0)))
    }

    pub(in crate::socket) fn forget_claim(&mut self) {
        self.lane = None;
    }
}

impl Drop for ReceiveReceipt {
    fn drop(&mut self) {
        if let Some(source) = &self.lane {
            match &source.inner {
                SourceOwner::Peer(source) => {
                    if let Some(bytes) = self.claimed_bytes
                        && source.state.release_claim()
                    {
                        source.state.budget.release(1, bytes);
                        if let Some(shared) = source.shared.upgrade() {
                            shared.source_changed();
                            source.state.data.notify_changed();
                        }
                    }
                }
                SourceOwner::Fanin(source) => source.release_claim(),
            }
        }
    }
}

/// Failed return of a message. The caller retains the original message.
#[derive(Debug)]
pub struct UnshiftError {
    /// Reason the receipt could not be returned to this socket/lane.
    pub error: Error,
    /// Message returned to the caller for retry or discard.
    pub message: Message,
}

impl std::fmt::Display for UnshiftError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for UnshiftError {}

impl PeerReceiver {
    pub(super) fn process_source_changes(&mut self) {
        // Read before the swap: a write per receive would pull the shared
        // line away from the driver, which reads `closed` beside it per push.
        // A flag set after this load is seen at the next receive, as it would
        // be after a swap.
        if self.shared.control_pending.load(Ordering::Acquire) == 0 {
            return;
        }

        let work = self.shared.control_pending.swap(0, Ordering::AcqRel);
        if work & RecvShared::CLAIM_CHANGED != 0 {
            self.process_claim_changes();
        }

        if work & RecvShared::PEER_DEPARTED != 0 {
            self.close_departed_queues();
        }
    }

    fn process_claim_changes(&mut self) {
        // At most max_peers entries, one per registered lane. Flags coalesce
        // churn and receipt release without retaining historical generations.
        let mut index = 0;

        while index < self.paused.len() {
            let state = &self.paused[index].state;
            let status = state.status.load(Ordering::Acquire);
            let retired = status & QueueState::LIVE != QueueState::LIVE;

            if !retired && status & QueueState::CLAIMED != 0 {
                index += 1;
                continue;
            }

            let entry = self.paused.swap_remove(index);
            if let Some(receiver) = &mut self.receiver {
                let _ = receiver.resume(&entry.state.lane);
            }

            let PausedSource { state, held, bytes } = entry;
            let claimed = state.release_claim();
            if let Some(message) = held {
                // Nobody can target the lane any more. Ordinary receives take
                // the held message, and the unread rest after it.
                self.given_back.push_back(GivenBack {
                    state,
                    message,
                    bytes,
                });
                self.observed_empty = false;
            } else if claimed {
                // The receipt's owner has the message. It must not take room
                // from the next connection.
                state.budget.release(1, bytes);
            }
        }
    }

    /// Kept out of the ordinary receive, which only checks for such messages.
    #[cold]
    pub(super) fn receive_given_back(&mut self) -> Result<Message> {
        let next = self.given_back.pop_front().ok_or(Error::WouldBlock)?;
        next.state.budget.release(1, next.bytes);
        self.observed_empty = false;
        self.wake_waiter();
        let identity = next.state.identity.clone();

        Ok(Message::with_identity(identity, next.message))
    }

    fn belongs(&self, source: &PeerSource) -> bool {
        source
            .shared
            .upgrade()
            .is_some_and(|shared| Arc::ptr_eq(&shared, &self.shared))
    }

    /// Take one message and claim its lane until the receipt is released.
    pub(crate) fn try_recv_with_receipt(
        &mut self,
        source: Option<&ReceiveLane>,
    ) -> Result<(ReceiveReceipt, Message)> {
        let source = source.map(ReceiveLane::peer).transpose()?;
        self.process_source_changes();
        // A targeted wait must not hold back charges of plain receives.
        self.deferred.flush();

        if self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }

        if let Some(source) = source {
            return self.try_recv_from_source(source);
        }

        if let Some(next) = self.given_back.pop_front() {
            return Ok((self.deliver(next.state, next.bytes), next.message));
        }

        self.shared.data.begin_drain();
        let receiver = self.receiver.as_mut().ok_or(Error::Closed)?;
        let Ok((lane, mut item)) = receiver.with_lane_ids().try_recv_fair() else {
            self.observed_empty = true;
            receiver.release_consumed();
            if self.departed {
                self.close_departed_queues();
            }

            if self.shared.data.clear_after(true) {
                self.shared.blocking.wake();
            }

            return Err(Error::WouldBlock);
        };

        let state = self.sources.resolve(lane, item.announce.take()).clone();
        Ok((self.deliver(state, item.bytes), item.message))
    }

    fn try_recv_from_source(&mut self, source: &PeerSource) -> Result<(ReceiveReceipt, Message)> {
        if !self.belongs(source) {
            return Err(Error::Protocol(
                "receive lane belongs to another socket".into(),
            ));
        }

        if !source.state.live() {
            return Err(Error::Closed);
        }

        if let Some(entry) = self
            .paused
            .iter_mut()
            .find(|entry| Arc::ptr_eq(&entry.state, &source.state))
        {
            let message = entry.held.take().ok_or(Error::WouldBlock)?;
            let bytes = Some(entry.bytes);
            return Ok((self.receipt(source.state.clone(), bytes), message));
        }

        let receiver = self.receiver.as_mut().ok_or(Error::Closed)?;
        let mut item = match receiver.try_recv_from(&source.state.lane) {
            Ok(item) => item,
            Err(mpsc::TryRecvError::Empty) => {
                receiver.release_consumed();
                return Err(Error::WouldBlock);
            }
            Err(mpsc::TryRecvError::Disconnected) => return Err(Error::Closed),
        };

        let state = self
            .sources
            .resolve(source.state.lane, item.announce.take())
            .clone();
        if !Arc::ptr_eq(&state, &source.state) {
            // Since the check above, the next connection took over the lane.
            self.given_back.push_back(GivenBack {
                state,
                message: item.message,
                bytes: item.bytes,
            });
            self.shared.mark();
            return Err(Error::Closed);
        }

        Ok((self.deliver(state, item.bytes), item.message))
    }

    /// The receipt for a message that left its lane. It claims the lane, and
    /// with it the message's charge, only while the connection lasts.
    fn deliver(&mut self, state: Arc<QueueState>, bytes: usize) -> ReceiveReceipt {
        let claimed_bytes = self.claim(&state, bytes).then_some(bytes);
        if claimed_bytes.is_none() {
            state.budget.release(1, bytes);
        }

        self.observed_empty = false;
        self.wake_waiter();

        self.receipt(state, claimed_bytes)
    }

    fn claim(&mut self, state: &Arc<QueueState>, bytes: usize) -> bool {
        let paused = state.live()
            && self
                .receiver
                .as_mut()
                .is_some_and(|receiver| receiver.pause(&state.lane).is_ok());
        if !paused {
            return false;
        }

        self.paused.push(PausedSource {
            state: state.clone(),
            held: None,
            bytes,
        });
        if !state.claim() {
            // The connection ended since the check above.
            self.shared.source_changed();
        }

        true
    }

    fn receipt(&self, state: Arc<QueueState>, claimed_bytes: Option<usize>) -> ReceiveReceipt {
        ReceiveReceipt {
            identity: Some(state.identity.clone()),
            lane: Some(ReceiveLane {
                inner: SourceOwner::Peer(PeerSource {
                    state,
                    shared: Arc::downgrade(&self.shared),
                }),
            }),
            claimed_bytes,
        }
    }

    pub(crate) async fn recv_with_receipt(
        receiver: &ReceiveCell<Self>,
        source: Option<&ReceiveLane>,
    ) -> Result<(ReceiveReceipt, Message)> {
        let peer_source = source.map(ReceiveLane::peer).transpose()?;
        let shared = receiver.lock().shared.clone();

        loop {
            let seen = peer_source.map(|source| source.state.data.generation());
            let result = receiver.lock().try_recv_with_receipt(source);

            match result {
                Err(Error::WouldBlock) => {}
                result => return result,
            }

            if let Some(source) = peer_source {
                source
                    .state
                    .data
                    .changed_after(seen.expect("source generation"))
                    .await;
            } else {
                let _waiter = Self::wait(receiver);
                shared.data.ready().await;
            }
        }
    }

    pub(crate) fn unshift(
        &mut self,
        mut receipt: ReceiveReceipt,
        mut message: Message,
    ) -> std::result::Result<(), UnshiftError> {
        self.process_source_changes();
        let error = if self.shared.closed.load(Ordering::Acquire) {
            Some(Error::Closed)
        } else if let Some(source) = receipt.lane.as_ref().and_then(|source| source.peer().ok()) {
            if !self.belongs(source) {
                Some(Error::Protocol("receipt belongs to another socket".into()))
            } else if !source.state.live() {
                Some(Error::Closed)
            } else {
                None
            }
        } else {
            Some(Error::Protocol(
                "unshift requires a receipt with a lane claim".into(),
            ))
        };

        if let Some(error) = error {
            return Err(UnshiftError { error, message });
        }

        let source = receipt
            .lane
            .as_ref()
            .expect("validated receipt")
            .peer()
            .expect("validated source");

        let Some(entry) = self
            .paused
            .iter_mut()
            .find(|entry| Arc::ptr_eq(&entry.state, &source.state))
        else {
            return Err(UnshiftError {
                error: Error::Closed,
                message,
            });
        };

        if entry.held.is_some() {
            return Err(UnshiftError {
                error: Error::Protocol("receive source already holds a message".into()),
                message,
            });
        }

        message.bound_storage();
        if Budget::charge(&message) > entry.bytes {
            return Err(UnshiftError {
                error: Error::Protocol("message exceeds its receipt's storage charge".into()),
                message,
            });
        }

        entry.held = Some(message);
        source.state.data.notify_changed();
        receipt.lane = None;

        Ok(())
    }
}
