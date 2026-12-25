use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use omq_proto::message::Message;

use super::signal::{DataSignal, StateSignal};
use super::transmit_slot::PeerTransmitSlot;

mod consumer;
mod lease;
mod producer;

pub(crate) use lease::{SendPipeHome, SendPipeLease};

const SEND_PIPE_LWM_DIVISOR: usize = 2;

/// Groups with a message waiting in a [`latest_per_group_pipe`].
const MAX_LATEST_GROUPS: usize = 1000;

/// Routing metadata is consumed only after capacity has been admitted.
#[derive(Debug, Clone, Copy)]
pub(crate) enum SendPreparation {
    Plain,
    StripIdentity,
}

impl SendPreparation {
    pub(crate) fn bytes(self, message: &Message) -> usize {
        let bytes = message.max_message_size_len();
        match self {
            Self::Plain => bytes,
            Self::StripIdentity => bytes.saturating_sub(
                message.part_slice(0).map_or(0, <[u8]>::len)
                    + std::mem::size_of::<omq_proto::message::Payload>(),
            ),
        }
    }

    pub(crate) fn prepare(self, mut message: Message) -> Message {
        if matches!(self, Self::StripIdentity) {
            message.discard_front();
        }

        message
    }
}

pub(crate) type SendPipeProducerHandle = Arc<Mutex<Option<SendPipeProducer>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SendPipeMode {
    Queue,
    Conflate,
}

#[derive(Debug)]
pub(crate) enum SendPipeError {
    Full(Message),
    Closed(Message),
    #[cfg(feature = "dart")]
    Invalid(omq_proto::Error),
}

/// What waits in a conflating pipe: the latest message, or with a capacity
/// above one the latest of each group.
#[derive(Debug)]
struct ConflateState {
    /// Oldest first.
    waiting: Mutex<VecDeque<Message>>,
    capacity: usize,
    producer_dropped: AtomicBool,
    consumer_dropped: AtomicBool,
}

impl ConflateState {
    fn new(capacity: usize) -> Self {
        Self {
            waiting: Mutex::default(),
            capacity,
            producer_dropped: AtomicBool::new(false),
            consumer_dropped: AtomicBool::new(false),
        }
    }

    /// Add a message in place of the one of its group. Without one, the oldest
    /// makes room in a full pipe. Returns the replaced message.
    fn replace(&self, msg: Message) -> Option<Message> {
        // Only then the first part is a group. It can be a large body.
        let by_group = self.capacity > 1;
        let mut waiting = self.waiting.lock().expect("conflate send pipe");
        let replaced = waiting
            .iter()
            .position(|old| by_group && old.part_slice(0) == msg.part_slice(0))
            .or((waiting.len() == self.capacity).then_some(0))
            .and_then(|index| waiting.remove(index));

        waiting.push_back(msg);
        replaced
    }

    fn take(&self) -> Option<Message> {
        self.waiting.lock().expect("conflate send pipe").pop_front()
    }

    fn is_empty(&self) -> bool {
        self.waiting.lock().expect("conflate send pipe").is_empty()
    }
}

#[derive(Debug)]
enum SendPipeProducerInner {
    Peer(super::peer_send::Producer),
    Queue(yring::Producer<Message>),
    Conflate(Arc<ConflateState>),
    /// Direct delivery into an inproc peer's receive queue.
    Inproc(crate::transport::inproc::InprocSender),
}

#[derive(Debug)]
enum SendPipeConsumerInner {
    Peer(super::peer_send::Consumer),
    Queue(yring::Consumer<Message>),
    Conflate(Arc<ConflateState>),
}

/// Producer half for the per-peer PUSH fast path.
///
/// `RoundRobinSend` owns these producers under one socket-level mutex. The
/// peer task owns the consumer and drains it without a producer-side lock.
#[derive(Debug)]
pub(crate) struct SendPipeProducer {
    inner: SendPipeProducerInner,
    #[cfg(feature = "dart")]
    dart: Option<omq_proto::SocketType>,
    direct_slot: Option<Arc<PeerTransmitSlot>>,
    data_signal: Arc<DataSignal>,
    space_available: Arc<StateSignal>,
    pub(crate) above_lwm: Arc<AtomicBool>,
    pending: bool,
}

/// Consumer half owned by a peer task.
#[derive(Debug)]
pub(crate) struct SendPipeConsumer {
    inner: SendPipeConsumerInner,
    data_signal: Arc<DataSignal>,
    space_available: Arc<StateSignal>,
    above_lwm: Arc<AtomicBool>,
    /// A drain freed space for a producer that found the queue full.
    freed_full: bool,
}

/// Wake and credit state shared by both halves of one pipe.
struct PipeSignals {
    data_signal: Arc<DataSignal>,
    space_available: Arc<StateSignal>,
    above_lwm: Arc<AtomicBool>,
}

impl PipeSignals {
    fn new() -> Self {
        Self {
            data_signal: Arc::new(DataSignal::new()),
            space_available: Arc::new(StateSignal::new()),
            above_lwm: Arc::new(AtomicBool::new(false)),
        }
    }

    fn producer(&self, inner: SendPipeProducerInner) -> SendPipeProducer {
        SendPipeProducer {
            inner,
            #[cfg(feature = "dart")]
            dart: None,
            direct_slot: None,
            data_signal: self.data_signal.clone(),
            space_available: self.space_available.clone(),
            above_lwm: self.above_lwm.clone(),
            pending: false,
        }
    }

    fn pair(
        self,
        producer: SendPipeProducerInner,
        consumer: SendPipeConsumerInner,
    ) -> (SendPipeProducer, SendPipeConsumer) {
        let producer = self.producer(producer);
        let consumer = SendPipeConsumer {
            inner: consumer,
            data_signal: self.data_signal,
            space_available: self.space_available,
            above_lwm: self.above_lwm,
            freed_full: false,
        };

        (producer, consumer)
    }
}

pub(crate) fn send_pipe(capacity: usize) -> (SendPipeProducer, SendPipeConsumer) {
    send_pipe_with_mode(capacity, SendPipeMode::Queue)
}

pub(crate) fn send_pipe_with_mode(
    capacity: usize,
    mode: SendPipeMode,
) -> (SendPipeProducer, SendPipeConsumer) {
    match mode {
        SendPipeMode::Queue => {
            let (producer, consumer) = super::queue_ring(capacity.max(1));
            PipeSignals::new().pair(
                SendPipeProducerInner::Queue(producer),
                SendPipeConsumerInner::Queue(consumer),
            )
        }
        SendPipeMode::Conflate => conflate_pipe(1),
    }
}

/// Pipe of a conflating RADIO to a peer that filters the groups itself. Only a
/// message of the same group replaces one, for the peer may not want the other.
pub(crate) fn latest_per_group_pipe() -> (SendPipeProducer, SendPipeConsumer) {
    conflate_pipe(MAX_LATEST_GROUPS)
}

fn conflate_pipe(capacity: usize) -> (SendPipeProducer, SendPipeConsumer) {
    let state = Arc::new(ConflateState::new(capacity));
    PipeSignals::new().pair(
        SendPipeProducerInner::Conflate(state.clone()),
        SendPipeConsumerInner::Conflate(state),
    )
}

pub(crate) fn peer_send_pipe(
    capacity: usize,
    options: &omq_proto::Options,
) -> (SendPipeProducer, SendPipeConsumer) {
    let signals = PipeSignals::new();
    let (producer, consumer) = super::peer_send::channel(
        capacity,
        options,
        signals.data_signal.clone(),
        signals.space_available.clone(),
    );

    signals.pair(
        SendPipeProducerInner::Peer(producer),
        SendPipeConsumerInner::Peer(consumer),
    )
}

/// Producer that delivers straight into an inproc peer's receive queue.
/// There is no consumer half: nothing is queued on the sending side.
pub(crate) fn inproc_send_pipe(sender: crate::transport::inproc::InprocSender) -> SendPipeProducer {
    PipeSignals::new().producer(SendPipeProducerInner::Inproc(sender))
}

#[cfg(test)]
mod tests;
