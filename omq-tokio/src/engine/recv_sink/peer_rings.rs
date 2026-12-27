//! Receive rings of many peers that a binding reads in turn.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use omq_proto::message::Message;

use super::{RecvSinkConfig, YringSink};
use crate::engine::RingDrain;
use crate::engine::signal::StateSignal;

type Signal = Arc<dyn Fn() + Send + Sync>;

/// The receive rings of a socket. Every peer has its own, and each one with
/// messages gets one receive per round, as in libzmq.
///
/// The direct ring belongs to one peer at a time, the first one that came. It
/// costs the least, for sockets with one peer. Of the others, a receive looks
/// only at rings that had messages last time. A ring that it finds empty rests
/// in its [`Berth`], and the next message puts it into [`Arrivals`].
///
/// All connections of a PAIR or CHANNEL have direct rings, which the receiver
/// adopts one after the other.
#[doc(hidden)]
pub struct PeerRings {
    direct: yring::Consumer<Message>,
    direct_drain: RingDrain,
    /// How many of `turns` come before the direct ring has its next turn.
    others_first: usize,
    turns: VecDeque<Turn>,
    arrivals: Arc<Arrivals>,
}

/// A ring that has messages, as far as the receiver knows.
#[derive(Debug)]
struct Turn {
    ring: Box<PeerRing>,
    berth: Arc<Berth>,
}

// The consumer goes first: a driver that waits for space then sees that nobody
// reads the ring.
#[derive(Debug)]
struct PeerRing {
    consumer: yring::Consumer<Message>,
    drain: RingDrain,
    space: WakeOnDrop,
}

#[derive(Debug)]
struct WakeOnDrop(Arc<StateSignal>);

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.0.notify_changed();
    }
}

/// The rings of one connection, or of an endpoint that this socket dialed. The
/// connections to such an endpoint are read one after the other, so that a
/// reconnect does not change the order of messages.
#[derive(Debug)]
pub(super) struct Berth(Mutex<Moored>);

#[derive(Debug)]
struct Moored {
    place: Place,
    /// Rings of later connections.
    later: VecDeque<Box<PeerRing>>,
    /// Rings whose connection has ended, and that count as departed.
    departed: usize,
    /// Rings that were read to the end before their driver was gone.
    read: usize,
    /// How many of the first rings were direct ones. Their drivers tell the
    /// application of messages, but not the berth.
    direct: usize,
}

/// Where the first ring of a berth is.
#[derive(Debug)]
enum Place {
    /// Here, and empty.
    Resting(Box<PeerRing>),
    /// With the receiver, or on the way there.
    Active,
    /// No ring is left.
    Vacant,
}

impl Berth {
    fn new(place: Place) -> Self {
        Self(Mutex::new(Moored {
            place,
            later: VecDeque::new(),
            departed: 0,
            read: 0,
            direct: 0,
        }))
    }

    /// For the direct ring, which comes first, and for `later` ones that the
    /// receiver did not get to.
    fn of_direct(later: impl Iterator<Item = yring::Consumer<Message>>) -> Self {
        let later: VecDeque<_> = later.map(PeerRing::of_direct).map(Box::new).collect();
        let direct = later.len() + 1;
        Self(Mutex::new(Moored {
            place: Place::Active,
            later,
            departed: direct,
            read: 0,
            direct,
        }))
    }

    fn moored(&self) -> MutexGuard<'_, Moored> {
        self.0.lock().expect("receive berth poisoned")
    }

    pub(super) fn is_vacant(&self) -> bool {
        matches!(self.moored().place, Place::Vacant)
    }

    /// Nobody receives any more. No driver may wait for space here.
    fn abandon(&self) {
        let mut moored = self.moored();
        let place = std::mem::replace(&mut moored.place, Place::Vacant);
        let later = std::mem::take(&mut moored.later);
        drop(moored);
        drop((place, later));
    }
}

impl PeerRing {
    /// Its driver has ended or was told to. It waits for no space.
    fn of_direct(consumer: yring::Consumer<Message>) -> Self {
        Self {
            consumer,
            drain: RingDrain::default(),
            space: WakeOnDrop(Arc::default()),
        }
    }
}

impl Moored {
    /// Take the ring that rests here, to be read.
    fn activate(&mut self) -> Option<Box<PeerRing>> {
        if !matches!(self.place, Place::Resting(_)) {
            return None;
        }

        match std::mem::replace(&mut self.place, Place::Active) {
            Place::Resting(ring) => Some(ring),
            _ => None,
        }
    }

    /// The first ring is read to the end, and its peer is gone. Returns the
    /// one of the next connection.
    fn finish(&mut self, arrivals: &Arrivals) -> Option<Box<PeerRing>> {
        if self.departed > 0 {
            self.departed -= 1;
            arrivals.departed.fetch_sub(1, Ordering::Relaxed);
        } else {
            self.read += 1;
        }
        self.direct = self.direct.saturating_sub(1);

        let next = self.later.pop_front();
        if next.is_none() {
            self.place = Place::Vacant;
        }
        next
    }
}

/// Rings on their way to the receiver.
///
/// Lock order: a [`Berth`] is never locked together with `rings`.
pub(super) struct Arrivals {
    /// Whether `rings` has any. Spares each receive the lock.
    any: AtomicBool,
    rings: Mutex<Waiting>,
    /// Rings with messages of peers that are gone.
    departed: AtomicUsize,
    /// Tells the application that messages wait.
    signal: Signal,
}

#[derive(Debug, Default)]
struct Waiting {
    turns: Vec<Turn>,
    /// Each takes the place of the direct ring before it, which moves into the
    /// berth.
    direct: Vec<(Arc<Berth>, yring::Consumer<Message>)>,
    /// Nobody receives any more.
    closed: bool,
}

impl Arrivals {
    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.rings.lock().expect("receive arrivals poisoned")
    }

    fn push(&self, turn: Turn) {
        let mut waiting = self.waiting();
        if waiting.closed {
            drop(waiting);
            turn.discard();
            return;
        }

        waiting.turns.push(turn);
        // Release: the receiver takes the lock once it sees this.
        self.any.store(true, Ordering::Release);
    }

    /// Another peer has the direct ring from now on. What earlier ones left
    /// gets its turn beside it, so that the new peer need not wait until that
    /// is read: first the ring that was the direct one, then the `unread` ones
    /// after it. Returns the berth of these if they can have messages.
    pub(super) fn replace_direct(
        &self,
        unread: Vec<yring::Consumer<Message>>,
        ring: yring::Consumer<Message>,
    ) -> Option<Arc<Berth>> {
        let mut waiting = self.waiting();
        if waiting.closed {
            return None;
        }

        // Release: as in `push`.
        self.any.store(true, Ordering::Release);
        if unread.is_empty()
            && let Some((_, last)) = waiting.direct.last_mut()
            && last.is_disconnected()
        {
            *last = ring;
            return None;
        }

        self.departed.fetch_add(unread.len() + 1, Ordering::Relaxed);
        let berth = Arc::new(Berth::of_direct(unread.into_iter()));
        waiting.direct.push((berth.clone(), ring));
        Some(berth)
    }

    /// Whether the receiver has to take over a direct ring from here before it
    /// takes the next one that [`RecvSinkConfig`] keeps for it.
    pub(super) fn replaces_direct(&self) -> bool {
        !self.waiting().direct.is_empty()
    }

    pub(super) fn close(&self) {
        let mut waiting = self.waiting();
        waiting.closed = true;
        let turns = std::mem::take(&mut waiting.turns);
        let direct = std::mem::take(&mut waiting.direct);
        drop(waiting);
        turns.into_iter().for_each(Turn::discard);
        for (berth, _) in direct {
            berth.abandon();
        }
    }

    pub(super) fn departed(&self) -> usize {
        self.departed.load(Ordering::Relaxed)
    }

    /// A ring for one more connection, which rests until its first message. It
    /// joins `berth`, behind the earlier connections there, or a new one.
    pub(super) fn open(
        self: &Arc<Self>,
        berth: Option<Arc<Berth>>,
        capacity: usize,
        max_lwm: usize,
    ) -> (YringSink, Arc<Berth>) {
        let (producer, consumer) = crate::engine::queue_ring(capacity);
        let space = Arc::new(StateSignal::new());
        let ring = Box::new(PeerRing {
            consumer,
            drain: RingDrain {
                max_lwm: max_lwm.max(1),
                ..RingDrain::default()
            },
            space: WakeOnDrop(space.clone()),
        });

        let berth = berth.unwrap_or_else(|| Arc::new(Berth::new(Place::Vacant)));
        let mut moored = berth.moored();
        if matches!(moored.place, Place::Vacant) {
            moored.place = Place::Resting(ring);
        } else {
            moored.later.push_back(ring);
        }
        drop(moored);

        let input = Input {
            berth: berth.clone(),
            arrivals: self.clone(),
        };
        let sink = YringSink {
            producer,
            signal: Box::new(move || input.arrived()),
            space,
        };
        (sink, berth)
    }
}

/// The driver's side of a ring in a berth. It ends with the connection.
struct Input {
    berth: Arc<Berth>,
    arrivals: Arc<Arrivals>,
}

impl Input {
    /// A message arrived in a ring that was empty.
    fn arrived(&self) {
        let ring = self.berth.moored().activate();
        self.push(ring);
        (self.arrivals.signal)();
    }

    fn push(&self, ring: Option<Box<PeerRing>>) {
        if let Some(ring) = ring {
            let berth = self.berth.clone();
            self.arrivals.push(Turn { ring, berth });
        }
    }
}

impl Drop for Input {
    fn drop(&mut self) {
        let mut moored = self.berth.moored();
        if moored.read > 0 {
            moored.read -= 1;
            return;
        }

        moored.departed += 1;
        self.arrivals.departed.fetch_add(1, Ordering::Relaxed);
        // The producer went before this. It published the messages that the
        // driver had not flushed, without a signal.
        let mut ring = moored.activate();
        let mut read = Vec::new();
        while let Some(ended) = ring.take_if(|ring| ring.consumer.is_disconnected()) {
            read.push(ended);
            ring = moored.finish(&self.arrivals);
        }
        drop(moored);
        drop(read);

        if ring.is_some() {
            self.push(ring);
            (self.arrivals.signal)();
        }
    }
}

impl Turn {
    /// Nobody receives any more. The drivers discard their input from now on.
    fn discard(self) {
        self.berth.abandon();
    }

    /// The next message. Consumed slots go back to the driver in batches.
    #[inline]
    fn pop(&mut self) -> Option<Message> {
        let ring = &mut *self.ring;
        let (message, wake) = ring.drain.pop(&mut ring.consumer);
        if wake {
            ring.space.0.notify_changed();
        }
        message
    }

    /// Put a ring without messages to rest, or go on to the ring of the next
    /// connection if its peer is gone. Returns itself if it must stay in the
    /// rotation: it has a message now, or can get one that no berth is told of.
    fn rest(mut self, arrivals: &Arrivals) -> Option<Self> {
        let berth = self.berth.clone();
        let mut moored = berth.moored();
        loop {
            // A message that arrived before the lock found no resting ring. This
            // look asks the driver to tell of the next one.
            if !self.ring.consumer.is_empty() {
                return Some(self);
            }
            if !self.ring.consumer.is_disconnected() {
                break;
            }
            self.ring = moored.finish(arrivals)?;
        }

        if moored.direct > 0 {
            return Some(self);
        }
        moored.place = Place::Resting(self.ring);
        None
    }
}

impl PeerRings {
    /// `signal` tells the application that messages wait in a ring other than
    /// `direct`, once for each time that it found the ring empty.
    #[must_use]
    pub fn new(direct: yring::Consumer<Message>, signal: Signal) -> Self {
        Self {
            direct,
            direct_drain: RingDrain::default(),
            others_first: 0,
            turns: VecDeque::new(),
            arrivals: Arc::new(Arrivals {
                any: AtomicBool::new(false),
                rings: Mutex::default(),
                departed: AtomicUsize::new(0),
                signal,
            }),
        }
    }

    pub(super) fn arrivals(&self) -> &Arc<Arrivals> {
        &self.arrivals
    }

    /// A ring for messages that come on another way.
    #[must_use]
    pub fn open_ring(&self, capacity: usize) -> YringSink {
        self.arrivals.open(None, capacity, capacity).0
    }

    #[inline]
    fn accept_arrivals(&mut self) {
        // Acquire: pairs with the store in `Arrivals::push`.
        if self.arrivals.any.load(Ordering::Acquire) {
            self.accept_waiting();
        }
    }

    #[cold]
    #[inline(never)]
    fn accept_waiting(&mut self) {
        let arrivals = self.arrivals.clone();
        let mut waiting = arrivals.waiting();
        // Relaxed: changed only under the lock.
        arrivals.any.store(false, Ordering::Relaxed);
        self.turns.extend(waiting.turns.drain(..));
        let direct = std::mem::take(&mut waiting.direct);
        drop(waiting);
        for (berth, ring) in direct {
            self.retire_direct(berth, ring);
        }
    }

    fn retire_direct(&mut self, berth: Arc<Berth>, next: yring::Consumer<Message>) {
        let mut ring = PeerRing::of_direct(std::mem::replace(&mut self.direct, next));
        ring.drain = std::mem::take(&mut self.direct_drain);
        let ring = Box::new(ring);
        self.turns.push_back(Turn { ring, berth });
    }

    /// Move on to the next direct ring once a departed peer's is empty. Rings
    /// that stayed empty are skipped.
    #[inline]
    pub fn refresh(&mut self, config: Option<&Arc<RecvSinkConfig>>) {
        if self.direct.is_disconnected()
            && let Some(config) = config
        {
            self.next_direct(config);
        }
    }

    #[cold]
    #[inline(never)]
    fn next_direct(&mut self, config: &RecvSinkConfig) {
        loop {
            // This can replace the direct ring, which comes before the rings
            // that the config still has.
            self.accept_arrivals();
            if !self.direct.is_disconnected() {
                return;
            }

            if let Some(ring) = config.try_take_pending_consumer() {
                self.direct = ring;
                self.direct_drain = RingDrain::default();
            } else if !self.arrivals.any.load(Ordering::Acquire) {
                return;
            }
        }
    }

    /// The next message, of the ring whose turn it is.
    ///
    /// Consumed slots return to their producers in LWM batches. The flag reports
    /// that the producer of the direct ring waits for space and must be woken; an
    /// empty result has already released every consumed slot.
    #[inline]
    pub fn try_pop(&mut self) -> (Option<Message>, bool) {
        if self.others_first > 0 {
            self.others_first -= 1;
            if let Some(message) = self.pop_other() {
                return (Some(message), false);
            }
        }

        // First, as this can replace the direct ring.
        self.accept_arrivals();
        let (message, wake) = self.direct_drain.pop(&mut self.direct);
        self.others_first = self.turns.len();
        if message.is_some() || self.others_first == 0 {
            return (message, wake);
        }

        self.others_first -= 1;
        (self.pop_other(), wake)
    }

    #[inline(never)]
    fn pop_other(&mut self) -> Option<Message> {
        for _ in 0..self.turns.len() {
            let mut turn = self.turns.pop_front()?;
            let mut message = turn.pop();
            if message.is_none() {
                let Some(kept) = turn.rest(&self.arrivals) else {
                    continue;
                };
                turn = kept;
                message = turn.pop();
            }
            self.turns.push_back(turn);
            if message.is_some() {
                return message;
            }
        }

        None
    }

    /// Whether a message waits. Unlike [`Self::is_empty`], this does not ask for
    /// a signal, which costs the sender of the next message a wake.
    #[inline]
    #[must_use]
    #[expect(clippy::len_zero, reason = "`is_empty` has a side effect")]
    pub fn has_message(&self) -> bool {
        self.arrivals.any.load(Ordering::Acquire)
            || self.direct.len() > 0
            || self.turns.iter().any(|turn| turn.ring.consumer.len() > 0)
    }

    /// Whether no message waits. The next one is signaled then.
    pub fn is_empty(&mut self) -> bool {
        self.accept_arrivals();
        // Each check registers the wake of its own producer.
        if !self.direct.is_empty() {
            return false;
        }

        for _ in 0..self.turns.len() {
            // An empty ring can have later ones of its peer behind it.
            let kept = self.turns.pop_front();
            if let Some(turn) = kept.and_then(|turn| turn.rest(&self.arrivals)) {
                if !turn.ring.consumer.is_empty() {
                    self.turns.push_front(turn);
                    return false;
                }
                self.turns.push_back(turn);
            }
        }
        true
    }
}

impl Drop for PeerRings {
    fn drop(&mut self) {
        self.arrivals.close();
        self.turns.drain(..).for_each(Turn::discard);
    }
}

impl std::fmt::Debug for PeerRings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerRings")
            .field("direct", &self.direct)
            .field("turns", &self.turns)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
