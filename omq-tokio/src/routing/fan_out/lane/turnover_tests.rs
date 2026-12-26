//! A subscriber that leaves, or loses its connection, and connects again while
//! its lane still has publications queued from before.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::Mutex;
use std::task::Context;

use bytes::Bytes;
use omq_proto::message::Message;

use super::tests::{test_lanes, test_slot_with_msg_cap, test_worker};
use super::{FanOutLanes, FanOutMode, FanOutMutePolicy, LaneAdmission, LanePeerAdd, LaneStart};
use crate::engine::transmit_slot::PeerTransmitSlot;
use crate::test_util::counting_waker;

/// The connection that leaves, the next one, and a peer that stays and gets
/// everything.
const LEFT: u64 = 1;
const NEXT: u64 = 2;
const STAYS: u64 = 3;

const TOPIC: Bytes = Bytes::from_static(b"topic");
const POLICIES: [FanOutMutePolicy; 3] = [
    FanOutMutePolicy::Block,
    FanOutMutePolicy::DropNewest,
    FanOutMutePolicy::DropOldest,
];

type Worker = Pin<Box<dyn Future<Output = ()>>>;

/// Lanes whose workers run only when told to, and so are behind until then.
struct HeldLanes {
    lanes: FanOutLanes,
    workers: Vec<Worker>,
    mode: FanOutMode,
    published: u32,
}

impl HeldLanes {
    fn new(count: usize, mode: FanOutMode, mute_policy: FanOutMutePolicy) -> Self {
        let lanes = test_lanes(count);
        let mut workers: Vec<Worker> = Vec::new();
        {
            let mut state = lanes.state.lock().unwrap();
            let mut distributor = lanes.distributor.lock().unwrap();
            for (endpoint, input) in state.endpoints.iter_mut().zip(&mut distributor.lanes) {
                let (tx, rx) = yring::spsc(64);
                let mut worker = test_worker(rx, mute_policy);
                worker.mode = mode;
                worker.codec_groups = std::array::from_fn(|_| None);
                endpoint.ctrl = worker.ctrl.clone();
                endpoint.data_signal = worker.data_signal.clone();
                input.tx = tx;
                input.signal = worker.data_signal.clone();
                input.exited = worker.exited.clone();
                workers.push(Box::pin(worker.run()));
            }
        }

        Self {
            lanes,
            workers,
            mode,
            published: 0,
        }
    }

    /// The first connection of a subscriber.
    fn add(&self, lane: usize, slot: &Arc<PeerTransmitSlot>) -> LaneStart {
        self.add_again(lane, slot, None)
    }

    /// A connection of the connect route that began at `route`.
    fn add_again(
        &self,
        lane: usize,
        slot: &Arc<PeerTransmitSlot>,
        route: Option<LaneStart>,
    ) -> LaneStart {
        let add = LanePeerAdd {
            peer_id: slot.peer_id,
            slot: slot.clone(),
            any_groups: false,
        };
        let start = self.lanes.add_lane_peer(lane, add, route).unwrap();
        assert_eq!(start.lane, lane);
        start
    }

    /// The connection is lost, or the application disconnects.
    fn lose(&self, lane: usize, slot: &PeerTransmitSlot) {
        self.lanes.remove_peer(lane, slot.peer_id);
    }

    /// Subscribe to `prefix`, or join the group with that name.
    fn select(&self, lane: usize, peer_id: u64, prefix: &Bytes) {
        match self.mode {
            FanOutMode::Group => self.lanes.send_join(lane, peer_id, prefix.clone()),
            _ => {
                drop(self.lanes.send_subscribe(lane, peer_id, prefix.clone()));
            }
        }
    }

    fn deselect(&self, lane: usize, peer_id: u64, prefix: &Bytes) {
        match self.mode {
            FanOutMode::Group => self.lanes.send_leave(lane, peer_id, prefix.clone()),
            _ => self.lanes.send_cancel(lane, peer_id, prefix.clone()),
        }
    }

    fn publish(&mut self, count: u32) {
        for number in self.published..self.published + count {
            let message = Message::multipart([TOPIC, body(number)]);
            self.lanes
                .try_dispatch(message, LaneAdmission::Backpressure)
                .unwrap();
        }
        self.published += count;
    }

    /// Let every lane go on until it waits.
    fn run(&mut self) {
        for lane in 0..self.workers.len() {
            self.run_lane(lane);
        }
    }

    fn run_lane(&mut self, lane: usize) {
        let (counter, waker) = counting_waker();
        let mut context = Context::from_waker(&waker);
        loop {
            assert!(self.workers[lane].as_mut().poll(&mut context).is_pending());
            if counter.take() == 0 {
                break;
            }
        }
    }
}

const BODY: &str = "common prefix body ";

fn body(number: u32) -> Bytes {
    Bytes::from(format!("{BODY}{number:04}"))
}

fn output(slot: &PeerTransmitSlot) -> Vec<u8> {
    let mut chunks = Vec::new();
    slot.drain(&mut chunks, usize::MAX);
    chunks.concat()
}

/// The numbers of the publications in `slot`, whose bodies are not encoded.
fn numbers(slot: &PeerTransmitSlot) -> Vec<u32> {
    let bytes = output(slot);
    let bodies = bytes
        .windows(BODY.len() + 4)
        .filter(|window| window.starts_with(BODY.as_bytes()));
    bodies
        .map(|body| std::str::from_utf8(&body[BODY.len()..]).unwrap())
        .map(|number| number.parse().unwrap())
        .collect()
}

fn slots() -> [Arc<PeerTransmitSlot>; 3] {
    [LEFT, NEXT, STAYS].map(|id| test_slot_with_msg_cap(id, 64))
}

#[cfg(target_os = "linux")]
fn shm_slots() -> [Arc<PeerTransmitSlot>; 3] {
    let slots = slots();
    for slot in &slots {
        let (stream, _) = std::os::unix::net::UnixStream::pair().unwrap();
        let state = omq_shm::Connection::new(&stream, 32, None).unwrap();
        slot.set_shm(Arc::new(Mutex::new(state)));
        slot.mark_handshake_done();
    }
    slots
}

/// The subscriber leaves after five publications, of which it got two, and
/// connects again. Its lane goes on only then.
fn reconnect(lanes: &mut HeldLanes, slots: &[Arc<PeerTransmitSlot>; 3], prefix: &Bytes) {
    let [left, next, stays] = slots;
    for slot in [left, stays] {
        lanes.add(0, slot);
        lanes.select(0, slot.peer_id, prefix);
    }
    lanes.publish(2);
    lanes.run();
    lanes.publish(3);
    lanes.lose(0, left);

    lanes.add(0, next);
    // The subscription may come later than the connection.
    lanes.publish(2);
    lanes.select(0, NEXT, prefix);
    lanes.publish(3);
    lanes.deselect(0, NEXT, prefix);
    lanes.select(0, NEXT, prefix);
    lanes.publish(9);
    lanes.run();
    lanes.publish(1);
    lanes.run();
}

/// Peers that get everything share a frame per batch, others do not.
#[test]
fn a_subscriber_that_connects_again_gets_no_publication_twice() {
    for mute_policy in POLICIES {
        for (mode, prefix) in [
            (FanOutMode::SubscriptionPrefix, Bytes::new()),
            (FanOutMode::SubscriptionPrefix, TOPIC),
            (FanOutMode::Group, TOPIC),
        ] {
            let slots = slots();
            reconnect(&mut HeldLanes::new(1, mode, mute_policy), &slots, &prefix);

            let expected = [0..2, 5..20, 0..20].map(Vec::from_iter);
            let got = slots.each_ref().map(|slot| numbers(slot));
            assert_eq!(got, expected, "{mode:?} {prefix:?} {mute_policy:?}");
        }
    }
}

/// Over SHM a lane sends single records or, for groups, batches.
#[cfg(target_os = "linux")]
#[test]
fn an_shm_subscriber_that_connects_again_gets_no_publication_twice() {
    for mute_policy in [FanOutMutePolicy::Block, FanOutMutePolicy::DropNewest] {
        for mode in [FanOutMode::SubscriptionPrefix, FanOutMode::Group] {
            let slots = shm_slots();
            reconnect(&mut HeldLanes::new(1, mode, mute_policy), &slots, &TOPIC);

            // A batch refers to bodies in shared memory, with coordinates of
            // its own for each connection. Three of the publications are for
            // neither connection.
            let [left, next, stays] = slots.each_ref().map(|slot| output(slot).len());
            assert!(left > 0 && next > left, "{mode:?} {mute_policy:?}");
            assert!(left + next < stays, "{mode:?} {mute_policy:?}");
        }
    }
}

/// The connections share a codec group, and each one gets the dictionary once
/// and first.
#[cfg(any(feature = "lz4", feature = "zstd"))]
#[test]
fn a_compressed_subscriber_that_connects_again_gets_no_publication_twice() {
    use super::codec_tests::{codec_slot, decoder, dictionary, kinds, profile, receive};
    use omq_proto::options::Options;

    for mute_policy in POLICIES {
        for kind in kinds().into_iter().flatten() {
            for with_dictionary in [false, true] {
                let options = if with_dictionary {
                    Options::default().compression_dict(dictionary(kind))
                } else {
                    Options::default()
                };
                let slots =
                    [LEFT, NEXT, STAYS].map(|id| codec_slot(id, profile(Some(kind), &options), 64));
                let mode = FanOutMode::SubscriptionPrefix;
                reconnect(&mut HeldLanes::new(1, mode, mute_policy), &slots, &TOPIC);

                for (slot, expected) in slots.iter().zip([0..2, 5..20, 0..20]) {
                    let mut decoder = decoder(Some(kind), &Options::default());
                    let (messages, dictionaries) = receive(slot, &mut decoder);
                    let bodies = messages
                        .iter()
                        .map(|message| message.part_bytes(1).unwrap());
                    assert!(
                        bodies.eq(expected.map(body)),
                        "{kind:?} {mute_policy:?} {with_dictionary}"
                    );
                    assert_eq!(dictionaries, usize::from(with_dictionary));
                }
            }
        }
    }
}

/// A full peer holds the lane up in the middle of a batch.
#[test]
fn a_subscriber_that_connects_again_to_a_held_up_lane_gets_no_publication_twice() {
    for prefix in [Bytes::new(), TOPIC] {
        let [left, next, _] = slots();
        let full = test_slot_with_msg_cap(STAYS, 1);
        let mode = FanOutMode::SubscriptionPrefix;
        let mut lanes = HeldLanes::new(1, mode, FanOutMutePolicy::Block);
        for slot in [&left, &full] {
            lanes.add(0, slot);
            lanes.select(0, slot.peer_id, &prefix);
        }
        lanes.publish(20);
        lanes.run();
        let mut stayed = numbers(&full);
        assert!(stayed.len() < 20, "the lane is held up");

        lanes.lose(0, &left);
        lanes.run();
        lanes.add(0, &next);
        lanes.select(0, NEXT, &prefix);
        lanes.publish(20);
        while stayed.len() < 40 {
            full.space_available.notify_changed();
            lanes.run();
            stayed.extend(numbers(&full));
        }

        assert!(numbers(&left).len() < 20);
        assert_eq!(numbers(&next), Vec::from_iter(20..40));
        assert_eq!(stayed, Vec::from_iter(0..40));
    }
}

/// Each lane has its own queue, and the next connection may get another lane.
/// Without a prefix, publications go out in batches. One ends where the next
/// connection begins.
#[test]
fn a_subscriber_that_connects_again_in_another_lane_gets_no_publication_twice() {
    for prefix in [TOPIC, Bytes::new()] {
        let [left, next, stays] = slots();
        let mode = FanOutMode::SubscriptionPrefix;
        let mut lanes = HeldLanes::new(2, mode, FanOutMutePolicy::DropNewest);
        lanes.add(1, &stays);
        lanes.select(1, STAYS, &prefix);
        lanes.publish(3);
        lanes.add(0, &left);
        lanes.select(0, LEFT, &prefix);
        lanes.publish(4);
        lanes.run_lane(0);
        lanes.lose(0, &left);
        lanes.add(1, &next);
        lanes.select(1, NEXT, &prefix);
        lanes.publish(5);
        lanes.run();

        assert_eq!(numbers(&left), Vec::from_iter(3..7), "{prefix:?}");
        assert_eq!(numbers(&next), Vec::from_iter(7..12), "{prefix:?}");
        assert_eq!(numbers(&stays), Vec::from_iter(0..12), "{prefix:?}");
    }
}

/// The publisher dials a lost subscriber again. Its connect route goes on in
/// the same lane, whoever left in between.
#[test]
fn a_subscriber_dialed_again_goes_on_where_it_stopped() {
    for prefix in [TOPIC, Bytes::new()] {
        let [left, next, first] = slots();
        let mode = FanOutMode::SubscriptionPrefix;
        let mut lanes = HeldLanes::new(1, mode, FanOutMutePolicy::DropNewest);
        for slot in [&left, &first] {
            lanes.add(0, slot);
            lanes.select(0, slot.peer_id, &prefix);
        }
        let route = lanes.add(0, &next);
        lanes.publish(4);
        lanes.run();
        lanes.publish(5);
        lanes.lose(0, &left);

        lanes.lose(0, &next);
        let again = test_slot_with_msg_cap(4, 64);
        assert_eq!(lanes.add_again(0, &again, Some(route)), route);
        lanes.select(0, again.peer_id, &prefix);
        lanes.publish(3);
        lanes.run();

        assert_eq!(numbers(&left), Vec::from_iter(0..4), "{prefix:?}");
        assert_eq!(numbers(&again), Vec::from_iter(4..12), "{prefix:?}");
        assert_eq!(numbers(&first), Vec::from_iter(0..12), "{prefix:?}");
    }
}

/// The connection is lost before the lane is where the route began.
#[test]
fn a_subscriber_dialed_again_does_not_get_what_its_route_may_not_have() {
    let [left, next, _] = slots();
    let mode = FanOutMode::SubscriptionPrefix;
    let mut lanes = HeldLanes::new(1, mode, FanOutMutePolicy::DropNewest);
    lanes.add(0, &left);
    lanes.select(0, LEFT, &TOPIC);
    lanes.publish(4);
    lanes.lose(0, &left);

    let route = lanes.add(0, &next);
    lanes.publish(2);
    lanes.lose(0, &next);
    let again = test_slot_with_msg_cap(4, 64);
    lanes.add_again(0, &again, Some(route));
    lanes.select(0, again.peer_id, &TOPIC);
    lanes.publish(1);
    lanes.run();

    assert_eq!(numbers(&left), Vec::<u32>::new());
    assert_eq!(numbers(&again), Vec::from_iter(4..7));
}

/// An accepted subscriber connects again by itself, to its old lane or to
/// another one, and maybe before its old connection is seen to end.
#[test]
fn a_subscriber_that_lost_its_connection_gets_no_publication_twice() {
    for (lane, overlap) in [(0, false), (0, true), (1, false), (1, true)] {
        let [lost, next, stays] = slots();
        let mode = FanOutMode::SubscriptionPrefix;
        let mut lanes = HeldLanes::new(2, mode, FanOutMutePolicy::DropNewest);
        for (lane, slot) in [(0, &lost), (1, &stays)] {
            lanes.add(lane, slot);
            lanes.select(lane, slot.peer_id, &TOPIC);
        }
        lanes.publish(4);
        lanes.run_lane(0);
        lanes.publish(5);
        if !overlap {
            lanes.lose(0, &lost);
        }
        lanes.add(lane, &next);
        lanes.select(lane, NEXT, &TOPIC);
        if overlap {
            lanes.lose(0, &lost);
        }
        lanes.publish(3);
        lanes.run();

        assert_eq!(numbers(&lost), Vec::from_iter(0..4), "{lane} {overlap}");
        assert_eq!(numbers(&next), Vec::from_iter(9..12), "{lane} {overlap}");
        assert_eq!(numbers(&stays), Vec::from_iter(0..12), "{lane} {overlap}");
    }
}

/// The lane still has publications from before the change. Peers that get
/// everything share a frame per batch, others do not.
#[test]
fn an_inverted_mode_starts_with_the_next_publication() {
    for (mute_policy, prefix) in POLICIES
        .into_iter()
        .flat_map(|policy| [(policy, TOPIC), (policy, Bytes::new())])
    {
        let [subscribed, _, other] = slots();
        let mode = FanOutMode::SubscriptionPrefix;
        let mut lanes = HeldLanes::new(1, mode, mute_policy);
        lanes.add(0, &subscribed);
        lanes.select(0, LEFT, &prefix);
        lanes.publish(3);
        lanes.lanes.set_mode(FanOutMode::InvertedPrefix);
        lanes.add(0, &other);
        lanes.publish(4);
        lanes.lanes.set_mode(FanOutMode::SubscriptionPrefix);
        lanes.publish(2);
        lanes.run();

        let expected = Vec::from_iter((0..3).chain(7..9));
        assert_eq!(numbers(&subscribed), expected, "{prefix:?} {mute_policy:?}");
        let expected = Vec::from_iter(3..7);
        assert_eq!(numbers(&other), expected, "{prefix:?} {mute_policy:?}");
    }
}

/// The same for a publisher that changes the subscriptions of a peer itself,
/// also for one that joins only behind the publications that are left.
#[test]
fn a_changed_subscription_starts_with_the_next_publication() {
    for mute_policy in POLICIES {
        let [changed, stays, joins] = slots();
        let mode = FanOutMode::SubscriptionPrefix;
        let mut lanes = HeldLanes::new(1, mode, mute_policy);
        for slot in [&changed, &stays] {
            lanes.add(0, slot);
        }
        lanes.select(0, stays.peer_id, &TOPIC);
        lanes.publish(3);
        lanes.add(0, &joins);
        for slot in [&changed, &joins] {
            lanes
                .lanes
                .change_subscription(0, slot.peer_id, TOPIC, true);
        }
        lanes.publish(4);
        lanes
            .lanes
            .change_subscription(0, changed.peer_id, TOPIC, false);
        lanes.publish(2);
        lanes.run();

        assert_eq!(numbers(&changed), Vec::from_iter(3..7), "{mute_policy:?}");
        assert_eq!(numbers(&stays), Vec::from_iter(0..9), "{mute_policy:?}");
        assert_eq!(numbers(&joins), Vec::from_iter(3..9), "{mute_policy:?}");
    }
}

/// Two publications for one peer or, inverted, for all but this one. Then for
/// all again.
#[test]
fn publications_for_one_peer_leave_the_others_out() {
    for (inverted, one_gets, other_gets) in [
        (false, vec![0, 1, 2], vec![0]),
        (true, vec![0], vec![0, 1, 2]),
    ] {
        let [one, _, other] = slots();
        let mode = FanOutMode::SubscriptionPrefix;
        let mut lanes = HeldLanes::new(1, mode, FanOutMutePolicy::DropNewest);
        for slot in [&one, &other] {
            lanes.add(0, slot);
            lanes.select(0, slot.peer_id, &TOPIC);
        }
        lanes.publish(1);
        let only = FanOutMode::by_subscription(inverted).only(one.peer_id);
        lanes.lanes.set_mode(only);
        lanes.publish(2);
        lanes.lanes.set_mode(mode);
        lanes.publish(1);
        lanes.run();

        let and_the_last = |numbers: Vec<u32>| [numbers, vec![3]].concat();
        assert_eq!(numbers(&one), and_the_last(one_gets), "{inverted}");
        assert_eq!(numbers(&other), and_the_last(other_gets), "{inverted}");
    }
}
