use super::*;
use crate::test_util::poll_once;
use omq_proto::Message;
use std::time::Duration;

fn message(n: u8) -> PeerDriverData {
    PeerDriverData::SendMessage(Message::from_slice(&[n]))
}

fn value(data: PeerDriverData) -> u8 {
    let PeerDriverData::SendMessage(message) = data else {
        panic!("raw message")
    };

    message.part_slice(0).unwrap()[0]
}

#[test]
fn clone_lanes_have_exact_capacity_and_fifo() {
    let (root, mut receiver) = channel(3);
    let scope = SenderLanes::default();
    let first = scope.bind(&root);
    let shared = scope.clone_shared().bind(&root);
    let second = scope.clone().bind(&root);

    for n in 0..3 {
        first.try_send(message(n)).unwrap();
    }

    assert!(matches!(
        shared.try_send(message(3)),
        Err(legacy::error::TrySendError::Full(_))
    ));

    for n in 10..13 {
        second.try_send(message(n)).unwrap();
    }

    assert!(matches!(
        second.try_send(message(13)),
        Err(legacy::error::TrySendError::Full(_))
    ));
    let mut first_values = Vec::new();
    let mut second_values = Vec::new();

    for _ in 0..6 {
        let n = value(receiver.try_recv().unwrap());
        if n < 10 {
            first_values.push(n);
        } else {
            second_values.push(n);
        }
    }

    assert_eq!(first_values, [0, 1, 2]);
    assert_eq!(second_values, [10, 11, 12]);
    receiver.release_consumed();
    shared.try_send(message(3)).unwrap();
}

#[test]
fn batch_returns_only_consumed_credits_across_lanes() {
    let (root, mut receiver) = channel(3);
    let scope = SenderLanes::default();
    let first = scope.bind(&root);
    let second = scope.clone().bind(&root);

    for n in 0..3 {
        first.try_send(message(n)).unwrap();
        second.try_send(message(n + 10)).unwrap();
    }

    let mut values = Vec::new();
    {
        let mut batch = receiver.batch();
        for _ in 0..4 {
            values.push(value(batch.try_recv().unwrap()));
        }
    }

    let first_count = values.iter().filter(|&&n| n < 10).count();
    let second_count = values.len() - first_count;

    for (sender, count) in [(&first, first_count), (&second, second_count)] {
        for _ in 0..count {
            sender.try_send(message(99)).unwrap();
        }

        assert!(matches!(
            sender.try_send(message(99)),
            Err(legacy::error::TrySendError::Full(_))
        ));
    }

    let remaining: Vec<_> = (0..6)
        .map(|_| value(receiver.try_recv().unwrap()))
        .filter(|&n| n != 99)
        .collect();
    assert_eq!(remaining.len(), 2);
    assert!(matches!(
        receiver.try_recv(),
        Err(legacy::error::TryRecvError::Empty)
    ));
}

#[test]
fn finished_batch_reports_a_full_lane() {
    let (root, mut receiver) = channel(3);
    let sender = SenderLanes::default().bind(&root);
    sender.try_send(message(0)).unwrap();
    let mut batch = receiver.batch();
    assert_eq!(value(batch.try_recv().unwrap()), 0);
    assert!(!batch.finish());

    for n in 1..4 {
        sender.try_send(message(n)).unwrap();
    }

    let mut batch = receiver.batch();
    assert_eq!(value(batch.try_recv().unwrap()), 1);
    assert!(batch.finish());
}

#[tokio::test]
async fn batch_drop_wakes_capacity_and_finishes_close() {
    let (root, mut receiver) = channel(3);
    let sender = SenderLanes::default().bind(&root);

    for n in 0..3 {
        sender.try_send(message(n)).unwrap();
    }

    let wait = sender.wait_capacity();
    tokio::pin!(wait);
    assert!(poll_once(wait.as_mut()).is_pending());

    {
        let mut batch = receiver.batch();
        for n in 0..3 {
            assert_eq!(value(batch.try_recv().unwrap()), n);
        }

        assert!(poll_once(wait.as_mut()).is_pending());
    }

    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap();

    for n in 0..3 {
        sender.try_send(message(n)).unwrap();
    }

    receiver.close();
    {
        let mut batch = receiver.batch();
        for n in 0..3 {
            assert_eq!(value(batch.try_recv().unwrap()), n);
        }
    }

    assert!(receiver.is_empty());
    assert!(receiver.recv().await.is_none());
}

#[test]
fn unwinding_a_batch_returns_credits_without_dropping_queued_data() {
    let (root, mut receiver) = channel(3);
    let sender = SenderLanes::default().bind(&root);

    for n in 0..3 {
        sender.try_send(message(n)).unwrap();
    }

    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut batch = receiver.batch();
            assert_eq!(value(batch.try_recv().unwrap()), 0);
            assert_eq!(value(batch.try_recv().unwrap()), 1);
            panic!("encoding failed");
        }))
        .is_err()
    );

    sender.try_send(message(3)).unwrap();
    sender.try_send(message(4)).unwrap();
    assert!(matches!(
        sender.try_send(message(5)),
        Err(legacy::error::TrySendError::Full(_))
    ));

    for n in 2..5 {
        assert_eq!(value(receiver.try_recv().unwrap()), n);
    }
}

/// Clones that take every place for a lane of their own.
fn occupy_lanes(root: &Sender) -> Vec<Sender> {
    (0..MAX_LANES)
        .map(|_| SenderLanes::default().bind(root))
        .collect()
}

fn lane(sender: &Sender) -> &Arc<Lane> {
    let Sender::Lane(lane) = sender else {
        panic!("bound lane")
    };

    lane
}

#[tokio::test]
async fn further_clones_share_one_lane_and_its_capacity() {
    let (root, mut receiver) = channel(2);
    let own = occupy_lanes(&root);
    let first = SenderLanes::default().bind(&root);
    let second = SenderLanes::default().bind(&root);
    assert!(Arc::ptr_eq(lane(&first), lane(&second)));
    assert!(own.iter().all(|own| !Arc::ptr_eq(lane(own), lane(&first))));

    first.try_send(message(0)).unwrap();
    second.try_send(message(1)).unwrap();
    for sender in [&first, &second] {
        assert!(matches!(
            sender.try_send(message(2)),
            Err(legacy::error::TrySendError::Full(_))
        ));
    }

    let mut waits = [
        Box::pin(first.wait_capacity()),
        Box::pin(second.wait_capacity()),
    ];
    for wait in &mut waits {
        assert!(poll_once(wait.as_mut()).is_pending());
    }

    // A full shared lane holds nobody else back.
    own[0].try_send(message(9)).unwrap();

    let mut values: Vec<_> = (0..3)
        .map(|_| value(receiver.try_recv().unwrap()))
        .collect();
    values.retain(|&n| n != 9);
    assert_eq!(values, [0, 1]);
    receiver.release_consumed();

    tokio::time::timeout(Duration::from_secs(1), futures::future::join_all(waits))
        .await
        .unwrap();
}

#[tokio::test]
async fn dropped_clones_free_their_places_even_without_data() {
    let (root, mut receiver) = channel(1);
    let mut own = occupy_lanes(&root);
    let shared = SenderLanes::default().bind(&root);
    own.truncate(1);

    // Finding a dropped clone's lane empty retires it.
    assert!(poll_once(std::pin::pin!(receiver.recv())).is_pending());
    let next = SenderLanes::default().bind(&root);
    assert!(!Arc::ptr_eq(lane(&next), lane(&shared)));

    shared.try_send(message(1)).unwrap();
    next.try_send(message(2)).unwrap();
    assert!(receiver.recv().await.is_some());
    assert!(receiver.recv().await.is_some());
}

#[test]
fn a_closed_receiver_keeps_no_shared_lane() {
    let (root, mut receiver) = channel(1);
    let Sender::Template(template) = &root else {
        panic!("unbound sender")
    };
    let template = Arc::downgrade(template);

    let own = occupy_lanes(&root);
    let shared = SenderLanes::default().bind(&root);
    shared.try_send(message(1)).unwrap();
    receiver.close();

    let late = SenderLanes::default().bind(&root);
    assert!(!Arc::ptr_eq(lane(&late), lane(&shared)));
    assert!(matches!(
        late.try_send(message(2)),
        Err(legacy::error::TrySendError::Closed(_))
    ));

    // What it accepted before is still delivered.
    assert_eq!(value(receiver.try_recv().unwrap()), 1);
    drop((root, receiver, own, shared, late));
    assert!(template.upgrade().is_none(), "leaked");
}

#[test]
fn a_dropped_receiver_releases_what_the_shared_lane_holds() {
    let (root, receiver) = channel(1);
    let own = occupy_lanes(&root);
    let shared = SenderLanes::default().bind(&root);
    let bytes = Arc::new([0; 128]);
    let body = bytes::Bytes::from_owner(ArcBytes(bytes.clone()));
    shared
        .try_send(PeerDriverData::SendMessage(Message::single(body)))
        .unwrap();

    drop(receiver);
    assert_eq!(Arc::strong_count(&bytes), 1, "idle clones keep the message");
    drop((own, shared));
}

/// The default send HWM makes a lane of 1024 slots, for each peer of a REP.
#[test]
fn only_a_lane_that_sends_has_room_for_the_send_hwm() {
    let (root, _receiver) = hwm_channel(1000);
    let clone = SenderLanes::default().bind(&root);
    let registrar = lane(&clone).template.registrar.lock().unwrap();
    assert_eq!(registrar.capacity(), 1);

    let mut producer = lane(&clone).producer.lock().unwrap();
    assert!(producer.as_mut().unwrap().sender.capacity() >= 1000);
}

#[test]
fn a_dropped_receiver_frees_the_queues_of_idle_clones() {
    let (root, receiver) = hwm_channel(1000);
    let own = occupy_lanes(&root);
    let shared = SenderLanes::default().bind(&root);
    own[0].try_send(message(1)).unwrap();

    drop(receiver);
    for sender in own.iter().chain([&shared]) {
        assert!(lane(sender).producer.lock().unwrap().is_none());
        assert!(matches!(
            sender.try_send(message(2)),
            Err(legacy::error::TrySendError::Closed(_))
        ));
    }
}

struct ArcBytes(Arc<[u8; 128]>);

impl AsRef<[u8]> for ArcBytes {
    fn as_ref(&self) -> &[u8] {
        &*self.0
    }
}

#[tokio::test]
async fn canceled_wait_and_ready_probe_preserve_other_waiters() {
    let (root, mut receiver) = channel(1);
    let sender = SenderLanes::default().bind(&root);
    sender.try_send(message(1)).unwrap();
    let wait = sender.wait_capacity();
    tokio::pin!(wait);
    assert!(poll_once(wait.as_mut()).is_pending());

    {
        let canceled = sender.wait_capacity();
        tokio::pin!(canceled);
        assert!(poll_once(canceled.as_mut()).is_pending());
    }

    assert_eq!(value(receiver.recv().await.unwrap()), 1);
    assert!(sender.send_ready());
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap();
}

#[tokio::test]
async fn graceful_close_drains_reservations_and_wakes_muted_senders() {
    let (root, mut receiver) = channel(1);
    let sender = SenderLanes::default().bind(&root);
    let reserved = sender.try_reserve().unwrap();

    receiver.close();
    assert!(!receiver.is_empty());
    assert!(poll_once(std::pin::pin!(receiver.recv())).is_pending());

    reserved.send(message(7));
    assert_eq!(value(receiver.recv().await.unwrap()), 7);
    assert!(receiver.recv().await.is_none());
    assert!(matches!(
        sender.try_send(message(8)),
        Err(legacy::error::TrySendError::Closed(_))
    ));

    let (root, mut receiver) = channel(1);
    let sender = SenderLanes::default().bind(&root);
    sender.try_send(message(1)).unwrap();

    let wait = sender.wait_capacity();
    tokio::pin!(wait);
    assert!(poll_once(wait.as_mut()).is_pending());

    receiver.close();
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap();

    assert_eq!(value(receiver.recv().await.unwrap()), 1);
    assert!(receiver.recv().await.is_none());
}

#[tokio::test]
async fn abandoning_reservation_completes_graceful_close() {
    let (root, mut receiver) = channel(1);
    let sender = SenderLanes::default().bind(&root);
    let reserved = sender.try_reserve().unwrap();
    receiver.close();
    let wait = receiver.recv();
    tokio::pin!(wait);
    assert!(poll_once(wait.as_mut()).is_pending());
    drop(reserved);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .unwrap()
            .is_none()
    );
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn final_ack_batch_wakes_a_closed_receiver_and_close_progress() {
    let (root, mut receiver) = dart_channel(3, omq_proto::SocketType::Radio);
    let sender = SenderLanes::default().bind(&root);
    let progress = Arc::new(StateSignal::new());
    sender.watch_close(&progress);

    for n in 0..3 {
        sender.try_send(message(n)).unwrap();
    }

    let claims: Vec<_> = (0..3)
        .map(|_| receiver.dart_try_recv().unwrap().1.unwrap())
        .collect();
    receiver.release_consumed();
    receiver.close();

    let (wake, waker) = crate::test_util::counting_waker();
    let mut done = Box::pin(receiver.recv());
    assert!(
        done.as_mut()
            .poll(&mut std::task::Context::from_waker(&waker))
            .is_pending()
    );

    let seen = progress.generation();
    Admission::release_batch(claims.into_iter());
    assert_ne!(progress.generation(), seen);
    assert_eq!(wake.count(), 1);
    assert!(done.await.is_none());
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn native_progress_observes_ring_release_after_admission_release() {
    let (root, mut receiver) = dart_channel(16, omq_proto::SocketType::Radio);
    let sender = SenderLanes::default().bind(&root);
    let progress = Arc::new(StateSignal::new());
    sender.observe_native_progress(&progress);

    for n in 0..16 {
        sender.try_send(message(n)).unwrap();
    }

    assert!(matches!(
        sender.try_reserve_owned(),
        Err(ReserveError::Full(()))
    ));

    let before_pop = progress.generation();
    assert_eq!(value(receiver.try_recv().unwrap()), 0);
    assert_ne!(progress.generation(), before_pop, "admission capacity edge");

    let before_release = progress.generation();
    assert!(
        matches!(sender.try_reserve_owned(), Err(ReserveError::Full(()))),
        "slot release is batched"
    );

    let wait = progress.changed_after(before_release);
    tokio::pin!(wait);
    assert!(poll_once(wait.as_mut()).is_pending());

    receiver.release_consumed();
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap();
    drop(sender.try_reserve_owned().unwrap());
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn native_progress_observes_space_in_the_shared_lane() {
    let (root, mut receiver) = dart_channel(1, omq_proto::SocketType::Radio);
    let progress = Arc::new(StateSignal::new());
    root.observe_native_progress(&progress);
    let _own = occupy_lanes(&root);
    let first = SenderLanes::default().bind(&root);
    let waiting = SenderLanes::default().bind(&root);
    first.try_send(message(1)).unwrap();

    let seen = progress.generation();
    assert!(matches!(
        waiting.try_reserve_owned(),
        Err(ReserveError::Full(()))
    ));
    assert_eq!(value(receiver.try_recv().unwrap()), 1);
    receiver.release_consumed();
    tokio::time::timeout(Duration::from_secs(1), progress.changed_after(seen))
        .await
        .unwrap();
    drop(waiting.try_reserve_owned().unwrap());
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn owned_reservation_keeps_capacity_and_survives_graceful_close() {
    let (root, mut receiver) = dart_channel(1, omq_proto::SocketType::Radio);
    let sender = SenderLanes::default().bind(&root);
    let reserved = sender.try_reserve_owned().unwrap();
    assert!(matches!(
        sender.try_send(message(9)),
        Err(legacy::error::TrySendError::Full(_))
    ));
    receiver.close();
    assert!(poll_once(std::pin::pin!(receiver.recv())).is_pending());
    reserved.send(message(7));
    assert_eq!(value(receiver.recv().await.unwrap()), 7);
    assert!(receiver.recv().await.is_none());

    let (root, mut receiver) = dart_channel(1, omq_proto::SocketType::Radio);
    let sender = SenderLanes::default().bind(&root);
    let reserved = sender.try_reserve_owned().unwrap();
    receiver.close();
    assert!(!receiver.is_empty());
    drop(reserved);
    assert!(receiver.recv().await.is_none());
}

#[cfg(feature = "dart")]
#[test]
fn owned_reservation_is_not_stolen_by_another_publication() {
    let (root, mut receiver) = dart_channel(2, omq_proto::SocketType::Radio);
    let sender = SenderLanes::default().bind(&root);
    let reserved = sender.try_reserve_owned().unwrap();
    sender.try_send(message(9)).unwrap();
    assert!(matches!(
        sender.try_reserve_owned(),
        Err(ReserveError::Full(()))
    ));
    assert_eq!(value(receiver.try_recv().unwrap()), 9);
    receiver.release_consumed();
    reserved.send(message(7));
    assert_eq!(value(receiver.try_recv().unwrap()), 7);
}

#[test]
fn publication_reservations_exclude_concurrent_sends_and_prune_reconnects() {
    let (root, receiver) = channel(1);
    let scope = SenderLanes::default();
    let sender = scope.bind(&root);
    let reserved = sender.try_reserve().unwrap();

    let Sender::Lane(lane) = &sender else {
        panic!("bound lane")
    };

    assert!(lane.producer.try_lock().is_err());
    drop(reserved);
    assert!(lane.producer.try_lock().is_ok());
    drop(receiver);

    for _ in 0..100 {
        let (next, receiver) = channel(1);
        scope.bind(&next).try_send(message(1)).unwrap();
        assert_eq!(scope.0.table.load().len(), 1);
        drop(receiver);
    }
}

#[test]
fn disconnected_send_drops_buffer_after_unlocking_producer() {
    #[derive(Debug)]
    struct Owner {
        bytes: [u8; 128],
        lane: std::sync::Weak<Lane>,
        dropped: Arc<AtomicBool>,
    }

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for Owner {
        fn drop(&mut self) {
            assert!(self.lane.upgrade().unwrap().producer.try_lock().is_ok());
            self.dropped.store(true, Ordering::Release);
        }
    }

    let (root, receiver) = channel(1);
    let sender = SenderLanes::default().bind(&root);

    let Sender::Lane(lane) = &sender else {
        panic!("bound lane")
    };

    let dropped = Arc::new(AtomicBool::new(false));
    let bytes = bytes::Bytes::from_owner(Owner {
        bytes: [0; 128],
        lane: Arc::downgrade(lane),
        dropped: dropped.clone(),
    });
    let permit = sender.try_reserve().unwrap();
    drop(receiver);
    permit.send(PeerDriverData::SendMessage(Message::single(bytes)));
    assert!(dropped.load(Ordering::Acquire));
    assert!(sender.is_empty());
}

#[test]
fn coordinated_teardown_releases_queued_buffers_with_idle_clones_alive() {
    #[derive(Debug)]
    struct Owner([u8; 128], Arc<AtomicUsize>);

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    impl Drop for Owner {
        fn drop(&mut self) {
            self.1.fetch_add(1, Ordering::AcqRel);
        }
    }

    let (root, receiver) = channel(4);
    let scope = SenderLanes::default();
    let sender = scope.bind(&root);
    let dropped = Arc::new(AtomicUsize::new(0));

    for _ in 0..4 {
        let bytes = bytes::Bytes::from_owner(Owner([0; 128], dropped.clone()));
        sender
            .try_send(PeerDriverData::SendMessage(Message::single(bytes)))
            .unwrap();
    }

    drop(receiver);
    assert_eq!(dropped.load(Ordering::Acquire), 4);
    assert!(sender.is_empty());
    assert_eq!(scope.0.table.load().len(), 1);
}

#[test]
fn immediate_tcp_write_unlocks_reserved_producer_before_buffer_release() {
    use crate::engine::transmit_slot::{PeerTransmitSlot, SlotConfig};
    use crate::routing::peer_outbound::PeerOutbound;
    use crate::socket::direct_writer::DirectTcpWriter;
    use std::net::{TcpListener, TcpStream};

    #[derive(Debug)]
    struct Owner([u8; 128], std::sync::Weak<Lane>, Arc<AtomicBool>);

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    impl Drop for Owner {
        fn drop(&mut self) {
            assert!(self.1.upgrade().unwrap().producer.try_lock().is_ok());
            self.2.store(true, Ordering::Release);
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (_remote, _) = listener.accept().unwrap();
    tcp.set_nonblocking(true).unwrap();

    let slot = PeerTransmitSlot::with_config(
        1,
        SlotConfig {
            arena_threshold: 4096,
            arena_cap: 4096,
            cap: 8192,
            msg_cap: 4,
            ..SlotConfig::default()
        },
    );

    slot.mark_handshake_done();
    let writer = Arc::new(DirectTcpWriter::new(tcp));
    writer.publish_idle(|| true);
    let (root, _receiver) = channel(4);
    let sender = SenderLanes::default().bind(&root);

    let Sender::Lane(lane) = &sender else {
        panic!("bound lane")
    };

    let dropped = Arc::new(AtomicBool::new(false));
    let bytes = bytes::Bytes::from_owner(Owner([0; 128], Arc::downgrade(lane), dropped.clone()));
    let target = PeerOutbound::Wire {
        slot,
        inbox: sender,
        direct: Some(writer),
    };
    target.try_send(Message::single(bytes)).unwrap();
    assert!(
        dropped.load(Ordering::Acquire),
        "direct write did not finish"
    );
}
