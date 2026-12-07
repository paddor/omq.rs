use super::*;

fn queue(capacity: usize) -> (Producer, Consumer) {
    queue_with_options(capacity, &Options::default())
}

fn queue_with_options(capacity: usize, options: &Options) -> (Producer, Consumer) {
    channel(
        capacity,
        options,
        Arc::new(DataSignal::new()),
        Arc::new(StateSignal::new()),
    )
}

#[test]
fn configured_handle_queues_fill_independently_and_wake_after_drain() {
    for capacity in [1, 4, 128] {
        let options = Options::default().peer_send_queue_capacity(capacity);
        let (root, mut receiver) = queue_with_options(256, &options);
        let mut busy = root.register().unwrap();
        let mut quiet = root.register().unwrap();

        for _ in 0..capacity {
            busy.try_send(Message::single("busy")).unwrap();
        }

        assert!(matches!(
            busy.try_send(Message::single("retry")),
            Err(SendPipeError::Full(_))
        ));
        assert!(!busy.ready());

        let signal = busy.space();
        let seen = signal.generation();
        quiet.try_send(Message::single("quiet")).unwrap();

        let mut out = Vec::new();
        assert_eq!(receiver.drain_into(&mut out, 256, usize::MAX), capacity + 1);
        assert!(
            out.iter()
                .any(|message| *message == Message::single("quiet"))
        );

        assert_ne!(signal.generation(), seen);
        assert!(busy.ready());
        busy.try_send(Message::single("retry")).unwrap();
    }
}

#[test]
fn configured_registration_limit_counts_retired_senders() {
    for limit in [1, 129] {
        let options = Options::default().peer_max_senders(limit);
        let (root, mut receiver) = queue_with_options(256, &options);
        let mut senders: Vec<_> = (0..limit).map(|_| root.register().unwrap()).collect();

        assert!(!root.registration_ready());
        assert!(root.register().is_none());

        senders[0].try_send(Message::single("retained")).unwrap();
        drop(senders);
        assert!(!root.registration_ready());
        assert!(root.register().is_none());

        let signal = root.registration_space();
        let seen = signal.generation();
        assert_eq!(receiver.drain_into(&mut Vec::new(), 256, usize::MAX), 1);
        assert_ne!(signal.generation(), seen);
        assert!(root.registration_ready());
        assert!(root.register().is_some());
    }
}

#[test]
fn ready_sends_do_not_broadcast_ring_capacity() {
    let (mut sender, mut receiver) = queue(4);
    let signal = sender.space();
    let generation = signal.generation();
    let mut out = Vec::new();

    for _ in 0..16 {
        sender.try_send(Message::single("x")).unwrap();
        assert_eq!(receiver.drain_into(&mut out, 1, 1024), 1);
    }

    assert_eq!(signal.generation(), generation);
}

#[test]
fn delivered_capacity_wake_does_not_need_another_broadcast() {
    let (mut sender, mut receiver) = queue(1);
    sender.try_send(Message::single("first")).unwrap();
    assert!(matches!(
        sender.try_send(Message::single("blocked")),
        Err(SendPipeError::Full(_))
    ));

    let signal = sender.space();
    let generation = signal.generation();
    assert!(!sender.ready());

    assert_eq!(receiver.drain_into(&mut Vec::new(), 1, 1024), 1);
    assert!(sender.ready());
    assert_eq!(signal.generation(), generation + 1);

    sender.try_send(Message::single("next")).unwrap();
    assert_eq!(signal.generation(), generation + 1);
}

#[test]
fn producer_count_and_payload_budget_stay_bounded_through_churn() {
    let (root, mut receiver) = queue(4);
    let mut senders: Vec<_> = (0..Options::default().peer_max_senders)
        .map(|_| root.register().unwrap())
        .collect();
    assert!(root.register().is_none());

    for sender in &mut senders[..4] {
        sender.try_send(Message::single("x")).unwrap();
    }

    assert!(matches!(
        senders[4].try_send(Message::single("x")),
        Err(SendPipeError::Full(_))
    ));
    assert_eq!(
        root.shared.load(),
        (
            4,
            4 * (1 + std::mem::size_of::<omq_proto::message::Payload>())
        )
    );

    drop(senders);
    assert!(root.register().is_none(), "retired rings still count");

    let mut out = Vec::new();
    assert_eq!(receiver.drain_into(&mut out, 8, 1024), 4);
    assert!(root.register().is_some());
    assert_eq!(root.shared.load(), (0, 0));
    assert!(root.sender.as_ref().unwrap().registered_lanes() <= 2);
}

#[test]
fn receiver_drop_reclaims_payloads_while_idle_senders_live() {
    let (root, receiver) = queue(4);
    let mut sender = root.register().unwrap();
    sender.try_send(Message::single("held")).unwrap();

    drop(receiver);
    assert_eq!(root.shared.load(), (0, 0));
    assert!(!sender.alive());
    assert!(matches!(
        sender.try_send(Message::single("returned")),
        Err(SendPipeError::Closed(_))
    ));
}

#[test]
fn busy_sender_cannot_starve_an_already_queued_sender() {
    let (root, mut receiver) = queue(256);
    let mut busy = root.register().unwrap();
    let mut quiet = root.register().unwrap();

    for _ in 0..64 {
        busy.try_send(Message::single("busy")).unwrap();
    }

    quiet.try_send(Message::single("quiet")).unwrap();
    let mut out = Vec::new();

    for _ in 0..=64 {
        receiver.drain_into(&mut out, 1, 1024);
        if out
            .last()
            .is_some_and(|message| message.part_slice(0) == Some(b"quiet"))
        {
            return;
        }

        busy.try_send(Message::single("busy")).unwrap();
    }

    panic!("quiet sender starved beyond one fanring burst");
}

#[test]
fn readiness_after_a_budget_rejection_matches_admission() {
    // Each part also costs one 64-byte payload slot.
    let options = Options::default().peer_send_max_bytes(300);
    let (mut sender, _receiver) = queue_with_options(16, &options);

    sender.try_send(Message::single(vec![0; 100])).unwrap();
    let large = Message::single(vec![0; 100]);
    assert!(matches!(
        sender.try_send(large.clone()),
        Err(SendPipeError::Full(_))
    ));

    // Bytes remain below the cap, but not enough for the waiting send.
    assert!(!sender.has_space());
    assert!(!sender.ready());

    sender.try_send(Message::single(vec![0; 8])).unwrap();
    assert!(sender.has_space());
}

#[test]
fn a_drain_releases_exactly_the_budget_of_the_messages_it_took() {
    let (root, mut receiver) = queue(4);
    let mut sender = root.register().unwrap();
    for _ in 0..3 {
        sender.try_send(Message::single("x")).unwrap();
    }
    let each = 1 + std::mem::size_of::<omq_proto::message::Payload>();
    let space = root.registration_space();
    let seen = space.generation();

    let mut out = Vec::new();
    assert_eq!(receiver.drain_into(&mut out, 2, usize::MAX), 2);
    assert_eq!(root.shared.load(), (1, each));
    assert_ne!(space.generation(), seen);

    // A message never drained returns its own share.
    drop(receiver);
    assert_eq!(root.shared.load(), (0, 0));
}

#[test]
fn default_budget_admits_to_a_nonempty_queue_only_within_the_queue_watermark() {
    let (mut sender, mut receiver) = queue(16);
    let large = || Message::single(vec![0; 600 * 1024]);

    // An empty queue admits one message beyond the watermark.
    sender.try_send(Message::single(vec![0; 2 << 20])).unwrap();
    assert!(matches!(
        sender.try_send(large()),
        Err(SendPipeError::Full(_))
    ));
    assert!(!sender.has_space());

    let mut out = Vec::new();
    receiver.drain_into(&mut out, 16, usize::MAX);
    assert!(sender.ready());
    sender.try_send(large()).unwrap();
    assert!(matches!(
        sender.try_send(large()),
        Err(SendPipeError::Full(_))
    ));
    // Small messages still fit under the watermark.
    assert!(!sender.has_space());
    sender.try_send(Message::single("small")).unwrap();
}

#[test]
fn an_explicit_byte_budget_is_used_exactly() {
    let options = Options::default().peer_send_max_bytes(4 << 20);
    let (mut sender, _receiver) = queue_with_options(16, &options);

    for _ in 0..2 {
        sender.try_send(Message::single(vec![0; 3 << 19])).unwrap();
    }

    assert!(matches!(
        sender.try_send(Message::single(vec![0; 3 << 19])),
        Err(SendPipeError::Full(_))
    ));
}

#[test]
fn packed_budget_keeps_message_and_byte_charges_apart() {
    let options = Options::default().peer_send_max_bytes(usize::MAX);
    let (mut sender, mut receiver) = queue_with_options(usize::MAX, &options);
    assert_eq!(sender.shared.max_messages, MAX_COUNT);
    assert_eq!(sender.max_bytes(), usize::try_from(BYTES_MASK).unwrap());

    let body = Message::single(vec![0; 1000]);
    let each = SendPreparation::Plain.bytes(&body);
    for _ in 0..3 {
        sender.try_send(body.clone()).unwrap();
    }
    assert_eq!(sender.shared.load(), (3, 3 * each));

    let mut out = Vec::new();
    assert_eq!(receiver.drain_into(&mut out, 2, usize::MAX), 2);
    assert_eq!(sender.shared.load(), (1, each));
    assert_eq!(receiver.drain_into(&mut out, 2, usize::MAX), 1);
    assert_eq!(sender.shared.load(), (0, 0));
}

#[test]
fn a_full_message_count_rejects_without_charging_bytes() {
    let (mut sender, mut receiver) = queue(2);
    sender.try_send(Message::single("a")).unwrap();
    sender.try_send(Message::single("b")).unwrap();
    let charged = sender.shared.load();

    assert!(matches!(
        sender.try_send(Message::single("c")),
        Err(SendPipeError::Full(_))
    ));
    assert_eq!(sender.shared.load(), charged);

    let mut out = Vec::new();
    assert_eq!(receiver.drain_into(&mut out, 4, usize::MAX), 2);
    assert!(sender.has_space());
    sender.try_send(Message::single("c")).unwrap();
}
