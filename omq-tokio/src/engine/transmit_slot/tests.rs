use super::fan_out::fanout_frame_chunks;
use super::*;
use omq_proto::fan_out_frame::{FanOutCost, FanOutEncoder, FanOutFrame};
use tokio::time::{Duration, timeout};

const ONE_PEER: FanOutCost = FanOutCost {
    targets: 1,
    copy_budget: 8 * 1024,
};

fn test_slot() -> Arc<PeerTransmitSlot> {
    let slot = PeerTransmitSlot::with_config(1, SlotConfig::default());
    slot.mark_handshake_done();
    slot
}

fn fanout_bytes(msg: &Message) -> Bytes {
    let mut encoder = FanOutEncoder::new();
    let frame = encoder.build(msg, ONE_PEER);
    let wire: Vec<u8> = fanout_frame_chunks(&frame).concat();
    encoder.clear();

    Bytes::from(wire)
}

#[test]
fn transmit_slot_caps_queued_messages_independent_of_bytes() {
    let slot = test_slot();
    let msg = Message::from("x");

    for _ in 0..TRANSMIT_SLOT_MSG_CAP_DEFAULT {
        assert_eq!(slot.try_encode(&msg), TryFrameResult::Ok);
    }

    assert_eq!(slot.try_encode(&msg), TryFrameResult::Full);

    let mut chunks = Vec::new();
    slot.drain(&mut chunks, 1024);
    assert_eq!(slot.try_encode(&msg), TryFrameResult::Ok);
}

/// The byte cap bounds queued backlog, not message size. A large encoded
/// publication behind a small queued one is admitted while the backlog is
/// under the cap, as pre-framed ones are. Lossy fan-out dropped it before.
#[test]
fn encoded_publication_may_cross_the_byte_cap_behind_a_queued_one() {
    let slot = PeerTransmitSlot::with_config(
        1,
        SlotConfig {
            cap: 1024,
            ..SlotConfig::default()
        },
    );
    slot.mark_handshake_done();
    let small = [Bytes::from_static(b"small")];

    assert_eq!(slot.try_push_encoded_no_signal(&small), TryFrameResult::Ok);
    assert_eq!(
        slot.try_push_encoded_no_signal(&[Bytes::from(vec![0; 4096])]),
        TryFrameResult::Ok
    );
    // The backlog is over the cap now.
    assert_eq!(
        slot.try_push_encoded_no_signal(&small),
        TryFrameResult::Full
    );
}

/// Fill the slot until it refuses a message.
fn fill(slot: &PeerTransmitSlot) {
    let msg = Message::from("x");
    while slot.try_encode(&msg) == TryFrameResult::Ok {}
}

fn drain_all(slot: &PeerTransmitSlot) {
    let mut chunks = Vec::new();
    while !slot.is_empty() {
        slot.drain(&mut chunks, 1024);
    }
}

#[test]
fn fanout_deactivation_after_its_drain_keeps_the_peer_active() {
    let slot = test_slot();
    fill(&slot);
    // The driver drains between the refused push and the deactivation. It
    // finds the peer active, so it reactivates nothing.
    drain_all(&slot);
    slot.deactivate_fanout();
    assert!(
        slot.fanout_active(),
        "an idle queue never drains again, so the peer stays muted"
    );
}

#[test]
fn fanout_deactivation_holds_until_the_queue_drains() {
    let slot = test_slot();
    fill(&slot);
    assert!(slot.deactivate_fanout());
    assert!(!slot.fanout_active());
    drain_all(&slot);
    assert!(slot.fanout_active());
}

/// Push messages `start..` one at a time until the slot refuses one.
/// Returns the index of the first message not admitted.
fn admit_singles(slot: &PeerTransmitSlot, data: &[u8], ends: &[usize], start: usize) -> usize {
    let mut next = start;
    let mut offset = if start == 0 { 0 } else { ends[start - 1] };

    while next < ends.len() {
        let end = ends[next];
        if slot.try_push_pre_framed_no_signal(&data[offset..end]) != TryFrameResult::Ok {
            break;
        }

        next += 1;
        offset = end;
    }

    next
}

#[test]
fn pre_framed_batch_matches_single_admission_and_retries_suffix() {
    let messages = [
        Message::from("one"),
        Message::from("two"),
        Message::from("three"),
    ];
    let mut wire = FrameBuffer::new();
    let mut ends = Vec::new();

    for message in &messages {
        wire.frame_inline(message);
        ends.push(wire.total_bytes());
    }

    let data = wire.uncommitted_arena();
    for byte_cap in [1, 5, 8, 100] {
        for msg_cap in [1, 2, 8] {
            let make_slot = || {
                PeerTransmitSlot::with_config(
                    1,
                    SlotConfig {
                        arena_threshold: 4096,
                        arena_cap: 16 * 1024,
                        cap: byte_cap,
                        msg_cap,
                        ..SlotConfig::default()
                    },
                )
            };

            let batched = make_slot();
            let singles = make_slot();
            let mut start = 0;
            let mut received = Vec::new();

            while start < ends.len() {
                let expected = admit_singles(&singles, data, &ends, start);
                let (next, result) =
                    batched.try_push_pre_framed_batch_no_signal(data, &ends, start);

                assert_eq!(next, expected);
                assert!(next > start, "an empty slot must accept one whole message");
                assert_eq!(batched.queued_msgs.load(Ordering::Relaxed), next - start);
                assert_eq!(result == TryFrameResult::Ok, next == ends.len());
                assert!(batched.data_signal.is_idle(), "caller owns the batch wake");

                batched.signal_encoded();
                assert!(!batched.data_signal.is_idle());

                let mut actual = Vec::new();
                let mut reference = Vec::new();
                batched.drain(&mut actual, 1024);
                singles.drain(&mut reference, 1024);
                assert_eq!(actual, reference);
                assert_eq!(batched.queued_msgs.load(Ordering::Relaxed), 0);

                received.extend(actual.into_iter().flat_map(|chunk| chunk.to_vec()));
                start = next;
            }

            assert_eq!(received, data);
        }
    }
}

#[test]
fn fanout_drop_oldest_slot_keeps_newest_messages() {
    let slot = PeerTransmitSlot::with_config(
        1,
        SlotConfig {
            msg_cap: 2,
            ..SlotConfig::default()
        },
    );
    slot.mark_handshake_done();

    let first = Message::single("first");
    let second = Message::single("second");
    let third = Message::single("third");

    let mut encoder = FanOutEncoder::new();
    for msg in [&first, &second, &third] {
        let frame = encoder.build(msg, ONE_PEER);
        assert_eq!(slot.try_push_fanout_drop_oldest(&frame), TryFrameResult::Ok);
        encoder.clear();
    }

    let mut actual = Vec::new();
    slot.drain(&mut actual, 1024);
    assert_eq!(actual, vec![fanout_bytes(&second), fanout_bytes(&third)]);
}

#[test]
fn fanout_drop_oldest_slot_keeps_protected_entry() {
    let slot = PeerTransmitSlot::with_config(
        1,
        SlotConfig {
            msg_cap: 1,
            ..SlotConfig::default()
        },
    );
    slot.mark_handshake_done();

    let dict = Message::single("dict");
    let payload = Message::single("payload");
    let mut encoder = FanOutEncoder::new();
    let dict_frame = encoder.build(&dict, ONE_PEER);
    assert_eq!(
        slot.try_push_protected_fanout_drop_oldest(&dict_frame),
        TryFrameResult::Ok
    );
    encoder.clear();

    let payload_frame = encoder.build(&payload, ONE_PEER);
    assert_eq!(
        slot.try_push_fanout_drop_oldest(&payload_frame),
        TryFrameResult::Full
    );
    encoder.clear();

    let mut actual = Vec::new();
    slot.drain(&mut actual, 1024);
    assert_eq!(actual, vec![fanout_bytes(&dict)]);
    assert!(slot.fanout_dict_shipped());
}

#[test]
fn fanout_drop_oldest_shares_large_bodies_and_evicts_whole_messages() {
    let slot = PeerTransmitSlot::with_config(
        1,
        SlotConfig {
            msg_cap: 2,
            ..SlotConfig::default()
        },
    );
    slot.mark_handshake_done();
    let bodies: Vec<Bytes> = (0..3u8)
        .map(|tag| Bytes::from(vec![tag; 64 * 1024]))
        .collect();

    let mut encoder = FanOutEncoder::new();
    for body in &bodies {
        let msg = Message::single(body.clone());
        let frame = encoder.build(&msg, ONE_PEER);
        assert_eq!(slot.try_push_fanout_drop_oldest(&frame), TryFrameResult::Ok);
        encoder.clear();
    }

    let mut actual = Vec::new();
    slot.drain(&mut actual, 1024);
    // The first message was evicted whole: header and body.
    let shared: Vec<_> = actual.iter().filter(|chunk| chunk.len() > 1024).collect();
    assert_eq!(shared.len(), 2);
    assert_eq!(shared[0].as_ptr(), bodies[1].as_ptr());
    assert_eq!(shared[1].as_ptr(), bodies[2].as_ptr());
    assert_eq!(actual.len(), 4, "one header chunk per remaining message");
    assert_eq!(
        slot.try_push_fanout_drop_oldest(&FanOutFrame::Arena(b"\x00\x01x")),
        TryFrameResult::Ok
    );
}

#[test]
fn fanout_drop_oldest_drops_a_body_without_the_lock() {
    static BYTES: [u8; 64 * 1024] = [7; 64 * 1024];
    struct Body(std::sync::Weak<PeerTransmitSlot>);

    impl AsRef<[u8]> for Body {
        fn as_ref(&self) -> &[u8] {
            &BYTES
        }
    }

    impl Drop for Body {
        fn drop(&mut self) {
            if let Some(slot) = self.0.upgrade() {
                assert!(slot.eq.try_lock().is_ok());
            }
        }
    }

    let slot = PeerTransmitSlot::with_config(
        1,
        SlotConfig {
            msg_cap: 1,
            ..SlotConfig::default()
        },
    );
    let mut encoder = FanOutEncoder::new();
    for _ in 0..2 {
        let msg = Message::single(Bytes::from_owner(Body(Arc::downgrade(&slot))));
        let frame = encoder.build(&msg, ONE_PEER);
        assert_eq!(slot.try_push_fanout_drop_oldest(&frame), TryFrameResult::Ok);
        encoder.clear();
    }
}

/// A lane may publish to a peer before its driver starts the data plane. The
/// slot keeps SHM records until then, as it does the frames of other carriers.
#[cfg(target_os = "linux")]
#[test]
fn shm_records_wait_in_the_slot_for_an_inactive_driver() {
    let (stream, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
    let pool = omq_shm::SendPool::new(16, None);
    let state = omq_shm::Connection::with_send_pool(&stream, 16, None, pool.clone()).unwrap();
    let slot = PeerTransmitSlot::with_config(
        1,
        SlotConfig {
            msg_cap: 4,
            ..SlotConfig::default()
        },
    );
    slot.set_shm(Arc::new(Mutex::new(state)));

    let single = Message::from(vec![1; 256]);
    let member = Message::multipart([vec![2; 8], vec![3; 256]]);
    let batch = pool
        .prepare_batch(&[&member, &member], omq_shm::BatchKind::Copied)
        .unwrap()
        .unwrap();
    let envelope = vec![4; omq_shm::MULTIPART_ENVELOPE_THRESHOLD + 1];
    let multipart = Message::multipart([envelope, vec![5; 256]]);
    let multipart = pool.prepare_multipart(&multipart).unwrap().unwrap();

    assert!(!slot.is_handshake_done());
    assert_eq!(slot.try_encode_shm_no_signal(&single), TryFrameResult::Ok);
    assert_eq!(
        slot.try_encode_shm_batch_no_signal(&batch, 2, false),
        TryFrameResult::Ok
    );
    assert_eq!(
        slot.try_encode_shm_multipart_no_signal(&multipart),
        TryFrameResult::Ok
    );
    assert_eq!(slot.queued_msgs.load(Ordering::Relaxed), 4);
    // The send HWM bounds them.
    assert_eq!(slot.try_encode_shm_no_signal(&single), TryFrameResult::Full);
    assert!(!slot.is_empty());
}

#[tokio::test]
async fn transmit_slot_clear_rearms_when_nonempty() {
    let slot = test_slot();
    let msg = Message::from("x");

    assert_eq!(slot.try_encode(&msg), TryFrameResult::Ok);
    timeout(Duration::from_secs(1), slot.data_signal.ready())
        .await
        .expect("initial encode should notify");

    slot.clear_data_signal_and_rearm();
    timeout(Duration::from_secs(1), slot.data_signal.ready())
        .await
        .expect("nonempty slot should rearm after clear");
}
