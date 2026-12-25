//! What a lane worker leaves behind.

use omq_proto::message::Message;

use super::{FanOutMutePolicy, test_worker};

/// The producer stays with every handle of the socket, and the ring with it.
#[test]
fn a_dropped_worker_frees_what_its_ring_still_holds() {
    let body = bytes::Bytes::from(vec![7; 100]);
    let (mut producer, consumer) = yring::spsc(4);
    let worker = test_worker(consumer, FanOutMutePolicy::Block);
    for _ in 0..3 {
        producer.push(Message::single(body.clone())).unwrap();
    }
    producer.flush();
    assert!(!body.is_unique());

    drop(worker);
    assert!(body.is_unique());
}
