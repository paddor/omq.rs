use super::*;
use crate::socket::fanin::Producer;
use crate::test_util::counting_waker;
use std::task::{Context, Poll};

fn queue() -> Arc<Fanin> {
    Fanin::new_source_aware(
        4,
        Arc::new(super::super::DataSignal::new()),
        super::super::BlockingRecvWaker::new(),
    )
}

#[tokio::test]
async fn targeted_waits_ignore_other_lanes_and_cancellation_preserves_messages() {
    let queue = queue();
    let mut a = queue.register().unwrap();
    let mut b = queue.register().unwrap();

    a.try_send(Message::single("first")).unwrap();
    let (receipt, _) = queue.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    drop(receipt);

    let (counter, waker) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let mut waiting = Box::pin(queue.recv_with_receipt(Some(&source)));
    assert!(waiting.as_mut().poll(&mut cx).is_pending());

    b.try_send(Message::single("unrelated")).unwrap();
    assert_eq!(counter.count(), 0);
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    a.try_send(Message::single("selected")).unwrap();
    assert_ne!(counter.count(), 0);

    drop(waiting);
    assert_eq!(
        source.fanin().unwrap().state.waiters.load(Ordering::SeqCst),
        0
    );

    let (receipt, message) = queue.try_recv_with_receipt(Some(&source)).unwrap();
    assert_eq!(message, Message::single("selected"));
    drop(receipt);
    assert_eq!(queue.try_recv().unwrap(), Message::single("unrelated"));
}

#[test]
fn wrong_socket_and_oversized_returns_preserve_the_message_and_release_the_claim() {
    let queue = queue();
    let mut sender = queue.register().unwrap();
    let other = self::queue();
    sender.try_send(Message::single("first")).unwrap();
    sender.try_send(Message::single("next")).unwrap();

    let (receipt, message) = queue.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    assert!(matches!(
        other.try_recv_with_receipt(Some(&source)),
        Err(Error::Protocol(_))
    ));

    let error = other.unshift(receipt, message).unwrap_err();
    assert!(matches!(error.error, Error::Protocol(_)));
    assert_eq!(error.message, Message::single("first"));
    assert_eq!(queue.try_recv().unwrap(), Message::single("next"));

    sender.try_send(Message::single("small")).unwrap();
    let (receipt, _) = queue.try_recv_with_receipt(None).unwrap();
    let large = Message::single(vec![8; 4096]);
    let error = queue.unshift(receipt, large).unwrap_err();
    assert!(matches!(error.error, Error::Protocol(_)));
    assert_eq!(error.message.part_slice(0).unwrap(), &[8; 4096]);

    sender.try_send(Message::single("after rejection")).unwrap();
    assert_eq!(
        queue.try_recv().unwrap(),
        Message::single("after rejection")
    );
}

#[test]
fn disconnect_delivers_the_held_message_first_and_fences_reused_lane() {
    let queue = queue();
    let mut sender = queue.register().unwrap();
    sender.try_send(Message::single("held")).unwrap();
    sender.try_send(Message::single("already queued")).unwrap();

    let (receipt, message) = queue.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    queue.unshift(receipt, message).unwrap();
    drop(sender);
    assert!(matches!(
        queue.try_recv_with_receipt(Some(&source)),
        Err(Error::Closed)
    ));

    // Everything that the peer sent follows the ordinary PULL rules now.
    assert_eq!(queue.try_recv().unwrap(), Message::single("held"));
    assert_eq!(queue.try_recv().unwrap(), Message::single("already queued"));
    assert!(matches!(queue.try_recv(), Err(Error::WouldBlock)));

    let mut replacement = queue.register_with_capacity(8).unwrap();
    replacement.try_send(Message::single("new")).unwrap();
    let (receipt, message) = queue.try_recv_with_receipt(None).unwrap();
    assert_ne!(receipt.lane().unwrap(), &source);
    assert_eq!(message, Message::single("new"));
    assert!(matches!(
        queue.try_recv_with_receipt(Some(&source)),
        Err(Error::Closed)
    ));
}

/// Send "held", which the receiver gives back, and then `behind`.
fn give_back(queue: &Arc<Fanin>, behind: &[&'static str]) -> Producer {
    let mut sender = queue.register().unwrap();
    sender.try_send(Message::single("held")).unwrap();
    for body in behind {
        sender.try_send(Message::single(*body)).unwrap();
    }
    let (receipt, message) = queue.try_recv_with_receipt(None).unwrap();
    queue.unshift(receipt, message).unwrap();

    sender
}

type Receive = fn(&Arc<Fanin>) -> Result<Message>;

const RECEIVES: [Receive; 4] = [
    |queue| queue.try_recv(),
    |queue| {
        let (receipt, message) = queue.try_recv_with_receipt(None)?;
        // Its lane is gone, so it cannot be given back once more.
        let error = queue.unshift(receipt, message).unwrap_err();
        assert!(matches!(error.error, Error::Closed));
        Ok(error.message)
    },
    |queue| receive_one(queue, false),
    |queue| receive_one(queue, true),
];

fn receive_one(queue: &Fanin, batching: bool) -> Result<Message> {
    let mut messages = Vec::new();
    let one = omq_proto::flow::DrainBudget::new(256, 1);
    queue.recv_into(&mut messages, one, batching)?;
    assert_eq!(messages.len(), 1);
    Ok(messages.remove(0))
}

/// New connections check the lanes of departed peers and drop what they know
/// of the retired ones.
#[test]
fn a_message_given_back_comes_first_once_its_peer_left() {
    for receive in RECEIVES {
        for behind in [&[][..], &["1", "2", "3"][..]] {
            for registers in [false, true] {
                let queue = queue();
                drop(give_back(&queue, behind));
                let mut received = Vec::new();
                loop {
                    if registers {
                        queue.retire_empty_lanes();
                        drop(queue.register().unwrap());
                    }
                    let Ok(message) = receive(&queue) else { break };
                    received.push(message);
                }

                let expected = ["held"].iter().chain(behind);
                let expected: Vec<_> = expected.map(|body| Message::single(*body)).collect();
                assert_eq!(received, expected);
            }
        }
    }
}

/// While it is held, no ordinary receive sees the message. The disconnect has
/// to wake one for each.
#[tokio::test]
async fn messages_given_back_wake_receives_when_their_peers_leave() {
    let queue = queue();
    let senders = [give_back(&queue, &[]), give_back(&queue, &[])];
    let mut first = Box::pin(queue.recv_with_receipt(None));
    let mut second = Box::pin(queue.recv_with_receipt(None));
    let mut both = std::pin::pin!(futures::future::join(&mut first, &mut second));
    assert!(crate::test_util::poll_once(both.as_mut()).is_pending());
    drop(senders);

    let deadline = std::time::Duration::from_secs(5);
    let (first, second) = tokio::time::timeout(deadline, both).await.unwrap();
    for received in [first, second] {
        assert_eq!(received.unwrap().1, Message::single("held"));
    }
}

#[tokio::test]
async fn canceled_any_source_wait_hands_off_coalesced_readiness() {
    let queue = queue();
    let mut a = queue.register().unwrap();
    let mut b = queue.register().unwrap();

    let (first_counter, first_waker) = counting_waker();
    let (second_counter, second_waker) = counting_waker();
    let mut first_cx = Context::from_waker(&first_waker);
    let mut second_cx = Context::from_waker(&second_waker);

    let mut first = Box::pin(queue.recv_with_receipt(None));
    let mut second = std::pin::pin!(queue.recv_with_receipt(None));
    assert!(first.as_mut().poll(&mut first_cx).is_pending());
    assert!(second.as_mut().poll(&mut second_cx).is_pending());

    a.try_send(Message::single("a")).unwrap();
    b.try_send(Message::single("b")).unwrap();
    assert_ne!(first_counter.count(), 0);

    drop(first);
    assert_ne!(
        second_counter.count(),
        0,
        "cancellation must wake the other waiter"
    );

    let Poll::Ready(Ok((receipt, message))) = second.as_mut().poll(&mut second_cx) else {
        panic!("cancellation stranded another receiver")
    };

    assert_eq!(message, Message::single("a"));
    assert_eq!(queue.try_recv().unwrap(), Message::single("b"));
    drop(receipt);
}

#[test]
fn held_lane_is_skipped_by_both_bulk_policies_and_churn_reclaims_metadata() {
    for batching in [false, true] {
        let queue = queue();
        let mut a = queue.register().unwrap();
        let mut b = queue.register().unwrap();
        a.try_send(Message::single("held")).unwrap();
        let (receipt, message) = queue.try_recv_with_receipt(None).unwrap();
        let source = receipt.lane().unwrap().clone();
        queue.unshift(receipt, message).unwrap();

        for _ in 0..3 {
            a.try_send(Message::single("paused")).unwrap();
            b.try_send(Message::single("healthy")).unwrap();
        }

        let mut out = Vec::new();
        assert_eq!(
            queue
                .recv_into(&mut out, omq_proto::flow::DrainBudget::WORKER, batching)
                .unwrap(),
            3
        );
        assert!(
            out.iter()
                .all(|message| *message == Message::single("healthy"))
        );

        let (receipt, message) = queue.try_recv_with_receipt(Some(&source)).unwrap();
        assert_eq!(message, Message::single("held"));
        drop(receipt);

        out.clear();
        assert_eq!(
            queue
                .recv_into(&mut out, omq_proto::flow::DrainBudget::WORKER, batching)
                .unwrap(),
            3
        );
        assert!(
            out.iter()
                .all(|message| *message == Message::single("paused"))
        );
    }

    let queue = queue();
    for _ in 0..128 {
        let mut producer = queue.register().unwrap();
        producer.try_send(Message::single("churn")).unwrap();
        drop(producer);
        assert_eq!(queue.try_recv().unwrap(), Message::single("churn"));
        assert!(matches!(queue.try_recv(), Err(Error::WouldBlock)));
        assert!(queue.receiver.lock().as_ref().unwrap().sources.len() <= 1);
    }
}

#[test]
fn newly_ready_inproc_source_is_found_during_a_busy_drain() {
    let queue = queue();
    let mut busy = queue.register_with_capacity(512).unwrap();
    let mut late = queue.register_with_capacity(4).unwrap();

    for _ in 0..256 {
        busy.try_send(Message::single("busy")).unwrap();
    }

    // Poll the initially empty late lane out of the rotation.
    for _ in 0..2 {
        assert_eq!(queue.try_recv().unwrap(), Message::single("busy"));
    }

    late.try_send(Message::single("late")).unwrap();
    for _ in 0..=SOURCE_POLL_INTERVAL {
        if queue.try_recv().unwrap() == Message::single("late") {
            return;
        }
    }

    panic!("a busy lane hid a newly ready inproc source");
}

#[test]
fn one_source_plain_receive_cannot_overtake_its_claim_or_held_retry() {
    let queue = queue();
    let mut sender = queue.register_with_capacity(4).unwrap();
    sender.try_send(Message::single("held")).unwrap();
    sender.try_send(Message::single("next")).unwrap();

    let (receipt, message) = queue.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    assert!(matches!(queue.try_recv(), Err(Error::WouldBlock)));

    queue.unshift(receipt, message).unwrap();
    assert!(matches!(queue.try_recv(), Err(Error::WouldBlock)));
    let mut batch = Vec::new();
    assert!(matches!(
        queue.recv_into(&mut batch, omq_proto::flow::DrainBudget::WORKER, true),
        Err(Error::WouldBlock)
    ));
    assert_eq!(batch, [] as [Message; 0]);

    let (receipt, message) = queue.try_recv_with_receipt(Some(&source)).unwrap();
    assert_eq!(message, Message::single("held"));
    drop(receipt);
    assert_eq!(queue.try_recv().unwrap(), Message::single("next"));
}

#[tokio::test]
async fn targeted_batch_wakes_coalesce_and_second_claim_waits_for_acceptance() {
    let queue = queue();
    let mut producer = queue.register().unwrap();

    producer.try_send(Message::single("initial")).unwrap();
    let (receipt, _) = queue.try_recv_with_receipt(None).unwrap();
    let source = receipt.lane().unwrap().clone();
    drop(receipt);

    let (first_counter, first_waker) = counting_waker();
    let (second_counter, second_waker) = counting_waker();
    let mut first_cx = Context::from_waker(&first_waker);
    let mut second_cx = Context::from_waker(&second_waker);

    let mut first = std::pin::pin!(queue.recv_with_receipt(Some(&source)));
    let mut second = std::pin::pin!(queue.recv_with_receipt(Some(&source)));
    assert!(first.as_mut().poll(&mut first_cx).is_pending());
    assert!(second.as_mut().poll(&mut second_cx).is_pending());

    producer.try_send(Message::single("first")).unwrap();
    producer.try_send(Message::single("second")).unwrap();
    assert_eq!(first_counter.count() + second_counter.count(), 1);

    let Poll::Ready(Ok((receipt, message))) = first.as_mut().poll(&mut first_cx) else {
        panic!("targeted publication was not observed")
    };

    assert_eq!(message, Message::single("first"));
    assert!(second.as_mut().poll(&mut second_cx).is_pending());
    let before = second_counter.count();
    drop(receipt);
    assert!(second_counter.count() > before);

    let Poll::Ready(Ok((receipt, message))) = second.as_mut().poll(&mut second_cx) else {
        panic!("receipt acceptance did not resume targeted wait")
    };

    assert_eq!(message, Message::single("second"));
    drop(receipt);
}
