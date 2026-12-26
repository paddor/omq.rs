use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use omq_proto::message::Message;
use omq_proto::options::LibzmqOptions;
use omq_proto::{Error, TrySendError};

use super::{ConflatingFanOut, FanOutMode};
use crate::engine::signal::StateSignal;
use crate::engine::{
    ActorPeerDriverHandle, SendPipeConsumer, SendPipeMode, latest_per_group_pipe,
    send_pipe_with_mode,
};

const NOTHING: [Message; 0] = [];

/// Register a peer and return the read end of its pipe.
fn add_peer(send: &ConflatingFanOut, peer_id: u64, any_groups: bool) -> SendPipeConsumer {
    let (pipe, consumer) = if any_groups {
        latest_per_group_pipe()
    } else {
        send_pipe_with_mode(1, SendPipeMode::Conflate)
    };
    let handle = ActorPeerDriverHandle {
        inbox: mpsc::channel(1).0.into(),
        data_inbox: mpsc::channel(1).0.into(),
        cancel: CancellationToken::new(),
        routes: crate::engine::driver::DirectRoutes {
            send_pipe: Some(Arc::new(std::sync::Mutex::new(Some(pipe)))),
            ..Default::default()
        },
    };
    send.connection_added(peer_id, &handle, any_groups);
    consumer
}

fn publisher() -> ConflatingFanOut {
    ConflatingFanOut::new(FanOutMode::SubscriptionPrefix, &LibzmqOptions::default())
}

fn subscribed(send: &ConflatingFanOut, peer_id: u64, prefix: &[u8]) -> SendPipeConsumer {
    let consumer = add_peer(send, peer_id, false);
    send.peer_subscribe(peer_id, prefix);
    consumer
}

fn drain(consumer: &mut SendPipeConsumer) -> Vec<Message> {
    let mut messages = Vec::new();
    while consumer.drain_into(&mut messages, 8, usize::MAX) != 0 {}
    messages
}

#[test]
fn each_peer_keeps_one_message_whatever_its_topic() {
    let send = publisher();
    let mut all = subscribed(&send, 1, b"");
    let mut one = subscribed(&send, 2, b"a");

    for message in ["a1", "b1", "a2", "b2"] {
        send.try_send(Message::single(message)).unwrap();
    }

    assert_eq!(drain(&mut all), [Message::single("b2")]);
    // `b2` did not replace what the peer asked for.
    assert_eq!(drain(&mut one), [Message::single("a2")]);

    send.try_send(Message::single("b3")).unwrap();
    assert_eq!(drain(&mut all), [Message::single("b3")]);
    assert_eq!(drain(&mut one), NOTHING);
}

#[test]
fn subscription_changes_apply_to_the_next_message() {
    let send = publisher();
    let mut consumer = subscribed(&send, 1, b"a");
    send.peer_subscribe(1, b"a");
    send.peer_subscribe(1, b"A");
    assert_eq!(send.peer_subscriptions(1), ["A", "a"]);
    assert_eq!(send.peer_subscriptions(2), Vec::<Bytes>::new());

    send.try_send(Message::single("a1")).unwrap();
    assert_eq!(drain(&mut consumer), [Message::single("a1")]);

    // One CANCEL ends both subscriptions.
    send.peer_cancel(1, b"a");
    send.try_send(Message::single("a2")).unwrap();
    assert_eq!(drain(&mut consumer), NOTHING);

    // The peer still gets what was sent before its change.
    send.try_send(Message::single("A1")).unwrap();
    send.peer_cancel(1, b"A");
    send.try_send(Message::single("A2")).unwrap();
    assert_eq!(drain(&mut consumer), [Message::single("A1")]);
}

#[test]
fn groups_match_exactly_unless_the_peer_filters() {
    let send = ConflatingFanOut::new(FanOutMode::Group, &LibzmqOptions::default());
    let mut joined = add_peer(&send, 1, false);
    let mut unfiltered = add_peer(&send, 2, true);
    let message = |group: &'static str| Message::multipart([group, "body"]);

    send.peer_join(1, b"g");
    for group in ["g", "go", "go", "g", "go"] {
        send.try_send(message(group)).unwrap();
    }
    assert_eq!(drain(&mut joined), [message("g")]);
    assert_eq!(drain(&mut unfiltered), [message("g"), message("go")]);

    // A refused message replaces nothing.
    send.try_send(message("g")).unwrap();
    assert!(matches!(
        send.try_send(Message::single("g")),
        Err(TrySendError::Error(Error::Protocol(_)))
    ));
    assert_eq!(drain(&mut joined), [message("g")]);

    send.peer_leave(1, b"g");
    send.try_send(message("g")).unwrap();
    assert_eq!(drain(&mut joined), NOTHING);
}

#[test]
fn removed_and_dead_peers_do_not_hold_up_the_others() {
    let send = publisher();
    let removed = subscribed(&send, 1, b"");
    let dead = subscribed(&send, 2, b"");
    let mut alive = subscribed(&send, 3, b"");

    send.try_send(Message::single("first")).unwrap();
    send.connection_removed(1);
    drop(dead);
    send.try_send(Message::single("last")).unwrap();

    assert_eq!(drain(&mut alive), [Message::single("last")]);
    assert!(send.is_drained(), "a dead peer takes nothing any more");

    // The connection of a removed peer still writes what it was given.
    let mut removed = removed;
    assert_eq!(drain(&mut removed), [Message::single("first")]);
    assert!(removed.is_disconnected());
}

#[test]
fn closing_keeps_the_last_message_until_the_peer_takes_it() {
    let send = publisher();
    let mut consumer = subscribed(&send, 1, b"");
    assert!(send.is_drained());
    assert!(send.send_ready());

    send.try_send(Message::single("last")).unwrap();
    send.stop_admission();
    assert!(matches!(
        send.try_send(Message::single("late")),
        Err(TrySendError::Closed)
    ));
    assert!(!send.is_drained());

    let progress = Arc::new(StateSignal::new());
    send.watch_close(&progress);
    let before = progress.generation();
    assert_eq!(drain(&mut consumer), [Message::single("last")]);
    assert!(send.is_drained());
    assert_ne!(progress.generation(), before, "nobody woke the close");
}

#[tokio::test]
async fn sends_never_wait_and_end_with_the_socket() {
    let send = publisher();
    let mut consumer = subscribed(&send, 1, b"");

    for number in 0..2000 {
        send.wait_send_ready().await;
        send.send(Message::single(format!("{number}")))
            .await
            .unwrap();
    }
    assert_eq!(drain(&mut consumer), [Message::single("1999")]);

    send.shutdown();
    assert!(matches!(
        send.send(Message::single("late")).await,
        Err(Error::Closed)
    ));
    assert!(consumer.is_disconnected());
}

/// A buffer whose owner sends once more when its last message is replaced.
struct SendsWhenDropped {
    body: Vec<u8>,
    send: ConflatingFanOut,
    dropped: Arc<AtomicUsize>,
}

impl AsRef<[u8]> for SendsWhenDropped {
    fn as_ref(&self) -> &[u8] {
        &self.body
    }
}

impl Drop for SendsWhenDropped {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
        self.send
            .try_send(Message::single("from the owner"))
            .unwrap();
    }
}

#[test]
fn owner_of_a_replaced_payload_can_send() {
    let send = publisher();
    let mut consumers = [1, 2, 3].map(|peer_id| subscribed(&send, peer_id, b""));
    let dropped = Arc::new(AtomicUsize::new(0));
    let body = Bytes::from_owner(SendsWhenDropped {
        body: vec![7; 4096],
        send: send.clone(),
        dropped: dropped.clone(),
    });

    send.try_send(Message::single(body)).unwrap();
    assert_eq!(dropped.load(Ordering::Relaxed), 0);
    send.try_send(Message::single("next")).unwrap();
    assert_eq!(dropped.load(Ordering::Relaxed), 1);

    for consumer in &mut consumers {
        assert_eq!(drain(consumer), [Message::single("from the owner")]);
    }
}
