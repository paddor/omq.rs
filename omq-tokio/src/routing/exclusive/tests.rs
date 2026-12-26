use super::ExclusiveSend;
use crate::engine::{ActorPeerDriverHandle, SendPipeConsumer, SendPipeProducer, send_pipe};
use omq_proto::Options;
use omq_proto::error::TrySendError;
use omq_proto::message::Message;

fn handle(producer: SendPipeProducer) -> ActorPeerDriverHandle {
    ActorPeerDriverHandle {
        inbox: tokio::sync::mpsc::channel(1).0.into(),
        data_inbox: tokio::sync::mpsc::channel(1).0.into(),
        cancel: tokio_util::sync::CancellationToken::new(),
        routes: crate::engine::driver::DirectRoutes {
            send_pipe: Some(std::sync::Arc::new(std::sync::Mutex::new(Some(producer)))),
            ..Default::default()
        },
    }
}

/// The handle of a connection that borrows its connect route's pipe.
fn borrowing_handle() -> ActorPeerDriverHandle {
    let mut handle = handle(send_pipe(1).0);
    handle.routes.send_pipe = None;
    handle
}

#[test]
fn rejected_peer_close_does_not_remove_the_admitted_send_pipe() {
    let mut send = ExclusiveSend::new(&Options::default());
    let submitter = send.submitter();
    let (producer, mut consumer) = send_pipe(1);

    send.connection_added(7, &handle(producer));
    send.connection_removed(8);

    submitter.try_send(Message::from("live")).unwrap();
    let mut messages = Vec::new();
    assert_eq!(consumer.drain_into(&mut messages, 1, 1024), 1);
    assert_eq!(messages, [Message::from("live")]);

    send.connection_removed(7);
    assert!(matches!(
        submitter.try_send(Message::from("waiting")),
        Err(TrySendError::Full(_))
    ));
}

#[test]
fn closed_peer_pipe_is_treated_as_unavailable() {
    let mut send = ExclusiveSend::new(&Options::default());
    let submitter = send.submitter();
    let (tx, rx) = send_pipe(1);
    drop(rx);

    send.connection_added(1, &handle(tx));

    let msg = Message::single("retry");
    match submitter.try_send(msg) {
        Err(TrySendError::Full(returned)) => {
            assert_eq!(returned, Message::single("retry"));
        }
        other => panic!("expected retryable full, got {other:?}"),
    }

    let retry = Message::single("retry");
    match submitter.try_send(retry) {
        Err(TrySendError::Full(returned)) => {
            assert_eq!(returned, Message::single("retry"));
        }
        other => panic!("expected no-peer full, got {other:?}"),
    }
}

fn connect_pipe(send: &mut ExclusiveSend, route_id: u64) -> SendPipeConsumer {
    send.make_connect_pipe(
        route_id,
        false,
        #[cfg(feature = "dart")]
        None,
    )
    .rx
}

fn drained(consumer: &mut SendPipeConsumer) -> Vec<Message> {
    let mut messages = Vec::new();
    consumer.drain_into(&mut messages, 16, 1024);
    messages
}

/// Sends without a peer go to the only connect route. A second route could
/// get the peer just as well, so they wait until only one is left.
#[test]
fn sends_queue_ahead_of_the_peer_with_one_connect_route_only() {
    let mut send = ExclusiveSend::new(&Options::default());
    let submitter = send.submitter();
    let mut first = connect_pipe(&mut send, 1);
    submitter.try_send(Message::from("first")).unwrap();

    let mut second = connect_pipe(&mut send, 2);
    assert!(!submitter.send_ready());
    assert!(!send.is_drained(), "route 1 still holds a message");
    assert_eq!(drained(&mut first), [Message::from("first")]);
    assert!(send.is_drained());

    drop(send.take_connect_pipe(1, false));
    submitter.try_send(Message::from("second")).unwrap();
    assert_eq!(drained(&mut second), [Message::from("second")]);

    drop(send.take_connect_pipe(2, false));
    assert!(!submitter.send_ready());
}

/// The connected peer gets the sends, also on a later route. What the first
/// route queued before stays with it.
#[test]
fn a_connected_peer_takes_sends_over_from_an_unconnected_route() {
    let mut send = ExclusiveSend::new(&Options::default());
    let submitter = send.submitter();
    let mut first = connect_pipe(&mut send, 1);
    submitter.try_send(Message::from("queued")).unwrap();

    let (tx, mut accepted) = send_pipe(4);
    send.connection_added(9, &handle(tx));
    submitter.try_send(Message::from("live")).unwrap();
    assert_eq!(drained(&mut accepted), [Message::from("live")]);
    assert!(!send.is_drained(), "route 1 still holds a message");

    drop(send.take_connect_pipe(9, false));
    submitter.try_send(Message::from("later")).unwrap();
    assert_eq!(
        drained(&mut first),
        [Message::from("queued"), Message::from("later")]
    );
}

/// A lost connection keeps its route. While other connect routes exist, sends
/// wait for whichever route connects first, and none is stranded.
#[test]
fn sends_wait_for_the_next_peer_of_several_connect_routes() {
    let mut send = ExclusiveSend::new(&Options::default());
    let submitter = send.submitter();
    let mut first = connect_pipe(&mut send, 1);
    let mut second = connect_pipe(&mut send, 2);
    send.connection_added(1, &borrowing_handle());
    submitter.try_send(Message::from("queued")).unwrap();

    let tx = send.take_connect_pipe(1, true).unwrap();
    assert!(!submitter.send_ready(), "sends moved to another endpoint");
    send.redial_connect_pipe(1, 11, Some(tx));
    assert!(!submitter.send_ready(), "another route may connect first");

    send.connection_added(2, &borrowing_handle());
    submitter.try_send(Message::from("live")).unwrap();
    assert_eq!(send.finished_route(), None, "the peer has a message left");
    assert_eq!(drained(&mut second), [Message::from("live")]);
    assert_eq!(send.finished_route(), Some(2));

    let tx = send.take_connect_pipe(2, true).unwrap();
    send.redial_connect_pipe(2, 12, Some(tx));
    assert_eq!(send.finished_route(), None, "no peer is in the way");
    send.connection_added(11, &borrowing_handle());
    submitter.try_send(Message::from("later")).unwrap();
    assert_eq!(
        drained(&mut first),
        [Message::from("queued"), Message::from("later")]
    );
}

/// The only connect route keeps its queue across a redial.
#[test]
fn the_only_connect_route_takes_sends_again_after_its_redial() {
    let mut send = ExclusiveSend::new(&Options::default());
    let submitter = send.submitter();
    let mut pipe = connect_pipe(&mut send, 1);
    send.connection_added(1, &borrowing_handle());

    let tx = send.take_connect_pipe(1, true).unwrap();
    assert!(!submitter.send_ready());
    send.redial_connect_pipe(1, 11, Some(tx));
    submitter.try_send(Message::from("redialed")).unwrap();
    assert_eq!(drained(&mut pipe), [Message::from("redialed")]);
}
