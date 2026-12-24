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
        #[cfg(feature = "dart")]
        None,
    )
}

fn drained(consumer: &mut SendPipeConsumer) -> Vec<Message> {
    let mut messages = Vec::new();
    consumer.drain_into(&mut messages, 16, 1024);
    messages
}

/// As in libzmq, the first connect route has the sends until it ends.
#[test]
fn a_second_connect_route_takes_sends_once_the_first_one_ends() {
    let mut send = ExclusiveSend::new(&Options::default());
    let submitter = send.submitter();
    let mut first = connect_pipe(&mut send, 1);
    let mut second = connect_pipe(&mut send, 2);

    submitter.try_send(Message::from("first")).unwrap();
    assert!(!send.is_drained());
    assert_eq!(drained(&mut first), [Message::from("first")]);
    assert!(send.is_drained());

    drop(send.take_connect_pipe(1));
    submitter.try_send(Message::from("second")).unwrap();
    assert_eq!(drained(&mut second), [Message::from("second")]);

    drop(send.take_connect_pipe(2));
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

    drop(send.take_connect_pipe(9));
    submitter.try_send(Message::from("later")).unwrap();
    assert_eq!(
        drained(&mut first),
        [Message::from("queued"), Message::from("later")]
    );
}
