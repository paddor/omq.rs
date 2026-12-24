use std::time::Duration;

use futures::channel::oneshot;
use omq_proto::{Error, Message, Options, SocketType};

use crate::socket::Socket;
use crate::socket::actor::SocketCommand;

/// `request` reserves a place in the actor's inbox and then fills it. The
/// actor can end in between, and then never reads the command.
#[tokio::test]
async fn request_ends_when_the_actor_ended_before_it_read_the_command() {
    let socket = Socket::new(SocketType::Push, Options::default());
    let place = socket.inner.cmd_tx.reserve().await.unwrap();
    socket.clone().close().await.unwrap();

    let (ack, reply) = oneshot::channel();
    place.send(SocketCommand::QueryStreamRoutingId { ack });
    let reply = tokio::time::timeout(Duration::from_secs(5), socket.reply(reply)).await;
    assert!(matches!(reply, Ok(Err(Error::Closed))), "{reply:?}");
}

/// The command can also arrive while the actor lingers. It has to look into
/// its inbox until every place that was given out is filled.
#[tokio::test]
async fn request_ends_when_it_arrives_during_linger() {
    let socket = Socket::new(SocketType::Push, Options::default().linger_forever());
    socket
        .connect("inproc://request-during-linger")
        .await
        .unwrap();
    socket.try_send(Message::single("undelivered")).unwrap();

    let place = socket.inner.cmd_tx.reserve().await.unwrap();
    let close = tokio::spawn(socket.clone().close());
    socket.inner.cmd_tx.closed().await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    let (ack, reply) = oneshot::channel();
    place.send(SocketCommand::QueryStreamRoutingId { ack });
    let reply = tokio::time::timeout(Duration::from_secs(5), socket.reply(reply)).await;
    assert!(matches!(reply, Ok(Err(Error::Closed))), "{reply:?}");
    assert!(!close.is_finished(), "the close still lingers");
}
