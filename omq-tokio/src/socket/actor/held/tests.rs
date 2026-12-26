use super::*;
use crate::socket::actor::completion::tests::{fixture_for, insert_peer};
use crate::socket::actor::{InternalEvent, PeerHandshake, SocketType};
use crate::socket::dispatch::AnyConn;
use crate::socket::monitor::MonitorEvent;
use crate::transport::inproc::{
    ConnectSettle, InprocConn, InprocSettle, RecvConfig, SettleWaiter, bind, connect,
};
use futures::StreamExt as _;

/// The ID of the client that connects over a network. The first inproc client
/// has a smaller one.
const NEXT: u64 = 100;

/// A PAIR that accepted an inproc client. The actor has not seen the handshake
/// yet. Also returns the client's end of the connection.
async fn pair_with_inproc_client(name: &str) -> (SocketDriver, InprocConn) {
    let (mut driver, _receive) = fixture_for(SocketType::Pair);
    let registry = driver.resources.inproc_registry.clone();
    let snapshot = omq_proto::inproc::InprocPeerSnapshot {
        socket_type: SocketType::Pair,
        identity: Bytes::new(),
    };
    let recv = RecvConfig {
        direct: false,
        send_hwm: 1,
        recv_hwm: 1,
        conflate: false,
    };
    let mut listener = bind(registry.clone(), name, snapshot.clone(), recv).unwrap();
    let client = connect(&registry, name, snapshot, recv, ConnectSettle::default());
    let (client, accepted) = tokio::join!(client, listener.accept());

    let accepted = InternalEvent::Accepted {
        conn: Box::new(AnyConn::Inproc {
            conn: accepted.unwrap(),
            peer_ident: crate::transport::PeerIdent::Inproc(name.into()),
        }),
        endpoint: listener.local_endpoint().clone(),
        options: Arc::new(driver.options.clone()),
    };
    driver.handle_internal_event(accepted).await;
    (driver, client.unwrap())
}

/// The client that comes next completes its handshake.
async fn next_client_shakes_hands(driver: &mut SocketDriver) {
    insert_peer(driver, NEXT, PeerHandshake::default());
    let properties = PeerProperties::default().with_socket_type(SocketType::Pair);
    driver
        .handle_handshake_succeeded(NEXT, 1, Arc::new(properties))
        .await;
}

async fn handle_next_control(driver: &mut SocketDriver) {
    let (peer_id, event) = driver.mail.peer_control_rx.recv().await.unwrap();
    driver.handle_peer_control(peer_id, event).await;
}

/// The actor can learn of an inproc client only after that has closed. The
/// client that connects next waits for the end of its connection. A refusal
/// would lose what it has sent.
#[tokio::test]
async fn an_inproc_client_that_left_does_not_keep_the_next_one_out() {
    let (mut driver, client) = pair_with_inproc_client("left-before").await;
    let mut monitor = driver.link.monitor.subscribe();
    drop(client);

    handle_next_control(&mut driver).await;
    next_client_shakes_hands(&mut driver).await;
    let next = &driver.peers[&NEXT];
    assert!(!next.handle.cancel.is_cancelled(), "refused");
    assert!(!next.handshake.ready, "two peers at once");

    let ended = driver.mail.peer_completions.next().await.unwrap().unwrap();
    driver.handle_peer_completion(ended).await;
    assert_eq!(driver.peers.keys().collect::<Vec<_>>(), [&NEXT]);
    assert!(driver.peers[&NEXT].handshake.ready);
    while let Ok(event) = monitor.try_recv() {
        assert!(!matches!(event, MonitorEvent::HandshakeFailed { .. }));
    }
}

#[tokio::test]
async fn an_inproc_client_that_stays_keeps_the_next_one_out() {
    let (mut driver, _client) = pair_with_inproc_client("stays").await;

    handle_next_control(&mut driver).await;
    next_client_shakes_hands(&mut driver).await;
    assert!(driver.peers[&NEXT].handle.cancel.is_cancelled());
}

/// The place of the older connection can stay taken for as long as its client
/// lingers. A `connect` does not wait for that, of this socket or the other.
#[tokio::test]
async fn a_held_connection_does_not_hold_its_connect() {
    let (mut driver, client) = pair_with_inproc_client("held-connect").await;
    drop(client);
    handle_next_control(&mut driver).await;

    insert_peer(&mut driver, NEXT, PeerHandshake::default());
    let (ours, theirs) = InprocSettle::pair();
    let [mut connected, mut accepted] = [&ours, &theirs].map(|side| {
        let (waiter, settled) = SettleWaiter::new();
        assert!(side.outgoing.register(waiter));
        settled
    });
    driver.peers.get_mut(&NEXT).unwrap().inproc_settle = Some(ours.clone());

    let properties = PeerProperties::default().with_socket_type(SocketType::Pair);
    driver
        .handle_handshake_succeeded(NEXT, 1, Arc::new(properties))
        .await;
    assert!(!driver.peers[&NEXT].handshake.ready, "two peers at once");
    let waiting = Err(tokio::sync::oneshot::error::TryRecvError::Empty);
    assert_ne!(connected.try_recv(), waiting);
    assert_ne!(accepted.try_recv(), waiting);
}
