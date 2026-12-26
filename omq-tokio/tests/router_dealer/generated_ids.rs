//! Routing IDs of peers that declare none.

use super::test_support::inproc;
use bytes::Bytes;
use omq_tokio::{Endpoint, Message, Options, ReconnectPolicy, RouterHandover, Socket, SocketType};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);

async fn receive(socket: &Socket) -> Message {
    let message = tokio::time::timeout(WAIT, socket.recv()).await;
    message.expect("nothing received").unwrap()
}

async fn client(endpoint: &Endpoint, options: Options) -> Socket {
    let dealer = Socket::new(SocketType::Dealer, options);
    dealer.connect(endpoint.clone()).await.unwrap();
    dealer.send(Message::single("hello")).await.unwrap();
    dealer
}

/// The ID that the ROUTER puts in front of the next message.
async fn next_id(router: &Socket) -> Bytes {
    receive(router).await.part_bytes(0).unwrap()
}

async fn send(router: &Socket, id: &Bytes, body: &'static str) {
    let message = Message::multipart([id.clone(), Bytes::from_static(body.as_bytes())]);
    router.send(message).await.unwrap();
}

/// A worker can answer after the ROUTER in front of it has started again. Its
/// reply names a client by the ID that the old ROUTER gave it.
#[tokio::test]
async fn a_late_reply_reaches_no_client_of_the_next_router() {
    for endpoint in [inproc("late-reply"), "tcp://127.0.0.1:0".parse().unwrap()] {
        let mut ids = Vec::new();
        for _ in 0..2 {
            let router = Socket::new(SocketType::Router, Options::default());
            let bound = router.bind(endpoint.clone()).await.unwrap();
            let dealer = client(&bound, Options::default()).await;
            let id = next_id(&router).await;
            // As long as those of libzmq. Programs rely on it.
            assert_eq!((id.len(), id[0]), (5, 0));

            for late in &ids {
                send(&router, late, "for another client").await;
            }
            send(&router, &id, "reply").await;
            assert_eq!(receive(&dealer).await, Message::single("reply"));
            ids.push(id);
            dealer.close().await.unwrap();
            router.close().await.unwrap();
        }
    }
}

/// Any peer can declare such an ID, also with `RouterHandover::Replace`.
#[tokio::test]
async fn a_declared_id_never_takes_a_generated_one() {
    let options = Options {
        router_handover: RouterHandover::Replace,
        ..Options::default()
    };
    let router = Socket::new(SocketType::Router, options);
    let endpoint: Endpoint = "tcp://127.0.0.1:0".parse().unwrap();
    let endpoint = router.bind(endpoint).await.unwrap();
    let first = client(&endpoint, Options::default()).await;
    let id = next_id(&router).await;

    // Each connection takes a number, and the IDs below count on theirs.
    let options = Options {
        reconnect: ReconnectPolicy::Disabled,
        ..Options::default().identity(id.clone())
    };
    let thief = client(&endpoint, options.linger(Duration::ZERO)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    send(&router, &id, "for the first").await;
    assert_eq!(receive(&first).await, Message::single("for the first"));
    thief.close().await.unwrap();

    // Each time, one peer declares the ID that the next one would get.
    let mut declared = Vec::new();
    let dealer = client(&endpoint, Options::default()).await;
    let mut latest = next_id(&router).await;
    declared.push((dealer, latest.clone()));
    for _ in 0..8 {
        let number = u32::from_be_bytes(latest[1..].try_into().unwrap());
        let mut taken = latest.to_vec();
        taken[1..].copy_from_slice(&number.wrapping_add(2).to_be_bytes());
        let taken = Bytes::from(taken);
        let dealer = client(&endpoint, Options::default().identity(taken.clone())).await;
        assert_eq!(next_id(&router).await, taken);
        declared.push((dealer, taken));
        let dealer = client(&endpoint, Options::default()).await;
        latest = next_id(&router).await;
        declared.push((dealer, latest.clone()));
    }

    for (_, id) in &declared {
        send(&router, id, "own").await;
    }
    for (dealer, _) in &declared {
        assert_eq!(receive(dealer).await, Message::single("own"));
        assert!(dealer.try_recv().is_err(), "got the message of another");
    }
}
