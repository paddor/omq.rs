//! A live peer sends before it reads the last messages of a closed socket.

use std::time::Duration;

use super::mutual::{endpoints, number_of, numbered, over_each};
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};

/// Over SHM, the last output can wait until the peer has mapped a new region, and
/// the peer does that when it receives. Then the closed socket drops its unread
/// messages only after 10 seconds.
const TIMEOUT: Duration = Duration::from_secs(20);
/// The peer cannot send when that takes longer.
const STALLED: Duration = Duration::from_millis(500);
/// More than the peer's queue holds. The transport takes the rest.
const OUTPUT: u32 = 50;
const INPUT: usize = 100;

async fn the_peer_can_send_first(endpoint: Endpoint) {
    let scheme = endpoint.scheme();
    let options = Options::default().linger_forever().recv_hwm(4);
    let leaving = Socket::new(SocketType::Dealer, options);
    let endpoint = leaving.bind(endpoint).await.unwrap();
    let options = Options::default().recv_hwm(4).send_hwm(4);
    let peer = Socket::new(SocketType::Dealer, options);
    peer.connect(endpoint).await.unwrap();
    for socket in [&leaving, &peer] {
        socket.wait_connected(1, TIMEOUT).await.unwrap();
    }

    // Over SHM, what the leaving socket has not received takes memory that the
    // peer needs to go on.
    let input = Message::single(vec![0; 20_000]);
    while let Ok(sent) = tokio::time::timeout(STALLED, peer.send(input.clone())).await {
        sent.unwrap();
    }
    for number in 0..OUTPUT {
        leaving.send(numbered(number)).await.unwrap();
    }
    let close = tokio::spawn(leaving.close());

    let send_first = async {
        for _ in 0..INPUT {
            peer.send(input.clone()).await.unwrap();
        }
    };
    let sent = tokio::time::timeout(TIMEOUT, send_first).await;
    assert!(sent.is_ok(), "{scheme}: the peer cannot send");

    for number in 0..OUTPUT {
        let message = tokio::time::timeout(TIMEOUT, peer.recv()).await;
        let Ok(Ok(message)) = message else {
            panic!("{scheme}: {number} of {OUTPUT} arrived");
        };
        assert_eq!(number_of(&message), number, "{scheme}");
    }
    let closed = tokio::time::timeout(TIMEOUT, close).await;
    closed.expect("the peer has everything").unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_sends_before_it_reads_gets_the_last_messages() {
    let mut all = endpoints("linger-send-first");
    // There is no DEALER over DART.
    all.retain(|endpoint| endpoint.scheme() != "dart");
    over_each(all, the_peer_can_send_first).await;
}
