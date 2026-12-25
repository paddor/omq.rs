//! Any number of clones of a socket can send to one peer. The first 64 get a
//! queue each, all others share one.
mod test_support;

use std::collections::HashMap;
use std::time::Duration;

use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Context, Endpoint, Message, Options, Socket, SocketType};
use tokio::time::timeout;

const CLONES: usize = 100;
const DEADLINE: Duration = Duration::from_secs(30);

fn latency() -> Options {
    Options::default().workload_profile(WorkloadProfile::Latency)
}

fn receiver_type(sender: SocketType) -> SocketType {
    match sender {
        SocketType::Req => SocketType::Rep,
        SocketType::Dealer | SocketType::Router => SocketType::Dealer,
        SocketType::Client => SocketType::Server,
        SocketType::Pub => SocketType::Sub,
        SocketType::Radio => SocketType::Dish,
        other => panic!("no receiver for {other:?}"),
    }
}

/// A message for the peer `D`, or for its group or subscription.
fn message(sender: SocketType, body: String) -> Message {
    match sender {
        SocketType::Router | SocketType::Radio => Message::multipart(["D".to_string(), body]),
        _ => Message::single(body),
    }
}

fn body(message: &Message) -> String {
    let last = message.part_bytes(message.len() - 1).unwrap();
    String::from_utf8(last.to_vec()).unwrap()
}

async fn recv(socket: &Socket) -> Message {
    timeout(DEADLINE, socket.recv())
        .await
        .expect("message lost")
        .unwrap()
}

async fn connect(sender: &Socket, endpoint: &Endpoint, options: Options) -> Socket {
    let kind = receiver_type(sender.socket_type());
    let peer = Context::current().socket(kind, options.identity("D"));

    match kind {
        SocketType::Sub => peer.subscribe("").await.unwrap(),
        SocketType::Dish => peer.join("D").await.unwrap(),
        _ => {}
    }

    peer.connect(endpoint.clone()).await.unwrap();
    peer.wait_connected(1, DEADLINE).await.unwrap();
    sender.wait_connected(1, DEADLINE).await.unwrap();

    // A DART dish filters the groups itself and sends no join.
    if kind == SocketType::Sub {
        sender.wait_subscribed(1, DEADLINE).await.unwrap();
    }

    peer
}

/// One message at a time, each through a further clone. All clones stay
/// alive, and the peer's queue is empty at every send.
async fn each_clone_reaches_the_peer(sender: &Socket, peer: &Socket) {
    let kind = sender.socket_type();
    let mut clones = Vec::new();

    for n in 0..CLONES {
        let clone = sender.clone();
        timeout(DEADLINE, clone.send(message(kind, n.to_string())))
            .await
            .unwrap_or_else(|_| panic!("{kind:?}: clone {n} waits beside an empty queue"))
            .unwrap();
        assert_eq!(body(&recv(peer).await), n.to_string(), "{kind:?}");

        if kind == SocketType::Req {
            peer.send(Message::single("reply")).await.unwrap();
            recv(&clone).await;
        }

        clones.push(clone);
    }
}

async fn check(kind: SocketType, options: Options, endpoint: Endpoint, peer_options: Options) {
    let sender = Context::current().socket(kind, options);
    let endpoint = sender.bind(endpoint).await.unwrap();
    let peer = connect(&sender, &endpoint, peer_options).await;
    each_clone_reaches_the_peer(&sender, &peer).await;
}

#[tokio::test]
async fn every_live_clone_of_a_request_socket_reaches_its_peer() {
    for (kind, options) in [
        (SocketType::Req, Options::default()),
        (SocketType::Dealer, latency()),
        (SocketType::Client, latency()),
        (SocketType::Router, latency()),
        (SocketType::Router, latency().router_mandatory(true)),
    ] {
        for endpoint in [
            test_support::tcp_loopback(0),
            test_support::ipc_endpoint("many-clones"),
        ] {
            check(kind, options.clone(), endpoint, Options::default()).await;
        }
    }
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn every_live_clone_of_a_publisher_reaches_a_ws_subscriber() {
    for nodrop in [false, true] {
        let options = Options {
            xpub_nodrop: nodrop,
            ..Options::default()
        };
        let endpoint = "ws://127.0.0.1:0/".parse().unwrap();
        check(SocketType::Pub, options, endpoint, Options::default()).await;
    }
}

#[cfg(feature = "curve")]
#[tokio::test]
async fn every_live_clone_of_a_publisher_reaches_a_curve_subscriber() {
    let server = omq_tokio::CurveKeypair::generate();
    let client =
        Options::default().curve_client(omq_tokio::CurveKeypair::generate(), server.public);
    let options = Options::default().curve_server(server);
    let endpoint = test_support::tcp_loopback(0);
    check(SocketType::Pub, options, endpoint, client).await;
}

#[cfg(feature = "dart")]
#[tokio::test]
async fn every_live_clone_of_a_radio_reaches_a_dart_dish() {
    for nodrop in [false, true] {
        let options = Options {
            xpub_nodrop: nodrop,
            ..Options::default()
        };
        let endpoint = "dart://127.0.0.1:0".parse().unwrap();
        check(SocketType::Radio, options, endpoint, Options::default()).await;
    }
}

/// A clone per message, dropped right after its send.
#[tokio::test]
async fn a_burst_through_short_lived_clones_arrives() {
    const BURST: usize = 400;
    let router = Context::current().socket(SocketType::Router, latency());
    let endpoint = router.bind(test_support::tcp_loopback(0)).await.unwrap();
    let peer = connect(&router, &endpoint, Options::default()).await;

    for n in 0..BURST {
        // No await in between: the driver has no turn to empty a queue.
        router
            .clone()
            .try_send(message(SocketType::Router, n.to_string()))
            .unwrap();
    }

    let mut received = vec![false; BURST];
    for _ in 0..BURST {
        let n: usize = body(&recv(&peer).await).parse().unwrap();
        assert!(!std::mem::replace(&mut received[n], true), "{n} came twice");
    }
}

/// The clones that share a queue wait for each other, and nobody is left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_clones_keep_their_order_and_all_get_on() {
    const EACH: usize = 50;
    let dealer = Context::current().socket(SocketType::Dealer, latency().send_hwm(2));
    let endpoint = dealer.bind(test_support::tcp_loopback(0)).await.unwrap();
    let peer = connect(&dealer, &endpoint, Options::default().recv_hwm(2)).await;

    let tasks: Vec<_> = (0..CLONES)
        .map(|clone| {
            let dealer = dealer.clone();
            tokio::spawn(async move {
                for n in 0..EACH {
                    let message = Message::single(format!("{clone} {n}"));
                    dealer.send(message).await.unwrap();
                }

                dealer
            })
        })
        .collect();

    let mut next: HashMap<usize, usize> = HashMap::new();
    for _ in 0..CLONES * EACH {
        let body = body(&recv(&peer).await);
        let (clone, n) = body.split_once(' ').unwrap();
        let next = next.entry(clone.parse().unwrap()).or_default();
        assert_eq!(n.parse::<usize>().unwrap(), *next, "clone {clone}");
        *next += 1;
    }

    timeout(DEADLINE, futures::future::try_join_all(tasks))
        .await
        .expect("send hangs")
        .unwrap();
}

/// Clones that wait for a peer go on with the next one when it leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_clones_go_on_with_the_next_peer() {
    let dealer = Context::current().socket(SocketType::Dealer, latency().send_hwm(1));
    let endpoint = dealer.bind(test_support::tcp_loopback(0)).await.unwrap();
    let peer = connect(&dealer, &endpoint, Options::default().recv_hwm(1)).await;

    let (sent, mut finished) = tokio::sync::mpsc::unbounded_channel();
    for _ in 0..CLONES {
        let (dealer, sent) = (dealer.clone(), sent.clone());
        tokio::spawn(async move {
            // More than the transport's buffers hold.
            for _ in 0..4 {
                let message = Message::single(vec![0; 256 * 1024]);
                dealer.send(message).await.unwrap();
            }
            let _ = sent.send(dealer);
        });
    }
    drop(sent);

    // Some finish, until the transport's buffers are full.
    let mut clones = Vec::new();
    while let Ok(clone) = timeout(Duration::from_millis(300), finished.recv()).await {
        clones.push(clone.expect("nobody waits"));
    }

    peer.close().await.unwrap();

    let peer = connect(&dealer, &endpoint, Options::default()).await;
    let reader = tokio::spawn(async move { while peer.recv().await.is_ok() {} });

    while let Some(clone) = timeout(DEADLINE, finished.recv())
        .await
        .expect("a clone still waits for the peer that left")
    {
        clones.push(clone);
    }

    assert_eq!(clones.len(), CLONES);
    reader.abort();
}
