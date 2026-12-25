//! `Options::conflate` on a receiver: the last message of each peer waits,
//! whatever the transport, and also after the peer has left.

mod test_support;

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Endpoint, Message, MonitorEvent, MonitorStream, Options, Socket, SocketType};

const DEADLINE: Duration = Duration::from_secs(60);
const PEERS: u8 = 3;
const LAST: u8 = 20;

const KINDS: [[SocketType; 2]; 5] = [
    [SocketType::Pub, SocketType::Sub],
    [SocketType::Push, SocketType::Pull],
    [SocketType::Dealer, SocketType::Dealer],
    [SocketType::Scatter, SocketType::Gather],
    [SocketType::Radio, SocketType::Dish],
];

/// A message: which sender it is from, and its number there.
type Numbered = (u8, u8);

/// One endpoint of every transport that has connections.
fn endpoints(name: &str) -> Vec<Endpoint> {
    #[allow(unused_mut)]
    let mut endpoints = vec![
        test_support::inproc(&format!("conflate-receive-{name}")),
        test_support::ipc_endpoint(&format!("conflate-receive-{name}")),
        "tcp://127.0.0.1:0".parse().unwrap(),
    ];
    #[cfg(target_os = "linux")]
    endpoints.push(shm_endpoint(name));
    #[cfg(feature = "ws")]
    endpoints.push("ws://127.0.0.1:0/".parse().unwrap());
    #[cfg(feature = "dart")]
    endpoints.push("dart://127.0.0.1:0".parse().unwrap());
    endpoints
}

#[cfg(target_os = "linux")]
fn shm_endpoint(name: &str) -> Endpoint {
    format!("shm:///tmp/omq-crecv-{name}-{}.sock", std::process::id())
        .parse()
        .unwrap()
}

/// `None` if the transport does not carry the socket types.
async fn conflating(kinds: [SocketType; 2], endpoint: &Endpoint) -> Option<Socket> {
    #[cfg(feature = "dart")]
    if matches!(endpoint, Endpoint::Dart { .. }) && !omq_proto::dart::supports(kinds[1]) {
        return None;
    }
    let _ = endpoint;

    let receiver = Socket::new(kinds[1], Options::default().conflate(true));
    match kinds[1] {
        SocketType::Sub => receiver.subscribe("").await.unwrap(),
        SocketType::Dish => receiver.join("t").await.unwrap(),
        _ => {}
    }
    Some(receiver)
}

fn sender(kinds: [SocketType; 2]) -> Socket {
    Socket::new(kinds[0], Options::default().linger(DEADLINE))
}

async fn send(sender: &Socket, (from, number): Numbered) {
    let body = Bytes::copy_from_slice(&[from, number]);
    let message = if sender.socket_type() == SocketType::Radio {
        Message::multipart([Bytes::from_static(b"t"), body])
    } else {
        Message::single(body)
    };
    sender.send(message).await.unwrap();
}

fn numbered(message: &Message) -> Numbered {
    let body = message.part_bytes(message.len() - 1).unwrap();
    (body[0], body[1])
}

/// Send until the first message arrives: neither PUB nor RADIO tell on every
/// transport when they know what the receiver wants.
async fn connect_through(sending: &Socket, receiver: &Socket, from: u8) {
    let connected = async {
        loop {
            send(sending, (from, 0)).await;
            let next = tokio::time::timeout(Duration::from_millis(20), receiver.recv());
            if let Ok(message) = next.await
                && numbered(&message.unwrap()).0 == from
            {
                return;
            }
        }
    };
    tokio::time::timeout(DEADLINE, connected).await.unwrap();
}

/// A peer has left once all that it sent has arrived.
async fn wait_for_departures(monitor: &mut MonitorStream, count: usize) {
    let departures = async {
        let mut left = count;
        while left > 0 {
            if let MonitorEvent::Disconnected { .. } = monitor.recv().await.unwrap() {
                left -= 1;
            }
        }
    };
    tokio::time::timeout(DEADLINE, departures).await.unwrap();
}

async fn receive_all(receiver: &Socket, count: usize) -> Vec<Numbered> {
    let mut numbers = Vec::new();
    while numbers.len() < count {
        // It returns one, so that none gets old behind another.
        let next = tokio::time::timeout(DEADLINE, receiver.recv_many(100)).await;
        let [message] = &next.unwrap().unwrap()[..] else {
            panic!("a batch after {numbers:?}");
        };
        numbers.push(numbered(message));
    }
    assert!(receiver.try_recv().is_err(), "more than {numbers:?}");
    numbers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_message_of_each_departed_peer_arrives() {
    for kinds in KINDS {
        for endpoint in endpoints(&format!("last-{:?}", kinds[1])) {
            let Some(receiver) = conflating(kinds, &endpoint).await else {
                continue;
            };
            let mut monitor = receiver.monitor();
            let endpoint = receiver.bind(endpoint).await.unwrap();
            let mut senders = Vec::new();
            for from in 0..PEERS {
                let sender = sender(kinds);
                sender.connect(endpoint.clone()).await.unwrap();
                connect_through(&sender, &receiver, from).await;
                senders.push(sender);
            }

            for number in 1..=LAST {
                for (from, sender) in (0..).zip(&senders) {
                    send(sender, (from, number)).await;
                }
            }
            for sender in senders {
                sender.close().await.unwrap();
            }
            wait_for_departures(&mut monitor, PEERS.into()).await;

            let mut numbers = receive_all(&receiver, PEERS.into()).await;
            numbers.sort_unstable();
            let last: Vec<_> = (0..PEERS).map(|from| (from, LAST)).collect();
            assert_eq!(numbers, last, "{kinds:?} {endpoint}");
        }
    }
}

/// A receiver that dials keeps one message per `connect()`. An unstable link
/// or a peer that restarts does not leave old ones behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dialed_peer_replaces_its_message_after_a_reconnect() {
    for kinds in KINDS {
        for endpoint in endpoints(&format!("redial-{:?}", kinds[1])) {
            let Some(receiver) = conflating(kinds, &endpoint).await else {
                continue;
            };
            let mut monitor = receiver.monitor();
            let mut endpoint = endpoint;
            for round in 0..2 {
                let sender = sender(kinds);
                let mut joins = sender.monitor();
                endpoint = sender.bind(endpoint).await.unwrap();
                if round == 0 {
                    receiver.connect(endpoint.clone()).await.unwrap();
                    connect_through(&sender, &receiver, 0).await;
                } else {
                    sender.wait_connected(1, DEADLINE).await.unwrap();
                    match endpoint {
                        // The receiver filters.
                        #[cfg(feature = "dart")]
                        Endpoint::Dart { .. } => {}
                        _ => wait_for_subscription(&sender, &mut joins).await,
                    }
                }

                for number in 1..=LAST {
                    send(&sender, (round, number)).await;
                }
                sender.close().await.unwrap();
                wait_for_departures(&mut monitor, 1).await;
            }

            let numbers = receive_all(&receiver, 1).await;
            assert_eq!(numbers, [(1, LAST)], "{kinds:?} {endpoint}");
        }
    }
}

async fn wait_for_subscription(sender: &Socket, monitor: &mut MonitorStream) {
    let subscribed = async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::SubscribeReceived { .. } | MonitorEvent::JoinReceived { .. }
        ) {}
    };
    if matches!(sender.socket_type(), SocketType::Pub | SocketType::Radio) {
        tokio::time::timeout(DEADLINE, subscribed).await.unwrap();
    }
}

/// An inproc message has arrived when the send returns, so the order is exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_take_turns_and_each_has_its_newest_message() {
    for kinds in KINDS {
        let endpoint = test_support::inproc(&format!("conflate-turns-{:?}", kinds[1]));
        let receiver = conflating(kinds, &endpoint).await.unwrap();
        receiver.bind(endpoint.clone()).await.unwrap();
        let senders = [(); 3].map(|()| sender(kinds));
        for (from, sender) in (0..).zip(&senders) {
            sender.connect(endpoint.clone()).await.unwrap();
            connect_through(sender, &receiver, from).await;
        }

        for from in [0, 1, 0, 2, 1, 0] {
            send(&senders[usize::from(from)], (from, 1)).await;
        }
        send(&senders[0], (0, 2)).await;
        assert_eq!(numbered(&receiver.recv().await.unwrap()), (0, 2));

        send(&senders[0], (0, 3)).await;
        send(&senders[1], (1, 4)).await;
        let numbers = receive_all(&receiver, 3).await;
        assert_eq!(numbers, [(1, 4), (2, 1), (0, 3)], "{kinds:?}");
    }
}

/// A UDP sender is a peer as well, although it has no connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_datagram_of_each_radio_arrives() {
    let kinds = KINDS[4];
    let endpoint = "udp://127.0.0.1:0".parse().unwrap();
    let dish = conflating(kinds, &endpoint).await.unwrap();
    let endpoint = dish.bind(endpoint).await.unwrap();
    let radios = [(); 3].map(|()| sender(kinds));
    for (from, radio) in (0..).zip(&radios) {
        radio.connect(endpoint.clone()).await.unwrap();
        connect_through(radio, &dish, from).await;
    }

    for number in 1..=LAST {
        for (from, radio) in (0..).zip(&radios) {
            send(radio, (from, number)).await;
        }
    }
    for radio in radios {
        radio.close().await.unwrap();
    }
    // Nothing tells when a datagram has arrived.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut latest = [Vec::new(), Vec::new(), Vec::new()];
    while latest.iter().any(|numbers| numbers.last() != Some(&LAST)) {
        let message = tokio::time::timeout(DEADLINE, dish.recv()).await;
        let message = message.unwrap_or_else(|_| panic!("{latest:?}"));
        let (from, number) = numbered(&message.unwrap());
        latest[usize::from(from)].push(number);
    }
    assert!(
        latest.iter().all(|numbers| numbers.len() < 10),
        "{latest:?}"
    );
}

/// The bodies lie in memory that the sender needs back for its next messages.
/// One that waits must not keep it: the sender would stall, or a PUB would drop
/// the newest message.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_message_does_not_hold_up_a_shm_sender() {
    for kinds in KINDS {
        for send_hwm in [1, 100] {
            let endpoint = shm_endpoint(&format!("hwm-{:?}-{send_hwm}", kinds[1]));
            let receiver = conflating(kinds, &endpoint).await.unwrap();
            let mut monitor = receiver.monitor();
            receiver.bind(endpoint.clone()).await.unwrap();
            let mut options = Options::default().linger(DEADLINE).send_hwm(send_hwm);
            // So that PUB and RADIO wait too.
            options.xpub_nodrop = true;
            let sender = Socket::new(kinds[0], options);
            sender.connect(endpoint.clone()).await.unwrap();
            connect_through(&sender, &receiver, 0).await;

            // Too large to travel inside the descriptor.
            for number in 0..250_u8 {
                let body = Bytes::from(vec![number; 4096]);
                let message = if kinds[0] == SocketType::Radio {
                    Message::multipart([Bytes::from_static(b"t"), body])
                } else {
                    Message::single(body)
                };
                let sent = tokio::time::timeout(DEADLINE, sender.send(message)).await;
                let sent = sent.unwrap_or_else(|_| panic!("{kinds:?} {send_hwm}: {number}"));
                sent.unwrap();
            }
            sender.close().await.unwrap();
            wait_for_departures(&mut monitor, 1).await;

            let numbers = receive_all(&receiver, 1).await;
            assert_eq!(numbers, [(249, 249)], "{kinds:?} {send_hwm}");
        }
    }
}
