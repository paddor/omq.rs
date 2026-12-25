//! Sockets that close while neither side receives. Each has output for the
//! other one, and their queues are full in both directions.

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Endpoint, Message, MonitorEvent, Options, Socket, SocketType};

const TIMEOUT: Duration = Duration::from_secs(20);
/// Well below the 10 seconds after which a close gives up its input.
const AT_ONCE: Duration = Duration::from_secs(7);
const HWM: u32 = 8;

/// Over `shm://`, a message of this size stays in the ring of its sender until
/// the receiver is done with it.
fn numbered(number: u32) -> Message {
    let mut body = number.to_be_bytes().to_vec();
    body.resize(1000, 0);
    Message::single(Bytes::from(body))
}

fn number_of(message: &Message) -> u32 {
    let body = message.part_bytes(0).unwrap();
    u32::from_be_bytes(body[..4].try_into().unwrap())
}

fn options() -> Options {
    Options::default()
        .linger_forever()
        .send_hwm(HWM)
        .recv_hwm(HWM)
        .send_buffer_size(4096)
        .recv_buffer_size(4096)
}

/// Send until the peer has taken nothing for a while.
async fn fill(socket: &Socket) -> u32 {
    let mut sent = 0;
    let stalled = Duration::from_millis(500);
    while let Ok(result) = tokio::time::timeout(stalled, socket.send(numbered(sent))).await {
        result.unwrap();
        sent += 1;
    }

    sent
}

async fn connected_pair(endpoint: Endpoint) -> (Socket, Socket, Endpoint) {
    let bound = Socket::new(SocketType::Dealer, options());
    let connected = Socket::new(SocketType::Dealer, options());
    let endpoint = bound.bind(endpoint).await.unwrap();
    connected.connect(endpoint.clone()).await.unwrap();
    for socket in [&bound, &connected] {
        socket.wait_connected(1, TIMEOUT).await.unwrap();
    }

    (bound, connected, endpoint)
}

async fn ended(monitor: &mut omq_tokio::MonitorStream) {
    while !matches!(monitor.recv().await, Ok(MonitorEvent::Closed) | Err(_)) {}
}

/// The dialing socket may keep messages that the other one never read. They
/// are for the next socket on the endpoint.
async fn ended_with_a_next_peer(monitor: &mut omq_tokio::MonitorStream, endpoint: Endpoint) {
    if tokio::time::timeout(Duration::from_secs(1), ended(monitor))
        .await
        .is_ok()
    {
        return;
    }

    let next = Socket::new(SocketType::Dealer, Options::default());
    while next.bind(endpoint.clone()).await.is_err() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    tokio::select! {
        () = ended(monitor) => {}
        () = async { while next.recv().await.is_ok() {} } => {}
    }
}

#[cfg(target_os = "linux")]
fn shm(test: &str) -> Endpoint {
    format!("shm://@omq-{test}-{}", std::process::id())
        .parse()
        .unwrap()
}

/// The messages that a socket has received hold the memory that its peer needs
/// to send. A drop gives them back, on both sides.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn two_dropped_shm_sockets_do_not_wait_for_each_other() {
    let (bound, connected, endpoint) = connected_pair(shm("linger-both-dropped")).await;
    let (mut first, mut second) = (bound.monitor(), connected.monitor());
    fill(&bound).await;
    fill(&connected).await;
    drop(bound);
    drop(connected);

    tokio::time::timeout(AT_ONCE, ended(&mut first))
        .await
        .expect("the bound socket waits for one that is gone too");
    tokio::time::timeout(TIMEOUT, ended_with_a_next_peer(&mut second, endpoint))
        .await
        .expect("the dialing socket waits for ever");
}

/// A live peer that sends before it receives gets everything too.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_dropped_shm_socket_does_not_hold_up_its_peer() {
    let (leaving, peer, _) = connected_pair(shm("linger-one-dropped")).await;
    let output = fill(&leaving).await;
    let queued = fill(&peer).await;
    drop(leaving);

    let send = async {
        for number in 0..10 * HWM {
            peer.send(numbered(queued + number)).await.unwrap();
        }
    };
    tokio::time::timeout(AT_ONCE, send)
        .await
        .expect("the dropped socket keeps what it has received");
    for number in 0..output {
        let message = tokio::time::timeout(TIMEOUT, peer.recv()).await;
        let message = message.expect("the output of the dropped socket").unwrap();
        assert_eq!(number_of(&message), number);
    }
}
