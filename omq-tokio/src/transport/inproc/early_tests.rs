//! Messages for a port that the receiving socket did not open yet.

use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use bytes::Bytes;
use omq_proto::inproc::InprocPeerSnapshot;
use omq_proto::options::Options;
use omq_proto::proto::SocketType;

use super::*;
use crate::Socket;
use crate::engine::YringSink;

const TIMEOUT: Duration = Duration::from_secs(10);

fn receive_ring(
    capacity: usize,
    max_message_size: Option<usize>,
) -> (OpenPort, yring::Consumer<Message>) {
    let (producer, messages) = yring::spsc(capacity);
    let open = OpenPort {
        sink: RecvSink::Yring(YringSink {
            producer,
            signal: Box::new(|| {}),
            space: Arc::new(StateSignal::new()),
        }),
        identity: None,
        max_message_size,
        cancel: tokio_util::sync::CancellationToken::new(),
    };

    (open, messages)
}

fn received(messages: &mut yring::Consumer<Message>) -> Vec<Vec<u8>> {
    messages.prefetch();
    std::iter::from_fn(|| messages.pop())
        .map(|message| message.part_slice(0).unwrap().to_vec())
        .collect()
}

/// A ROUTER connected to a ROUTER with the identity "peer" that did not open
/// its receive port. Send HWM 4, receive HWM 4.
async fn router_ahead_of_its_peer(name: &str, options: Options) -> (Socket, InprocConn) {
    let snapshot = InprocPeerSnapshot {
        socket_type: SocketType::Router,
        identity: Bytes::from_static(b"peer"),
    };
    let config = RecvConfig {
        direct: true,
        send_hwm: 4,
        recv_hwm: 4,
        conflate: false,
    };
    let mut listener = bind(standalone_registry(), name, snapshot, config).unwrap();
    let router = Socket::new(SocketType::Router, options.send_hwm(4));

    let endpoint = listener.local_endpoint().clone();
    let (connected, accepted) = tokio::join!(router.connect(endpoint), listener.accept());
    connected.unwrap();
    router.wait_connected(1, TIMEOUT).await.unwrap();

    (router, accepted.unwrap())
}

#[tokio::test]
async fn router_messages_wait_for_the_peer_to_open_its_port() {
    let (router, peer) = router_ahead_of_its_peer("early-router", Options::default()).await;
    // Both HWMs together hold 8. A ROUTER drops the rest.
    for number in 0u8..10 {
        router
            .send(Message::multipart(["peer".into(), vec![number]]))
            .await
            .unwrap();
    }

    let port = peer.inbound.unwrap();
    let (open, mut messages) = receive_ring(16, None);
    port.open(open);
    router
        .send(Message::multipart(["peer".into(), vec![10]]))
        .await
        .unwrap();

    let expected: Vec<_> = (0u8..8).chain([10]).map(|number| vec![number]).collect();
    assert_eq!(received(&mut messages), expected);
}

#[tokio::test]
async fn mandatory_router_keeps_a_message_until_the_peer_opens_its_port() {
    let options = Options::default().router_mandatory(true);
    let (router, peer) = router_ahead_of_its_peer("early-mandatory", options).await;
    let message = || Message::multipart(["peer", "hello"]);
    let refused = router.try_send(message());
    assert!(matches!(refused, Err(omq_proto::TrySendError::Full(_))));

    let (open, mut messages) = receive_ring(16, None);
    peer.inbound.unwrap().open(open);
    router.try_send(message()).unwrap();
    assert_eq!(received(&mut messages), [b"hello"]);
}

/// Uses the port when dropped, like an application that sends again.
struct UsesPort {
    port: Arc<InprocPort>,
    dropped: Arc<AtomicUsize>,
}

impl AsRef<[u8]> for UsesPort {
    fn as_ref(&self) -> &[u8] {
        &[0; 1000]
    }
}

impl Drop for UsesPort {
    fn drop(&mut self) {
        assert!(self.port.is_closed());
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn undelivered_early_messages_drop_without_the_port_lock() {
    type End = fn(&InprocPort);
    let refuse: End = |port| port.open(receive_ring(16, Some(10)).0);
    let ends: [End; 2] = [InprocPort::close, refuse];

    for end in ends {
        let port = InprocPort::new();
        port.hold_early(2);
        let dropped = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let owner = UsesPort {
                port: port.clone(),
                dropped: dropped.clone(),
            };
            port.try_send(Message::single(Bytes::from_owner(owner)))
                .unwrap();
        }

        end(&port);
        assert!(port.is_closed());
        assert_eq!(dropped.load(Ordering::Relaxed), 2);
    }
}
