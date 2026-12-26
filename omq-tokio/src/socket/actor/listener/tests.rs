use super::*;
use crate::transport::inproc::{self, ConnectSettle, InprocConn, RecvConfig};
use futures::FutureExt as _;
use omq_proto::SocketType;
use omq_proto::inproc::InprocPeerSnapshot;
use tokio::io::AsyncReadExt;

async fn connection() -> (AnyConn, tokio::net::TcpStream) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, address) = listener.accept().await.unwrap();

    (
        AnyConn::ByteStream {
            stream: crate::socket::dispatch::AnyStream::Tcp(stream),
            peer_ident: omq_proto::monitor::PeerIdent::Socket(address),
            leftover: bytes::Bytes::new(),
            setup: None,
        },
        client,
    )
}

#[tokio::test]
async fn full_mailbox_closes_excess_transport_and_releases_its_admission() {
    let (tx, mut rx) = mpsc::channel(1);
    let admission = Admission::new(2);

    let task = ListenerTask {
        options: Arc::new(Options::default()),
        endpoint: "tcp://127.0.0.1:1".parse().unwrap(),
        cancel: CancellationToken::new(),
        tx,
        admission: Some(admission.clone()),
        monitor: MonitorPublisher::new(omq_proto::options::DEFAULT_MONITOR_CAPACITY),
    };

    let (mut first, _first_client) = connection().await;
    assert!(task.admit(&mut first));
    assert!(task.deliver(first).await);

    let (mut excess, mut excess_client) = connection().await;
    assert!(task.admit(&mut excess));
    assert!(admission.try_acquire().is_none());

    assert!(
        task.deliver(excess).await,
        "full mailbox must not stop the listener"
    );
    assert!(admission.try_acquire().is_some());

    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), excess_client.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );

    drop(rx.recv().await);
    let _first_slot = admission.try_acquire().unwrap();
    let _second_slot = admission.try_acquire().unwrap();
    assert!(admission.try_acquire().is_none());
}

/// An inproc client is connected as soon as the listener accepts it.
async fn inproc_connection(name: &str) -> (AnyConn, InprocConn) {
    let snapshot = || InprocPeerSnapshot {
        socket_type: SocketType::Peer,
        identity: bytes::Bytes::new(),
    };
    let config = RecvConfig {
        direct: false,
        send_hwm: 1,
        recv_hwm: 1,
        conflate: false,
    };
    let registry = inproc::standalone_registry();
    let mut listener = inproc::bind(registry.clone(), name, snapshot(), config).unwrap();
    let connect = inproc::connect(
        &registry,
        name,
        snapshot(),
        config,
        ConnectSettle::default(),
    );
    let (accepted, client) = tokio::join!(listener.accept(), connect);

    (
        AnyConn::Inproc {
            conn: accepted.unwrap(),
            peer_ident: PeerIdent::Inproc(name.into()),
        },
        client.unwrap(),
    )
}

#[tokio::test]
async fn full_mailbox_keeps_a_connected_inproc_client() {
    let (tx, mut rx) = mpsc::channel(1);
    let task = ListenerTask {
        options: Arc::new(Options::default()),
        endpoint: "inproc://full-mailbox".parse().unwrap(),
        cancel: CancellationToken::new(),
        tx,
        admission: None,
        monitor: MonitorPublisher::new(omq_proto::options::DEFAULT_MONITOR_CAPACITY),
    };
    let (first, _first_client) = inproc_connection("full-mailbox-1").await;
    let (second, _second_client) = inproc_connection("full-mailbox-2").await;
    assert!(task.deliver(first).await);

    let mut delivery = Box::pin(task.deliver(second));
    assert!((&mut delivery).now_or_never().is_none());

    drop(rx.recv().await);
    assert!(delivery.await);
    assert!(matches!(
        rx.recv().await,
        Some(InternalEvent::Accepted { .. })
    ));

    // Unbinding ends only the listener. Nobody makes room any more meanwhile.
    let (third, _third_client) = inproc_connection("full-mailbox-3").await;
    let (fourth, _fourth_client) = inproc_connection("full-mailbox-4").await;
    task.cancel.cancel();
    assert!(task.deliver(third).await);
    assert!(!task.deliver(fourth).await);
}

#[tokio::test]
async fn unlisted_peer_closes_without_reserving_a_handshake_slot() {
    let (tx, mut rx) = mpsc::channel(1);
    let admission = Admission::new(1);
    let monitor = MonitorPublisher::new(omq_proto::options::DEFAULT_MONITOR_CAPACITY);
    let mut events = monitor.subscribe();
    let options = Options {
        ip_allowlist: Some(omq_proto::IpAllowlist::try_from(&["127.0.0.2"][..]).unwrap()),
        ..Options::default()
    };

    let task = ListenerTask {
        options: Arc::new(options),
        endpoint: "tcp://127.0.0.1:1".parse().unwrap(),
        cancel: CancellationToken::new(),
        tx,
        admission: Some(admission.clone()),
        monitor,
    };

    let (mut denied, mut client) = connection().await;
    assert!(!task.admit(&mut denied));
    drop(denied);
    assert!(admission.try_acquire().is_some());
    assert!(rx.try_recv().is_err());

    let mut byte = [0];
    let read = tokio::time::timeout(Duration::from_secs(1), client.read(&mut byte))
        .await
        .unwrap();
    assert!(matches!(read, Ok(0) | Err(_)));

    let event = events.try_recv().unwrap();
    assert!(
        matches!(&event, MonitorEvent::HandshakeFailed { reason, .. } if reason == IP_DENIED),
        "{event:?}"
    );
}

#[test]
fn raw_accept_failure_retains_error_details_without_a_peer_identity() {
    let (tx, _rx) = mpsc::channel(1);
    let monitor = MonitorPublisher::new(8);
    let mut events = monitor.subscribe();
    let endpoint = "inproc://accept-error".parse().unwrap();
    let task = ListenerTask {
        options: Arc::new(Options::default()),
        endpoint,
        cancel: CancellationToken::new(),
        tx,
        admission: None,
        monitor,
    };
    let error = omq_proto::Error::Io(std::io::ErrorKind::PermissionDenied.into());
    task.report_accept_error(&error);
    let MonitorEvent::AcceptFailed {
        endpoint,
        peer_ident,
        failure,
    } = events.try_recv().unwrap()
    else {
        panic!("expected raw accept failure");
    };
    assert_eq!(endpoint, task.endpoint);
    assert_eq!(peer_ident, None);
    assert_eq!(failure.kind, std::io::ErrorKind::PermissionDenied);
    assert_eq!(failure.message, error.to_string());
}

/// The filter of the C library decides first. A peer that it refuses leaves no
/// setup behind.
#[tokio::test]
async fn an_accept_filter_refuses_before_setup() {
    use omq_proto::options::{AcceptFilter, AcceptedPeer};

    let (tx, _rx) = mpsc::channel(1);
    let monitor = MonitorPublisher::new(omq_proto::options::DEFAULT_MONITOR_CAPACITY);
    let mut events = monitor.subscribe();
    let mut task = ListenerTask {
        options: Arc::new(Options::default()),
        endpoint: "tcp://127.0.0.1:1".parse().unwrap(),
        cancel: CancellationToken::new(),
        tx,
        admission: None,
        monitor,
    };

    for admitted in [true, false] {
        let filter = AcceptFilter::new(move |peer| {
            let AcceptedPeer::Address(address) = peer else {
                return false;
            };
            address.is_loopback() == admitted
        });
        Arc::make_mut(&mut task.options).accept_filter = Some(filter);
        let (connected, _client) = connection().await;
        assert_eq!(task.filter(connected).await.is_some(), admitted);
    }

    let event = events.try_recv().unwrap();
    assert!(
        matches!(&event, MonitorEvent::AcceptFailed { failure, .. }
            if failure.kind == std::io::ErrorKind::PermissionDenied),
        "{event:?}"
    );
    assert!(events.try_recv().is_err());
}
