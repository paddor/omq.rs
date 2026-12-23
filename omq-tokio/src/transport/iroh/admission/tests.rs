use super::*;
use crate::socket::monitor::MonitorPublisher;

#[test]
fn exhausted_setup_capacity_emits_accept_failure_and_releases_after_drop() {
    let monitor = MonitorPublisher::new(16);
    let mut events = monitor.subscribe();
    let (sender, _receiver) = mpsc::channel(1);
    let endpoint = "iroh://*/admission".parse().unwrap();
    let setup = AcceptSetup {
        admission: Admission::new(1),
        timeout: Duration::from_secs(5),
        cancel: CancellationToken::new(),
        monitor,
        allowlist: None,
        io_pool: crate::context::IoPoolHandle::none(),
    };
    let service = Service::new(sender, 1, endpoint, setup, super::super::Buffers::default());
    let first = service.admit(Instant::now(), [3; 32]).unwrap();
    assert!(service.admit(Instant::now(), [4; 32]).is_err());
    let event = events.try_recv().unwrap();
    let MonitorEvent::AcceptFailed {
        peer_ident,
        failure,
        ..
    } = event
    else {
        panic!("{event:?}")
    };
    assert_eq!(peer_ident, Some(PeerIdent::Iroh([4; 32])));
    assert_eq!(failure.kind, std::io::ErrorKind::WouldBlock);
    assert!(failure.message.contains("pending-handshake limit"));
    assert!(matches!(
        events.try_recv().unwrap(),
        MonitorEvent::HandshakeFailed { .. }
    ));
    drop(first);
    assert!(service.admit(Instant::now(), [4; 32]).is_ok());
    service.cancel.cancel();
    assert!(matches!(
        service.admit(Instant::now(), [4; 32]),
        Err(Error::Closed)
    ));
    assert!(events.try_recv().is_err());
}
