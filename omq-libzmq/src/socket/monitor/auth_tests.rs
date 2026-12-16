use super::*;

#[test]
fn authentication_failure_retains_status_in_c_monitor_frame_and_errno() {
    use omq_tokio::{AuthenticationStatus, MonitorEvent, PeerIdent};
    for (status, code) in [
        (AuthenticationStatus::TemporaryFailure, 300_i32),
        (AuthenticationStatus::Denied, 400),
        (AuthenticationStatus::InternalError, 500),
    ] {
        let endpoint = "tcp://127.0.0.1:1234";
        let event = MonitorEvent::HandshakeFailed {
            endpoint: endpoint.parse().unwrap(),
            peer_ident: PeerIdent::Socket("127.0.0.1:2345".parse().unwrap()),
            auth_status: Some(status),
            reason: "auth service decision".into(),
        };
        let (event_id, value, address) = monitor_event_to_zmq(&event).unwrap();
        assert_eq!((event_id, value), (0x4000, code));
        let frame = monitor_frame(event_id, value, &address);
        let mut expected = vec![0, 0x40];
        expected.extend_from_slice(&code.to_le_bytes());
        assert_eq!(frame.part_slice(0).unwrap(), expected);
        assert_eq!(frame.part_slice(1).unwrap(), endpoint.as_bytes());
        let error = omq_tokio::Error::AuthenticationFailed {
            status,
            reason: "denied".into(),
        };
        assert_eq!(crate::error::map_omq_err(&error), libc::EACCES);
    }
}

#[test]
fn ordinary_handshake_failure_preserves_generic_monitor_code() {
    let event = omq_tokio::MonitorEvent::HandshakeFailed {
        endpoint: "tcp://127.0.0.1:1234".parse().unwrap(),
        peer_ident: omq_tokio::PeerIdent::Socket("127.0.0.1:2345".parse().unwrap()),
        auth_status: None,
        reason: "invalid greeting".into(),
    };
    let events: Vec<_> = monitor_events_to_zmq(&event).collect();
    assert_eq!(events, [(0x2000, 0, "tcp://127.0.0.1:1234".to_owned())]);
}
