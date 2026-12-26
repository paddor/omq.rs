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
        let events = Translator::default().translate(&event);
        let [((event_id, value), address)] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert_eq!((*event_id, *value), (0x4000, code));
        let frame = monitor_frame(*event_id, *value, address);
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

/// A program tells the cause of a failed handshake by the event and its value.
#[test]
fn handshake_failures_have_the_events_of_libzmq() {
    use omq_tokio::error::{Error, HandshakeRefusal};
    let refused = HandshakeRefusal {
        mechanism: omq_tokio::proto::MechanismName::PLAIN,
        reason: "400".into(),
    };
    // Windows sockets have error numbers of their own.
    let code = if cfg!(windows) {
        10054
    } else {
        libc::ECONNRESET
    };
    let reset = Error::Io(std::io::Error::from_raw_os_error(code));

    for (reason, expected) in [
        (refused.to_string(), (0x4000, 400)),
        (reset.to_string(), (0x0800, libc::ECONNRESET)),
        (
            "handshake failed: handshake timeout".into(),
            (0x0800, libc::ETIMEDOUT),
        ),
        ("invalid greeting".into(), (0x2000, 0x1000_0000)),
    ] {
        let event = omq_tokio::MonitorEvent::HandshakeFailed {
            endpoint: "tcp://127.0.0.1:1234".parse().unwrap(),
            peer_ident: omq_tokio::PeerIdent::Socket("127.0.0.1:2345".parse().unwrap()),
            auth_status: None,
            reason,
        };
        assert_eq!(
            Translator::default().translate(&event),
            [(expected, "tcp://127.0.0.1:1234".to_owned())]
        );
    }
}
