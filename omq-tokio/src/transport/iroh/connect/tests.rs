use super::*;
use iroh::endpoint::{ConnectError, ConnectionError};

#[test]
fn transient_carrier_failures_are_not_handshake_rejections() {
    for error in [
        ConnectionError::TimedOut,
        ConnectionError::Reset,
        ConnectionError::LocallyClosed,
        ConnectionError::CidsExhausted,
    ] {
        assert!(!rejected_handshake(&error));
        assert!(matches!(
            connect_error(ConnectError::from(error)),
            Error::Io(_)
        ));
    }
}

#[test]
fn incompatible_version_is_a_handshake_rejection() {
    assert!(matches!(
        connect_error(ConnectError::from(ConnectionError::VersionMismatch)),
        Error::HandshakeFailed(_)
    ));
}

#[test]
fn temporary_transport_closes_do_not_stop_handshake_retries() {
    use iroh::endpoint::{TransportError, TransportErrorCode as Code};
    for (code, kind) in [
        (Code::NO_ERROR, std::io::ErrorKind::ConnectionAborted),
        (
            Code::CONNECTION_REFUSED,
            std::io::ErrorKind::ConnectionRefused,
        ),
        (Code::crypto(120), std::io::ErrorKind::ConnectionRefused),
    ] {
        let error = ConnectionError::TransportError(TransportError::new(code, String::new()));
        assert!(matches!(connect_error(ConnectError::from(error)), Error::Io(e) if e.kind()==kind));
    }
}

#[test]
fn peer_close_reasons_strip_control_characters_and_cap_length() {
    use iroh::endpoint::{TransportError, TransportErrorCode as Code};

    let malicious = format!("\x1b[31mforged\r\nline\u{009b}2m {}", "x".repeat(400));
    let error =
        ConnectionError::TransportError(TransportError::new(Code::PROTOCOL_VIOLATION, malicious));
    let Error::HandshakeFailed(message) = connect_error(ConnectError::from(error)) else {
        panic!("expected HandshakeFailed");
    };
    assert!(!message.chars().any(char::is_control), "{message:?}");
    assert!(message.ends_with("..."), "{message:?}");
    assert!(message.len() <= crate::transport::iroh::MAX_ERROR_LEN + 3);

    let io_err = std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "peer closed:\r\n\x1b[2Jdone",
    );
    let sanitized = crate::transport::iroh::sanitize_io_error(io_err);
    assert_eq!(sanitized.kind(), std::io::ErrorKind::ConnectionReset);
    assert!(!sanitized.to_string().chars().any(char::is_control));

    let os_err = std::io::Error::from_raw_os_error(13);
    let preserved = crate::transport::iroh::sanitize_io_error(os_err);
    assert_eq!(preserved.raw_os_error(), Some(13));
}
