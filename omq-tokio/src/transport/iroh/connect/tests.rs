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
