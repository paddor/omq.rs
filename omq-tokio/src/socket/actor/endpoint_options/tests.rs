use std::time::Duration;

use omq_proto::Options;
use omq_proto::options::DEFAULT_HANDSHAKE_TIMEOUT;

use super::super::endpoints::dial_setup_timeout;
use super::{Endpoint, setup_timeout};

fn with_timeout(handshake_timeout: Option<Duration>) -> Options {
    Options {
        handshake_timeout,
        ..Options::default()
    }
}

#[test]
fn only_carriers_that_need_a_deadline_replace_an_unset_timeout() {
    let unset = with_timeout(None);
    let tcp: Endpoint = "tcp://127.0.0.1:1".parse().unwrap();
    assert_eq!(setup_timeout(&tcp, &unset), None);
    assert_eq!(dial_setup_timeout(&tcp, &unset), None);

    #[cfg(feature = "quic")]
    {
        let quic: Endpoint = "quic://127.0.0.1:1".parse().unwrap();
        let default = Some(DEFAULT_HANDSHAKE_TIMEOUT);
        assert_eq!(setup_timeout(&quic, &unset), default);
        assert_eq!(dial_setup_timeout(&quic, &unset), default);
    }

    #[cfg(feature = "iroh")]
    {
        // The Ed25519 base point, a valid public key.
        let mut key = [0x66; 32];
        key[0] = 0x58;
        let address = omq_proto::IrohAddress::new(Some(key), "setup").unwrap();
        let iroh = Endpoint::Iroh(address);
        let default = Some(DEFAULT_HANDSHAKE_TIMEOUT);
        assert_eq!(setup_timeout(&iroh, &unset), default);
        assert_eq!(dial_setup_timeout(&iroh, &unset), default);
    }
}

#[test]
fn a_configured_timeout_applies_to_every_dial_but_inproc() {
    let set = with_timeout(Some(DEFAULT_HANDSHAKE_TIMEOUT / 4));

    let tcp: Endpoint = "tcp://127.0.0.1:1".parse().unwrap();
    assert_eq!(setup_timeout(&tcp, &set), set.handshake_timeout);
    assert_eq!(dial_setup_timeout(&tcp, &set), set.handshake_timeout);

    #[cfg(feature = "quic")]
    {
        let quic: Endpoint = "quic://127.0.0.1:1".parse().unwrap();
        assert_eq!(setup_timeout(&quic, &set), set.handshake_timeout);
        assert_eq!(dial_setup_timeout(&quic, &set), set.handshake_timeout);
    }

    let inproc: Endpoint = "inproc://setup-timeout".parse().unwrap();
    assert_eq!(dial_setup_timeout(&inproc, &set), None);
}

/// QUIC sockets share UDP sockets, which cannot serve one interface each.
#[cfg(feature = "quic")]
#[tokio::test]
async fn quic_refuses_a_network_interface() {
    let options = Options {
        bind_device: Some(bytes::Bytes::from_static(b"lo")),
        ..Options::default()
    };
    let socket = crate::Socket::new(crate::SocketType::Pull, options);
    let endpoint = "quic://127.0.0.1:1";
    let refused = |result| matches!(result, Err(crate::Error::Config(_)));
    assert!(refused(socket.bind(endpoint).await.map(drop)));
    assert!(refused(socket.connect(endpoint).await));
}
