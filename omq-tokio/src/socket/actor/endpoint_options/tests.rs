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
