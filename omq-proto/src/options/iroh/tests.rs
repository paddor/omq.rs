use super::*;
use crate::{Authenticator, Options};

#[test]
fn secret_encodings_and_redaction() {
    let mut options = IrohOptions::default();
    assert!(options.public_key().is_err());
    assert!(options.validate_endpoint().is_err());
    let bytes = [42; 32];
    let encoded = crate::proto::z85::encode(&bytes).unwrap();
    for input in [
        bytes.to_vec(),
        encoded.as_bytes().to_vec(),
        format!("{encoded}\0").into_bytes(),
    ] {
        options.set_secret_key(&input).unwrap();
        assert_eq!(options.secret_key(), Some(bytes));
        assert_eq!(
            options.public_key().unwrap(),
            *iroh_base::SecretKey::from_bytes(&bytes).public().as_bytes()
        );
        options.validate_endpoint().unwrap();
        assert!(!format!("{options:?}").contains(&encoded));
    }
    for invalid in [
        vec![],
        vec![42; 31],
        vec![42; 33],
        vec![b'#'; 40],
        vec![b'0'; 41],
    ] {
        assert!(options.set_secret_key(&invalid).is_err());
        assert_eq!(options.secret_key(), Some(bytes));
    }
    options.set_secret_key(&[0; 32]).unwrap();
    assert!(options.public_key().is_err());
}

#[test]
fn relay_normalization_and_mode_transitions() {
    let mut options = IrohOptions::default();
    assert_eq!(options.discovery, 7);
    assert_eq!(options.relay_mode, IrohRelayMode::Default);
    options
        .set_relay_url("https://RELAY.example.com/path///")
        .unwrap();
    assert_eq!(options.relay_url(), "https://relay.example.com/path");
    assert_eq!(options.relay_mode, IrohRelayMode::Custom);
    options.relay_mode = IrohRelayMode::Disabled;
    options.set_relay_url("http://127.0.0.1:3340/").unwrap();
    assert_eq!(options.relay_mode, IrohRelayMode::Disabled);
    options.set_relay_url("").unwrap();
    assert_eq!(options.relay_mode, IrohRelayMode::Default);
    options.set_secret_key(&[1; 32]).unwrap();
    options.relay_mode = IrohRelayMode::Custom;
    assert!(options.validate_endpoint().is_err());
    options.relay_mode = IrohRelayMode::Default;
    options.discovery = 8;
    assert!(options.validate_endpoint().is_err());
}

#[test]
fn invalid_urls_do_not_modify_configuration() {
    let mut options = IrohOptions::default();
    for url in ["no-url", "ftp://host", "https://", "file:///tmp/relay"] {
        assert!(options.set_relay_url(url).is_err(), "{url}");
        assert!(options.set_connect_relay(url).is_err(), "{url}");
        assert_eq!(options.relay_mode, IrohRelayMode::Default);
        assert_eq!(options.relay_url(), "");
    }
    options
        .set_connect_relay("http://localhost:3340///")
        .unwrap();
    assert_eq!(options.connect_relay(), "http://localhost:3340");
    options.set_connect_relay("").unwrap();
    assert_eq!(options.connect_relay(), "");
}

#[test]
#[cfg(feature = "plain")]
fn socket_validation_defers_only_security_for_configured_iroh() {
    let mut options = crate::Options::default().plain_client("invalid\n", "password");
    assert!(options.validate_socket().is_err());
    options.iroh.set_secret_key(&[23; 32]).unwrap();
    options.validate_socket().unwrap();
    assert!(options.validate().is_err());
    options.max_message_parts = Some(0);
    assert!(options.validate_socket().is_err());
}

#[test]
fn iroh_bind_requires_its_own_authenticator_when_other_rules_restrict_peers() {
    let deny = || Authenticator::new(|_| false);
    let null_server = Options {
        mechanism: crate::MechanismSetup::NullServer {
            authenticator: deny(),
        },
        ..Options::default()
    };
    let allowlist = Options {
        ip_allowlist: Some(crate::options::IpAllowlist::default()),
        ..Options::default()
    };
    #[cfg_attr(
        not(any(feature = "plain", feature = "curve")),
        expect(unused_mut, reason = "mechanisms with a feature extend the list")
    )]
    let mut restricted = vec![null_server, allowlist];
    #[cfg(feature = "plain")]
    restricted.push(Options::default().plain_server(|_| false));
    #[cfg(feature = "curve")]
    restricted.push(Options::default().curve_server_with_options(
        crate::CurveKeypair::generate(),
        crate::CurveServerOptions::new().authenticator(|_| false),
    ));

    for mut options in restricted {
        assert!(options.validate_iroh_bind().is_err(), "{options:?}");
        options.iroh.authenticator = Some(deny());
        options.validate_iroh_bind().unwrap();
    }
}

#[test]
fn iroh_bind_accepts_mechanisms_without_an_authenticator() {
    Options::default().validate_iroh_bind().unwrap();
    #[cfg(feature = "plain")]
    Options::default()
        .plain_client("user", "password")
        .validate_iroh_bind()
        .unwrap();
    #[cfg(feature = "curve")]
    Options::default()
        .curve_server(crate::CurveKeypair::generate())
        .validate_iroh_bind()
        .unwrap();
}
