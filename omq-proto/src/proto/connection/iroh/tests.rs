use super::*;

#[test]
fn trusted_metadata_replaces_peer_claims_without_changing_routing_id() {
    let key = [42; 32];
    let connection = Connection::new(
        ConnectionConfig::new(Role::Client, crate::SocketType::Pair).iroh_peer(key, None),
    );
    let mut properties = PeerProperties {
        identity: Some(Bytes::from_static(b"alias")),
        ..Default::default()
    };
    properties.add("peer-address", Bytes::from_static(b"forged"));
    properties.add("USER-ID", Bytes::from_static(b"admin"));
    properties.add("other", Bytes::from_static(b"ordinary"));
    let properties = connection.attach_iroh_identity(properties).unwrap();
    assert_eq!(properties.identity.as_deref(), Some(b"alias".as_slice()));
    assert_eq!(
        properties.authentication.public_key,
        Some(PeerPublicKey::Iroh(key))
    );
    assert_eq!(
        properties.authentication.user_id.as_deref(),
        Some(b"".as_slice())
    );
    let addresses: Vec<_> = properties
        .other
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("Peer-Address"))
        .collect();
    assert_eq!(addresses.len(), 1);
    assert_eq!(
        addresses[0].1.as_ref(),
        crate::proto::z85::encode(&key).unwrap().as_bytes()
    );
    assert!(
        !properties
            .other
            .iter()
            .any(|(_, value)| value.as_ref() == b"admin" || value.as_ref() == b"forged")
    );
}

#[test]
fn irohauth_stays_null_on_wire_and_only_binds_call_admission() {
    let auth = Authenticator::new(|_| false);
    for role in [Role::Client, Role::Server] {
        let config = ConnectionConfig::new(role, crate::SocketType::Pair)
            .iroh_peer([1; 32], Some(auth.clone()));
        assert_eq!(config.mechanism.wire_name(), MechanismName::NULL);
        assert_eq!(
            matches!(config.mechanism, MechanismSetup::NullServer { .. }),
            role == Role::Server
        );
    }
}
