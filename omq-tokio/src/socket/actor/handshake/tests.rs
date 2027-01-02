use std::sync::Arc;

use omq_proto::proto::greeting::MechanismName;
use omq_proto::{CurveKeypair, CurvePublicKey, Options, PeerAuthentication, PeerPublicKey};

use super::{PeerIdent, PeerOrigin, Principal};
use crate::socket::actor::Side;
use crate::socket::recv::latest::Lane;

/// This socket's end of a connection.
struct Connection {
    authentication: PeerAuthentication,
    origin: PeerOrigin,
}

impl Connection {
    /// `key` and `user_id` are what the peer proved and was given.
    fn new(side: Side, options: Options, key: CurvePublicKey, user_id: Option<&str>) -> Self {
        let address = "127.0.0.1:12345";
        Self {
            authentication: PeerAuthentication {
                mechanism: Some(MechanismName::CURVE),
                public_key: Some(PeerPublicKey::Curve(key.0)),
                user_id: user_id.map(|id| id.to_owned().into()),
                ..PeerAuthentication::default()
            },
            origin: PeerOrigin {
                options: Arc::new(options),
                endpoint: format!("tcp://{address}").parse().unwrap(),
                side,
                route_id: 1,
                lane: Lane::Dialed(1),
                ident: PeerIdent::Socket(address.parse().unwrap()),
                local_address: None,
                remote_address: None,
                io_thread: 0,
            },
        }
    }

    /// To the CURVE server with `key`, which this socket dialed.
    fn to_server(key: CurvePublicKey) -> Self {
        let options = Options::default().curve_client(CurveKeypair::generate(), key);
        Self::new(Side::Connect, options, key, None)
    }

    /// From a CURVE client with `key`. This socket is the server and accepted
    /// it, or dialed it: either side can be the server.
    fn from_client(side: Side, key: CurvePublicKey, user_id: Option<&str>) -> Self {
        let options = Options::default().curve_server(CurveKeypair::generate());
        Self::new(side, options, key, user_id)
    }

    fn same_principal(&self, other: &Self) -> bool {
        let [ours, theirs] = [self, other].map(|connection| Principal {
            authentication: &connection.authentication,
            origin: &connection.origin,
        });
        assert_eq!(ours.is(theirs), theirs.is(ours), "the order matters");
        ours.is(theirs)
    }
}

fn key() -> CurvePublicKey {
    CurveKeypair::generate().public
}

#[test]
fn a_dialed_server_is_the_client_with_its_key() {
    let server = key();
    let dialed = Connection::to_server(server);

    for user_id in [None, Some(""), Some("alice")] {
        let accepted = Connection::from_client(Side::Bind, server, user_id);
        assert!(dialed.same_principal(&accepted), "{user_id:?}");
    }
    assert!(dialed.same_principal(&Connection::to_server(server)));
}

#[test]
fn a_dialed_server_is_no_client_with_another_key() {
    let dialed = Connection::to_server(key());

    for user_id in [None, Some(""), Some("alice")] {
        let accepted = Connection::from_client(Side::Bind, key(), user_id);
        assert!(!dialed.same_principal(&accepted), "{user_id:?}");
    }
    assert!(!dialed.same_principal(&Connection::to_server(key())));
}

#[test]
fn a_dialed_server_is_no_peer_of_another_mechanism() {
    let server = key();
    let dialed = Connection::to_server(server);

    let mut accepted = Connection::from_client(Side::Bind, server, Some("alice"));
    accepted.authentication.mechanism = Some(MechanismName::NULL);
    assert!(!dialed.same_principal(&accepted));

    accepted.authentication.public_key = None;
    assert!(!dialed.same_principal(&accepted));

    let mut accepted = Connection::from_client(Side::Bind, server, Some("alice"));
    accepted.authentication.username = Some("alice".into());
    assert!(!dialed.same_principal(&accepted));
}

/// An authenticator that ran for both connections can tell apart clients that
/// share a key, also with no user ID for one of them.
#[test]
fn a_user_id_separates_clients_with_one_key() {
    let shared = key();
    let client = |side, user_id| Connection::from_client(side, shared, user_id);

    for side in [Side::Bind, Side::Connect] {
        let alice = client(side, Some("alice"));
        assert!(alice.same_principal(&client(Side::Bind, Some("alice"))));
        assert!(!alice.same_principal(&client(Side::Bind, Some("bob"))));
        assert!(!alice.same_principal(&client(Side::Bind, None)));
        assert!(!client(side, None).same_principal(&client(Side::Bind, Some("alice"))));
    }
}

/// Without a key, a user ID is all that names a peer.
#[test]
fn a_user_id_separates_peers_without_a_key() {
    let peer = |side, user_id| {
        let mut connection = Connection::new(side, Options::default(), key(), user_id);
        connection.authentication.mechanism = Some(MechanismName::NULL);
        connection.authentication.public_key = None;
        connection
    };

    let dialed = peer(Side::Connect, None);
    assert!(dialed.same_principal(&peer(Side::Bind, None)));
    assert!(!dialed.same_principal(&peer(Side::Bind, Some("alice"))));
}

/// A dialed CRYPT server is named by its X-Wing key, or by its CURVE key
/// when the connection fell back to CURVE.
#[cfg(feature = "crypt")]
#[test]
fn a_dialed_crypt_server_is_the_client_with_its_key() {
    use omq_proto::{CryptClientOptions, XWingKeypair};

    let (server, other) = (XWingKeypair::generate(), XWingKeypair::generate());
    let old_server = key();
    let to_server = |mechanism, public_key| {
        let options =
            CryptClientOptions::new().curve_fallback(CurveKeypair::generate(), old_server);
        let options =
            Options::default().crypt_client_with_options(server.public().clone(), options);
        let mut connection = Connection::new(Side::Connect, options, old_server, None);
        connection.authentication.mechanism = Some(mechanism);
        connection.authentication.public_key = Some(public_key);
        connection
    };
    let from_client = |mechanism, public_key| {
        let mut connection = Connection::from_client(Side::Bind, old_server, Some("alice"));
        connection.authentication.mechanism = Some(mechanism);
        connection.authentication.public_key = Some(public_key);
        connection
    };

    let crypt = |pair: &XWingKeypair| PeerPublicKey::XWing(pair.public().clone());
    let dialed = to_server(MechanismName::CRYPT, crypt(&server));
    assert!(dialed.same_principal(&from_client(MechanismName::CRYPT, crypt(&server))));
    assert!(!dialed.same_principal(&from_client(MechanismName::CRYPT, crypt(&other))));

    let curve = || PeerPublicKey::Curve(old_server.0);
    let fell_back = to_server(MechanismName::CURVE, curve());
    assert!(fell_back.same_principal(&from_client(MechanismName::CURVE, curve())));
    assert!(!fell_back.same_principal(&dialed));
}
