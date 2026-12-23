use super::*;
use omq_proto::{Authenticator, IpAllowlist, MechanismSetup, Options, SocketType};

fn restricted() -> [Options; 2] {
    [
        Options {
            iroh: options(95),
            mechanism: MechanismSetup::NullServer {
                authenticator: Authenticator::new(|_| false),
            },
            ..Options::default()
        },
        Options {
            iroh: options(96),
            ip_allowlist: Some(IpAllowlist::default()),
            ..Options::default()
        },
    ]
}

#[tokio::test]
async fn bind_fails_when_iroh_would_bypass_the_socket_rules() {
    for options in restricted() {
        let socket = typed_socket(Arc::default(), options, SocketType::Pull);
        let error = socket.bind("iroh://*/restricted").await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        socket.close().await.unwrap();
    }
}

#[tokio::test]
async fn per_bind_options_are_checked_instead_of_the_socket_options() {
    for snapshot in restricted() {
        let open = Options {
            iroh: options(97),
            ..Options::default()
        };
        let socket = typed_socket(Arc::default(), open, SocketType::Pull);
        let error = socket
            .bind_with_iroh_options("iroh://*/restricted".parse().unwrap(), snapshot)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        socket.close().await.unwrap();
    }
}

#[tokio::test]
async fn iroh_authenticator_allows_the_bind() {
    for mut options in restricted() {
        options.iroh.authenticator = Some(Authenticator::new(|_| false));
        let socket = typed_socket(Arc::default(), options, SocketType::Pull);
        socket.bind("iroh://*/restricted").await.unwrap();
        socket.close().await.unwrap();
    }
}

#[tokio::test]
async fn connecting_needs_no_authenticator() {
    let peer = Options {
        iroh: options(98),
        ..Options::default()
    };
    let key = peer.iroh.public_key().unwrap();
    let address = omq_proto::IrohAddress::new(Some(key), "open").unwrap();
    for options in restricted() {
        let socket = typed_socket(Arc::default(), options, SocketType::Push);
        socket
            .connect(omq_proto::Endpoint::Iroh(address.clone()))
            .await
            .unwrap();
        socket.close().await.unwrap();
    }
}
