use super::*;
use std::net::{IpAddr, Ipv4Addr};
#[cfg(target_os = "linux")]
use std::time::Duration;

fn loopback_port_zero() -> Endpoint {
    Endpoint::Tcp {
        host: Host::Ip(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        port: 0,
    }
}

#[tokio::test]
async fn bind_connect_accept() {
    let mut listener = TcpTransport::bind(&loopback_port_zero()).await.unwrap();
    let local = listener.local_endpoint().clone();

    let Endpoint::Tcp { port, .. } = local else {
        panic!()
    };

    assert!(port != 0, "OS should assign a port");

    let connect_target = Endpoint::Tcp {
        host: Host::Ip(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        port,
    };
    let connect = tokio::spawn(async move { TcpTransport::connect(&connect_target).await });
    let (_srv_stream, peer) = listener.accept().await.unwrap();
    let _cli_stream = connect.await.unwrap().unwrap();

    match peer {
        PeerIdent::Socket(_) => {}
        _ => panic!("expected Socket peer ident"),
    }
}

#[tokio::test]
async fn bind_rejects_non_tcp_endpoint() {
    let ep = Endpoint::Inproc { name: "x".into() };
    assert!(matches!(
        TcpTransport::bind(&ep).await,
        Err(Error::InvalidEndpoint(_))
    ));
}

#[tokio::test]
async fn connect_rejects_wildcard() {
    let ep = Endpoint::Tcp {
        host: Host::Wildcard,
        port: 5555,
    };
    assert!(matches!(
        TcpTransport::connect(&ep).await,
        Err(Error::InvalidEndpoint(_))
    ));
}

#[tokio::test]
async fn connect_tries_later_resolved_address() {
    let bad = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let bad_addr = bad.local_addr().unwrap();
    let listener = TokioTcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let good_addr = listener.local_addr().unwrap();
    drop(bad);

    let connect =
        tokio::spawn(
            async move { connect_any(vec![bad_addr, good_addr], &Options::default()).await },
        );
    let (_accepted, _) = listener.accept().await.unwrap();
    let stream = connect.await.unwrap().unwrap();

    assert_eq!(stream.peer_addr().unwrap(), good_addr);
}

/// A listener whose accept queue is full drops further SYNs, so a
/// connect to it neither succeeds nor fails. Returns the listener, the
/// streams that fill its queue, and its address.
#[cfg(target_os = "linux")]
async fn unanswering_address() -> (socket2::Socket, Vec<TcpStream>, SocketAddr) {
    let listener =
        socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    listener
        .bind(&SocketAddr::from((Ipv4Addr::LOCALHOST, 0)).into())
        .unwrap();
    listener.listen(0).unwrap();
    let addr = listener.local_addr().unwrap().as_socket().unwrap();
    let mut queued = Vec::new();
    for _ in 0..8 {
        let attempt = TcpStream::connect(addr);
        match tokio::time::timeout(Duration::from_millis(200), attempt).await {
            Ok(stream) => queued.push(stream.unwrap()),
            Err(_) => return (listener, queued, addr),
        }
    }
    panic!("the listener kept accepting connections");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn connect_does_not_wait_out_an_unanswering_address() {
    let (_silent, _queued, silent_addr) = unanswering_address().await;
    let listener = TokioTcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let good_addr = listener.local_addr().unwrap();

    let options = Options::default();
    let connect = connect_any(vec![silent_addr, good_addr], &options);
    let stream = tokio::time::timeout(Duration::from_secs(3), connect)
        .await
        .expect("the first address used up the whole attempt")
        .unwrap();
    assert_eq!(stream.peer_addr().unwrap(), good_addr);
}

/// A socket bound to a port and connected to that same port opens a TCP
/// connection to itself.
#[cfg(target_os = "linux")]
async fn self_connected_stream() -> TcpStream {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket
        .bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .unwrap();
    let addr = socket.local_addr().unwrap();
    socket.connect(addr).await.unwrap()
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn self_connected_stream_is_refused() {
    let stream = self_connected_stream().await;
    assert_eq!(stream.local_addr().unwrap(), stream.peer_addr().unwrap());

    let error = reject_self_connect(stream).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
}

#[tokio::test]
async fn stream_to_a_listener_is_kept() {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();

    assert!(reject_self_connect(stream).is_ok());
}
