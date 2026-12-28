//! Sockets that accept on a listener the application opened.

mod test_support;

use std::net::{Ipv4Addr, Ipv6Addr, TcpListener};
use std::time::Duration;

use omq_tokio::{Endpoint, Message, MonitorEvent, Options, Socket, SocketType, StdListener};

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("in time")
}

async fn assert_push_reaches(pull: &Socket, endpoint: Endpoint) {
    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(endpoint).await.unwrap();
    push.send(Message::single("hello")).await.unwrap();
    assert_eq!(within(pull.recv()).await.unwrap(), Message::single("hello"));
}

#[tokio::test]
async fn a_tcp_listener_keeps_its_port() {
    for ip in [Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()] {
        let listener = TcpListener::bind(std::net::SocketAddr::new(ip, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let pull = Socket::new(SocketType::Pull, Options::default());
        let mut monitor = pull.monitor();

        let endpoint = pull.bind_listener(listener).await.unwrap();

        assert!(matches!(&endpoint, Endpoint::Tcp { port: bound, .. } if *bound == port));
        assert_eq!(pull.last_bound_endpoint().as_ref(), Some(&endpoint));
        assert!(matches!(
            within(monitor.recv()).await.unwrap(),
            MonitorEvent::Listening { endpoint: listening } if listening == endpoint
        ));
        assert_push_reaches(&pull, endpoint).await;
    }
}

#[tokio::test]
async fn a_peer_that_connected_before_the_socket_took_over_is_served() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let push = Socket::new(SocketType::Push, Options::default());
    let mut monitor = push.monitor();
    push.connect(test_support::tcp_loopback(port))
        .await
        .unwrap();
    push.send(Message::single("early")).await.unwrap();
    // The kernel completes the connection from the backlog.
    within(async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::Connected { .. }
        ) {}
    })
    .await;

    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.bind_listener(listener).await.unwrap();

    assert_eq!(within(pull.recv()).await.unwrap(), Message::single("early"));
}

#[tokio::test]
async fn a_supervisor_can_pass_its_listener_to_the_next_socket() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    for _ in 0..2 {
        let pull = Socket::new(SocketType::Pull, Options::default());
        let endpoint = pull
            .bind_listener(listener.try_clone().unwrap())
            .await
            .unwrap();
        assert_push_reaches(&pull, endpoint.clone()).await;
        pull.unbind(endpoint).await.unwrap();
        pull.close().await.unwrap();
    }
}

#[test]
fn a_blocking_socket_takes_a_listener() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let context = omq_tokio::Context::new();
    let pull = context.blocking_socket(SocketType::Pull, Options::default());
    let push = context.blocking_socket(SocketType::Push, Options::default());

    push.connect(pull.bind_listener(listener).unwrap()).unwrap();
    push.send(Message::single("hello")).unwrap();

    assert_eq!(pull.recv().unwrap(), Message::single("hello"));
}

#[tokio::test]
async fn a_closed_socket_takes_no_listener() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.clone().close().await.unwrap();

    let error = pull.bind_listener(StdListener::from(listener)).await;

    assert!(matches!(error, Err(omq_tokio::Error::Closed)), "{error:?}");
}

#[cfg(unix)]
mod unix {
    use std::os::unix::net::UnixListener;

    use super::*;

    #[tokio::test]
    async fn a_unix_listener_keeps_its_file() {
        let path = std::env::temp_dir().join(format!("omq-adopted-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let pull = Socket::new(SocketType::Pull, Options::default());

        let endpoint = pull.bind_listener(listener).await.unwrap();

        assert_eq!(endpoint.to_string(), format!("ipc://{}", path.display()));
        assert_push_reaches(&pull, endpoint.clone()).await;
        pull.unbind(endpoint).await.unwrap();
        pull.close().await.unwrap();
        std::fs::remove_file(&path).expect("the file is its creator's");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_abstract_unix_listener_is_taken() {
        use std::os::linux::net::SocketAddrExt as _;

        let name = format!("omq-adopted-{}", std::process::id());
        let address = std::os::unix::net::SocketAddr::from_abstract_name(&name).unwrap();
        let pull = Socket::new(SocketType::Pull, Options::default());

        let endpoint = pull
            .bind_listener(UnixListener::bind_addr(&address).unwrap())
            .await
            .unwrap();

        assert_eq!(endpoint.to_string(), format!("ipc://@{name}"));
        assert_push_reaches(&pull, endpoint).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn listeners_without_a_usable_endpoint_are_rejected() {
        use std::os::linux::net::SocketAddrExt as _;

        let mut name = format!("omq-adopted-binary-{}", std::process::id()).into_bytes();
        name.push(0xff);
        let address = std::os::unix::net::SocketAddr::from_abstract_name(&name).unwrap();
        let pull = Socket::new(SocketType::Pull, Options::default());
        let error = pull
            .bind_listener(UnixListener::bind_addr(&address).unwrap())
            .await;
        assert!(
            matches!(error, Err(omq_tokio::Error::InvalidEndpoint(_))),
            "{error:?}"
        );

        let name = format!("omq-adopted-stream-{}", std::process::id());
        let address = std::os::unix::net::SocketAddr::from_abstract_name(&name).unwrap();
        let stream = Socket::new(SocketType::Stream, Options::default());
        let error = stream
            .bind_listener(UnixListener::bind_addr(&address).unwrap())
            .await;
        assert!(
            matches!(error, Err(omq_tokio::Error::Protocol(_))),
            "{error:?}"
        );
    }
}
