use super::*;
use bytes::Bytes;
use omq_proto::proto::SocketType;
use tokio::io::AsyncWrite;
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;

fn snapshot() -> InprocPeerSnapshot {
    InprocPeerSnapshot {
        socket_type: SocketType::Pair,
        identity: Bytes::new(),
    }
}

async fn bind_result_for_test(endpoint: &Endpoint) -> Result<BoundListener> {
    #[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
    let carrier_options = omq_proto::Options::default();

    let inproc = InprocSetup {
        registry: Arc::new(inproc_transport::InprocRegistry::new()),
        snapshot: snapshot(),
        recv: inproc_transport::RecvConfig {
            direct: false,
            send_hwm: 1000,
        },
    };

    bind_any(
        endpoint,
        omq_proto::options::DEFAULT_BACKLOG,
        &inproc,
        #[cfg(any(feature = "ws", feature = "quic", feature = "iroh"))]
        CarrierAccept {
            #[cfg(feature = "iroh")]
            iroh_registry: Arc::new(crate::transport::iroh::Registry::default()),
            options: &carrier_options,
            setup: crate::transport::setup::AcceptSetup {
                admission: crate::transport::setup::Admission::new(128),
                timeout: std::time::Duration::from_secs(30),
                cancel: tokio_util::sync::CancellationToken::new(),
                monitor: crate::socket::monitor::MonitorPublisher::new(
                    omq_proto::options::DEFAULT_MONITOR_CAPACITY,
                ),
                allowlist: None,
                io_pool: crate::context::IoPoolHandle::none(),
            },
        },
    )
    .await
}

async fn bind_for_test(endpoint: &Endpoint) -> BoundListener {
    bind_result_for_test(endpoint).await.unwrap()
}

#[test]
fn any_stream_tcp_reports_write_vectored() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();

    rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let tcp = TcpStream::connect(addr).await.unwrap();
        assert!(tcp.is_write_vectored());
        let any = AnyStream::Tcp(tcp);
        assert!(any.is_write_vectored());
    });
}

#[cfg(unix)]
#[test]
fn any_stream_ipc_reports_write_vectored() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("omq-test-writev-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);

        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let client = UnixStream::connect(&path).await.unwrap();
        let _ = listener.accept().await.unwrap();

        assert!(client.is_write_vectored());
        let any = AnyStream::Ipc(client);
        assert!(any.is_write_vectored());

        let _ = std::fs::remove_file(&path);
    });
}

#[tokio::test]
async fn bind_any_returns_resolved_tcp_endpoint() {
    let endpoint = Endpoint::Tcp {
        host: Host::Ip(std::net::Ipv4Addr::LOCALHOST.into()),
        port: 0,
    };
    let bound = bind_for_test(&endpoint).await;

    match bound.endpoint {
        Endpoint::Tcp {
            host: Host::Ip(ip),
            port,
        } => {
            assert_eq!(ip, std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            assert_ne!(port, 0);
        }
        other => panic!("expected resolved TCP endpoint, got {other:?}"),
    }
}

#[tokio::test]
async fn bind_any_rejects_unresolved_tcp_name() {
    let endpoint = Endpoint::Tcp {
        host: Host::Name("omq-bind-preflight.invalid".into()),
        port: 5555,
    };

    assert!(bind_result_for_test(&endpoint).await.is_err());
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn bind_any_returns_resolved_ws_endpoint() {
    let endpoint = Endpoint::Ws {
        host: Host::Ip(std::net::Ipv4Addr::LOCALHOST.into()),
        port: 0,
        path: "/z".into(),
    };
    let bound = bind_for_test(&endpoint).await;

    match bound.listener.local_endpoint() {
        Endpoint::Ws {
            host: Host::Ip(ip),
            port,
            path,
        } => {
            assert_eq!(*ip, std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            assert_ne!(*port, 0);
            assert_eq!(path, "/z");
        }
        other => panic!("expected resolved WS listener endpoint, got {other:?}"),
    }

    match bound.endpoint {
        Endpoint::Ws {
            host: Host::Ip(ip),
            port,
            path,
        } => {
            assert_eq!(ip, std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            assert_ne!(port, 0);
            assert_eq!(path, "/z");
        }
        other => panic!("expected resolved WS endpoint, got {other:?}"),
    }
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn bind_any_rejects_unresolved_ws_name() {
    let endpoint = Endpoint::Ws {
        host: Host::Name("omq-bind-ws-preflight.invalid".into()),
        port: 5555,
        path: "/z".into(),
    };

    assert!(bind_result_for_test(&endpoint).await.is_err());
}

#[cfg(all(feature = "lz4", feature = "ws"))]
#[tokio::test]
async fn bind_any_returns_resolved_lz4_ws_endpoint() {
    let endpoint = Endpoint::Lz4Ws {
        host: Host::Ip(std::net::Ipv4Addr::LOCALHOST.into()),
        port: 0,
        path: "/lz4".into(),
    };
    let bound = bind_for_test(&endpoint).await;

    match bound.endpoint {
        Endpoint::Lz4Ws {
            host: Host::Ip(ip),
            port,
            path,
        } => {
            assert_eq!(ip, std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            assert_ne!(port, 0);
            assert_eq!(path, "/lz4");
        }
        other => panic!("expected resolved LZ4 WS endpoint, got {other:?}"),
    }
}

#[tokio::test]
async fn connect_preflight_rejects_tcp_wildcard() {
    let endpoint = Endpoint::Tcp {
        host: Host::Wildcard,
        port: 5555,
    };

    assert!(matches!(
        preflight_connect_endpoint_resolution(&endpoint).await,
        Err(Error::InvalidEndpoint(_))
    ));
}

#[tokio::test]
async fn connect_preflight_rejects_unresolved_tcp_name() {
    let endpoint = Endpoint::Tcp {
        host: Host::Name("omq-connect-preflight.invalid".into()),
        port: 5555,
    };

    assert!(
        preflight_connect_endpoint_resolution(&endpoint)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn connect_preflight_accepts_named_tcp_without_socket_connect() {
    let endpoint = Endpoint::Tcp {
        host: Host::Name("127.0.0.1".into()),
        port: 9,
    };

    preflight_connect_endpoint_resolution(&endpoint)
        .await
        .unwrap();
}

#[cfg(feature = "lz4")]
#[tokio::test]
async fn connect_preflight_accepts_named_lz4_tcp_without_socket_connect() {
    let endpoint = Endpoint::Lz4Tcp {
        host: Host::Name("127.0.0.1".into()),
        port: 9,
    };

    preflight_connect_endpoint_resolution(&endpoint)
        .await
        .unwrap();
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn connect_preflight_rejects_unresolved_ws_name() {
    let endpoint = Endpoint::Ws {
        host: Host::Name("omq-connect-ws-preflight.invalid".into()),
        port: 5555,
        path: "/z".into(),
    };

    assert!(
        preflight_connect_endpoint_resolution(&endpoint)
            .await
            .is_err()
    );
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn connect_preflight_accepts_named_ws_without_socket_connect() {
    let endpoint = Endpoint::Ws {
        host: Host::Name("127.0.0.1".into()),
        port: 9,
        path: "/z".into(),
    };

    preflight_connect_endpoint_resolution(&endpoint)
        .await
        .unwrap();
}

#[cfg(all(feature = "lz4", feature = "ws"))]
#[tokio::test]
async fn connect_preflight_accepts_named_lz4_ws_without_socket_connect() {
    let endpoint = Endpoint::Lz4Ws {
        host: Host::Name("127.0.0.1".into()),
        port: 9,
        path: "/z".into(),
    };

    preflight_connect_endpoint_resolution(&endpoint)
        .await
        .unwrap();
}

/// A WebSocket runs over TCP, so the TCP options apply to it too.
#[cfg(feature = "ws")]
#[tokio::test]
async fn tcp_options_reach_the_stream_under_a_websocket() {
    use omq_proto::options::KeepAlive;
    use std::time::Duration;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    assert!(!socket2::SockRef::from(&tcp).keepalive().unwrap());
    let any = AnyStream::Ws(Box::new(crate::transport::ws::WsTransport::Plain(tcp)));
    let options = omq_proto::Options {
        tcp_keepalive: KeepAlive::Enabled {
            idle: Some(Duration::from_secs(30)),
            intvl: Some(Duration::from_secs(5)),
            cnt: Some(3),
        },
        ..omq_proto::Options::default()
    };

    any.apply_tcp_options(&options).unwrap();
    let AnyStream::Ws(ws) = &any else {
        unreachable!()
    };
    assert!(socket2::SockRef::from(ws.tcp()).keepalive().unwrap());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_rejected_tcp_option_does_not_skip_the_later_ones() {
    use omq_proto::options::KeepAlive;
    use std::time::Duration;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let default_size = socket2::SockRef::from(&tcp).recv_buffer_size().unwrap();
    let any = AnyStream::Tcp(tcp);
    let options = omq_proto::Options {
        // Linux rejects a zero keepalive idle time.
        tcp_keepalive: KeepAlive::Enabled {
            idle: Some(Duration::ZERO),
            intvl: Some(Duration::from_secs(1)),
            cnt: Some(1),
        },
        recv_buffer_size: Some(4096),
        ..omq_proto::Options::default()
    };

    assert!(any.apply_tcp_options(&options).is_err());
    let AnyStream::Tcp(tcp) = &any else {
        unreachable!()
    };
    let size = socket2::SockRef::from(tcp).recv_buffer_size().unwrap();
    assert!(size < default_size, "recv buffer stayed at {default_size}");
}

/// Unset keepalive knobs keep the OS defaults, as unset libzmq knobs do.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn unset_tcp_keepalive_knobs_keep_the_os_defaults() {
    use omq_proto::options::KeepAlive;
    use std::time::Duration;

    let sysctl = |name: &str| -> u64 {
        std::fs::read_to_string(format!("/proc/sys/net/ipv4/{name}"))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let any = AnyStream::Tcp(tcp);
    let options = omq_proto::Options {
        tcp_keepalive: KeepAlive::Enabled {
            idle: Some(Duration::from_secs(30)),
            intvl: None,
            cnt: None,
        },
        ..omq_proto::Options::default()
    };

    any.apply_tcp_options(&options).unwrap();

    let AnyStream::Tcp(tcp) = &any else {
        unreachable!()
    };
    let sock = socket2::SockRef::from(tcp);
    assert!(sock.keepalive().unwrap());
    assert_eq!(sock.tcp_keepalive_time().unwrap(), Duration::from_secs(30));
    assert_eq!(
        sock.tcp_keepalive_interval().unwrap(),
        Duration::from_secs(sysctl("tcp_keepalive_intvl"))
    );
    assert_eq!(
        sock.tcp_keepalive_retries().unwrap(),
        u32::try_from(sysctl("tcp_keepalive_probes")).unwrap()
    );
}

#[cfg(feature = "iroh")]
#[test]
fn outbound_iroh_monitor_uses_target_key() {
    let mut opts = omq_proto::IrohOptions::default();
    opts.set_secret_key(&[37; 32]).unwrap();
    let key = opts.public_key().unwrap();
    let endpoint = Endpoint::Iroh(omq_proto::IrohAddress::new(Some(key), "svc").unwrap());
    assert_eq!(peer_ident_for_endpoint(&endpoint), PeerIdent::Iroh(key));
}
