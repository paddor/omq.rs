//! Monitor stream integration tests.

mod test_support;

use std::time::Duration;

use omq_tokio::{
    ConnectionStatus, DisconnectReason, Endpoint, Message, MonitorEvent, Options, Socket,
    SocketType,
};
use tokio::net::TcpStream;

fn inproc_ep(name: &str) -> Endpoint {
    Endpoint::Inproc { name: name.into() }
}

#[tokio::test]
async fn wait_connected_accepts_huge_timeout() {
    let pull = Socket::new(SocketType::Pull, Options::default());
    let ready = pull
        .wait_connected(0, Duration::MAX)
        .await
        .expect("huge wait_connected timeout panicked");
    assert_eq!(ready, 0);
}

/// A refused inproc peer is reported like a refused wire peer.
#[tokio::test]
async fn refused_inproc_peer_reports_handshake_failed() {
    let first = Socket::new(SocketType::Pair, Options::default());
    first.bind(inproc_ep("mon-refused-first")).await.unwrap();
    let second = Socket::new(SocketType::Pair, Options::default());
    second.bind(inproc_ep("mon-refused-second")).await.unwrap();

    let pair = Socket::new(SocketType::Pair, Options::default());
    let mut monitor = pair.monitor();
    pair.connect(inproc_ep("mon-refused-first")).await.unwrap();
    pair.wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();
    // PAIR takes one peer, so the second endpoint is refused.
    pair.connect(inproc_ep("mon-refused-second")).await.unwrap();

    let reason = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let MonitorEvent::HandshakeFailed {
                endpoint, reason, ..
            } = monitor.recv().await.unwrap()
            {
                assert_eq!(endpoint, inproc_ep("mon-refused-second"));
                break reason;
            }
        }
    })
    .await
    .expect("no HandshakeFailed for the refused inproc peer");
    assert_eq!(reason, "socket peer limit reached");
}

/// `Accepted` reported the connection, so its end is reported, too.
#[tokio::test]
async fn a_peer_that_leaves_in_the_handshake_reports_handshake_failed() {
    let pull = Socket::new(SocketType::Pull, Options::default());
    let mut monitor = pull.monitor();
    let endpoint = pull.bind("tcp://127.0.0.1:0").await.unwrap();
    let address = endpoint.to_string().replace("tcp://", "");
    drop(tokio::net::TcpStream::connect(address).await.unwrap());

    let failed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let MonitorEvent::HandshakeFailed { reason, .. } = monitor.recv().await.unwrap() {
                break reason;
            }
        }
    });
    assert_eq!(
        failed.await.expect("no HandshakeFailed"),
        "peer closed the connection during the handshake"
    );
}

/// The peer did nothing wrong when the socket closes before its handshake.
#[tokio::test]
async fn a_close_during_a_handshake_is_no_failed_handshake() {
    let pull = Socket::new(SocketType::Pull, Options::default());
    let mut monitor = pull.monitor();
    let endpoint = pull.bind("tcp://127.0.0.1:0").await.unwrap();
    let address = endpoint.to_string().replace("tcp://", "");
    let _silent = tokio::net::TcpStream::connect(address).await.unwrap();

    let mut events = Vec::new();
    let all = tokio::time::timeout(Duration::from_secs(5), async {
        while !matches!(events.last(), Some(MonitorEvent::Accepted { .. })) {
            events.push(monitor.recv().await.unwrap());
        }
        pull.close().await.unwrap();
        while let Ok(event) = monitor.recv().await {
            events.push(event);
        }
    });
    all.await.expect("the monitor does not end");
    let failed = |event: &MonitorEvent| matches!(event, MonitorEvent::HandshakeFailed { .. });
    assert!(!events.iter().any(failed), "{events:?}");
}

/// A monitor tells connections apart by their ID, also from a refused one.
#[tokio::test]
async fn a_connection_after_a_refused_inproc_peer_has_an_id_of_its_own() {
    let endpoint = inproc_ep("mon-refused-id");
    let bound = Socket::new(SocketType::Pair, Options::default());
    bound.bind(endpoint.clone()).await.unwrap();
    let mut monitor = bound.monitor();
    let first = Socket::new(SocketType::Pair, Options::default());
    first.connect(endpoint.clone()).await.unwrap();
    bound
        .wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();

    let mut accepted = std::collections::HashSet::new();
    let mut handshakes = Vec::new();
    let mut first = Some(first);
    let second = Socket::new(SocketType::Pair, Options::default());
    second.connect(endpoint).await.unwrap();
    let events = async {
        while handshakes.len() < 2 {
            match monitor.recv().await.unwrap() {
                MonitorEvent::Accepted { connection_id, .. } => {
                    assert!(accepted.insert(connection_id), "{connection_id} again");
                }
                MonitorEvent::HandshakeSucceeded { peer, .. } => {
                    handshakes.push(peer.connection_id);
                }
                MonitorEvent::HandshakeFailed { .. } => drop(first.take()),
                _ => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), events)
        .await
        .expect("the second socket takes the place of the first");
    assert!(first.is_none(), "the second socket is refused before");
    assert!(accepted.len() > 2 && handshakes.iter().all(|id| accepted.contains(id)));
}

#[tokio::test]
async fn monitor_listening_event_on_bind() {
    let ep = inproc_ep("mon-listen");
    let s = Socket::new(SocketType::Pull, Options::default());
    let mut mon = s.monitor();
    s.bind(ep.clone()).await.unwrap();

    let ev = tokio::time::timeout(Duration::from_millis(200), mon.recv())
        .await
        .unwrap()
        .unwrap();

    match ev {
        MonitorEvent::Listening { endpoint } => {
            assert!(matches!(endpoint, Endpoint::Inproc { .. }));
        }
        other => panic!("expected Listening, got {other:?}"),
    }
}

#[tokio::test]
async fn monitor_capacity_bounds_retained_events() {
    let s = Socket::new(SocketType::Pull, Options::default().monitor_capacity(1));
    let mut mon = s.monitor();
    s.bind(inproc_ep("mon-capacity-a")).await.unwrap();
    s.bind(inproc_ep("mon-capacity-b")).await.unwrap();

    assert!(matches!(
        mon.try_recv(),
        Err(omq_tokio::MonitorTryRecvError::Lagged(1))
    ));

    match mon.try_recv() {
        Ok(MonitorEvent::Listening {
            endpoint: Endpoint::Inproc { name },
        }) => assert_eq!(name, "mon-capacity-b"),
        other => panic!("expected second Listening, got {other:?}"),
    }
}

#[tokio::test]
async fn connections_changed_tracks_ready_set_until_close() {
    let ep = inproc_ep("conn-changed");
    let server = Socket::new(SocketType::Pull, Options::default());
    server.bind(ep.clone()).await.unwrap();
    let watcher = server.clone_shared();
    let initial = server.connections_generation();

    let client = Socket::new(SocketType::Push, Options::default());
    client.connect(ep).await.unwrap();
    let joined = tokio::time::timeout(Duration::from_secs(2), server.connections_changed(initial))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(joined, initial);
    assert_eq!(server.connections().await.unwrap().len(), 1);
    assert_eq!(server.connections_changed(initial).await.unwrap(), joined);

    client.close().await.unwrap();
    let left = tokio::time::timeout(Duration::from_secs(2), server.connections_changed(joined))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(left, joined);
    assert!(server.connections().await.unwrap().is_empty());

    server.close().await.unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        let mut seen = left;
        loop {
            match watcher.connections_changed(seen).await {
                Ok(generation) => seen = generation,
                Err(error) => return error,
            }
        }
    })
    .await
    .unwrap();

    assert!(matches!(closed, omq_tokio::Error::Closed));
}

#[tokio::test]
async fn monitor_full_lifecycle_on_pair() {
    let ep = inproc_ep("mon-lifecycle");
    let server = Socket::new(SocketType::Pair, Options::default());
    let mut srv_mon = server.monitor();
    server.bind(ep.clone()).await.unwrap();

    let client = Socket::new(SocketType::Pair, Options::default());
    let mut cli_mon = client.monitor();
    client.connect(ep).await.unwrap();

    // Server: Listening -> Accepted -> HandshakeSucceeded.
    let mut srv_kinds = Vec::new();
    while srv_kinds.len() < 3 {
        let ev = tokio::time::timeout(Duration::from_millis(500), srv_mon.recv())
            .await
            .unwrap()
            .unwrap();
        srv_kinds.push(ev);
    }

    assert!(matches!(srv_kinds[0], MonitorEvent::Listening { .. }));
    assert!(matches!(srv_kinds[1], MonitorEvent::Accepted { .. }));
    assert!(matches!(
        srv_kinds[2],
        MonitorEvent::HandshakeSucceeded { .. }
    ));

    // Client: Connected -> HandshakeSucceeded.
    let mut cli_kinds = Vec::new();
    while cli_kinds.len() < 2 {
        let ev = tokio::time::timeout(Duration::from_millis(500), cli_mon.recv())
            .await
            .unwrap()
            .unwrap();
        cli_kinds.push(ev);
    }

    assert!(matches!(cli_kinds[0], MonitorEvent::Connected { .. }));
    assert!(matches!(
        cli_kinds[1],
        MonitorEvent::HandshakeSucceeded { .. }
    ));

    // HandshakeSucceeded carries identity from the peer (client used default
    // empty identity here, so peer_identity should be None).
    if let MonitorEvent::HandshakeSucceeded { peer, .. } = &srv_kinds[2] {
        assert_eq!(peer.zmtp_version, (3, 1));
        assert_eq!(peer.peer_identity, None);
    }

    // Disconnect: client closes -> server sees Disconnected.
    client.close().await.unwrap();
    loop {
        let ev = tokio::time::timeout(Duration::from_millis(500), srv_mon.recv())
            .await
            .unwrap()
            .unwrap();

        if let MonitorEvent::Disconnected { reason, .. } = ev {
            assert_eq!(reason, DisconnectReason::PeerClosed);
            break;
        }
    }

    server.close().await.unwrap();
}

/// The peer closes last, but only because it was asked to.
#[tokio::test]
async fn a_connection_that_the_close_of_its_socket_ends_was_closed_locally() {
    let pull = Socket::new(SocketType::Pull, Options::default());
    let endpoint = pull.bind("tcp://127.0.0.1:0").await.unwrap();
    let push = Socket::new(SocketType::Push, Options::default());
    let mut monitor = push.monitor();
    push.connect(endpoint).await.unwrap();
    push.wait_connected(1, Duration::from_secs(5))
        .await
        .unwrap();

    push.close().await.unwrap();
    let reason = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let MonitorEvent::Disconnected { reason, .. } = monitor.recv().await.unwrap() {
                break reason;
            }
        }
    });
    assert_eq!(reason.await.unwrap(), DisconnectReason::LocalClose);
}

#[tokio::test]
async fn monitor_handshake_carries_peer_properties() {
    let ep = inproc_ep("mon-props");
    let server = Socket::new(SocketType::Router, Options::default());
    let mut mon = server.monitor();
    server.bind(ep.clone()).await.unwrap();

    let client = Socket::new(
        SocketType::Dealer,
        Options::default().identity(bytes::Bytes::from_static(b"alice")),
    );
    client.connect(ep).await.unwrap();

    // Drain Listening, Accepted, HandshakeSucceeded.
    let mut hs = None;
    for _ in 0..5 {
        let ev = tokio::time::timeout(Duration::from_millis(500), mon.recv())
            .await
            .unwrap()
            .unwrap();

        if let MonitorEvent::HandshakeSucceeded { peer, .. } = ev {
            hs = Some(peer);
            break;
        }
    }

    let peer = hs.expect("HandshakeSucceeded must arrive");
    assert_eq!(peer.peer_identity.as_deref(), Some(&b"alice"[..]));
    assert_eq!(
        peer.peer_properties.socket_type,
        Some(omq_tokio::SocketType::Dealer)
    );
}

#[tokio::test]
async fn multiple_monitors_each_see_events() {
    let ep = inproc_ep("mon-multi");
    let s = Socket::new(SocketType::Pull, Options::default());
    let mut a = s.monitor();
    let mut b = s.monitor();
    s.bind(ep).await.unwrap();

    let ea = tokio::time::timeout(Duration::from_millis(200), a.recv())
        .await
        .unwrap()
        .unwrap();
    let eb = tokio::time::timeout(Duration::from_millis(200), b.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ea, MonitorEvent::Listening { .. }));
    assert!(matches!(eb, MonitorEvent::Listening { .. }));
}

#[tokio::test]
async fn post_handshake_error_command_drops_connection() {
    use bytes::Bytes;
    use omq_tokio::engine::PeerEvent;
    use omq_tokio::engine::{ConnectionDriver, PeerDriverCommand};
    use omq_tokio::proto::connection::{ConnectionConfig, Role};
    use omq_tokio::proto::{Command, Connection, Event, SocketType as ProtoSocketType};
    use omq_tokio::transport::{TcpTransport, Transport as _};
    use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    // READY and ERROR are handshake-only commands per ZMTP RFC 23.
    // Receiving one post-handshake is a protocol violation that must
    // drop the connection.
    let port_holder = StdTcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
    let port = port_holder.local_addr().unwrap().port();
    drop(port_holder);
    let ep = omq_tokio::Endpoint::Tcp {
        host: omq_tokio::endpoint::Host::Ip(Ipv4Addr::LOCALHOST.into()),
        port,
    };

    let pull = Socket::new(SocketType::Pull, Options::default());
    let mut mon = pull.monitor();
    pull.bind(ep.clone()).await.unwrap();

    let stream = TcpTransport::connect(&ep).await.unwrap();
    let codec = Connection::new(
        ConnectionConfig::new(Role::Client, ProtoSocketType::Push)
            .identity(Bytes::from_static(b"peer")),
    );
    let (inbox_tx, inbox_rx) = mpsc::channel(8);
    let (evt_tx, mut evt_rx) = mpsc::channel::<(u64, PeerEvent)>(8);
    let driver =
        ConnectionDriver::new(stream, codec, inbox_rx, evt_tx, 0, CancellationToken::new());
    tokio::spawn(Box::pin(driver.run()));

    loop {
        match tokio::time::timeout(Duration::from_millis(500), evt_rx.recv())
            .await
            .unwrap()
        {
            Some((_, PeerEvent::Event(Event::HandshakeSucceeded { .. }))) => break,
            Some(_) => {}
            None => panic!("peer driver exited"),
        }
    }

    inbox_tx
        .send(PeerDriverCommand::SendCommand(Command::Error {
            reason: "boom".into(),
        }))
        .await
        .unwrap();

    let mut saw_disconnect = false;
    for _ in 0..40 {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(100), mon.recv()).await
            && matches!(ev, MonitorEvent::Disconnected { .. })
        {
            saw_disconnect = true;
            break;
        }
    }

    assert!(
        saw_disconnect,
        "expected Disconnected after post-handshake ERROR"
    );
}

#[tokio::test]
async fn unbind_releases_listener_and_inproc_name() {
    let ep = inproc_ep("unbind-target");

    // First bind succeeds.
    let s = Socket::new(SocketType::Pull, Options::default());
    s.bind(ep.clone()).await.unwrap();

    // Re-bind with a fresh socket would collide while the first listener
    // is alive - verify by attempting it.
    let s2 = Socket::new(SocketType::Pull, Options::default());
    let collision = s2.bind(ep.clone()).await;
    assert!(collision.is_err(), "second bind should collide");
    drop(s2);

    // Unbind releases the slot. A fresh bind must succeed.
    s.unbind(ep.clone()).await.unwrap();
    // Give Drop a tick to remove the registry entry.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let s3 = Socket::new(SocketType::Pull, Options::default());
    s3.bind(ep.clone()).await.unwrap();

    // Unbinding an unknown endpoint surfaces Unroutable.
    let other = inproc_ep("unbind-target-other");
    assert!(s3.unbind(other).await.is_err());
}

#[tokio::test]
async fn disconnect_cancels_dialer() {
    // Connect to an inproc that no one's bound. The dialer keeps
    // retrying. disconnect() must cancel the loop.
    let ep = inproc_ep("disconnect-nowhere");
    let s = Socket::new(SocketType::Push, Options::default());
    s.connect(ep.clone()).await.unwrap();

    s.disconnect(ep.clone()).await.unwrap();
    // Disconnecting again should report Unroutable.
    assert!(s.disconnect(ep).await.is_err());
}

#[tokio::test]
async fn connection_info_returns_status_post_handshake() {
    let ep = inproc_ep("conninfo-pair");
    let server = Socket::new(SocketType::Pair, Options::default());
    let mut srv_mon = server.monitor();
    server.bind(ep.clone()).await.unwrap();

    let client = Socket::new(SocketType::Pair, Options::default());
    client.connect(ep).await.unwrap();

    // Wait for the server-side handshake event so we know a peer exists.
    let conn_id = loop {
        if let MonitorEvent::HandshakeSucceeded { peer, .. } =
            tokio::time::timeout(Duration::from_millis(500), srv_mon.recv())
                .await
                .unwrap()
                .unwrap()
        {
            break peer.connection_id;
        }
    };

    // Single-peer status by id.
    let status: ConnectionStatus = server
        .connection_info(conn_id)
        .await
        .unwrap()
        .expect("peer info present");
    assert_eq!(status.connection_id, conn_id);
    assert!(status.peer_info.is_some(), "handshake completed");
    assert!(matches!(status.endpoint, Endpoint::Inproc { .. }));

    // Vec snapshot of all peers.
    let all = server.connections().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].connection_id, conn_id);

    // Unknown id → None.
    assert!(server.connection_info(999_999).await.unwrap().is_none());
}

#[tokio::test]
async fn server_peer_info_resolves_received_routing_id() {
    let server = Socket::new(SocketType::Server, Options::default());
    let port = test_support::bind_loopback(&server).await;
    let client = Socket::new(
        SocketType::Client,
        Options::default().identity(bytes::Bytes::from_static(b"alice")),
    );
    client
        .connect(test_support::tcp_loopback(port))
        .await
        .unwrap();

    client.send(Message::single("hello")).await.unwrap();
    let request = tokio::time::timeout(Duration::from_secs(1), server.recv())
        .await
        .unwrap()
        .unwrap();
    let routing_id = request.routing_id().unwrap();
    let peer = server
        .peer_info(routing_id)
        .await
        .unwrap()
        .expect("live SERVER route");

    assert_eq!(peer.peer_identity.as_deref(), Some(&b"alice"[..]));
    assert!(
        peer.peer_address
            .is_some_and(|addr| addr.ip().is_loopback())
    );
    assert!(server.peer_info(u32::MAX).await.unwrap().is_none());

    let pair = Socket::new(SocketType::Pair, Options::default());
    assert!(pair.peer_info(1).await.is_err());
}

#[tokio::test]
async fn wait_connected_ignores_pre_handshake_tcp_peers() {
    let server = Socket::new(SocketType::Pair, Options::default());
    let port = test_support::bind_loopback(&server).await;
    let mut mon = server.monitor();

    let _raw = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            match mon.recv().await {
                Ok(MonitorEvent::Accepted { .. }) => return,
                Ok(_) => {}
                Err(e) => panic!("monitor closed before Accepted: {e:?}"),
            }
        }
    })
    .await
    .expect("raw TCP peer was not accepted");

    assert!(
        server
            .wait_connected(1, Duration::from_millis(50))
            .await
            .is_err(),
        "pre-handshake peer must not satisfy wait_connected"
    );
}

#[tokio::test]
async fn monitor_emits_closed_on_socket_close() {
    let ep = inproc_ep("mon-closed");
    let s = Socket::new(SocketType::Pull, Options::default());
    let mut mon = s.monitor();
    s.bind(ep).await.unwrap();
    s.close().await.unwrap();

    let mut saw_closed = false;
    for _ in 0..10 {
        match tokio::time::timeout(Duration::from_millis(500), mon.recv()).await {
            Ok(Ok(MonitorEvent::Closed)) => {
                saw_closed = true;
                break;
            }
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => break,
        }
    }

    assert!(saw_closed, "Closed event must be emitted on socket close");
}

// --- Disconnect events on PUB, SUB, REP, REQ (zeromq/zmq.rs#201) ---

async fn drain_until_disconnect(mon: &mut omq_tokio::MonitorStream) -> Option<DisconnectReason> {
    for _ in 0..20 {
        match tokio::time::timeout(Duration::from_millis(500), mon.recv()).await {
            Ok(Ok(MonitorEvent::Disconnected { reason, .. })) => return Some(reason),
            Ok(Ok(_)) => {}
            _ => break,
        }
    }

    None
}

async fn drain_until_handshake(mon: &mut omq_tokio::MonitorStream) {
    for _ in 0..10 {
        match tokio::time::timeout(Duration::from_millis(500), mon.recv()).await {
            Ok(Ok(MonitorEvent::HandshakeSucceeded { .. })) => return,
            Ok(Ok(_)) => {}
            _ => break,
        }
    }

    panic!("HandshakeSucceeded never arrived");
}

#[tokio::test]
async fn sub_sees_disconnect_when_pub_closes() {
    let ep = inproc_ep("mon-sub-disc");
    let publisher = Socket::new(SocketType::Pub, Options::default());
    publisher.bind(ep.clone()).await.unwrap();

    let subscriber = Socket::new(SocketType::Sub, Options::default());
    let mut sub_mon = subscriber.monitor();
    subscriber.connect(ep).await.unwrap();
    drain_until_handshake(&mut sub_mon).await;

    publisher.close().await.unwrap();

    let reason = drain_until_disconnect(&mut sub_mon)
        .await
        .expect("SUB must see Disconnected when PUB closes");
    assert_eq!(reason, DisconnectReason::PeerClosed);
}

#[tokio::test]
async fn pub_sees_disconnect_when_sub_closes() {
    let ep = inproc_ep("mon-pub-disc");
    let publisher = Socket::new(SocketType::Pub, Options::default());
    let mut pub_mon = publisher.monitor();
    publisher.bind(ep.clone()).await.unwrap();

    let subscriber = Socket::new(SocketType::Sub, Options::default());
    subscriber.connect(ep).await.unwrap();
    drain_until_handshake(&mut pub_mon).await;

    subscriber.close().await.unwrap();

    let reason = drain_until_disconnect(&mut pub_mon)
        .await
        .expect("PUB must see Disconnected when SUB closes");
    assert_eq!(reason, DisconnectReason::PeerClosed);
}

#[tokio::test]
async fn rep_sees_disconnect_when_req_closes() {
    let ep = inproc_ep("mon-rep-disc");
    let rep = Socket::new(SocketType::Rep, Options::default());
    let mut rep_mon = rep.monitor();
    rep.bind(ep.clone()).await.unwrap();

    let req = Socket::new(SocketType::Req, Options::default());
    req.connect(ep).await.unwrap();
    drain_until_handshake(&mut rep_mon).await;

    req.close().await.unwrap();

    let reason = drain_until_disconnect(&mut rep_mon)
        .await
        .expect("REP must see Disconnected when REQ closes");
    assert_eq!(reason, DisconnectReason::PeerClosed);
}

#[tokio::test]
async fn req_sees_disconnect_when_rep_closes() {
    let ep = inproc_ep("mon-req-disc");
    let rep = Socket::new(SocketType::Rep, Options::default());
    rep.bind(ep.clone()).await.unwrap();

    let req = Socket::new(SocketType::Req, Options::default());
    let mut req_mon = req.monitor();
    req.connect(ep).await.unwrap();
    drain_until_handshake(&mut req_mon).await;

    rep.close().await.unwrap();

    let reason = drain_until_disconnect(&mut req_mon)
        .await
        .expect("REQ must see Disconnected when REP closes");
    assert_eq!(reason, DisconnectReason::PeerClosed);
}

#[tokio::test]
async fn pub_sees_disconnect_after_message_exchange() {
    let ep = inproc_ep("mon-pub-disc-msg");
    let publisher = Socket::new(SocketType::Pub, Options::default());
    let mut pub_mon = publisher.monitor();
    publisher.bind(ep.clone()).await.unwrap();

    let subscriber = Socket::new(SocketType::Sub, Options::default());
    subscriber.connect(ep).await.unwrap();
    subscriber.subscribe("").await.unwrap();
    drain_until_handshake(&mut pub_mon).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    publisher.send(Message::single("hello")).await.unwrap();
    let msg = tokio::time::timeout(Duration::from_millis(500), subscriber.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(msg.part_bytes(0).unwrap(), &b"hello"[..]);

    subscriber.close().await.unwrap();

    let reason = drain_until_disconnect(&mut pub_mon)
        .await
        .expect("PUB must see Disconnected after message exchange");
    assert_eq!(reason, DisconnectReason::PeerClosed);
}

#[tokio::test]
async fn req_sees_disconnect_after_roundtrip() {
    let ep = inproc_ep("mon-req-disc-msg");
    let rep = Socket::new(SocketType::Rep, Options::default());
    rep.bind(ep.clone()).await.unwrap();

    let req = Socket::new(SocketType::Req, Options::default());
    let mut req_mon = req.monitor();
    req.connect(ep).await.unwrap();
    drain_until_handshake(&mut req_mon).await;

    req.send(Message::single("ping")).await.unwrap();
    let request = tokio::time::timeout(Duration::from_millis(500), rep.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(request.part_bytes(0).unwrap(), &b"ping"[..]);
    rep.send(Message::single("pong")).await.unwrap();
    let reply = tokio::time::timeout(Duration::from_millis(500), req.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.part_bytes(0).unwrap(), &b"pong"[..]);

    rep.close().await.unwrap();

    let reason = drain_until_disconnect(&mut req_mon)
        .await
        .expect("REQ must see Disconnected after roundtrip");
    assert_eq!(reason, DisconnectReason::PeerClosed);
}

const ENDED_WAIT: Duration = Duration::from_secs(5);

/// The socket's connections by id: id, identity, ended.
async fn listed(socket: &Socket) -> Vec<(u64, bytes::Bytes, bool)> {
    let mut listed = socket.connections().await.unwrap();
    listed.sort_by_key(|status| status.connection_id);
    listed
        .into_iter()
        .map(|status| (status.connection_id, status.identity, status.ended))
        .collect()
}

/// The connection generation after `seen`.
async fn generation_after(socket: &Socket, seen: u64, what: &str) -> u64 {
    tokio::time::timeout(ENDED_WAIT, socket.connections_changed(seen))
        .await
        .unwrap_or_else(|_| panic!("{what} advances the generation"))
        .unwrap()
}

/// A ROUTER connection that ends while the receive queue is full stays
/// listed, marked ended, until the socket has queued its last message,
/// beside a later connection under the same identity. Its end and its
/// removal each advance the connection generation.
#[tokio::test]
async fn an_ended_connection_stays_listed_as_ended_while_its_messages_wait() {
    let router = Socket::new(SocketType::Router, Options::default().recv_hwm(1));
    let endpoint = router.bind(test_support::tcp_loopback(0)).await.unwrap();
    let dealer = || {
        Socket::new(
            SocketType::Dealer,
            Options::default().identity("peer").linger(ENDED_WAIT),
        )
    };

    let first = dealer();
    let initial = router.connections_generation();
    first.connect(endpoint.clone()).await.unwrap();
    let joined = generation_after(&router, initial, "the handshake").await;
    let [(first_id, _, false)] = listed(&router).await[..] else {
        panic!("one live connection: {:?}", listed(&router).await);
    };

    for part in ["one", "two", "three"] {
        first.send(Message::single(part)).await.unwrap();
    }
    first.close().await.unwrap();
    let ended_at = generation_after(&router, joined, "the end").await;
    assert_eq!(listed(&router).await, [(first_id, "peer".into(), true)]);
    let status = router.connection_info(first_id).await.unwrap();
    assert!(status.expect("still listed").ended);

    // A later connection takes the identity over beside the ended one.
    let next = dealer();
    next.connect(endpoint).await.unwrap();
    let replaced_at = generation_after(&router, ended_at, "the takeover").await;
    let listed_now = listed(&router).await;
    let [(_, _, true), (next_id, ref identity, false)] = listed_now[..] else {
        panic!("the ended and the live connection: {listed_now:?}");
    };
    assert_eq!(identity, "peer");

    for part in ["one", "two", "three"] {
        let message = tokio::time::timeout(ENDED_WAIT, router.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.get(1), Some(part.as_bytes()));
    }
    generation_after(&router, replaced_at, "the removal").await;
    assert_eq!(listed(&router).await, [(next_id, "peer".into(), false)]);
}

#[tokio::test]
async fn endpoint_lifecycle_reports_bind_failure_unbind_and_close() {
    let context = omq_tokio::Context::new();
    let first = context.socket(SocketType::Pull, Options::default());
    let second = context.socket(SocketType::Pull, Options::default());
    let occupied = inproc_ep("monitor-occupied");
    let endpoint = inproc_ep("monitor-retired");
    first.bind(occupied.clone()).await.unwrap();
    let mut monitor = second.monitor();
    let error = second.bind(occupied.clone()).await.unwrap_err();
    let event = tokio::time::timeout(Duration::from_secs(2), monitor.recv())
        .await
        .unwrap()
        .unwrap();
    let MonitorEvent::BindFailed {
        endpoint: reported,
        failure,
    } = event
    else {
        panic!("expected bind failure, got {event:?}");
    };
    assert_eq!(reported, occupied);
    assert_eq!(failure.message, error.to_string());
    second.bind(endpoint.clone()).await.unwrap();
    second.unbind(endpoint.clone()).await.unwrap();
    second.bind(endpoint.clone()).await.unwrap();
    second.close().await.unwrap();
    let mut closed = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match monitor.recv().await.unwrap() {
                MonitorEvent::EndpointClosed { endpoint } => closed.push(endpoint),
                MonitorEvent::Closed => break,
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(closed, vec![endpoint.clone(), endpoint]);
    first.close().await.unwrap();
}

#[tokio::test]
async fn endpoint_lifecycle_disconnect_retires_only_once() {
    let context = omq_tokio::Context::new();
    let pull = context.socket(SocketType::Pull, Options::default());
    let push = context.socket(SocketType::Push, Options::default());
    let endpoint = pull.bind(inproc_ep("monitor-disconnect")).await.unwrap();
    let mut monitor = push.monitor();
    push.connect(endpoint.clone()).await.unwrap();
    push.wait_connected(1, Duration::from_secs(2))
        .await
        .unwrap();
    push.disconnect(endpoint.clone()).await.unwrap();
    push.close().await.unwrap();
    let mut closed = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match monitor.recv().await.unwrap() {
                MonitorEvent::EndpointClosed { endpoint } => closed.push(endpoint),
                MonitorEvent::Closed => break,
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(closed, vec![endpoint]);
    pull.close().await.unwrap();
}
