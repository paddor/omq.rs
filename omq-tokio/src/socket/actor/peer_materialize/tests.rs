use super::recv_bypass::{FaninProducer, can_use_yring_recv_bypass, fanin_recv_sink};
use super::wire::supports_direct_tcp_writer;
use super::*;

#[cfg(target_os = "linux")]
#[test]
fn shm_endpoint_assignments_stay_on_one_thread_despite_peer_load() {
    let context = crate::Context::with_config(crate::ContextConfig { io_threads: 4 });
    let pool = context.core().io_pool_handle();
    let endpoint: Endpoint = "shm://@single-lane-test".parse().unwrap();

    let first = reserve_peer_io(&pool, &endpoint, None);
    let peers: Vec<_> = (0..32)
        .map(|_| reserve_peer_io(&pool, &endpoint, None))
        .collect();
    assert!(peers.iter().all(|peer| peer.index() == first.index()));

    let thread = first.index();
    drop(peers);
    drop(first);
    assert_eq!(reserve_peer_io(&pool, &endpoint, None).index(), thread);
}

#[tokio::test]
async fn fanin_attachment_tolerates_receive_shutdown_before_actor_close() {
    let blocking = crate::socket::recv::BlockingRecvWaker::new();
    let signal = Arc::new(crate::engine::signal::DataSignal::new());
    let fanin = crate::socket::fanin::Fanin::new(16, signal, blocking.clone());
    let (recv_tx, _consumer, _, _) = crate::socket::recv::recv_pipe(16, blocking);

    let crate::engine::RecvSink::Fanin(mut live) =
        fanin_recv_sink(&fanin, &recv_tx, FaninProducer::Wire(None))
    else {
        panic!("live receive side must retain the fan-in bypass");
    };

    assert!(live.push(omq_proto::Message::single("before-close")));
    live.flush();
    assert_eq!(
        fanin.try_recv().unwrap().part_slice(0).unwrap(),
        b"before-close"
    );

    // Last-handle drop closes fan-in before the actor sees its command
    // channel close. A queued Accepted/Connected event can run meanwhile.
    fanin.close();
    assert!(!live.push(omq_proto::Message::single("after-close")));

    let crate::engine::RecvSink::Channel(closed) =
        fanin_recv_sink(&fanin, &recv_tx, FaninProducer::Wire(None))
    else {
        panic!("late attachment must use a closed receive sink");
    };

    assert!(Arc::ptr_eq(&closed, &recv_tx));
    assert!(matches!(
        closed.send(omq_proto::Message::single("late-peer")).await,
        Err(omq_proto::Error::Closed)
    ));
}

/// A large inbox costs memory for each peer, so only those that get their
/// messages through it have one.
#[tokio::test]
async fn only_peers_that_queue_on_the_inbox_have_one_of_the_send_hwm() {
    let tcp: Endpoint = "tcp://127.0.0.1:1".parse().unwrap();
    let queues = |socket_type, options: &Options, endpoint: &Endpoint, framing| {
        let io_pool = crate::context::IoPoolHandle::none();
        let strategy =
            crate::routing::SendStrategy::for_socket_type(socket_type, options, &io_pool);
        queues_on_inbox(options, &strategy, endpoint, framing)
    };
    let publishes = |options: &Options, endpoint: &Endpoint, framing| {
        queues(SocketType::Pub, options, endpoint, framing)
    };
    let options = Options::default();
    assert!(!publishes(&options, &tcp, WireFraming::Zmtp));

    #[cfg(feature = "ws")]
    {
        let framing = WireFraming::Zws(omq_proto::proto::connection::WsRole::Server);
        assert!(publishes(&options, &tcp, framing));
    }

    #[cfg(target_os = "linux")]
    {
        let shm: Endpoint = "shm://@inbox-test".parse().unwrap();
        assert!(!publishes(&options, &shm, WireFraming::Zmtp));
        let options = options.clone().on_mute(omq_proto::OnMute::DropOldest);
        assert!(publishes(&options, &shm, WireFraming::Zmtp));
    }

    // A ROUTER has a send pipe for each peer, but not with the latency profile.
    assert!(!queues(
        SocketType::Router,
        &options,
        &tcp,
        WireFraming::Zmtp
    ));
    let latency = options.workload_profile(omq_proto::options::WorkloadProfile::Latency);
    assert!(queues(
        SocketType::Router,
        &latency,
        &tcp,
        WireFraming::Zmtp
    ));
}

#[test]
fn req_uses_yring_recv_bypass_only_for_latency_profile() {
    assert!(can_use_yring_recv_bypass(SocketType::Req, true));
    assert!(!can_use_yring_recv_bypass(SocketType::Req, false));
    assert!(can_use_yring_recv_bypass(SocketType::Pull, false));
    assert!(!can_use_yring_recv_bypass(SocketType::Client, false));
}

#[test]
fn direct_tcp_writer_supports_latency_round_robin_types() {
    for socket_type in [
        SocketType::Req,
        SocketType::Rep,
        SocketType::Dealer,
        SocketType::Router,
        SocketType::Server,
        SocketType::Client,
        SocketType::Pair,
    ] {
        assert!(supports_direct_tcp_writer(socket_type));
    }

    assert!(!supports_direct_tcp_writer(SocketType::Push));
    assert!(supports_direct_tcp_writer(SocketType::Channel));
    assert!(supports_direct_tcp_writer(SocketType::Peer));
}

#[test]
fn driver_settings_follow_each_endpoint_snapshot() {
    use std::time::Duration;
    for millis in [17, 83] {
        let duration = Some(Duration::from_millis(millis));
        let options = Options {
            probe_router: millis == 17,
            handshake_timeout: duration,
            heartbeat_interval: duration,
            heartbeat_timeout: duration,
            heartbeat_ttl: duration,
            large_message_threshold: Some(1234),
            recv_rate_limit: Some(omq_proto::options::MessageRateLimit::new(20, 5)),
            ..Options::default()
        };
        let peer = configured_peer("ipc:///tmp/omq-config-test", options);
        let late = LateOptions::default();
        let config = peer_driver_config(SocketType::Dealer, &late, &peer);
        assert_eq!(config.probe_router, millis == 17);
        assert!(!peer_driver_config(SocketType::Pull, &late, &peer).probe_router);
        assert_eq!(config.handshake_timeout, duration);
        assert_eq!(config.heartbeat_interval, duration);
        assert_eq!(config.heartbeat_timeout, duration);
        assert_eq!(config.heartbeat_ttl, duration);
        assert_eq!(config.large_message_threshold, 1234);
        assert_eq!(config.recv_rate_limit, peer.options.recv_rate_limit);
    }
}

#[cfg(feature = "quic")]
#[test]
fn quic_driver_preserves_endpoint_limits_without_a_second_heartbeat() {
    let options = Options {
        handshake_timeout: None,
        heartbeat_interval: Some(std::time::Duration::from_secs(1)),
        heartbeat_timeout: Some(std::time::Duration::from_secs(2)),
        heartbeat_ttl: Some(std::time::Duration::from_secs(3)),
        ..Options::default()
    };
    let peer = configured_peer("quic://127.0.0.1:1234", options);
    let late = LateOptions::default();
    let config = peer_driver_config(SocketType::Dealer, &late, &peer);
    assert_eq!(
        config.handshake_timeout,
        Some(omq_proto::options::DEFAULT_HANDSHAKE_TIMEOUT)
    );
    assert_eq!(config.heartbeat_interval, None);
    assert_eq!(config.heartbeat_timeout, None);
    assert_eq!(config.heartbeat_ttl, None);
}

/// Only a connection that this socket follows with another one may give up
/// its unread messages.
#[test]
fn a_dialed_peer_redials_unless_reconnects_are_disabled() {
    for (side, reconnects, expected) in [
        (Side::Connect, true, true),
        (Side::Connect, false, false),
        (Side::Bind, true, false),
        (Side::Bind, false, false),
    ] {
        let mut options = Options::default();
        if !reconnects {
            options.reconnect = ReconnectPolicy::Disabled;
        }
        let mut peer = configured_peer("tcp://127.0.0.1:1", options);
        peer.side = side;
        assert_eq!(peer.redials(), expected, "{side:?}, {reconnects}");
    }
}

fn configured_peer(endpoint: &str, options: Options) -> PeerSetup {
    PeerSetup {
        endpoint: endpoint.parse().unwrap(),
        ident: PeerIdent::Path("config-test".into()),
        side: Side::Connect,
        route_id: 1,
        lane: Lane::Dialed(1),
        send_pipe_rx: None,
        options: Arc::new(options),
        io_thread: None,
    }
}
