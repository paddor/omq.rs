use super::*;
use crate::engine::peer_completion::{PeerCompletion, StreamDisconnect};
use crate::socket::actor::completion::tests::{fixture_for, insert_peer};
use crate::socket::actor::endpoints::DialStart;
use crate::socket::actor::{InternalEvent, PeerHandshake, Side, SocketType};
use crate::socket::dispatch::AnyConn;
use crate::socket::monitor::MonitorStream;
use omq_proto::{Options, ReconnectPolicy};
use std::sync::Arc;
use tokio::net::TcpListener;

const DIALED: u64 = 100;
const ACCEPTED: u64 = 101;
const SECOND: u64 = 200;
const IDENTITY: Bytes = Bytes::from_static(b"peer");
const RECONNECT: Duration = Duration::from_millis(20);

fn options(identity: &'static str) -> Options {
    Options::default()
        .identity(Bytes::from_static(identity.as_bytes()))
        .reconnect(ReconnectPolicy::Fixed(RECONNECT))
}

fn insert_ready_peer(driver: &mut SocketDriver, peer_id: u64) {
    let handshake = PeerHandshake {
        ready: true,
        ..PeerHandshake::default()
    };
    insert_peer(driver, peer_id, handshake);
}

/// Dial a peer that never answers and insert it as ready.
async fn dial_peer(driver: &mut SocketDriver, peer_id: u64) -> TcpListener {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
    let endpoint: Endpoint = endpoint.parse().unwrap();
    let options = Arc::new(options("self"));
    driver.start_dial_task(endpoint.clone(), options.clone(), DialStart::default());

    insert_ready_peer(driver, peer_id);
    let route_id = driver.endpoints.dialers.last().unwrap().route_id;
    let origin = &mut driver.peers.get_mut(&peer_id).unwrap().origin;
    origin.side = Side::Connect;
    origin.route_id = route_id;
    origin.endpoint = endpoint;
    origin.options = options;
    listener
}

/// A ROUTER with a dialed peer and an accepted one that claims its identity,
/// and the listener that the ROUTER dialed.
async fn dialed_and_accepted() -> (SocketDriver, TcpListener) {
    let (mut driver, _receive) = fixture_for(SocketType::Router);
    let listener = dial_peer(&mut driver, DIALED).await;
    insert_ready_peer(&mut driver, ACCEPTED);
    (driver, listener)
}

fn completion(peer_id: u64) -> PeerCompletion {
    PeerCompletion {
        peer_id,
        // One event is left, so the peer stays in the table.
        admitted_events: 1,
        reason: DisconnectReason::PeerClosed,
        stream_disconnect: StreamDisconnect::None,
    }
}

/// What each route waits for. `None` dials or has a connection.
fn waiting(driver: &SocketDriver) -> Vec<Option<u64>> {
    let dialers = driver.endpoints.dialers.iter();
    dialers.map(DialerEntry::waits_for).collect()
}

#[tokio::test]
async fn a_replaced_route_dials_once_its_successor_ended() {
    let (mut driver, _listener) = dialed_and_accepted().await;
    let route_id = driver.endpoints.dialers[0].route_id;
    driver
        .hand_identity_over(ACCEPTED, &IDENTITY, Some(DIALED))
        .await;
    assert!(!driver.peers.contains_key(&DIALED));
    assert_eq!(waiting(&driver), [Some(ACCEPTED)]);

    // The end counts, not the removal, which waits for the application.
    driver.handle_peer_completion(completion(ACCEPTED)).await;
    assert!(driver.peers.contains_key(&ACCEPTED));
    assert_eq!(waiting(&driver), [None]);
    assert_ne!(driver.endpoints.dialers[0].route_id, route_id);
}

/// A connection can end right behind its READY. No other event follows that
/// could make the route dial.
#[tokio::test]
async fn a_route_does_not_wait_for_a_connection_that_already_ended() {
    let (mut driver, _listener) = dialed_and_accepted().await;
    let route_id = driver.endpoints.dialers[0].route_id;
    driver.handle_peer_completion(completion(ACCEPTED)).await;
    assert_eq!(driver.endpoints.dialers[0].route_id, route_id);

    driver
        .hand_identity_over(ACCEPTED, &IDENTITY, Some(DIALED))
        .await;
    assert_eq!(waiting(&driver), [None]);
    assert_ne!(driver.endpoints.dialers[0].route_id, route_id);
}

/// Peers in their handshake: `DIALED + 1` and, once it lost its connection,
/// `DIALED + 3`. Returns what the route waits for after `claimant` completes
/// its handshake with `identity`.
async fn claim_after_loss(claimant: u64, identity: &Bytes) -> Option<u64> {
    let (mut driver, _receive) = fixture_for(SocketType::Router);
    let _listener = dial_peer(&mut driver, DIALED).await;
    driver.peers.get_mut(&DIALED).unwrap().handshake.identity = IDENTITY;
    insert_peer(&mut driver, DIALED + 1, PeerHandshake::default());
    driver.handle_peer_completion(completion(DIALED)).await;
    assert_eq!(waiting(&driver), [None]);
    insert_peer(&mut driver, DIALED + 3, PeerHandshake::default());

    driver.peers.get_mut(&claimant).unwrap().handshake.ready = true;
    driver.hand_identity_over(claimant, identity, None).await;
    waiting(&driver)[0]
}

/// The other socket sees the new handshake complete first, and closes the old
/// connection.
#[tokio::test]
async fn a_lost_route_waits_for_a_handshake_that_was_under_way() {
    let rival = DIALED + 1;
    assert_eq!(claim_after_loss(rival, &IDENTITY).await, Some(rival));
}

/// The peer moved to another endpoint, or is another one. Something else may
/// answer at the route's endpoint.
#[tokio::test]
async fn a_lost_route_keeps_dialing_beside_unrelated_peers() {
    let other = Bytes::from_static(b"other");
    assert_eq!(claim_after_loss(DIALED + 1, &other).await, None);
    assert_eq!(claim_after_loss(DIALED + 3, &IDENTITY).await, None);
}

/// The route's own dial succeeds just when another connection has the
/// identity again.
#[tokio::test]
async fn a_waiting_route_takes_no_connection() {
    let (mut driver, listener) = dialed_and_accepted().await;
    let _accepted = listener.accept().await.unwrap();
    let connected = driver.mail.internal_rx.recv().await.unwrap();
    let route_id = driver.endpoints.dialers[0].route_id;
    driver
        .hand_identity_over(ACCEPTED, &IDENTITY, Some(DIALED))
        .await;

    driver.handle_internal_event(connected).await;
    assert_eq!(driver.peers.keys().collect::<Vec<_>>(), [&ACCEPTED]);
    assert_eq!(waiting(&driver), [Some(ACCEPTED)]);
    assert_eq!(driver.endpoints.dialers[0].route_id, route_id, "dialed");
}

/// Dialing would take the identity from the connection that just got it.
#[tokio::test]
async fn a_route_about_to_dial_waits_for_a_new_connection() {
    let (mut driver, _listener) = dialed_and_accepted().await;
    driver
        .hand_identity_over(ACCEPTED, &IDENTITY, Some(DIALED))
        .await;
    driver.handle_peer_completion(completion(ACCEPTED)).await;
    assert_eq!(waiting(&driver), [None]);

    insert_ready_peer(&mut driver, ACCEPTED + 1);
    driver
        .hand_identity_over(ACCEPTED + 1, &Bytes::from_static(b"other"), None)
        .await;
    assert_eq!(waiting(&driver), [None]);

    insert_ready_peer(&mut driver, ACCEPTED + 2);
    driver
        .hand_identity_over(ACCEPTED + 2, &IDENTITY, None)
        .await;
    assert_eq!(waiting(&driver), [Some(ACCEPTED + 2)]);
}

#[tokio::test]
async fn a_route_forgets_the_handover_when_another_peer_answers() {
    let (mut driver, _listener) = dialed_and_accepted().await;
    driver
        .hand_identity_over(DIALED, &IDENTITY, Some(ACCEPTED))
        .await;
    assert!(driver.endpoints.dialers[0].contested.is_some());

    driver.hand_identity_over(DIALED, &IDENTITY, None).await;
    assert!(driver.endpoints.dialers[0].contested.is_some());

    driver
        .hand_identity_over(DIALED, &Bytes::from_static(b"other"), None)
        .await;
    assert!(driver.endpoints.dialers[0].contested.is_none());
}

#[tokio::test]
async fn a_closing_socket_leaves_waiting_routes_alone() {
    let (mut driver, _listener) = dialed_and_accepted().await;
    driver
        .hand_identity_over(ACCEPTED, &IDENTITY, Some(DIALED))
        .await;
    driver.begin_close(None, None);

    driver.handle_peer_completion(completion(ACCEPTED)).await;
    assert_eq!(waiting(&driver), [Some(ACCEPTED)]);
}

/// The connects of one socket would replace each other if they dialed at once.
#[tokio::test]
async fn the_routes_of_one_socket_dial_one_by_one() {
    let (mut driver, _first) = dialed_and_accepted().await;
    let mut listeners = Vec::new();
    for peer_id in [SECOND, SECOND + 1] {
        listeners.push(dial_peer(&mut driver, peer_id).await);
    }
    driver
        .hand_identity_over(SECOND, &IDENTITY, Some(DIALED))
        .await;
    driver
        .hand_identity_over(SECOND + 1, &IDENTITY, Some(SECOND))
        .await;
    assert_eq!(waiting(&driver), [Some(SECOND + 1), Some(SECOND + 1), None]);

    // The route that had the connection goes first, without any head start:
    // the other socket does not dial.
    let last = driver.peers[&(SECOND + 1)].origin.endpoint.clone();
    let mut monitor = driver.link.monitor.subscribe();
    driver.handle_peer_completion(completion(SECOND + 1)).await;
    assert_eq!(waiting(&driver), [None; 3]);
    let mut delays = first_delays(&mut monitor, 3).await;
    delays.sort_unstable_by_key(|&(_, delay)| delay);
    assert_eq!(delays[0].0, last);
    // Rounded, because each delay varies by a tenth.
    let turns = delays.iter().map(|&(_, delay)| {
        let head_start = delay.saturating_sub(RECONNECT) + HEAD_START / 2;
        head_start.as_millis() / HEAD_START.as_millis()
    });
    assert_eq!(turns.collect::<Vec<_>>(), [0, 2, 4], "{delays:?}");
}

/// The first `count` redials that a monitor reports.
async fn first_delays(monitor: &mut MonitorStream, count: usize) -> Vec<(Endpoint, Duration)> {
    let mut delays = Vec::new();
    while delays.len() < count {
        let event = tokio::time::timeout(SERIES_GAP, monitor.recv()).await;
        if let MonitorEvent::ConnectDelayed {
            endpoint, retry_in, ..
        } = event.unwrap().unwrap()
        {
            delays.push((endpoint, retry_in));
        }
    }
    delays
}

/// A refused connection counts as well: the holder of the identity may be the
/// connection that the other socket refuses.
#[tokio::test]
async fn sockets_that_refuse_each_other_leave_a_head_start() {
    let (mut driver, _listener) = dialed_and_accepted().await;
    let endpoint = driver.endpoints.dialers[0].task.endpoint.clone();
    let own = Bytes::from_static(b"self");
    let route_id = driver.endpoints.dialers[0].route_id;
    assert_eq!(
        driver.redial_head_start(route_id, &endpoint, &own),
        Some(Duration::ZERO)
    );

    for claimant in [ACCEPTED, ACCEPTED + 1, ACCEPTED + 2] {
        driver
            .contest_identity(&IDENTITY, DIALED, claimant, true)
            .await;
        assert_eq!(waiting(&driver), [None], "the connection is still there");
        let head_start = driver.redial_head_start(route_id, &endpoint, &own);
        assert_eq!(head_start, Some(HEAD_START), "one round per connection");
    }
}

/// A refused route dials on: another peer may answer at its endpoint by then.
/// But a socket that dials as well might take its next connection.
#[tokio::test]
async fn a_refused_route_dials_on_unless_the_other_socket_dials() {
    for (mutual, waits_for) in [(false, None), (true, Some(SECOND))] {
        let (mut driver, _first) = dialed_and_accepted().await;
        driver.peers.remove(&DIALED);
        driver.endpoints.dialers[0].contested = Some(ContestedIdentity {
            refused: true,
            ..contested(1, mutual)
        });

        let _second = dial_peer(&mut driver, SECOND).await;
        driver.hand_identity_over(SECOND, &IDENTITY, None).await;
        assert_eq!(waiting(&driver), [waits_for, None]);
        // So the first route leaves the second one a head start.
        assert!(driver.endpoints.dialers[1].contested.is_some());
    }
}

#[tokio::test]
async fn a_route_back_to_its_own_socket_stops_dialing() {
    let (mut driver, _listener) = dialed_and_accepted().await;
    let mut monitor = driver.link.monitor.subscribe();
    let dialer = &mut driver.endpoints.dialers[0];
    let (route_id, endpoint) = (dialer.route_id, dialer.task.endpoint.clone());
    dialer.contested = Some(contested(MAX_HEAD_START_DOUBLINGS + 1, true));

    let other = Bytes::from_static(b"self");
    let mut dials = |own| driver.redial_head_start(route_id, &endpoint, own).is_some();
    assert!(dials(&other), "another peer");
    assert!(monitor.try_recv().is_err());
    assert!(!dials(&IDENTITY));
    let stopped = monitor.try_recv();
    assert!(matches!(stopped, Ok(MonitorEvent::ConnectStopped { .. })));

    // It may be another socket with the same identity.
    let earlier = contested(MAX_HEAD_START_DOUBLINGS, true);
    driver.endpoints.dialers[0].contested = Some(earlier);
    assert!(
        driver
            .redial_head_start(route_id, &endpoint, &IDENTITY)
            .is_some()
    );
}

/// Accept inproc connections of two peers with `IDENTITY`. Their relay tasks
/// have not run yet. Also returns the connections' other ends.
async fn accept_two_inproc(driver: &mut SocketDriver) -> Vec<crate::transport::InprocConn> {
    use crate::transport::inproc::{ConnectSettle, RecvConfig, bind, connect};

    let registry = driver.resources.inproc_registry.clone();
    let snapshot = omq_proto::inproc::InprocPeerSnapshot {
        socket_type: SocketType::Router,
        identity: IDENTITY,
    };
    let recv = RecvConfig {
        direct: false,
        send_hwm: 1,
        recv_hwm: 1,
        conflate: false,
    };
    let name = "in-order";
    let mut listener = bind(registry.clone(), name, snapshot.clone(), recv).unwrap();

    let mut clients = Vec::new();
    for _ in 0..2 {
        let client = connect(
            &registry,
            name,
            snapshot.clone(),
            recv,
            ConnectSettle::default(),
        );
        let (client, accepted) = tokio::join!(client, listener.accept());
        clients.push(client.unwrap());
        let conn = AnyConn::Inproc {
            conn: accepted.unwrap(),
            peer_ident: crate::transport::PeerIdent::Inproc(name.into()),
        };
        let accepted = InternalEvent::Accepted {
            conn: Box::new(conn),
            endpoint: listener.local_endpoint().clone(),
            options: Arc::new(options("self")),
        };
        driver.handle_internal_event(accepted).await;
    }
    clients
}

/// The relay tasks run on different threads. An older connection that reports
/// its handshake last must not take the identity back.
#[tokio::test]
async fn inproc_connections_take_an_identity_in_the_order_they_came() {
    let (mut driver, _receive) = fixture_for(SocketType::Router);
    let mut monitor = driver.link.monitor.subscribe();
    let _clients = accept_two_inproc(&mut driver).await;
    let mut peers: Vec<_> = driver.peers.keys().copied().collect();
    peers.sort_unstable();
    let [older, newer] = peers[..] else {
        panic!("{peers:?}");
    };

    for reports in [newer, older] {
        let peer_properties = omq_proto::proto::command::PeerProperties::default()
            .with_socket_type(SocketType::Router)
            .with_identity(IDENTITY);
        let handshake = omq_proto::proto::Event::HandshakeSucceeded {
            peer_minor: 1,
            peer_properties: Arc::new(peer_properties),
        };
        let handshake = crate::engine::PeerEvent::Event(handshake);
        driver.handle_peer_control(reports, handshake).await;
        assert_eq!(driver.peers.keys().collect::<Vec<_>>(), [&newer]);
        assert!(driver.peers[&newer].handshake.ready);
    }

    let mut ready = Vec::new();
    while let Ok(event) = monitor.try_recv() {
        if let MonitorEvent::HandshakeSucceeded { peer, .. } = event {
            ready.push(peer.connection_id);
        }
    }
    assert_eq!(ready, [older, newer]);
}

fn contested(rounds: u32, mutual: bool) -> ContestedIdentity {
    ContestedIdentity {
        mutual,
        rounds,
        ..ContestedIdentity::new(&IDENTITY)
    }
}

#[test]
fn a_redial_leaves_those_ahead_of_it_a_growing_head_start() {
    let millis = |own: &'static str, contested: ContestedIdentity, ahead| {
        let own = Bytes::from_static(own.as_bytes());
        contested.head_start(&own, ahead).as_millis()
    };
    for (rounds, unit) in [
        (0, 100),
        (1, 100),
        (2, 200),
        (3, 400),
        (7, 6400),
        (99, 6400),
    ] {
        for ahead in 0..3 {
            // Only this socket dials: its routes go one by one.
            for own in ["a", "peer", "z"] {
                assert_eq!(
                    millis(own, contested(rounds, false), ahead),
                    unit * u128::from(ahead)
                );
            }
            // Both do: they take turns, the smaller identity first.
            let turn = u128::from(ahead) * 2;
            assert_eq!(millis("a", contested(rounds, true), ahead), unit * turn);
            assert_eq!(
                millis("z", contested(rounds, true), ahead),
                unit * (turn + 1)
            );
        }
    }
}

/// Only chance can separate the dials of two sockets with one identity.
#[test]
fn equal_identities_take_the_first_turn_by_chance() {
    let mut first = 0;
    for _ in 0..200 {
        let head_start = contested(1, true).head_start(&IDENTITY, 0);
        assert!([Duration::ZERO, HEAD_START].contains(&head_start));
        first += u32::from(head_start.is_zero());
    }
    assert!((1..200).contains(&first));
}

#[test]
fn contested_connections_count_as_a_series_until_a_pause() {
    let own = Bytes::from_static(b"z");
    let mut contested = contested(0, true);
    for (holder, rounds) in [(1, 1), (1, 1), (2, 2), (2, 2), (3, 3)] {
        contested.count_round(holder);
        assert_eq!(contested.rounds, rounds);
    }

    let Some(long_ago) = Instant::now().checked_sub(SERIES_GAP) else {
        return;
    };
    contested.note_direction(false);
    assert!(contested.mutual, "the other socket dialed just now");
    contested.last_round = long_ago;
    assert_eq!(contested.head_start(&own, 0), HEAD_START);
    contested.note_direction(false);
    assert_eq!(contested.head_start(&own, 0), Duration::ZERO);
    contested.count_round(4);
    assert_eq!(contested.rounds, 1);
}
