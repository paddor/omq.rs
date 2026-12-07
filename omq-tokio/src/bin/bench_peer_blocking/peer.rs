//! PEER fan-out: one bound PEER sends round-robin to N connected PEERs.

use super::fanin::measure_multi_recv;
use super::{
    bench_options_client, bench_options_server, report_bound_port, wait_for_start_barrier,
    wait_for_warmup_barrier,
};
use crate::bench_common::warmup_duration;
use crate::json_payload::bench_payload;
use bytes::Bytes;
use omq_tokio::{Endpoint, Error, Message, Options, SocketType, TrySendError, blocking};
use std::time::{Duration, Instant};

const BINDER: &[u8] = b"bench-peer-binder";
const HELLO: &[u8] = b"hello";

/// Binds, learns each receiver identity from its hello, then sends to the
/// receivers in turn until one leaves.
#[allow(clippy::needless_pass_by_value)]
pub(super) fn run_peer_fanout(ctx: &omq_tokio::Context, ep: Endpoint, size: usize, peers: usize) {
    assert!(peers > 0, "PEER fan-out needs at least one receiver");
    let peer = ctx.blocking_socket(
        SocketType::Peer,
        peer_options(bench_options_server(size), Bytes::from_static(BINDER)),
    );
    let bound = peer.bind(ep).expect("peer bind");
    report_bound_port(ctx, &bound);

    // One prebuilt message per route: clones share the identity and body.
    let body = Message::single(bench_payload(size));
    let routes: Vec<Message> = collect_hellos(&peer, peers)
        .into_iter()
        .map(|identity| Message::with_prefix(identity, body.clone()))
        .collect();

    wait_for_warmup_barrier();
    let warmup_deadline = Instant::now() + warmup_duration();

    for route in routes.iter().cycle() {
        if Instant::now() >= warmup_deadline || !send_routed(&peer, route.clone()) {
            break;
        }

        std::thread::sleep(Duration::from_millis(1));
    }

    wait_for_start_barrier();
    for route in routes.iter().cycle() {
        if !send_routed(&peer, route.clone()) {
            break;
        }
    }

    // A receiver left. Stay idle until the runner kills this process.
    loop {
        std::thread::park();
    }
}

/// Connects `socket_count` PEERs, each with its own identity, says hello to
/// the binder from each, then measures like `multi-pull`.
#[allow(clippy::needless_pass_by_value)]
pub(super) fn run_multi_peer(
    ctx: &omq_tokio::Context,
    ep: Endpoint,
    size: usize,
    duration: Duration,
    socket_count: usize,
) {
    let pid = std::process::id();
    let sockets: Vec<blocking::Socket> = (0..socket_count)
        .map(|index| {
            let identity = Bytes::from(format!("peer-{pid:07}-{index:03}"));
            let s = ctx.blocking_socket(
                SocketType::Peer,
                peer_options(bench_options_client(size), identity),
            );
            s.connect(ep.clone()).expect("peer connect");
            s
        })
        .collect();

    for s in &sockets {
        s.wait_connected(1, Duration::from_secs(10))
            .expect("PEER binder connected");
        s.send(Message::multipart([BINDER, HELLO]))
            .expect("PEER hello");
    }

    measure_multi_recv(sockets, size, duration, "multi-peer");
}

/// Mandatory routing: full routes block the sender instead of dropping.
fn peer_options(options: Options, identity: Bytes) -> Options {
    options.identity(identity).router_mandatory(true)
}

/// Identities of the first `count` receivers to say hello.
fn collect_hellos(peer: &blocking::Socket, count: usize) -> Vec<Bytes> {
    let mut identities = Vec::with_capacity(count);

    while identities.len() < count {
        let hello = peer
            .recv_timeout(Duration::from_secs(20))
            .expect("PEER hello");
        assert_eq!(hello.part_slice(1), Some(HELLO), "unexpected PEER hello");
        let identity = hello.part_slice(0).expect("PEER hello identity");
        identities.push(Bytes::copy_from_slice(identity));
    }

    identities
}

/// Sends one routed message, waiting while its route is full. Returns
/// `false` once the route is gone.
fn send_routed(peer: &blocking::Socket, msg: Message) -> bool {
    let result = match peer.try_send(msg) {
        Ok(()) => return true,
        Err(TrySendError::Full(msg)) => peer.send(msg),
        Err(TrySendError::Closed) => Err(Error::Closed),
        Err(TrySendError::Error(error)) => Err(error),
    };

    match result {
        Ok(()) => true,
        Err(Error::Unroutable) => false,
        Err(error) => panic!("PEER send failed: {error}"),
    }
}
