//! Options of ROUTER and STREAM for the routing IDs of their peers.

mod helpers;
mod sockets;

use helpers::{set_bytes_opt, set_int_opt};
use sockets::{Sockets, bind, connect, disconnect, recv, recv_bytes, send, try_connect};

const ZMQ_DEALER: i32 = 5;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_STREAM: i32 = 11;
const ZMQ_ROUTING_ID: i32 = 5;
const ZMQ_ROUTER_MANDATORY: i32 = 33;
const ZMQ_PROBE_ROUTER: i32 = 51;
const ZMQ_CONNECT_ROUTING_ID: i32 = 61;
const ZMQ_RECONNECT_IVL: i32 = 18;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_STREAM_NOTIFY: i32 = 73;
const ZMQ_EVENT_HANDSHAKE_FAILED: i32 = 0x0800 | 0x2000 | 0x4000;

#[test]
fn a_router_names_the_peer_of_its_next_connect() {
    for (transport, probe) in [
        ("tcp://127.0.0.1:0", 0),
        ("ws://127.0.0.1:0", 0),
        ("inproc://named", 0),
        ("tcp://127.0.0.1:0", 1),
        ("inproc://named", 1),
    ] {
        let mut sockets = Sockets::new();
        let bound = sockets.open(ZMQ_ROUTER);
        set_bytes_opt(bound, ZMQ_ROUTING_ID, b"bound").unwrap();
        let endpoint = bind(bound, transport);
        let router = sockets.open(ZMQ_ROUTER);
        set_bytes_opt(router, ZMQ_ROUTING_ID, b"router").unwrap();
        set_int_opt(router, ZMQ_ROUTER_MANDATORY, 1);
        set_int_opt(router, ZMQ_PROBE_ROUTER, probe);

        // Its peer has the name at once, before the connection is up.
        set_bytes_opt(router, ZMQ_CONNECT_ROUTING_ID, b"chosen").unwrap();
        connect(router, &endpoint);
        send(router, &["chosen", "1"]);
        send(router, &["chosen", "2"]);
        if probe == 1 {
            assert_eq!(recv(bound).unwrap(), ["router", ""], "{transport}");
        }
        for body in ["1", "2"] {
            assert_eq!(recv(bound).unwrap(), ["router", body], "{transport}");
        }
        send(bound, &["router", "ok"]);
        assert_eq!(recv(router).unwrap(), ["chosen", "ok"], "{transport}");

        // Only this connect has used it.
        let other = sockets.open(ZMQ_DEALER);
        set_bytes_opt(other, ZMQ_ROUTING_ID, b"other").unwrap();
        let endpoint = bind(other, transport.replace("named", "other").as_str());
        connect(router, &endpoint);
        send(other, &["hi"]);
        assert_eq!(recv(router).unwrap(), ["other", "hi"], "{transport}");
    }
}

#[test]
fn a_chosen_name_and_its_messages_outlive_the_connection() {
    const ZMQ_EVENT_DISCONNECTED: i32 = 0x0200;

    let mut sockets = Sockets::new();
    let first = sockets.open(ZMQ_DEALER);
    let endpoint = bind(first, "tcp://127.0.0.1:0");
    let router = sockets.open(ZMQ_ROUTER);
    let monitor = sockets.monitor(router, ZMQ_EVENT_DISCONNECTED);
    set_int_opt(router, ZMQ_ROUTER_MANDATORY, 1);
    set_int_opt(router, ZMQ_RECONNECT_IVL, 10);
    set_bytes_opt(router, ZMQ_CONNECT_ROUTING_ID, b"chosen").unwrap();
    connect(router, &endpoint);
    send(router, &["chosen", "1"]);
    assert_eq!(recv(first).unwrap(), ["1"]);
    send(first, &["not received yet"]);
    sockets.close(first);
    recv(monitor).unwrap();

    send(router, &["chosen", "2"]);
    send(router, &["chosen", "3"]);
    let next = sockets.open(ZMQ_DEALER);
    bind(next, &endpoint);
    assert_eq!(recv(next).unwrap(), ["2"]);
    assert_eq!(recv(next).unwrap(), ["3"]);
    send(next, &["ok"]);
    assert_eq!(recv(router).unwrap(), ["chosen", "not received yet"]);
    assert_eq!(recv(router).unwrap(), ["chosen", "ok"]);
}

#[test]
fn a_chosen_name_belongs_to_one_peer() {
    let mut sockets = Sockets::new();
    let router = sockets.open(ZMQ_ROUTER);
    let endpoint = bind(router, "tcp://127.0.0.1:0");
    let bound = sockets.open(ZMQ_DEALER);
    let bound_endpoint = bind(bound, "tcp://127.0.0.1:0");

    // Nobody listens there. The name is taken all the same.
    set_bytes_opt(router, ZMQ_CONNECT_ROUTING_ID, b"chosen").unwrap();
    connect(router, "ipc://@omq-nobody-is-here");
    set_bytes_opt(router, ZMQ_CONNECT_ROUTING_ID, b"chosen").unwrap();
    assert_eq!(try_connect(router, &bound_endpoint), Err(libc::EINVAL));
    // The failed connect has not used the option.
    assert_eq!(try_connect(router, &bound_endpoint), Err(libc::EINVAL));

    // A peer that declares the name stays outside, as any with a used one.
    let events = sockets.monitor(router, ZMQ_EVENT_HANDSHAKE_FAILED);
    let dealer = sockets.open(ZMQ_DEALER);
    set_bytes_opt(dealer, ZMQ_ROUTING_ID, b"chosen").unwrap();
    connect(dealer, &endpoint);
    recv(events).unwrap();

    disconnect(router, "ipc://@omq-nobody-is-here");
    connect(router, &bound_endpoint);
    send(router, &["chosen", "hi"]);
    assert_eq!(recv(bound).unwrap(), ["hi"]);
}

#[test]
fn a_stream_names_the_peer_of_its_next_connect() {
    let mut sockets = Sockets::new();
    let bound = sockets.open(ZMQ_STREAM);
    let endpoint = bind(bound, "tcp://127.0.0.1:0");
    let stream = sockets.open(ZMQ_STREAM);
    set_bytes_opt(stream, ZMQ_CONNECT_ROUTING_ID, b"chosen").unwrap();
    connect(stream, &endpoint);
    send(stream, &["chosen", "hi"]);

    assert_eq!(recv(stream).unwrap(), ["chosen", ""]);
    let connected = recv_bytes(bound);
    assert_eq!(connected[1], b"");
    assert_eq!(recv_bytes(bound), [connected[0].clone(), b"hi".to_vec()]);
}

#[test]
fn only_sockets_with_named_peers_take_a_name() {
    let mut sockets = Sockets::new();
    for socket_type in [ZMQ_ROUTER, ZMQ_STREAM] {
        let sock = sockets.open(socket_type);
        assert_eq!(
            set_bytes_opt(sock, ZMQ_CONNECT_ROUTING_ID, b""),
            Err(libc::EINVAL)
        );
        assert_eq!(set_bytes_opt(sock, ZMQ_CONNECT_ROUTING_ID, b"a"), Ok(()));
    }
    let dealer = sockets.open(ZMQ_DEALER);
    let refused = set_bytes_opt(dealer, ZMQ_CONNECT_ROUTING_ID, b"a");
    assert_eq!(refused, Err(libc::EINVAL));
}

#[test]
fn a_quiet_stream_receives_only_data() {
    const ZMQ_EVENT_DISCONNECTED: i32 = 0x0200;

    let mut sockets = Sockets::new();
    let bound = sockets.open(ZMQ_STREAM);
    set_int_opt(bound, ZMQ_STREAM_NOTIFY, 0);
    let endpoint = bind(bound, "tcp://127.0.0.1:0");
    // For later endpoints only.
    set_int_opt(bound, ZMQ_STREAM_NOTIFY, 1);
    let loud_endpoint = bind(bound, "tcp://127.0.0.1:0");
    let monitor = sockets.monitor(bound, ZMQ_EVENT_DISCONNECTED);

    let stream = sockets.open(ZMQ_STREAM);
    set_int_opt(stream, ZMQ_STREAM_NOTIFY, 0);
    set_bytes_opt(stream, ZMQ_CONNECT_ROUTING_ID, b"chosen").unwrap();
    connect(stream, &endpoint);
    send(stream, &["chosen", "hi"]);
    let received = recv_bytes(bound);
    assert_eq!(received[1], b"hi");
    send(bound, &[&received[0][..], b"ok"]);
    assert_eq!(recv(stream).unwrap(), ["chosen", "ok"]);
    sockets.close(stream);
    recv(monitor).unwrap();

    let loud = sockets.open(ZMQ_STREAM);
    connect(loud, &loud_endpoint);
    let received = recv_bytes(bound);
    assert_eq!(received[1], b"");
    sockets.close(loud);
    assert_eq!(recv_bytes(bound), received);
    set_int_opt(bound, ZMQ_RCVTIMEO, 20);
    assert_eq!(recv(bound), Err(libc::EAGAIN));
}
