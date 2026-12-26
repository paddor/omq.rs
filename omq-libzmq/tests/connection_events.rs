//! Messages that a socket sends or receives when a connection starts or ends.

mod helpers;
mod sockets;

use std::ffi::c_void;

use helpers::{get_int_opt, set_bytes_opt, set_int_opt};
use sockets::{Sockets, bind, connect, disconnect, recv, send};

const ZMQ_DEALER: i32 = 5;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_SERVER: i32 = 12;
const ZMQ_CLIENT: i32 = 13;
const ZMQ_ROUTING_ID: i32 = 5;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_ROUTER_NOTIFY: i32 = 97;
const ZMQ_HELLO_MSG: i32 = 110;
const ZMQ_DISCONNECT_MSG: i32 = 111;
const ZMQ_HICCUP_MSG: i32 = 114;

const TCP: &str = "tcp://127.0.0.1:0";
const INPROC: &str = "inproc://events";

/// A socket with one message set.
fn open_with(sockets: &mut Sockets, socket_type: i32, option: i32, value: &str) -> *mut c_void {
    let sock = sockets.open(socket_type);
    set_bytes_opt(sock, option, value.as_bytes()).unwrap();
    sock
}

#[test]
fn both_sides_say_hello_first() {
    for (transport, bind_first) in [(TCP, true), (INPROC, true), (INPROC, false)] {
        let mut sockets = Sockets::new();
        let router = open_with(&mut sockets, ZMQ_ROUTER, ZMQ_HELLO_MSG, "from router");
        let dealer = open_with(&mut sockets, ZMQ_DEALER, ZMQ_HELLO_MSG, "from dealer");
        set_bytes_opt(dealer, ZMQ_ROUTING_ID, b"id").unwrap();

        if bind_first {
            connect(dealer, &bind(router, transport));
            send(dealer, &["data"]);
        } else {
            connect(dealer, transport);
            send(dealer, &["data"]);
            bind(router, transport);
        }

        assert_eq!(recv(router).unwrap(), ["id", "from dealer"]);
        assert_eq!(recv(router).unwrap(), ["id", "data"]);
        send(router, &["id", "reply"]);
        assert_eq!(recv(dealer).unwrap(), ["from router"]);
        assert_eq!(recv(dealer).unwrap(), ["reply"]);
    }
}

#[test]
fn a_later_message_is_for_later_endpoints() {
    let mut sockets = Sockets::new();
    let router = open_with(&mut sockets, ZMQ_ROUTER, ZMQ_HELLO_MSG, "one");
    let first = bind(router, TCP);
    set_bytes_opt(router, ZMQ_HELLO_MSG, b"two").unwrap();
    let second = bind(router, TCP);
    set_bytes_opt(router, ZMQ_HELLO_MSG, b"").unwrap();

    for (endpoint, hello) in [(first, "one"), (second, "two")] {
        let dealer = sockets.open(ZMQ_DEALER);
        connect(dealer, &endpoint);
        assert_eq!(recv(dealer).unwrap(), [hello]);
    }
    // As in libzmq, nobody can read it back.
    assert_eq!(get_int_opt(router, ZMQ_HELLO_MSG), Err(libc::EINVAL));
}

#[test]
fn a_lost_peer_leaves_a_message_behind_its_own() {
    for transport in [TCP, INPROC] {
        for (server, client) in [(ZMQ_ROUTER, ZMQ_DEALER), (ZMQ_SERVER, ZMQ_CLIENT)] {
            for closes in [true, false] {
                let mut sockets = Sockets::new();
                let server = open_with(&mut sockets, server, ZMQ_DISCONNECT_MSG, "gone");
                // The message has to wait for space.
                set_int_opt(server, ZMQ_RCVHWM, 1);
                let endpoint = bind(server, transport);
                let client = open_with(&mut sockets, client, ZMQ_HICCUP_MSG, "no hiccup");
                connect(client, &endpoint);
                send(client, &["1"]);
                assert_eq!(recv(server).unwrap().last().unwrap(), "1");

                for message in ["2", "3", "4", "5"] {
                    send(client, &[message]);
                }
                if closes {
                    sockets.close(client);
                    for message in ["2", "3", "4", "5"] {
                        assert_eq!(recv(server).unwrap().last().unwrap(), message);
                    }
                } else {
                    for message in ["2", "3", "4", "5"] {
                        assert_eq!(recv(server).unwrap().last().unwrap(), message);
                    }
                    disconnect(client, &endpoint);
                }
                assert_eq!(recv(server).unwrap().last().unwrap(), "gone");
            }
        }
    }
}

#[test]
fn a_lost_connection_is_a_hiccup() {
    for (server, client) in [(ZMQ_ROUTER, ZMQ_DEALER), (ZMQ_SERVER, ZMQ_CLIENT)] {
        let mut sockets = Sockets::new();
        let first = open_with(&mut sockets, server, ZMQ_HELLO_MSG, "hello");
        let second = open_with(&mut sockets, server, ZMQ_HELLO_MSG, "hello again");
        let client = open_with(&mut sockets, client, ZMQ_HICCUP_MSG, "hiccup");

        connect(client, &bind(first, TCP));
        assert_eq!(recv(client).unwrap(), ["hello"]);
        sockets.close(first);
        assert_eq!(recv(client).unwrap(), ["hiccup"]);

        // One that the program ends itself is none.
        let endpoint = bind(second, TCP);
        connect(client, &endpoint);
        assert_eq!(recv(client).unwrap(), ["hello again"]);
        disconnect(client, &endpoint);
        connect(client, &endpoint);
        assert_eq!(recv(client).unwrap(), ["hello again"]);
    }
}

#[test]
fn a_router_hears_of_new_and_lost_peers() {
    const WS: &str = "ws://127.0.0.1:0";

    for (transport, notify) in [(TCP, 3), (WS, 3), (TCP, 1), (TCP, 2), (INPROC, 3)] {
        // The peer of a connection that the router dials, and one that it accepts.
        for dials in [false, true] {
            let mut sockets = Sockets::new();
            let router = sockets.open(ZMQ_ROUTER);
            assert_eq!(get_int_opt(router, ZMQ_ROUTER_NOTIFY), Ok(0));
            set_int_opt(router, ZMQ_ROUTER_NOTIFY, notify);
            assert_eq!(get_int_opt(router, ZMQ_ROUTER_NOTIFY), Ok(notify));
            let dealer = open_with(&mut sockets, ZMQ_DEALER, ZMQ_HELLO_MSG, "hello");
            set_bytes_opt(dealer, ZMQ_ROUTING_ID, b"id").unwrap();
            if dials {
                connect(router, &bind(dealer, transport));
            } else {
                connect(dealer, &bind(router, transport));
            }

            // Inproc connections are not reported, as in libzmq.
            let wire = transport != INPROC;
            if wire && notify & 1 != 0 {
                assert_eq!(recv(router).unwrap(), ["id", ""], "{transport} {dials}");
            }
            assert_eq!(recv(router).unwrap(), ["id", "hello"]);
            send(router, &["id", "hi"]);
            assert_eq!(recv(dealer).unwrap(), ["hi"]);
            send(dealer, &["bye"]);
            sockets.close(dealer);
            assert_eq!(recv(router).unwrap(), ["id", "bye"]);
            if wire && notify & 2 != 0 {
                assert_eq!(recv(router).unwrap(), ["id", ""], "{transport} {dials}");
            }

            set_int_opt(router, ZMQ_RCVTIMEO, 20);
            assert_eq!(recv(router), Err(libc::EAGAIN), "{transport} {dials}");
        }
    }
}

#[test]
fn a_router_hears_of_a_loss_in_front_of_the_disconnect_message() {
    let mut sockets = Sockets::new();
    let router = open_with(&mut sockets, ZMQ_ROUTER, ZMQ_DISCONNECT_MSG, "gone");
    set_int_opt(router, ZMQ_ROUTER_NOTIFY, 2);
    // Each message has to wait for space.
    set_int_opt(router, ZMQ_RCVHWM, 1);
    let dealer = sockets.open(ZMQ_DEALER);
    set_bytes_opt(dealer, ZMQ_ROUTING_ID, b"id").unwrap();
    connect(dealer, &bind(router, TCP));
    for message in ["1", "2", "3"] {
        send(dealer, &[message]);
    }
    sockets.close(dealer);

    for message in ["1", "2", "3", "", "gone"] {
        assert_eq!(recv(router).unwrap(), ["id", message]);
    }
}

#[test]
fn a_router_hears_nothing_of_a_failed_handshake() {
    use std::io::{Read, Write};

    let mut sockets = Sockets::new();
    let router = sockets.open(ZMQ_ROUTER);
    set_int_opt(router, ZMQ_ROUTER_NOTIFY, 3);
    set_int_opt(router, ZMQ_RCVTIMEO, 20);
    let endpoint = bind(router, TCP);
    let mut stream = std::net::TcpStream::connect(&endpoint["tcp://".len()..]).unwrap();
    stream.write_all(b"not a handshake").unwrap();
    // The router closes the connection.
    _ = stream.read_to_end(&mut Vec::new());

    assert_eq!(recv(router), Err(libc::EAGAIN));
}
