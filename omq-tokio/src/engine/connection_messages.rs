//! Messages that belong to a connection and not to the application's traffic.

use std::collections::VecDeque;

use omq_proto::{Message, Options, SocketType};

const NOTIFY_CONNECT: i32 = 1;
const NOTIFY_DISCONNECT: i32 = 2;

/// What a socket of libzmq says to a new peer, and what it hears of a new or a
/// lost one.
#[derive(Debug, Default)]
pub(crate) struct ConnectionMessages {
    /// Sent before everything else.
    pub(crate) hello: Option<Message>,
    /// Received before what the peer sends.
    pub(crate) arrival: Option<Message>,
    /// Received behind what the peer sent, once the peer or the transport has
    /// ended the connection.
    pub(crate) farewells: VecDeque<Message>,
}

impl ConnectionMessages {
    /// Those of a connection over a wire that this side `dialed` or accepted.
    pub(crate) fn for_wire(socket_type: SocketType, options: &Options, dialed: bool) -> Self {
        let mut messages = Self::for_any(socket_type, options, dialed);
        // A REP takes the option too, but drops messages without a body.
        if socket_type == SocketType::Router {
            let notify = options.libzmq.router_notify;
            let empty = || Message::single(bytes::Bytes::new());
            if notify & NOTIFY_CONNECT != 0 {
                messages.arrival = Some(empty());
            }
            if notify & NOTIFY_DISCONNECT != 0 {
                messages.farewells.push_front(empty());
            }
        }

        messages
    }

    /// Those of an inproc connection. It cannot fail, so the side that dialed
    /// hears nothing of its end. A REQ says hello here, although not on a wire.
    pub(crate) fn for_inproc(socket_type: SocketType, options: &Options, dialed: bool) -> Self {
        let mut messages = Self::for_any(socket_type, options, dialed);
        if dialed {
            messages.farewells.clear();
        }
        if socket_type == SocketType::Req {
            let hello = options.libzmq.hello_message.clone();
            messages.hello = hello.map(Message::single);
        }

        messages
    }

    fn for_any(socket_type: SocketType, options: &Options, dialed: bool) -> Self {
        use SocketType::{Client, Dealer, Peer, Rep, Router, Server};

        let options = &options.libzmq;
        let says_hello = matches!(socket_type, Dealer | Router | Rep | Client | Server | Peer);
        let farewell = match socket_type {
            Dealer | Client | Peer if dialed => &options.hiccup_message,
            Router | Server | Peer if !dialed => &options.disconnect_message,
            _ => &None,
        };

        let hello = options.hello_message.as_ref().filter(|_| says_hello);
        Self {
            hello: hello.cloned().map(Message::single),
            arrival: None,
            farewells: farewell.clone().map(Message::single).into_iter().collect(),
        }
    }
}
