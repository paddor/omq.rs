//! What libzmq refuses in `zmq_setsockopt`: read-only options, options of
//! other socket types, and values of the wrong size or out of range.

#[allow(
    clippy::wildcard_imports,
    reason = "option code table; the lint skips test builds"
)]
use super::codes::*;
use super::raw::OptIn;
use omq_tokio::SocketType;
use std::ffi::c_int;
use std::ops::RangeInclusive;

/// Fail with `EINVAL` where libzmq does. OMQ's own options pass; their setters
/// check them.
pub(super) fn check(socket_type: SocketType, option: c_int, optval: OptIn) -> Result<(), c_int> {
    let valid = !READ_ONLY.contains(&option)
        && is_for(socket_type, option)
        && match option {
            ZMQ_AFFINITY | ZMQ_MAXMSGSIZE => optval.len == size_of::<i64>(),
            // A program must not believe that its connections use a proxy.
            ZMQ_SOCKS_PROXY => optval.len == 0,
            _ => match values(option) {
                Some(values) => optval.len == size_of::<c_int>() && values.contains(&optval.i32()?),
                None => true,
            },
        };

    if valid { Ok(()) } else { Err(libc::EINVAL) }
}

/// Whether sockets of this type have `option`.
fn is_for(socket_type: SocketType, option: c_int) -> bool {
    use SocketType::{Dealer, Peer, Pub, Radio, Rep, Req, Router, Stream, Sub, XPub, XSub};

    let types: &[SocketType] = match option {
        // A PEER of OMQ routes as a ROUTER does.
        ZMQ_ROUTER_MANDATORY | ZMQ_ROUTER_HANDOVER => &[Router, Rep, Peer],
        ZMQ_ROUTER_RAW | ZMQ_ROUTER_NOTIFY => &[Router, Rep],
        ZMQ_CONNECT_ROUTING_ID => &[Router, Rep, Stream],
        ZMQ_PROBE_ROUTER => &[Router, Rep, Dealer, Req],
        ZMQ_REQ_CORRELATE | ZMQ_REQ_RELAXED => &[Req],
        // XSUB is an extension of OMQ. In libzmq it has only messages for it. A
        // publisher needs its manual mode, which the setter looks for.
        ZMQ_SUBSCRIBE | ZMQ_UNSUBSCRIBE => &[Sub, XSub, Pub, XPub],
        ZMQ_XPUB_VERBOSE
        | ZMQ_XPUB_VERBOSER
        | ZMQ_XPUB_MANUAL
        | ZMQ_XPUB_MANUAL_LAST_VALUE
        | ZMQ_XPUB_WELCOME_MSG => &[Pub, XPub],
        ZMQ_XPUB_NODROP => &[Pub, XPub, Radio],
        ZMQ_ONLY_FIRST_SUBSCRIBE => &[Pub, XPub, XSub],
        ZMQ_XSUB_VERBOSE_UNSUBSCRIBE => &[XSub],
        ZMQ_STREAM_NOTIFY => &[Stream],
        // The first is an option of the context. libzmq without GSSAPI refuses
        // the others, too: a program that asks for this security must not run
        // without any. OMQ sends no metadata of an application.
        ZMQ_BLOCKY
        | ZMQ_METADATA
        | ZMQ_GSSAPI_SERVER
        | ZMQ_GSSAPI_PRINCIPAL
        | ZMQ_GSSAPI_SERVICE_PRINCIPAL
        | ZMQ_GSSAPI_PLAINTEXT
        | ZMQ_GSSAPI_PRINCIPAL_NAMETYPE
        | ZMQ_GSSAPI_SERVICE_PRINCIPAL_NAMETYPE => &[],
        _ => return true,
    };

    types.contains(&socket_type)
}

/// The values of an option of libzmq that takes an `int`.
fn values(option: c_int) -> Option<RangeInclusive<c_int>> {
    const MAX: c_int = c_int::MAX;

    Some(match option {
        ZMQ_RECONNECT_STOP
        | ZMQ_INVERT_MATCHING
        | ZMQ_ZAP_ENFORCE_DOMAIN
        | ZMQ_LOOPBACK_FASTPATH
        | ZMQ_MULTICAST_LOOP
        | ZMQ_XSUB_VERBOSE_UNSUBSCRIBE
        | ZMQ_BUSY_POLL => c_int::MIN..=MAX,
        ZMQ_IPV4ONLY | ZMQ_IPV6 | ZMQ_IMMEDIATE | ZMQ_PLAIN_SERVER | ZMQ_CURVE_SERVER
        | ZMQ_CONFLATE | ZMQ_STREAM_NOTIFY | ZMQ_WSS_TRUST_SYSTEM => 0..=1,
        ZMQ_TCP_KEEPALIVE => -1..=1,
        // -1 is no limit, or the default of the system.
        ZMQ_LINGER
        | ZMQ_RCVTIMEO
        | ZMQ_SNDTIMEO
        | ZMQ_SNDBUF
        | ZMQ_RCVBUF
        | ZMQ_RECONNECT_IVL
        | ZMQ_TCP_KEEPALIVE_CNT
        | ZMQ_TCP_KEEPALIVE_IDLE
        | ZMQ_TCP_KEEPALIVE_INTVL
        | ZMQ_USE_FD => -1..=MAX,
        ZMQ_RATE
        | ZMQ_MULTICAST_HOPS
        | ZMQ_MULTICAST_MAXTPDU
        | ZMQ_IN_BATCH_SIZE
        | ZMQ_OUT_BATCH_SIZE => 1..=MAX,
        // Milliseconds that fit in 16 bits of tenths of a second.
        ZMQ_HEARTBEAT_TTL => -99..=6_553_599,
        ZMQ_SNDHWM
        | ZMQ_RCVHWM
        | ZMQ_RECOVERY_IVL
        | ZMQ_TOS
        | ZMQ_PRIORITY
        | ZMQ_CONNECT_TIMEOUT
        | ZMQ_TCP_MAXRT
        | ZMQ_RECONNECT_IVL_MAX
        | ZMQ_BACKLOG
        | ZMQ_HANDSHAKE_IVL
        | ZMQ_HEARTBEAT_IVL
        | ZMQ_HEARTBEAT_TIMEOUT
        | ZMQ_ROUTER_MANDATORY
        | ZMQ_ROUTER_HANDOVER
        | ZMQ_PROBE_ROUTER
        | ZMQ_REQ_CORRELATE
        | ZMQ_REQ_RELAXED
        | ZMQ_XPUB_VERBOSE
        | ZMQ_XPUB_VERBOSER
        | ZMQ_XPUB_NODROP
        | ZMQ_XPUB_MANUAL
        | ZMQ_XPUB_MANUAL_LAST_VALUE
        | ZMQ_ONLY_FIRST_SUBSCRIBE => 0..=MAX,
        ZMQ_ROUTER_NOTIFY => 0..=3,
        // OMQ has raw connections only on STREAM.
        ZMQ_ROUTER_RAW => 0..=0,
        _ => return None,
    })
}
