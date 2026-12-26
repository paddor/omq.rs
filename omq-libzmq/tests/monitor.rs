//! `zmq_socket_monitor` tests.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CString, c_void};
use std::time::Duration;

use omq_zmq::{
    zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_recv, zmq_socket,
    zmq_socket_get_peer_state, zmq_socket_monitor, zmq_socket_monitor_pipes_stats,
    zmq_socket_monitor_versioned,
};

const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_PAIR: i32 = 0;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RECONNECT_IVL: i32 = 18;

const ZMQ_EVENT_LISTENING: u16 = 0x0008;
const ZMQ_EVENT_ACCEPTED: u16 = 0x0020;

const ZMQ_EVENT_CONNECTED: u16 = 0x0001;

const ZMQ_EVENT_HANDSHAKE_SUCCEEDED: u16 = 0x1000;
const ZMQ_EVENT_ALL: i32 = 0xFFFF;
const ZMQ_CURRENT_EVENT_VERSION: i32 = 1;
const ZMQ_CURRENT_EVENT_VERSION_DRAFT: i32 = 2;
// POSIX defines this code, so `zmq.h` keeps the system value there.
#[cfg(unix)]
const ZMQ_ENOTSUP: i32 = libc::ENOTSUP;
#[cfg(not(unix))]
const ZMQ_ENOTSUP: i32 = 156_384_713;
#[cfg(unix)]
const ZMQ_EPROTONOSUPPORT: i32 = libc::EPROTONOSUPPORT;
#[cfg(not(unix))]
const ZMQ_EPROTONOSUPPORT: i32 = 156_384_714;

fn recv_monitor_event(mon: *mut c_void) -> Option<(u16, String)> {
    let mut header = [0u8; 64];
    let rc = zmq_recv(mon, header.as_mut_ptr().cast(), header.len(), 0);

    if rc < 6 {
        return None;
    }

    let event_id = u16::from_le_bytes([header[0], header[1]]);

    let mut ep_buf = [0u8; 256];
    let rc2 = zmq_recv(mon, ep_buf.as_mut_ptr().cast(), ep_buf.len(), 0);

    let endpoint = if rc2 > 0 {
        String::from_utf8_lossy(&ep_buf[..rc2 as usize]).to_string()
    } else {
        String::new()
    };

    Some((event_id, endpoint))
}

#[test]
fn monitor_versioned_v1_delegates_and_v2_stubs_return_enotsup() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let mon_addr = CString::new("inproc://test-monitor-versioned-v1").unwrap();

    assert_eq!(
        zmq_socket_monitor_versioned(
            pull,
            mon_addr.as_ptr(),
            ZMQ_EVENT_ALL as u64,
            ZMQ_CURRENT_EVENT_VERSION,
            ZMQ_PAIR,
        ),
        0
    );

    let pull2 = zmq_socket(ctx, ZMQ_PULL);
    let mon_addr2 = CString::new("inproc://test-monitor-versioned-v2").unwrap();

    assert_eq!(
        zmq_socket_monitor_versioned(
            pull2,
            mon_addr2.as_ptr(),
            ZMQ_EVENT_ALL as u64,
            ZMQ_CURRENT_EVENT_VERSION_DRAFT,
            ZMQ_PAIR,
        ),
        -1
    );

    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSUP);
    assert_eq!(zmq_socket_monitor_pipes_stats(pull2), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSUP);
    assert_eq!(zmq_socket_get_peer_state(pull2, std::ptr::null(), 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSUP);

    zmq_close(pull2);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn monitor_receives_listening_and_accepted() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let mon_addr = CString::new("inproc://test-monitor").unwrap();
    let rc = zmq_socket_monitor(pull, mon_addr.as_ptr(), ZMQ_EVENT_ALL);
    assert_eq!(
        rc,
        0,
        "monitor setup failed (errno={})",
        omq_zmq::zmq_errno()
    );

    let mon = zmq_socket(ctx, ZMQ_PAIR);
    zmq_connect(mon, mon_addr.as_ptr());
    helpers::set_timeouts(mon, 2000);

    let addr = helpers::bind_random_tcp(pull);

    // Should receive LISTENING event.
    let ev = recv_monitor_event(mon);
    assert!(ev.is_some(), "expected LISTENING event");
    let (id, ep) = ev.unwrap();
    assert_eq!(id, ZMQ_EVENT_LISTENING, "event={id:#06x}");
    assert_eq!(ep, addr.to_str().unwrap());

    // Connect a PUSH socket.
    let push = zmq_socket(ctx, ZMQ_PUSH);
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(100));

    // Should receive ACCEPTED and/or HANDSHAKE_SUCCEEDED.
    let mut got_accepted = false;
    let mut got_handshake = false;

    for _ in 0..5 {
        if let Some((id, _)) = recv_monitor_event(mon) {
            if id == ZMQ_EVENT_ACCEPTED {
                got_accepted = true;
            }

            if id == ZMQ_EVENT_HANDSHAKE_SUCCEEDED {
                got_handshake = true;
            }
        } else {
            break;
        }
    }

    assert!(got_accepted, "expected ACCEPTED event");
    assert!(got_handshake, "expected HANDSHAKE_SUCCEEDED event");

    zmq_close(push);
    zmq_close(mon);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn monitor_event_filter() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);

    // Only subscribe to LISTENING events.
    let mon_addr = CString::new("inproc://test-monitor-filter").unwrap();
    let rc = zmq_socket_monitor(pull, mon_addr.as_ptr(), i32::from(ZMQ_EVENT_LISTENING));
    assert_eq!(rc, 0);

    let mon = zmq_socket(ctx, ZMQ_PAIR);
    zmq_connect(mon, mon_addr.as_ptr());
    helpers::set_timeouts(mon, 1000);

    let addr = helpers::bind_random_tcp(pull);

    // Connect a peer (generates ACCEPTED, but we're not subscribed).
    let push = zmq_socket(ctx, ZMQ_PUSH);
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(100));

    // First event should be LISTENING.
    let ev = recv_monitor_event(mon);
    assert!(ev.is_some());
    assert_eq!(ev.unwrap().0, ZMQ_EVENT_LISTENING);

    // Next recv should timeout (ACCEPTED is filtered out).
    helpers::set_timeouts(mon, 200);
    let mut buf = [0u8; 64];
    let rc = zmq_recv(mon, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert!(rc < 0, "should timeout: only LISTENING subscribed");

    zmq_close(push);
    zmq_close(mon);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// A program joins its monitor thread once `ZMQ_EVENT_MONITOR_STOPPED` came.
#[test]
fn stopped_or_replaced_monitor_reports_its_end_and_nothing_later() {
    const ZMQ_EVENT_CLOSED: u16 = 0x0080;
    const ZMQ_EVENT_MONITOR_STOPPED: u16 = 0x0400;
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let monitor = |addr: &std::ffi::CStr| {
        assert_eq!(zmq_socket_monitor(pull, addr.as_ptr(), ZMQ_EVENT_ALL), 0);
        let mon = zmq_socket(ctx, ZMQ_PAIR);
        assert_eq!(zmq_connect(mon, addr.as_ptr()), 0);
        helpers::set_timeouts(mon, 2000);
        mon
    };
    let next = |mon| recv_monitor_event(mon).map(|(event, _)| event);

    let first = monitor(c"inproc://monitor-first");
    helpers::bind_random_tcp(pull);
    assert_eq!(next(first), Some(ZMQ_EVENT_LISTENING));

    let second = monitor(c"inproc://monitor-second");
    assert_eq!(next(first), Some(ZMQ_EVENT_MONITOR_STOPPED), "replaced");
    helpers::bind_random_tcp(pull);
    assert_eq!(next(second), Some(ZMQ_EVENT_LISTENING));

    assert_eq!(zmq_socket_monitor(pull, std::ptr::null(), 0), 0);
    assert_eq!(next(second), Some(ZMQ_EVENT_MONITOR_STOPPED), "stopped");
    helpers::bind_random_tcp(pull);
    for mon in [first, second] {
        helpers::set_timeouts(mon, 100);
        assert_eq!(next(mon), None, "an event after the end");
    }

    // The address is free again, and closing the socket ends the monitor too.
    zmq_close(first);
    let third = monitor(c"inproc://monitor-first");
    zmq_close(pull);
    let last = std::iter::from_fn(|| next(third)).find(|event| *event != ZMQ_EVENT_CLOSED);
    assert_eq!(last, Some(ZMQ_EVENT_MONITOR_STOPPED), "closed");
    zmq_close(second);
    zmq_close(third);
    zmq_ctx_term(ctx);
}

/// The options that follow still apply, and closing a socket that was never
/// bound or connected ends its monitor too.
#[test]
fn an_early_monitor_fixes_no_options() {
    const ZMQ_PLAIN_USERNAME: i32 = 45;
    let ctx = zmq_ctx_new();
    for connects in [false, true] {
        let push = zmq_socket(ctx, ZMQ_PUSH);
        let addr = c"inproc://monitor-early".as_ptr();
        assert_eq!(zmq_socket_monitor(push, addr, ZMQ_EVENT_ALL), 0);
        let mon = zmq_socket(ctx, ZMQ_PAIR);
        assert_eq!(zmq_connect(mon, addr), 0);
        // Windows takes 2 seconds to find out that a port refuses.
        helpers::set_timeouts(mon, 10_000);
        let user = c"user".as_ptr().cast();
        let rc = omq_zmq::zmq_setsockopt(push, ZMQ_PLAIN_USERNAME, user, 4);
        assert_eq!(rc, 0, "errno {}", omq_zmq::zmq_errno());
        if connects {
            assert_eq!(zmq_connect(push, c"tcp://127.0.0.1:1".as_ptr()), 0);
            assert!(recv_monitor_event(mon).is_some(), "events of the socket");
        }
        zmq_close(push);
        let events = std::iter::from_fn(|| recv_monitor_event(mon));
        assert_eq!(
            events.map(|(event, _)| event).find(|e| *e == 0x0400),
            Some(0x0400)
        );
        zmq_close(mon);
    }
    zmq_ctx_term(ctx);
}

#[test]
fn monitor_null_addr_stops() {
    let ctx = zmq_ctx_new();
    let s = zmq_socket(ctx, ZMQ_PUSH);
    let rc = zmq_socket_monitor(s, std::ptr::null(), 0);
    assert_eq!(rc, 0, "null addr should succeed (stop monitoring)");
    zmq_close(s);
    zmq_ctx_term(ctx);
}

#[test]
fn a_monitor_publishes_over_inproc_only() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);

    for address in ["tcp://127.0.0.1:*", "nonsense://x"] {
        let address = CString::new(address).unwrap();
        assert_eq!(
            zmq_socket_monitor(pull, address.as_ptr(), ZMQ_EVENT_ALL),
            -1
        );
        assert_eq!(omq_zmq::zmq_errno(), ZMQ_EPROTONOSUPPORT);
    }

    // The frames have 16 bits for the event.
    let address = c"inproc://unknown-events".as_ptr();
    assert_eq!(zmq_socket_monitor(pull, address, 0x1_0000), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(pull);
    zmq_ctx_term(ctx);
}

fn next_events<const N: usize>(mon: *mut c_void) -> [u16; N] {
    std::array::from_fn(|_| recv_monitor_event(mon).expect("another event").0)
}

fn monitored(ctx: *mut c_void, sock: *mut c_void, name: &str) -> *mut c_void {
    let address = CString::new(format!("inproc://{name}")).unwrap();
    assert_eq!(zmq_socket_monitor(sock, address.as_ptr(), ZMQ_EVENT_ALL), 0);
    let mon = zmq_socket(ctx, ZMQ_PAIR);
    assert_eq!(zmq_connect(mon, address.as_ptr()), 0);
    // Windows takes 2 seconds to find out that a port refuses.
    helpers::set_rcvtimeo(mon, 10_000);
    mon
}

/// `CONNECT_DELAYED` says that a dial waits, CLOSED that it failed, and
/// `CONNECT_RETRIED` how long the next one waits. A lost connection has no
/// failed dial.
#[test]
fn a_dialing_socket_reports_the_events_of_libzmq_in_order() {
    const DELAYED: u16 = 0x0002;
    const RETRIED: u16 = 0x0004;
    const CLOSED: u16 = 0x0080;
    const DISCONNECTED: u16 = 0x0200;
    const STOPPED: u16 = 0x0400;

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let mon = monitored(ctx, push, "dialing");
    helpers::set_int_opt(push, ZMQ_RECONNECT_IVL, 60_000);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let address = helpers::bind_random_tcp(pull);
    let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let refusing = CString::new(format!("tcp://{}", unused.local_addr().unwrap())).unwrap();
    drop(unused);

    assert_eq!(zmq_connect(push, refusing.as_ptr()), 0);
    assert_eq!(next_events(mon), [DELAYED, CLOSED, RETRIED]);
    assert_eq!(zmq_connect(push, address.as_ptr()), 0);
    assert_eq!(
        next_events(mon),
        [DELAYED, ZMQ_EVENT_CONNECTED, ZMQ_EVENT_HANDSHAKE_SUCCEEDED]
    );
    zmq_close(pull);
    assert_eq!(next_events(mon), [DISCONNECTED, RETRIED]);

    helpers::set_int_opt(push, ZMQ_LINGER, 0);
    zmq_close(push);
    while next_events(mon) != [STOPPED] {}
    zmq_close(mon);
    zmq_ctx_term(ctx);
}

/// A program that dials once learns only from the monitor that it failed.
#[test]
fn a_dial_without_reconnects_reports_its_failure() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let mon = monitored(ctx, push, "dial-once");
    helpers::set_int_opt(push, ZMQ_RECONNECT_IVL, -1);
    let unused = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let refusing = CString::new(format!("tcp://{}", unused.local_addr().unwrap())).unwrap();
    drop(unused);

    assert_eq!(zmq_connect(push, refusing.as_ptr()), 0);
    assert_eq!(next_events(mon), [0x0002, 0x0080]);

    zmq_close(push);
    zmq_close(mon);
    zmq_ctx_term(ctx);
}

#[test]
fn a_connection_that_its_socket_ends_is_not_reported_as_disconnected() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let address = helpers::bind_random_tcp(pull);
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let mon = monitored(ctx, push, "own-close");
    assert_eq!(zmq_connect(push, address.as_ptr()), 0);
    assert_eq!(
        next_events(mon),
        [0x0002, ZMQ_EVENT_CONNECTED, ZMQ_EVENT_HANDSHAKE_SUCCEEDED]
    );

    zmq_close(push);
    assert_eq!(next_events(mon), [0x0400]);

    zmq_close(pull);
    zmq_close(mon);
    zmq_ctx_term(ctx);
}

/// Else a program that counts connections by their events has too many.
#[test]
fn a_connection_that_ends_in_its_handshake_is_reported_as_disconnected() {
    const DISCONNECTED: u16 = 0x0200;
    const FAILED_NO_DETAIL: u16 = 0x0800;

    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let mon = monitored(ctx, pull, "cut-handshake");
    let address = helpers::bind_random_tcp(pull);
    let address = address.to_str().unwrap().strip_prefix("tcp://").unwrap();

    assert_eq!(next_events(mon), [ZMQ_EVENT_LISTENING]);
    drop(std::net::TcpStream::connect(address).unwrap());
    assert_eq!(
        next_events(mon),
        [ZMQ_EVENT_ACCEPTED, FAILED_NO_DETAIL, DISCONNECTED]
    );

    zmq_close(pull);
    zmq_close(mon);
    zmq_ctx_term(ctx);
}
