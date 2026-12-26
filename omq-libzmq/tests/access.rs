//! Access rules of a listener: whom `ZMQ_TCP_ACCEPT_FILTER` and
//! `ZMQ_IPC_FILTER_*` let in.

mod helpers;

use std::ffi::c_void;
use std::io::{ErrorKind, Read};
use std::net::TcpStream;
use std::ptr;
use std::time::Duration;

use omq_zmq::{
    zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno, zmq_getsockopt, zmq_recv,
    zmq_setsockopt, zmq_socket, zmq_socket_monitor,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_PULL: i32 = 7;
const ZMQ_TCP_ACCEPT_FILTER: i32 = 38;
const ZMQ_IPV6: i32 = 42;
const ZMQ_IPC_FILTER_PID: i32 = 58;
#[cfg(unix)]
const ZMQ_IPC_FILTER_UID: i32 = 59;
const ZMQ_IPC_FILTER_GID: i32 = 60;
const ZMQ_EVENT_ACCEPT_FAILED: u16 = 0x0040;

fn set(sock: *mut c_void, option: i32, value: &[u8]) -> Result<(), i32> {
    let rc = zmq_setsockopt(sock, option, value.as_ptr().cast(), value.len());
    if rc == 0 { Ok(()) } else { Err(zmq_errno()) }
}

fn clear(sock: *mut c_void, option: i32) {
    assert_eq!(zmq_setsockopt(sock, option, ptr::null(), 0), 0);
}

/// Run `test` with a PULL of its own context.
fn with_server(test: impl FnOnce(*mut c_void)) {
    let ctx = zmq_ctx_new();
    let server = zmq_socket(ctx, ZMQ_PULL);
    test(server);
    zmq_close(server);
    zmq_ctx_term(ctx);
}

/// Whether the listener greets a new connection. It closes the others.
fn is_greeted(mut stream: impl Read) -> bool {
    let mut byte = [0];
    match stream.read(&mut byte) {
        Ok(read) => read == 1,
        Err(error) if error.kind() == ErrorKind::ConnectionReset => false,
        Err(error) => panic!("no answer: {error}"),
    }
}

fn tcp_admits(endpoint: &std::ffi::CStr) -> bool {
    let address = endpoint.to_str().unwrap().strip_prefix("tcp://").unwrap();
    let stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    is_greeted(stream)
}

#[test]
fn a_tcp_accept_filter_refuses_other_addresses() {
    with_server(|server| {
        assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"10.0.0.0/8"), Ok(()));
        assert!(!tcp_admits(&helpers::bind_random_tcp(server)));
    });
    with_server(|server| {
        assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"10.0.0.1"), Ok(()));
        assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"127.0.0.0/8"), Ok(()));
        assert!(tcp_admits(&helpers::bind_random_tcp(server)));
    });
    with_server(|server| {
        helpers::set_int_opt(server, ZMQ_IPV6, 1);
        assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"::2/128"), Ok(()));
        assert!(!tcp_admits(&helpers::bind_random_tcp(server)));
        assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"127.0.0.1"), Ok(()));
        assert!(tcp_admits(&helpers::bind_random_tcp(server)));
    });
}

#[test]
fn a_filter_applies_to_later_binds() {
    with_server(|server| {
        let open = helpers::bind_random_tcp(server);
        assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"10.0.0.1"), Ok(()));
        let closed = helpers::bind_random_tcp(server);
        clear(server, ZMQ_TCP_ACCEPT_FILTER);
        let reopened = helpers::bind_random_tcp(server);

        assert!(tcp_admits(&open));
        assert!(!tcp_admits(&closed));
        assert!(tcp_admits(&reopened));
    });
}

#[test]
fn compressed_tcp_is_filtered_too() {
    with_server(|server| {
        assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"10.0.0.1"), Ok(()));
        let endpoint = helpers::bind_random_lz4_tcp(server);
        let plain = endpoint.to_str().unwrap().strip_prefix("lz4+").unwrap();
        assert!(!tcp_admits(&std::ffi::CString::new(plain).unwrap()));
    });
}

#[test]
fn a_bad_filter_fails() {
    with_server(|server| {
        let too_long = [b'1'; 256];
        for filter in [b"foo".as_slice(), b"", b"0.0.0.0/33", b"::1", &too_long] {
            let result = set(server, ZMQ_TCP_ACCEPT_FILTER, filter);
            assert_eq!(result, Err(libc::EINVAL));
        }
        for option in ZMQ_IPC_FILTER_PID..=ZMQ_IPC_FILTER_GID {
            assert_eq!(set(server, option, &[0; 2]), Err(libc::EINVAL));
            assert_eq!(set(server, option, &[0; 8]), Err(libc::EINVAL));
            clear(server, option);
        }

        // They cannot be read, as in libzmq.
        for option in [ZMQ_TCP_ACCEPT_FILTER, ZMQ_IPC_FILTER_PID] {
            let mut value = [0u8; 16];
            let mut len = value.len();
            let rc = zmq_getsockopt(server, option, value.as_mut_ptr().cast(), &raw mut len);
            assert_eq!((rc, zmq_errno()), (-1, libc::EINVAL));
        }

        // None of them was added.
        assert!(tcp_admits(&helpers::bind_random_tcp(server)));
    });
}

#[test]
fn a_monitor_reports_a_refused_peer() {
    let ctx = zmq_ctx_new();
    let server = zmq_socket(ctx, ZMQ_PULL);
    let monitor = c"inproc://access-monitor".as_ptr();
    assert_eq!(
        zmq_socket_monitor(server, monitor, i32::from(ZMQ_EVENT_ACCEPT_FAILED)),
        0
    );
    let events = zmq_socket(ctx, ZMQ_PAIR);
    helpers::set_timeouts(events, 5000);
    assert_eq!(zmq_connect(events, monitor), 0);

    assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"10.0.0.1"), Ok(()));
    assert!(!tcp_admits(&helpers::bind_random_tcp(server)));
    let mut event = [0u8; 6];
    assert_eq!(zmq_recv(events, event.as_mut_ptr().cast(), 6, 0), 6);
    assert_eq!(event[..2], ZMQ_EVENT_ACCEPT_FAILED.to_le_bytes());
    assert_eq!(event[2..], libc::EACCES.to_le_bytes());

    zmq_close(events);
    zmq_close(server);
    zmq_ctx_term(ctx);
}

#[cfg(unix)]
mod ipc {
    use super::*;
    use std::os::unix::net::UnixStream;

    /// Whether a socket with these filters admits this process.
    fn admits(filters: &[(i32, u32)]) -> bool {
        let mut admitted = false;
        with_server(|server| {
            for (option, id) in filters {
                assert_eq!(set(server, *option, &id.to_ne_bytes()), Ok(()));
            }
            admitted = ipc_admits(server);
        });
        admitted
    }

    fn ipc_admits(server: *mut c_void) -> bool {
        assert_eq!(omq_zmq::zmq_bind(server, c"ipc://*".as_ptr()), 0);
        let endpoint = helpers::last_endpoint(server);
        let path = endpoint.to_str().unwrap().strip_prefix("ipc://").unwrap();
        let stream = UnixStream::connect(path).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        is_greeted(stream)
    }

    #[test]
    fn an_ipc_filter_refuses_other_users_groups_and_processes() {
        // SAFETY: these calls cannot fail.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        // No group of a user has such an ID.
        let other = 0x7fff_fff0;

        assert!(admits(&[(ZMQ_IPC_FILTER_UID, uid)]));
        assert!(!admits(&[(ZMQ_IPC_FILTER_UID, other)]));
        assert!(admits(&[(ZMQ_IPC_FILTER_GID, gid)]));
        assert!(!admits(&[(ZMQ_IPC_FILTER_GID, other)]));
        // One that fits is enough.
        assert!(admits(&[
            (ZMQ_IPC_FILTER_UID, other),
            (ZMQ_IPC_FILTER_GID, other),
            (ZMQ_IPC_FILTER_GID, gid),
        ]));
        #[cfg(target_os = "linux")]
        {
            assert!(admits(&[(ZMQ_IPC_FILTER_PID, std::process::id())]));
            assert!(!admits(&[(ZMQ_IPC_FILTER_PID, other)]));
        }
    }

    #[test]
    fn a_cleared_ipc_filter_admits_everybody() {
        with_server(|server| {
            let other = 0x7fff_fff0_u32.to_ne_bytes();
            assert_eq!(set(server, ZMQ_IPC_FILTER_UID, &other), Ok(()));
            assert!(!ipc_admits(server));
            clear(server, ZMQ_IPC_FILTER_UID);
            assert!(ipc_admits(server));
        });
    }

    #[test]
    fn a_filter_covers_its_transport_only() {
        with_server(|server| {
            assert_eq!(set(server, ZMQ_TCP_ACCEPT_FILTER, b"10.0.0.1"), Ok(()));
            assert!(ipc_admits(server));
        });
        with_server(|server| {
            let other = 0x7fff_fff0_u32.to_ne_bytes();
            assert_eq!(set(server, ZMQ_IPC_FILTER_UID, &other), Ok(()));
            assert!(tcp_admits(&helpers::bind_random_tcp(server)));
        });
    }
}
