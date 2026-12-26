//! libzmq parity tests for null socket handles.

use std::ffi::c_void;
use std::mem::size_of;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_disconnect, zmq_getsockopt, zmq_join, zmq_leave,
    zmq_setsockopt, zmq_socket, zmq_socket_monitor, zmq_unbind,
};

const ZMQ_PAIR: i32 = 0;
const ZMQ_SNDHWM: i32 = 23;
const ZMQ_EVENT_ALL: i32 = 0xFFFF;
// POSIX defines this code, so `zmq.h` keeps the system value there.
#[cfg(unix)]
const ZMQ_ENOTSOCK: i32 = libc::ENOTSOCK;
#[cfg(not(unix))]
const ZMQ_ENOTSOCK: i32 = 156_384_721;

#[test]
fn socket_null_context_returns_efault() {
    assert!(zmq_socket(std::ptr::null_mut::<c_void>(), ZMQ_PAIR).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
}

#[test]
fn null_socket_ops_return_enotsock() {
    let sock = std::ptr::null_mut::<c_void>();
    let endpoint = c"inproc://socket-null";
    let group = c"group";
    let hwm = 100i32;
    let mut out = 0i32;
    let mut out_size = size_of::<i32>();

    assert_eq!(zmq_close(sock), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);

    assert_eq!(
        zmq_setsockopt(sock, ZMQ_SNDHWM, (&raw const hwm).cast(), size_of::<i32>(),),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);

    assert_eq!(
        zmq_getsockopt(sock, ZMQ_SNDHWM, (&raw mut out).cast(), &raw mut out_size,),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);

    assert_eq!(
        zmq_socket_monitor(sock, endpoint.as_ptr(), ZMQ_EVENT_ALL),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);

    assert_eq!(zmq_bind(sock, endpoint.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);
    assert_eq!(zmq_connect(sock, endpoint.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);
    assert_eq!(zmq_unbind(sock, endpoint.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);
    assert_eq!(zmq_disconnect(sock, endpoint.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);
    assert_eq!(zmq_join(sock, group.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);
    assert_eq!(zmq_leave(sock, group.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), ZMQ_ENOTSOCK);
}

/// The socket is checked before the buffer or message.
#[test]
fn sends_and_receives_without_a_socket_return_enotsock() {
    let null = std::ptr::null_mut::<c_void>();
    let mut size = 1usize;
    let mut msg = [0u64; 8];
    assert_eq!(omq_zmq::zmq_msg_init(msg.as_mut_ptr().cast()), 0);

    for buf in [null, msg.as_mut_ptr().cast()] {
        let calls: [&dyn Fn() -> i32; 8] = [
            &|| omq_zmq::zmq_send(null, buf, 1, 0),
            &|| omq_zmq::zmq_send_const(null, buf, 1, 0),
            &|| omq_zmq::zmq_recv(null, buf, 1, 0),
            &|| omq_zmq::zmq_msg_send(buf.cast(), null, 0),
            &|| omq_zmq::zmq_msg_recv(buf.cast(), null, 0),
            &|| omq_zmq::zmq_sendmsg(null, buf.cast(), 0),
            &|| omq_zmq::zmq_recvmsg(null, buf.cast(), 0),
            &|| omq_zmq::zmq_sendiov(null, buf.cast(), 1, 0),
        ];
        for rc in calls {
            assert_eq!((rc(), omq_zmq::zmq_errno()), (-1, ZMQ_ENOTSOCK));
        }
        let rc = omq_zmq::zmq_recviov(null, buf.cast(), &raw mut size, 0);
        assert_eq!((rc, omq_zmq::zmq_errno()), (-1, ZMQ_ENOTSOCK));
    }
}
