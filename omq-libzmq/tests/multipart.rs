//! Multipart message tests using `zmq_msg_*` API.
//! Tests `SNDMORE` accumulation, `RCVMORE` drain, `zmq_msg_more` flag.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CString, c_void};
use std::mem::size_of;
use std::time::Duration;

use omq_zmq::{
    recv_frame_with, zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_errno,
    zmq_getsockopt, zmq_msg_close, zmq_msg_copy, zmq_msg_data, zmq_msg_get, zmq_msg_gets,
    zmq_msg_group, zmq_msg_init, zmq_msg_init_buffer, zmq_msg_init_data, zmq_msg_init_size,
    zmq_msg_more, zmq_msg_move, zmq_msg_recv, zmq_msg_send, zmq_msg_set, zmq_msg_set_group,
    zmq_msg_size, zmq_recv, zmq_send, zmq_sendiov, zmq_socket,
};

const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_MORE: i32 = 1;
const ZMQ_SHARED: i32 = 3;
const ZMQ_ROUTING_ID: i32 = 5;

const ZMQ_MSG_WORDS: usize = 64 / size_of::<usize>();

// 64-byte opaque zmq_msg_t, aligned to pointer size.
#[repr(C)]
struct ZmqMsg([usize; ZMQ_MSG_WORDS]);

impl ZmqMsg {
    fn zeroed() -> Self {
        Self([0; ZMQ_MSG_WORDS])
    }

    fn new() -> Self {
        let mut m = Self::zeroed();
        zmq_msg_init(m.0.as_mut_ptr().cast());
        m
    }
}

fn rcvmore(sock: *mut c_void) -> bool {
    let mut v: i32 = 0;
    let mut sz = size_of::<i32>();
    zmq_getsockopt(sock, ZMQ_RCVMORE, (&mut v as *mut i32).cast(), &mut sz);

    v != 0
}

/// `zmq_msg_init` / close lifecycle
#[test]
fn msg_init_close() {
    let mut m = ZmqMsg::new();
    assert_eq!(zmq_msg_size(m.0.as_ptr().cast()), 0);
    assert_eq!(zmq_msg_more(m.0.as_ptr().cast()), 0);
    assert_eq!(zmq_msg_close(m.0.as_mut_ptr().cast()), 0);
}

/// `zmq_msg_init_size` allocates writable memory
#[test]
fn msg_init_size() {
    let mut m = ZmqMsg::zeroed();
    assert_eq!(zmq_msg_init_size(m.0.as_mut_ptr().cast(), 16), 0);
    assert_eq!(zmq_msg_size(m.0.as_ptr().cast()), 16);

    let data = zmq_msg_data(m.0.as_mut_ptr().cast());
    assert!(!data.is_null());
    // Write through the pointer.
    unsafe { std::ptr::write_bytes(data.cast::<u8>(), 0xAB, 16) };

    zmq_msg_close(m.0.as_mut_ptr().cast());
}

#[test]
fn msg_init_size_zero_and_init_buffer_null_zero() {
    let mut sized = ZmqMsg::zeroed();
    assert_eq!(zmq_msg_init_size(sized.0.as_mut_ptr().cast(), 0), 0);
    assert_eq!(zmq_msg_size(sized.0.as_ptr().cast()), 0);
    assert_eq!(zmq_msg_close(sized.0.as_mut_ptr().cast()), 0);

    let mut copied = ZmqMsg::zeroed();
    assert_eq!(
        zmq_msg_init_buffer(copied.0.as_mut_ptr().cast(), std::ptr::null(), 0),
        0
    );
    assert_eq!(zmq_msg_size(copied.0.as_ptr().cast()), 0);
    assert_eq!(zmq_msg_close(copied.0.as_mut_ptr().cast()), 0);
}

#[test]
fn msg_init_data_and_buffer_reject_null_nonzero_payload() {
    let mut m = ZmqMsg::zeroed();
    assert_eq!(
        zmq_msg_init_data(
            m.0.as_mut_ptr().cast(),
            std::ptr::null_mut(),
            1,
            None,
            std::ptr::null_mut()
        ),
        -1
    );

    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    assert_eq!(
        zmq_msg_init_buffer(m.0.as_mut_ptr().cast(), std::ptr::null(), 1),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
}

#[test]
fn msg_move_and_copy_self_alias_are_noops() {
    let payload = b"alias";
    let mut m = ZmqMsg::zeroed();

    assert_eq!(
        zmq_msg_init_buffer(
            m.0.as_mut_ptr().cast(),
            payload.as_ptr().cast(),
            payload.len()
        ),
        0
    );

    assert_eq!(
        zmq_msg_move(m.0.as_mut_ptr().cast(), m.0.as_mut_ptr().cast()),
        0
    );
    assert_eq!(zmq_msg_size(m.0.as_ptr().cast()), payload.len());
    let data = zmq_msg_data(m.0.as_mut_ptr().cast());
    let slice = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), payload.len()) };
    assert_eq!(slice, payload);

    assert_eq!(
        zmq_msg_copy(m.0.as_mut_ptr().cast(), m.0.as_ptr().cast()),
        0
    );
    assert_eq!(zmq_msg_size(m.0.as_ptr().cast()), payload.len());
    let data = zmq_msg_data(m.0.as_mut_ptr().cast());
    let slice = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), payload.len()) };
    assert_eq!(slice, payload);

    zmq_msg_close(m.0.as_mut_ptr().cast());
}

#[test]
fn msg_set_handles_supported_and_invalid_properties() {
    let mut m = ZmqMsg::new();

    assert_eq!(zmq_msg_set(m.0.as_mut_ptr().cast(), ZMQ_MORE, 1), 0);
    assert_eq!(zmq_msg_more(m.0.as_ptr().cast()), 1);

    assert_eq!(
        zmq_msg_set(m.0.as_mut_ptr().cast(), ZMQ_ROUTING_ID, 1234),
        0
    );
    assert_eq!(omq_zmq::zmq_msg_routing_id(m.0.as_ptr().cast()), 1234);

    assert_eq!(zmq_msg_set(m.0.as_mut_ptr().cast(), 9999, 1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(zmq_msg_set(std::ptr::null_mut(), ZMQ_MORE, 1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    zmq_msg_close(m.0.as_mut_ptr().cast());
}

/// `zmq_msg_init_buffer` copies the buffer
#[test]
fn msg_init_buffer() {
    let payload = b"hello buffer";
    let mut m = ZmqMsg::zeroed();

    assert_eq!(
        zmq_msg_init_buffer(
            m.0.as_mut_ptr().cast(),
            payload.as_ptr().cast(),
            payload.len()
        ),
        0
    );

    assert_eq!(zmq_msg_size(m.0.as_ptr().cast()), payload.len());

    let data = zmq_msg_data(m.0.as_mut_ptr().cast());
    let slice = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), payload.len()) };
    assert_eq!(slice, payload);
    zmq_msg_close(m.0.as_mut_ptr().cast());
}

#[test]
fn msg_get_reports_shared_for_external_data_and_large_copy() {
    let mut external = ZmqMsg::zeroed();
    let mut payload = [0x42u8; 5];

    assert_eq!(
        zmq_msg_init_data(
            external.0.as_mut_ptr().cast(),
            payload.as_mut_ptr().cast(),
            payload.len(),
            None,
            std::ptr::null_mut(),
        ),
        0
    );

    assert_eq!(zmq_msg_get(external.0.as_ptr().cast(), ZMQ_SHARED), 1);

    let mut large = ZmqMsg::zeroed();
    assert_eq!(zmq_msg_init_size(large.0.as_mut_ptr().cast(), 1024), 0);
    assert_eq!(zmq_msg_get(large.0.as_ptr().cast(), ZMQ_SHARED), 0);

    let mut copied = ZmqMsg::new();
    assert_eq!(
        zmq_msg_copy(copied.0.as_mut_ptr().cast(), large.0.as_ptr().cast()),
        0
    );
    assert_eq!(zmq_msg_get(copied.0.as_ptr().cast(), ZMQ_SHARED), 1);

    assert_eq!(zmq_msg_close(copied.0.as_mut_ptr().cast()), 0);
    assert_eq!(zmq_msg_close(large.0.as_mut_ptr().cast()), 0);
    assert_eq!(zmq_msg_close(external.0.as_mut_ptr().cast()), 0);
}

/// An empty string would pass for the value of the peer.
fn assert_no_properties(message: &ZmqMsg) {
    for property in [
        c"Socket-Type",
        c"Identity",
        c"Routing-Id",
        c"Peer-Address",
        c"User-Id",
        c"Unknown",
    ] {
        // This sets another error than the one expected below.
        assert_eq!(zmq_msg_get(std::ptr::null(), ZMQ_MORE), -1);
        let value = zmq_msg_gets(message.0.as_ptr().cast(), property.as_ptr());
        assert!(value.is_null(), "{property:?}");
        assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    }
}

#[test]
fn a_message_of_a_socket_without_zap_has_no_properties() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let endpoint = helpers::bind_random_tcp(pull);
    helpers::set_rcvtimeo(pull, 5000);
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    assert_eq!(zmq_send(push, c"hello".as_ptr().cast(), 5, 0), 5);

    let mut message = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(message.0.as_mut_ptr().cast(), pull, 0), 5);
    assert_no_properties(&message);

    assert_eq!(zmq_msg_close(message.0.as_mut_ptr().cast()), 0);
    assert_eq!(zmq_close(push), 0);
    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn msg_get_and_gets_validate_properties() {
    let mut m = ZmqMsg::new();
    assert_eq!(zmq_msg_get(m.0.as_ptr().cast(), ZMQ_MORE), 0);
    assert_eq!(zmq_msg_get(m.0.as_ptr().cast(), ZMQ_SHARED), 0);
    assert_eq!(zmq_msg_get(m.0.as_ptr().cast(), ZMQ_ROUTING_ID), 0);

    assert_eq!(zmq_msg_get(m.0.as_ptr().cast(), 9999), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(zmq_msg_get(std::ptr::null(), ZMQ_MORE), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    assert_no_properties(&m);
    assert!(zmq_msg_gets(std::ptr::null(), c"Socket-Type".as_ptr()).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert!(zmq_msg_gets(m.0.as_ptr().cast(), std::ptr::null()).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(zmq_msg_close(m.0.as_mut_ptr().cast()), 0);
}

#[test]
fn msg_routing_id_and_group_roundtrip() {
    let mut m = ZmqMsg::new();
    assert_eq!(omq_zmq::zmq_msg_routing_id(m.0.as_ptr().cast()), 0);
    assert_eq!(
        unsafe { std::ffi::CStr::from_ptr(zmq_msg_group(m.0.as_ptr().cast())) }.to_bytes(),
        b""
    );

    assert_eq!(
        omq_zmq::zmq_msg_set_routing_id(m.0.as_mut_ptr().cast(), 42),
        0
    );
    assert_eq!(
        omq_zmq::zmq_msg_set_routing_id(m.0.as_mut_ptr().cast(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(omq_zmq::zmq_msg_routing_id(m.0.as_ptr().cast()), 42);

    assert_eq!(
        zmq_msg_set_group(m.0.as_mut_ptr().cast(), c"group-a".as_ptr()),
        0
    );
    let group = unsafe { std::ffi::CStr::from_ptr(zmq_msg_group(m.0.as_ptr().cast())) };
    assert_eq!(group.to_bytes(), b"group-a");

    // A group above ZMQ_GROUP_MAX_LENGTH (255) is refused and leaves the
    // group in place.
    let too_long = std::ffi::CString::new("g".repeat(256)).unwrap();
    assert_eq!(
        zmq_msg_set_group(m.0.as_mut_ptr().cast(), too_long.as_ptr()),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    let group = unsafe { std::ffi::CStr::from_ptr(zmq_msg_group(m.0.as_ptr().cast())) };
    assert_eq!(group.to_bytes(), b"group-a");
    assert_eq!(omq_zmq::zmq_msg_set_routing_id(std::ptr::null_mut(), 1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
    assert_eq!(
        zmq_msg_set_group(std::ptr::null_mut(), c"group".as_ptr()),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);
    assert_eq!(
        zmq_msg_set_group(m.0.as_mut_ptr().cast(), std::ptr::null()),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    assert_eq!(zmq_msg_close(m.0.as_mut_ptr().cast()), 0);
}

/// `zmq_msg_init_data` with `free_fn`
#[test]
fn msg_init_data_with_free_fn() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static FREED: AtomicBool = AtomicBool::new(false);

    unsafe extern "C" fn my_free(_data: *mut c_void, _hint: *mut c_void) {
        FREED.store(true, Ordering::SeqCst);
    }

    // Allocate a heap buffer to pass.
    let buf = unsafe { libc::malloc(8) };
    assert!(!buf.is_null());
    unsafe { std::ptr::write_bytes(buf.cast::<u8>(), 0x55, 8) };

    let mut m = ZmqMsg::zeroed();
    assert_eq!(
        zmq_msg_init_data(
            m.0.as_mut_ptr().cast(),
            buf,
            8,
            Some(my_free),
            std::ptr::null_mut(),
        ),
        0
    );

    assert_eq!(zmq_msg_size(m.0.as_ptr().cast()), 8);

    zmq_msg_close(m.0.as_mut_ptr().cast());
    assert!(FREED.load(Ordering::SeqCst), "free_fn was not called");
}

#[test]
fn msg_init_data_free_fn_runs_after_successful_send() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    unsafe extern "C" fn count_free(_data: *mut c_void, hint: *mut c_void) {
        let counter = unsafe { &*hint.cast::<AtomicUsize>() };
        counter.fetch_add(1, Ordering::SeqCst);
    }

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let addr = CString::new("inproc://test-msg-free-on-send").unwrap();
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 1000);

    let freed = AtomicUsize::new(0);
    let mut payload = *b"external-data";
    let mut m = ZmqMsg::zeroed();

    assert_eq!(
        zmq_msg_init_data(
            m.0.as_mut_ptr().cast(),
            payload.as_mut_ptr().cast(),
            payload.len(),
            Some(count_free),
            (&freed as *const AtomicUsize).cast_mut().cast(),
        ),
        0
    );

    assert_eq!(
        zmq_msg_send(m.0.as_mut_ptr().cast(), push, 0),
        i32::try_from(payload.len()).unwrap()
    );
    assert_eq!(freed.load(Ordering::SeqCst), 1);

    let mut buf = [0u8; 32];
    assert_eq!(
        zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0),
        i32::try_from(payload.len()).unwrap()
    );
    assert_eq!(&buf[..payload.len()], &payload);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// `zmq_msg_move` transfers ownership; src becomes empty
#[test]
fn msg_move() {
    let mut src = ZmqMsg::zeroed();
    zmq_msg_init_buffer(src.0.as_mut_ptr().cast(), b"move-me".as_ptr().cast(), 7);

    let mut dst = ZmqMsg::new();
    assert_eq!(
        zmq_msg_move(dst.0.as_mut_ptr().cast(), src.0.as_mut_ptr().cast()),
        0
    );

    assert_eq!(zmq_msg_size(dst.0.as_ptr().cast()), 7);
    assert_eq!(zmq_msg_size(src.0.as_ptr().cast()), 0);

    zmq_msg_close(dst.0.as_mut_ptr().cast());
    zmq_msg_close(src.0.as_mut_ptr().cast());
}

/// `zmq_msg_copy` makes an independent copy
#[test]
fn msg_copy() {
    let mut src = ZmqMsg::zeroed();
    zmq_msg_init_buffer(src.0.as_mut_ptr().cast(), b"copy-me".as_ptr().cast(), 7);

    let mut dst = ZmqMsg::new();
    assert_eq!(
        zmq_msg_copy(dst.0.as_mut_ptr().cast(), src.0.as_ptr().cast()),
        0
    );

    assert_eq!(zmq_msg_size(dst.0.as_ptr().cast()), 7);
    assert_eq!(zmq_msg_size(src.0.as_ptr().cast()), 7);

    zmq_msg_close(dst.0.as_mut_ptr().cast());
    zmq_msg_close(src.0.as_mut_ptr().cast());
}

/// `zmq_msg_send` / `zmq_msg_recv` roundtrip
#[test]
fn msg_send_recv_roundtrip() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://test-msg-rtt").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 1000);

    let payload = b"msg api roundtrip";
    let mut out_m = ZmqMsg::zeroed();
    zmq_msg_init_buffer(
        out_m.0.as_mut_ptr().cast(),
        payload.as_ptr().cast(),
        payload.len(),
    );
    let rc = zmq_msg_send(out_m.0.as_mut_ptr().cast(), push, 0);
    assert_eq!(rc as usize, payload.len());

    let mut in_m = ZmqMsg::new();
    let rc = zmq_msg_recv(in_m.0.as_mut_ptr().cast(), pull, 0);
    assert_eq!(rc as usize, payload.len());
    assert_eq!(zmq_msg_more(in_m.0.as_ptr().cast()), 0);

    let data = zmq_msg_data(in_m.0.as_mut_ptr().cast());
    let got = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), rc as usize) };
    assert_eq!(got, payload);

    zmq_msg_close(in_m.0.as_mut_ptr().cast());
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// Multipart with `zmq_msg_more` flag set correctly
#[test]
fn msg_more_flag_in_recv() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://test-msg-more").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 1000);

    // Send 3-part message.
    zmq_send(push, b"A".as_ptr().cast(), 1, ZMQ_SNDMORE);
    zmq_send(push, b"B".as_ptr().cast(), 1, ZMQ_SNDMORE);
    zmq_send(push, b"C".as_ptr().cast(), 1, 0);

    let mut m = ZmqMsg::new();

    // Frame 1: more=1
    let rc = zmq_msg_recv(m.0.as_mut_ptr().cast(), pull, 0);
    assert_eq!(rc, 1);
    assert_eq!(
        zmq_msg_more(m.0.as_ptr().cast()),
        1,
        "frame 1 should have more=1"
    );
    assert!(rcvmore(pull), "RCVMORE after frame 1");

    // Callable after the close. An empty message has no flag again.
    assert_eq!(zmq_msg_close(m.0.as_mut_ptr().cast()), 0);
    assert_eq!(zmq_msg_more(m.0.as_ptr().cast()), 1);
    zmq_msg_init(m.0.as_mut_ptr().cast());
    assert_eq!(zmq_msg_more(m.0.as_ptr().cast()), 0);

    // Frame 2: more=1
    let rc = zmq_msg_recv(m.0.as_mut_ptr().cast(), pull, 0);
    assert_eq!(rc, 1);
    assert_eq!(
        zmq_msg_more(m.0.as_ptr().cast()),
        1,
        "frame 2 should have more=1"
    );

    // A sent message is empty.
    assert_eq!(zmq_msg_send(m.0.as_mut_ptr().cast(), push, 0), 1);
    assert_eq!(zmq_msg_more(m.0.as_ptr().cast()), 0);

    // Frame 3: more=0
    let rc = zmq_msg_recv(m.0.as_mut_ptr().cast(), pull, 0);
    assert_eq!(rc, 1);
    assert_eq!(
        zmq_msg_more(m.0.as_ptr().cast()),
        0,
        "frame 3 should have more=0"
    );
    assert!(!rcvmore(pull), "RCVMORE should be clear after last frame");

    zmq_msg_close(m.0.as_mut_ptr().cast());
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// Mixed `zmq_msg_send` and `zmq_recv`
#[test]
fn msg_send_then_raw_recv() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://test-msg-mixed").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 1000);

    let mut m = ZmqMsg::zeroed();
    zmq_msg_init_buffer(m.0.as_mut_ptr().cast(), b"raw recv".as_ptr().cast(), 8);
    zmq_msg_send(m.0.as_mut_ptr().cast(), push, 0);

    let mut buf = [0u8; 32];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 8);
    assert_eq!(&buf[..8], b"raw recv");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// `KIND_BYTES` arc is stolen on `zmq_msg_send` — no copy, no double-free.
///
/// Pattern: send via raw API -> recv as `KIND_BYTES` -> forward via `zmq_msg_send`.
/// After a successful send the msg is zeroed. Any double-free of the arc
/// would crash immediately.
#[test]
fn kind_bytes_arc_stolen_on_zmq_msg_send() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let fwd_push = zmq_socket(ctx, ZMQ_PUSH);
    let fwd_pull = zmq_socket(ctx, ZMQ_PULL);

    let addr1 = CString::new("inproc://zero-copy-src").unwrap();
    let addr2 = CString::new("inproc://zero-copy-dst").unwrap();
    zmq_bind(pull, addr1.as_ptr());
    zmq_connect(push, addr1.as_ptr());
    zmq_bind(fwd_pull, addr2.as_ptr());
    zmq_connect(fwd_push, addr2.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 1000);
    helpers::set_int_opt(fwd_pull, ZMQ_RCVTIMEO, 1000);

    let payload = b"zero-copy-kind-bytes";

    for _ in 0..50 {
        zmq_send(push, payload.as_ptr().cast(), payload.len(), 0);

        // recv -> KIND_BYTES (boxed = Box<Bytes>, non-null)
        let mut msg = ZmqMsg::new();
        let rc = zmq_msg_recv(msg.0.as_mut_ptr().cast(), pull, 0);
        assert_eq!(rc as usize, payload.len());

        // Forward via zmq_msg_send. Must not double-free regardless of
        // internal kind (KIND_HEAP for small, KIND_BYTES for large).
        let rc = zmq_msg_send(msg.0.as_mut_ptr().cast(), fwd_push, 0);
        assert_eq!(rc as usize, payload.len());

        // zmq_msg_send zeros the msg on success.
        assert_eq!(
            msg.0,
            ZmqMsg::zeroed().0,
            "msg must be zeroed after zmq_msg_send"
        );

        // Verify forwarded data arrived intact.
        let mut out = ZmqMsg::new();
        let rc = zmq_msg_recv(out.0.as_mut_ptr().cast(), fwd_pull, 0);
        assert_eq!(rc as usize, payload.len());
        let data = zmq_msg_data(out.0.as_mut_ptr().cast());
        let got = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), rc as usize) };
        assert_eq!(got, payload);
        zmq_msg_close(out.0.as_mut_ptr().cast());
    }

    zmq_close(push);
    zmq_close(pull);
    zmq_close(fwd_push);
    zmq_close(fwd_pull);
    zmq_ctx_term(ctx);
}

/// Mixed `zmq_send` and `zmq_msg_recv`
#[test]
fn raw_send_then_msg_recv() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new("inproc://test-msg-mixed2").unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 1000);

    zmq_send(push, b"msg recv".as_ptr().cast(), 8, 0);

    let mut m = ZmqMsg::new();
    let rc = zmq_msg_recv(m.0.as_mut_ptr().cast(), pull, 0);
    assert_eq!(rc, 8);

    let data = zmq_msg_data(m.0.as_mut_ptr().cast());
    let got = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), 8) };
    assert_eq!(got, b"msg recv");

    zmq_msg_close(m.0.as_mut_ptr().cast());
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

fn recv_frames(sock: *mut c_void) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    loop {
        let mut buf = [0u8; 64];
        let n = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert!(n >= 0, "recv failed");
        frames.push(buf[..n as usize].to_vec());

        if !rcvmore(sock) {
            return frames;
        }
    }
}

/// Like libzmq, a full pipe reports EAGAIN at a message's first frame.
#[test]
fn eagain_comes_at_the_first_frame_and_never_splits_a_message() {
    const ZMQ_DONTWAIT: i32 = 1;
    const ZMQ_SNDHWM: i32 = 23;
    const ZMQ_RCVHWM: i32 = 24;

    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let push = zmq_socket(ctx, ZMQ_PUSH);

    helpers::set_int_opt(pull, ZMQ_RCVHWM, 1);
    helpers::set_int_opt(push, ZMQ_SNDHWM, 1);
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 2000);

    let addr = CString::new("inproc://multipart-eagain-retry").unwrap();
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);

    // Fill the pipe; a connect-side pipe moves into the peer once ready.
    let mut queued = 0;

    for _ in 0..50 {
        while zmq_send(push, b"f".as_ptr().cast(), 1, ZMQ_DONTWAIT) == 1 {
            queued += 1;
        }

        std::thread::sleep(Duration::from_millis(2));
    }

    assert!(queued > 0);
    assert_eq!(
        zmq_send(push, b"a".as_ptr().cast(), 1, ZMQ_SNDMORE | ZMQ_DONTWAIT),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    // Make room, then retry the message from its first frame.
    for _ in 0..queued {
        assert_eq!(recv_frames(pull), [b"f".to_vec()]);
    }

    assert_eq!(
        zmq_send(push, b"a".as_ptr().cast(), 1, ZMQ_SNDMORE | ZMQ_DONTWAIT),
        1
    );
    assert_eq!(zmq_send(push, b"b".as_ptr().cast(), 1, ZMQ_DONTWAIT), 1);
    assert_eq!(recv_frames(pull), [b"a".to_vec(), b"b".to_vec()]);
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// A group on a message for a non-RADIO socket never becomes a frame.
#[test]
fn message_group_is_not_staged_for_other_socket_types() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let push = zmq_socket(ctx, ZMQ_PUSH);
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 2000);
    let addr = CString::new("inproc://multipart-group-staging").unwrap();
    assert_eq!(zmq_bind(pull, addr.as_ptr()), 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    let group = CString::new("weather").unwrap();

    for body in [b"one", b"two"] {
        let mut msg = ZmqMsg::new();
        assert_eq!(zmq_msg_init_size(msg.0.as_mut_ptr().cast(), body.len()), 0);

        // SAFETY: the message owns `body.len()` writable bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(
                body.as_ptr(),
                zmq_msg_data(msg.0.as_mut_ptr().cast()).cast(),
                body.len(),
            );
        }

        zmq_msg_set_group(msg.0.as_mut_ptr().cast(), group.as_ptr());
        assert_eq!(
            zmq_msg_send(msg.0.as_mut_ptr().cast(), push, 0),
            i32::try_from(body.len()).unwrap()
        );
    }

    assert_eq!(recv_frames(pull), [b"one".to_vec()]);
    assert_eq!(recv_frames(pull), [b"two".to_vec()]);
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// Send `frame` without blocking, retrying while the socket has no peer.
#[track_caller]
fn send_when_ready(sock: *mut c_void, frame: &[u8], flags: i32) {
    const ZMQ_DONTWAIT: i32 = 1;
    for _ in 0..500 {
        if zmq_send(
            sock,
            frame.as_ptr().cast(),
            frame.len(),
            flags | ZMQ_DONTWAIT,
        ) >= 0
        {
            return;
        }
        assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("the socket never became ready to send");
}

/// Wait until `ZMQ_EVENTS` stops reporting `POLLOUT`: the socket has no
/// ready peer left.
#[track_caller]
fn wait_until_unwritable(sock: *mut c_void) {
    const ZMQ_EVENTS: i32 = 15;
    const ZMQ_POLLOUT: i32 = 2;
    for _ in 0..500 {
        let mut events: i32 = 0;
        let mut size = size_of::<i32>();
        let rc = zmq_getsockopt(
            sock,
            ZMQ_EVENTS,
            (&mut events as *mut i32).cast(),
            &mut size,
        );
        assert_eq!(rc, 0);
        if events & ZMQ_POLLOUT == 0 {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("the socket stayed writable without a peer");
}

/// A final frame that would block leaves the staged frames for a retry of
/// that frame. A caller that restarts the message instead must not get
/// the staged frames in front of it.
#[test]
fn restarting_a_multipart_after_eagain_sends_it_once() {
    const ZMQ_DONTWAIT: i32 = 1;
    const ZMQ_LINGER: i32 = 17;
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let addr = helpers::bind_random_tcp(push);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_LINGER, 0);
    zmq_connect(pull, addr.as_ptr());

    // The first frame is staged while the peer is there.
    send_when_ready(push, b"first", ZMQ_SNDMORE);
    // The peer goes away before the final frame.
    zmq_close(pull);
    wait_until_unwritable(push);
    let rc = zmq_send(push, b"last".as_ptr().cast(), 4, ZMQ_DONTWAIT);
    assert_eq!(rc, -1, "the final frame went out without a peer");
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    // A new peer arrives and the caller restarts the whole message.
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 5000);
    zmq_connect(pull, addr.as_ptr());
    send_when_ready(push, b"first", ZMQ_SNDMORE);
    send_when_ready(push, b"last", 0);

    let mut frames = Vec::new();
    let mut buf = [0u8; 16];
    loop {
        let len = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert!(len >= 0, "recv failed (errno={})", omq_zmq::zmq_errno());
        frames.push(buf[..len as usize].to_vec());
        if !rcvmore(pull) {
            break;
        }
    }
    assert_eq!(frames, [b"first".to_vec(), b"last".to_vec()]);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// One message carries an inline, a small heap, and a shared large frame;
/// `zmq_msg_recv` stores each in its own representation.
#[test]
fn msg_recv_stores_inline_small_and_large_frames_of_one_message() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let endpoint = helpers::bind_random_tcp(pull);
    zmq_connect(push, endpoint.as_ptr());
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 2000);

    let frames = [vec![1_u8; 16], vec![2_u8; 100], vec![3_u8; 4096]];
    for (index, frame) in frames.iter().enumerate() {
        let flags = if index + 1 < frames.len() {
            ZMQ_SNDMORE
        } else {
            0
        };
        let rc = zmq_send(push, frame.as_ptr().cast(), frame.len(), flags);
        assert_eq!(rc as usize, frame.len());
    }

    let mut m = ZmqMsg::new();
    for (index, frame) in frames.iter().enumerate() {
        let rc = zmq_msg_recv(m.0.as_mut_ptr().cast(), pull, 0);
        assert_eq!(rc as usize, frame.len());
        assert_eq!(zmq_msg_size(m.0.as_ptr().cast()), frame.len());
        let last = index + 1 == frames.len();
        assert_eq!(zmq_msg_more(m.0.as_ptr().cast()), i32::from(!last));
        assert_eq!(
            zmq_msg_get(m.0.as_ptr().cast(), ZMQ_SHARED),
            i32::from(last)
        );
        let data = zmq_msg_data(m.0.as_mut_ptr().cast());
        // SAFETY: the live message holds `rc` payload bytes.
        let got = unsafe { std::slice::from_raw_parts(data.cast::<u8>(), rc as usize) };
        assert_eq!(got, frame.as_slice());
    }

    zmq_msg_close(m.0.as_mut_ptr().cast());
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// `recv_frame_with` lends each frame with its more flag and reports
/// would-block through the returned errno and `zmq_errno`.
#[test]
fn recv_frame_with_lends_frames_and_reports_eagain() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let endpoint = helpers::bind_random_tcp(pull);
    zmq_connect(push, endpoint.as_ptr());
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 2000);

    let frames = [vec![7_u8; 16], vec![8_u8; 4096]];
    zmq_send(
        push,
        frames[0].as_ptr().cast(),
        frames[0].len(),
        ZMQ_SNDMORE,
    );
    zmq_send(push, frames[1].as_ptr().cast(), frames[1].len(), 0);
    for (index, frame) in frames.iter().enumerate() {
        let (bytes, more) = recv_frame_with(pull, 0, |bytes, more| (bytes.to_vec(), more)).unwrap();
        assert_eq!(&bytes, frame);
        assert_eq!(more, index == 0);
    }

    let errno = recv_frame_with(pull, 1, |_, _| ()).unwrap_err();
    assert_eq!(errno, libc::EAGAIN);
    assert_eq!(zmq_errno(), libc::EAGAIN);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[repr(C)]
struct Iovec {
    base: *mut c_void,
    len: usize,
}

/// Send `frames` with one `zmq_sendiov`; its result and errno.
fn sendiov(sock: *mut c_void, frames: &[&[u8]], flags: i32) -> (i32, i32) {
    let mut iov: Vec<_> = frames
        .iter()
        .map(|frame| Iovec {
            base: frame.as_ptr().cast_mut().cast(),
            len: frame.len(),
        })
        .collect();
    let rc = zmq_sendiov(sock, iov.as_mut_ptr().cast(), iov.len(), flags);
    (rc, if rc < 0 { zmq_errno() } else { 0 })
}

#[test]
fn sendiov_sends_one_message_or_one_per_buffer() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 5000);
    assert_eq!(zmq_bind(pull, c"inproc://sendiov".as_ptr()), 0);
    let push = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(zmq_connect(push, c"inproc://sendiov".as_ptr()), 0);

    assert_eq!(sendiov(push, &[b"a", b"", b"ccc"], ZMQ_SNDMORE), (3, 0));
    assert_eq!(recv_frames(pull), [&b"a"[..], b"", b"ccc"]);
    assert_eq!(sendiov(push, &[b"one", b"two"], 0), (3, 0));
    assert_eq!(recv_frames(pull), [b"one"]);
    assert_eq!(recv_frames(pull), [b"two"]);

    // Frames of an unfinished message come first.
    assert_eq!(zmq_send(push, b"id".as_ptr().cast(), 2, ZMQ_SNDMORE), 2);
    assert_eq!(sendiov(push, &[b"a", b"b"], ZMQ_SNDMORE), (1, 0));
    assert_eq!(recv_frames(pull), [&b"id"[..], b"a", b"b"]);

    assert_eq!(sendiov(push, &[], ZMQ_SNDMORE), (-1, libc::EINVAL));
    assert_eq!(zmq_sendiov(push, std::ptr::null_mut(), 1, 0), -1);
    assert_eq!(zmq_errno(), libc::EINVAL);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// The next message must not start with frames of a failed one.
#[test]
fn a_failed_sendiov_leaves_no_frames() {
    const ZMQ_DONTWAIT: i32 = 1;
    const ZMQ_LINGER: i32 = 17;
    const ZMQ_MAX_MSGSZ: i32 = 5;
    const ZMQ_XPUB: i32 = 9;
    const ZMQ_SUB: i32 = 2;
    const ZMQ_SUBSCRIBE: i32 = 6;
    const ZMQ_SNDHWM: i32 = 23;
    const ZMQ_RCVHWM: i32 = 24;
    const ZMQ_XPUB_NODROP: i32 = 69;
    let ctx = zmq_ctx_new();
    let xpub = zmq_socket(ctx, ZMQ_XPUB);
    helpers::set_int_opt(xpub, ZMQ_SNDHWM, 1);
    helpers::set_int_opt(xpub, ZMQ_XPUB_NODROP, 1);
    helpers::set_int_opt(xpub, ZMQ_LINGER, 0);
    helpers::set_int_opt(xpub, ZMQ_RCVTIMEO, 5000);
    assert_eq!(zmq_bind(xpub, c"inproc://failed-sendiov".as_ptr()), 0);
    let sub = zmq_socket(ctx, ZMQ_SUB);
    helpers::set_int_opt(sub, ZMQ_RCVHWM, 1);
    helpers::set_int_opt(sub, ZMQ_RCVTIMEO, 5000);
    assert_eq!(
        omq_zmq::zmq_setsockopt(sub, ZMQ_SUBSCRIBE, std::ptr::null(), 0),
        0
    );
    assert_eq!(zmq_connect(sub, c"inproc://failed-sendiov".as_ptr()), 0);
    assert_eq!(recv_frames(xpub), [b"\x01"]);

    // This socket reports a full subscriber at the last frame only.
    let mut sent = 0;
    let full = loop {
        let result = sendiov(xpub, &[b"a", b"b"], ZMQ_SNDMORE | ZMQ_DONTWAIT);
        if result.0 < 0 {
            break result;
        }
        sent += 1;
        assert!(sent < 10_000, "the subscriber never got full");
    };
    assert_eq!(full, (-1, libc::EAGAIN));
    for _ in 0..sent {
        assert_eq!(recv_frames(sub), [b"a", b"b"]);
    }
    assert_eq!(zmq_send(xpub, b"next".as_ptr().cast(), 4, 0), 4);
    assert_eq!(recv_frames(sub), [b"next"]);

    assert_eq!(omq_zmq::zmq_ctx_set(ctx, ZMQ_MAX_MSGSZ, 8), 0);
    assert_eq!(
        sendiov(xpub, &[b"a", b"too large"], ZMQ_SNDMORE),
        (-1, libc::EMSGSIZE)
    );
    assert_eq!(zmq_send(xpub, b"last".as_ptr().cast(), 4, 0), 4);
    assert_eq!(recv_frames(sub), [b"last"]);

    zmq_close(xpub);
    zmq_close(sub);
    zmq_ctx_term(ctx);
}
