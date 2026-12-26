//! CURVE keypair generation, Z85 encode/decode, and end-to-end security tests.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::c_void;
use std::mem::size_of;
use std::time::Duration;

use omq_zmq::{
    OmqFrameInfo, OmqPlainCredential, omq_recv_into, omq_socket_set_plain_server_credentials,
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_set, zmq_ctx_term, zmq_curve_keypair,
    zmq_curve_public, zmq_getsockopt, zmq_msg_close, zmq_msg_copy, zmq_msg_data, zmq_msg_gets,
    zmq_msg_init, zmq_msg_more, zmq_msg_recv, zmq_msg_size, zmq_recv, zmq_send, zmq_setsockopt,
    zmq_socket, zmq_unbind, zmq_z85_decode, zmq_z85_encode,
};

const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_DEALER: i32 = 5;
const ZMQ_REQ: i32 = 3;
const ZMQ_REP: i32 = 4;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_RCVTIMEO: i32 = 27;
const ZMQ_SNDTIMEO: i32 = 28;
const ZMQ_CURVE_SERVER: i32 = 47;
const ZMQ_CURVE_PUBLICKEY: i32 = 48;
const ZMQ_CURVE_SECRETKEY: i32 = 49;
const ZMQ_CURVE_SERVERKEY: i32 = 50;
const ZMQ_PLAIN_SERVER: i32 = 44;
const ZMQ_PLAIN_USERNAME: i32 = 45;
const ZMQ_PLAIN_PASSWORD: i32 = 46;
const ZMQ_ZAP_DOMAIN: i32 = 55;
const ZMQ_RCVMORE: i32 = 13;
#[cfg(unix)]
const ZMQ_FD: i32 = 14;
#[cfg(unix)]
const ZMQ_EVENTS: i32 = 15;
#[cfg(unix)]
const ZMQ_POLLIN: i32 = 1;
#[cfg(unix)]
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_CONFLATE: i32 = 54;
const ZMQ_IDENTITY: i32 = 5;
const ZMQ_ZAP_ENFORCE_DOMAIN: i32 = 93;
const ZMQ_IO_THREADS: i32 = 1;
const ZMQ_MSG_WORDS: usize = 64 / size_of::<usize>();

#[cfg(feature = "quic")]
#[test]
fn plain_zap_authenticates_over_quic() {
    const OMQ_QUIC_CERT_PEM: i32 = 1011;
    const OMQ_QUIC_KEY_PEM: i32 = 1012;
    const OMQ_QUIC_TRUST_PEM: i32 = 1013;
    const OMQ_QUIC_TRUST_SYSTEM: i32 = 1015;

    let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert = certified.cert.pem();
    let key = certified.signing_key.serialize_pem();
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let push = zmq_socket(ctx, ZMQ_PUSH);

    for sock in [pull, push] {
        helpers::set_int_opt(sock, ZMQ_LINGER, 0);
        helpers::set_timeouts(sock, 5000);
    }

    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    set_bytes(pull, OMQ_QUIC_CERT_PEM, cert.as_bytes());
    set_bytes(pull, OMQ_QUIC_KEY_PEM, key.as_bytes());
    assert_eq!(zmq_bind(pull, c"quic://127.0.0.1:0".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(pull);

    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_int_opt(push, OMQ_QUIC_TRUST_SYSTEM, 0);
    set_bytes(push, OMQ_QUIC_TRUST_PEM, cert.as_bytes());
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);

    assert_eq!(zmq_send(push, b"hello".as_ptr().cast(), 5, 0), 5);
    let mut buf = [0u8; 8];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 5);
    assert_eq!(&buf[..5], b"hello");

    let request = zap.join().unwrap();
    assert_eq!(request[5], b"PLAIN");
    assert_eq!(request[6], b"alice");
    assert_eq!(request[7], b"secret");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[repr(C)]
struct ZmqMsg([usize; ZMQ_MSG_WORDS]);

impl ZmqMsg {
    fn new() -> Self {
        let mut message = Self([0; ZMQ_MSG_WORDS]);
        assert_eq!(zmq_msg_init(message.0.as_mut_ptr().cast()), 0);
        message
    }
}

fn msg_property(message: &ZmqMsg, property: &std::ffi::CStr) -> Option<Vec<u8>> {
    let value = zmq_msg_gets(message.0.as_ptr().cast(), property.as_ptr());
    (!value.is_null()).then(|| {
        unsafe { std::ffi::CStr::from_ptr(value) }
            .to_bytes()
            .to_vec()
    })
}

fn msg_bytes(message: &mut ZmqMsg) -> Vec<u8> {
    let size = zmq_msg_size(message.0.as_ptr().cast());
    let data = zmq_msg_data(message.0.as_mut_ptr().cast()).cast::<u8>();

    if size == 0 {
        return Vec::new();
    }

    assert!(!data.is_null());
    // SAFETY: zmq_msg_data exposes `size` readable bytes until message close.
    unsafe { std::slice::from_raw_parts(data, size) }.to_vec()
}

fn set_bytes(sock: *mut c_void, opt: i32, data: &[u8]) {
    zmq_setsockopt(sock, opt, data.as_ptr().cast(), data.len());
}

fn plain_credential(username: &[u8], password: &[u8]) -> OmqPlainCredential {
    OmqPlainCredential {
        username: username.as_ptr(),
        username_size: username.len(),
        password: password.as_ptr(),
        password_size: password.len(),
    }
}

fn get_i32(sock: *mut c_void, option: i32) -> i32 {
    let mut value = 0i32;
    let mut len = size_of::<i32>();
    assert_eq!(
        zmq_getsockopt(sock, option, (&raw mut value).cast(), &raw mut len),
        0
    );

    value
}

fn recv_multipart(sock: *mut c_void) -> Vec<Vec<u8>> {
    let mut parts = Vec::new();
    loop {
        let mut buf = [0u8; 512];
        let size = zmq_recv(sock, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert!(size >= 0, "ZAP recv failed, errno={}", omq_zmq::zmq_errno());
        parts.push(buf[..size as usize].to_vec());

        if get_i32(sock, ZMQ_RCVMORE) == 0 {
            return parts;
        }
    }
}

fn send_multipart(sock: *mut c_void, parts: &[&[u8]]) {
    for (index, part) in parts.iter().enumerate() {
        let flags = if index + 1 == parts.len() {
            0
        } else {
            ZMQ_SNDMORE
        };

        assert_eq!(
            zmq_send(sock, part.as_ptr().cast(), part.len(), flags),
            i32::try_from(part.len()).unwrap()
        );
    }
}

fn start_zap_handler<F>(
    ctx: *mut c_void,
    socket_type: i32,
    respond: F,
) -> std::thread::JoinHandle<Vec<Vec<u8>>>
where
    F: FnOnce(&[Vec<u8>]) -> Vec<Vec<u8>> + Send + 'static,
{
    let ctx = ctx as usize;
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);

    let thread = std::thread::spawn(move || {
        let ctx = ctx as *mut c_void;
        let zap = zmq_socket(ctx, socket_type);
        helpers::set_timeouts(zap, 5000);
        assert_eq!(zmq_bind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);
        ready_tx.send(()).unwrap();

        let request = recv_multipart(zap);
        let response = respond(&request);
        let response: Vec<&[u8]> = response.iter().map(Vec::as_slice).collect();
        send_multipart(zap, &response);
        zmq_close(zap);

        request
    });

    ready_rx.recv().unwrap();
    thread
}

fn start_plain_zap_handler(ctx: *mut c_void) -> std::thread::JoinHandle<Vec<Vec<u8>>> {
    let (_, at_once) = std::sync::mpsc::channel();
    start_plain_zap_handler_with_status(ctx, b"200", at_once)
}

/// The handler answers once `answer` has a message or no sender.
fn start_plain_zap_handler_with_status(
    ctx: *mut c_void,
    status: &'static [u8],
    answer: std::sync::mpsc::Receiver<()>,
) -> std::thread::JoinHandle<Vec<Vec<u8>>> {
    let ctx = ctx as usize;
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);

    let thread = std::thread::spawn(move || {
        let ctx = ctx as *mut c_void;
        let zap = zmq_socket(ctx, ZMQ_REP);
        helpers::set_timeouts(zap, 5000);
        assert_eq!(zmq_bind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);
        ready_tx.send(()).unwrap();

        let request = recv_multipart(zap);
        assert_eq!(request.len(), 8);
        let _ = answer.recv();
        let user_id: &[u8] = if status == b"200" { b"alice" } else { b"" };

        let reply = [
            b"1.0".as_slice(),
            request[1].as_slice(),
            status,
            b"OK".as_slice(),
            user_id,
            b"".as_slice(),
        ];

        send_multipart(zap, &reply);
        zmq_close(zap);
        request
    });

    ready_rx.recv().unwrap();
    thread
}

#[test]
fn z85_encode_decode_roundtrip() {
    let data = [0x86u8, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B];
    let mut encoded = [0u8; 11]; // 8 bytes -> 10 Z85 chars + null
    let ret = zmq_z85_encode(encoded.as_mut_ptr().cast(), data.as_ptr(), data.len());
    assert!(!ret.is_null());
    assert_eq!(&encoded[..10], b"HelloWorld");
    let z85_str = std::str::from_utf8(&encoded[..10]).unwrap();
    assert_eq!(z85_str.len(), 10);

    let mut decoded = [0u8; 8];
    let ret = zmq_z85_decode(decoded.as_mut_ptr(), encoded.as_ptr().cast());
    assert!(!ret.is_null());
    assert_eq!(decoded, data);
}

#[test]
fn z85_invalid_size_returns_null() {
    let data = [0u8; 3]; // not multiple of 4
    let mut encoded = [0u8; 10];
    let ret = zmq_z85_encode(encoded.as_mut_ptr().cast(), data.as_ptr(), data.len());
    assert!(ret.is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
}

#[test]
fn z85_invalid_inputs_set_einval() {
    let data = [0u8; 4];
    let mut encoded = [0u8; 6];
    assert!(zmq_z85_encode(std::ptr::null_mut(), data.as_ptr(), data.len()).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert!(zmq_z85_encode(encoded.as_mut_ptr().cast(), std::ptr::null(), data.len()).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    let mut decoded = [0u8; 8];
    for invalid in [
        c"".as_ptr(),
        c"0".as_ptr(),
        c"01234567".as_ptr(),
        c"#####".as_ptr(),
        c"%nSc1".as_ptr(),
    ] {
        assert!(zmq_z85_decode(decoded.as_mut_ptr(), invalid).is_null());
        assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    }

    assert!(zmq_z85_decode(std::ptr::null_mut(), c"HelloWorld".as_ptr()).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert!(zmq_z85_decode(decoded.as_mut_ptr(), std::ptr::null()).is_null());
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
}

#[test]
fn z85_32_byte_key_roundtrip() {
    let key = [0x55u8; 32];
    let mut z85 = [0u8; 41]; // 40 chars + null
    let ret = zmq_z85_encode(z85.as_mut_ptr().cast(), key.as_ptr(), 32);
    assert!(!ret.is_null());
    assert_eq!(z85[40], 0); // null terminated

    let mut decoded = [0u8; 32];
    let ret = zmq_z85_decode(decoded.as_mut_ptr(), z85.as_ptr().cast());
    assert!(!ret.is_null());
    assert_eq!(decoded, key);
}

#[test]
fn curve_keypair_generates_valid_z85() {
    let mut pub_key = [0u8; 41];
    let mut sec_key = [0u8; 41];
    let rc = zmq_curve_keypair(pub_key.as_mut_ptr().cast(), sec_key.as_mut_ptr().cast());
    assert_eq!(rc, 0);

    assert_eq!(pub_key[40], 0);
    assert_eq!(sec_key[40], 0);

    let pub_str = std::str::from_utf8(&pub_key[..40]).unwrap();
    let sec_str = std::str::from_utf8(&sec_key[..40]).unwrap();
    assert_eq!(pub_str.len(), 40);
    assert_eq!(sec_str.len(), 40);

    let mut decoded = [0u8; 32];
    assert!(!zmq_z85_decode(decoded.as_mut_ptr(), pub_key.as_ptr().cast()).is_null());
    assert!(!zmq_z85_decode(decoded.as_mut_ptr(), sec_key.as_ptr().cast()).is_null());
}

#[test]
fn curve_keypair_unique() {
    let mut pub1 = [0u8; 41];
    let mut sec1 = [0u8; 41];
    let mut pub2 = [0u8; 41];
    let mut sec2 = [0u8; 41];

    zmq_curve_keypair(pub1.as_mut_ptr().cast(), sec1.as_mut_ptr().cast());
    zmq_curve_keypair(pub2.as_mut_ptr().cast(), sec2.as_mut_ptr().cast());

    assert_ne!(pub1, pub2);
    assert_ne!(sec1, sec2);
}

#[test]
fn curve_public_derives_from_secret() {
    let mut pub_key = [0u8; 41];
    let mut sec_key = [0u8; 41];
    zmq_curve_keypair(pub_key.as_mut_ptr().cast(), sec_key.as_mut_ptr().cast());

    let mut derived_pub = [0u8; 41];
    let rc = zmq_curve_public(derived_pub.as_mut_ptr().cast(), sec_key.as_ptr().cast());
    assert_eq!(rc, 0);
    assert_eq!(&derived_pub[..40], &pub_key[..40]);
}

#[test]
fn mismatched_curve_keypair_returns_einval_and_can_be_corrected() {
    let mut first_pub = [0u8; 41];
    let mut first_sec = [0u8; 41];
    let mut second_pub = [0u8; 41];
    let mut second_sec = [0u8; 41];
    zmq_curve_keypair(first_pub.as_mut_ptr().cast(), first_sec.as_mut_ptr().cast());
    zmq_curve_keypair(
        second_pub.as_mut_ptr().cast(),
        second_sec.as_mut_ptr().cast(),
    );

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_CURVE_PUBLICKEY, &first_pub[..40]);
    set_bytes(push, ZMQ_CURVE_SECRETKEY, &second_sec[..40]);
    set_bytes(push, ZMQ_CURVE_SERVERKEY, &first_pub[..40]);

    assert_eq!(zmq_connect(push, c"tcp://127.0.0.1:1".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    set_bytes(push, ZMQ_CURVE_PUBLICKEY, &second_pub[..40]);
    assert_eq!(zmq_connect(push, c"tcp://127.0.0.1:1".as_ptr()), 0);

    zmq_close(push);
    zmq_ctx_term(ctx);
}

#[test]
fn curve_req_rep_tcp() {
    curve_req_rep_round_trip(|rep, secret| {
        helpers::set_int_opt(rep, ZMQ_CURVE_SERVER, 1);
        set_bytes(rep, ZMQ_CURVE_SECRETKEY, secret);
    });
}

/// czmq applies the certificate first and the server role second.
#[test]
fn curve_server_keeps_a_secret_key_set_before_the_server_role() {
    curve_req_rep_round_trip(|rep, secret| {
        set_bytes(rep, ZMQ_CURVE_SECRETKEY, secret);
        helpers::set_int_opt(rep, ZMQ_CURVE_SERVER, 1);
    });
}

/// A server's public key is derived. Setting it keeps the server role.
#[test]
fn curve_server_stays_a_server_when_its_public_key_is_set() {
    let mut public = [0u8; 41];
    let mut secret = [0u8; 41];
    zmq_curve_keypair(public.as_mut_ptr().cast(), secret.as_mut_ptr().cast());
    curve_req_rep_round_trip(|rep, server_secret| {
        helpers::set_int_opt(rep, ZMQ_CURVE_SERVER, 1);
        set_bytes(rep, ZMQ_CURVE_SECRETKEY, server_secret);
        set_bytes(rep, ZMQ_CURVE_PUBLICKEY, &public[..40]);
    });
}

/// A server reports the public key it presents, the one derived from its
/// secret key. Bindings read it back after setting a keypair.
#[test]
fn curve_server_reports_its_derived_public_key() {
    const ZMQ_PUSH: i32 = 8;
    let mut public = [0u8; 41];
    let mut secret = [0u8; 41];
    zmq_curve_keypair(public.as_mut_ptr().cast(), secret.as_mut_ptr().cast());

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let read_public = || {
        let mut key = [0u8; 41];
        let mut len = key.len();
        let rc = zmq_getsockopt(
            push,
            ZMQ_CURVE_PUBLICKEY,
            key.as_mut_ptr().cast(),
            &raw mut len,
        );
        assert_eq!(rc, 0);
        key
    };
    helpers::set_int_opt(push, ZMQ_CURVE_SERVER, 1);
    // No secret key yet: nothing to derive.
    let unset = read_public();
    set_bytes(push, ZMQ_CURVE_SECRETKEY, &secret[..40]);
    set_bytes(push, ZMQ_CURVE_PUBLICKEY, &public[..40]);
    assert_eq!(get_i32(push, ZMQ_CURVE_SERVER), 1);
    let derived = read_public();
    assert_eq!(&derived[..40], &public[..40]);
    assert_ne!(&unset[..40], &public[..40]);

    zmq_close(push);
    zmq_ctx_term(ctx);
}

/// A socket takes its security options with each bind or connect, so they can
/// change after a call that already started it.
#[test]
fn security_options_can_change_after_subscribe_and_connect() {
    const ZMQ_SUB: i32 = 2;
    const ZMQ_SUBSCRIBE: i32 = 6;
    const ZMQ_MECHANISM: i32 = 43;
    let mut public = [0u8; 41];
    let mut secret = [0u8; 41];
    zmq_curve_keypair(public.as_mut_ptr().cast(), secret.as_mut_ptr().cast());

    let ctx = zmq_ctx_new();
    let sub = zmq_socket(ctx, ZMQ_SUB);
    assert_eq!(
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, c"".as_ptr().cast(), 0),
        0
    );
    // The usual order, as libzmq takes it: subscribe, options, connect.
    assert_eq!(
        zmq_setsockopt(sub, ZMQ_PLAIN_USERNAME, c"user".as_ptr().cast(), 4),
        0
    );
    assert_eq!(zmq_connect(sub, c"tcp://127.0.0.1:1".as_ptr()), 0);

    let one = 1i32;
    for (option, value, len, mechanism) in [
        (ZMQ_CURVE_SERVER, (&raw const one).cast::<c_void>(), 4, 2),
        (ZMQ_PLAIN_SERVER, (&raw const one).cast(), 4, 1),
        (ZMQ_CURVE_SECRETKEY, secret.as_ptr().cast(), 40, 2),
        (ZMQ_CURVE_SERVERKEY, public.as_ptr().cast(), 40, 2),
        (ZMQ_PLAIN_USERNAME, c"user".as_ptr().cast(), 4, 1),
        (ZMQ_ZAP_DOMAIN, c"domain".as_ptr().cast(), 6, 1),
    ] {
        assert_eq!(
            zmq_setsockopt(sub, option, value, len),
            0,
            "option {option}"
        );
        assert_eq!(get_i32(sub, ZMQ_MECHANISM), mechanism, "option {option}");
    }
    zmq_close(sub);
    zmq_ctx_term(ctx);
}

fn curve_req_rep_round_trip(configure_server: impl FnOnce(*mut c_void, &[u8])) {
    let mut srv_pub = [0u8; 41];
    let mut srv_sec = [0u8; 41];
    zmq_curve_keypair(srv_pub.as_mut_ptr().cast(), srv_sec.as_mut_ptr().cast());

    let mut cli_pub = [0u8; 41];
    let mut cli_sec = [0u8; 41];
    zmq_curve_keypair(cli_pub.as_mut_ptr().cast(), cli_sec.as_mut_ptr().cast());

    let ctx = zmq_ctx_new();
    let rep = zmq_socket(ctx, ZMQ_REP);
    configure_server(rep, &srv_sec[..40]);
    let addr = helpers::bind_random_tcp(rep);
    helpers::set_timeouts(rep, 5000);

    let req = zmq_socket(ctx, ZMQ_REQ);
    set_bytes(req, ZMQ_CURVE_PUBLICKEY, &cli_pub[..40]);
    set_bytes(req, ZMQ_CURVE_SECRETKEY, &cli_sec[..40]);
    set_bytes(req, ZMQ_CURVE_SERVERKEY, &srv_pub[..40]);
    zmq_connect(req, addr.as_ptr());
    helpers::set_timeouts(req, 5000);

    std::thread::sleep(Duration::from_millis(200));

    let rc = zmq_send(req, b"ping".as_ptr().cast(), 4, 0);
    assert_eq!(
        rc,
        4,
        "CURVE REQ send failed (errno={})",
        omq_zmq::zmq_errno()
    );

    let mut buf = [0u8; 64];
    let rc = zmq_recv(rep, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(
        rc,
        4,
        "CURVE REP recv failed (errno={})",
        omq_zmq::zmq_errno()
    );
    assert_eq!(&buf[..4], b"ping");

    let rc = zmq_send(rep, b"pong".as_ptr().cast(), 4, 0);
    assert_eq!(rc, 4);

    let rc = zmq_recv(req, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 4);
    assert_eq!(&buf[..4], b"pong");

    zmq_close(req);
    zmq_close(rep);
    zmq_ctx_term(ctx);
}

#[cfg(unix)]
fn readable(fd: i32, timeout_ms: i32) -> bool {
    let mut pfd = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `pfd` is one valid pollfd.
    unsafe { libc::poll(&raw mut pfd, 1, timeout_ms) > 0 }
}

/// A ZAP handler can run in an event loop. After the last request, its
/// descriptor is not readable any more; the loop would spin for ever.
#[cfg(unix)]
#[test]
fn zap_handler_fd_is_not_readable_without_a_request() {
    let ctx = zmq_ctx_new();
    let handler = zmq_socket(ctx, ZMQ_REP);
    helpers::set_timeouts(handler, 5000);
    assert_eq!(zmq_bind(handler, c"inproc://zeromq.zap.01".as_ptr()), 0);
    let fd = get_i32(handler, ZMQ_FD);

    let pull = zmq_socket(ctx, ZMQ_PULL);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(pull, 5000);
    let endpoint = helpers::bind_random_tcp(pull);
    let push = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    helpers::set_timeouts(push, 5000);

    assert!(readable(fd, 5000), "no request arrived");
    let request = recv_multipart(handler);
    let reply: [&[u8]; 6] = [b"1.0", &request[1], b"200", b"OK", b"", b""];
    send_multipart(handler, &reply);

    assert_eq!(zmq_send(push, b"x".as_ptr().cast(), 1, 0), 1);
    let mut buf = [0u8; 8];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 1);

    assert_eq!(get_i32(handler, ZMQ_EVENTS) & ZMQ_POLLIN, 0);
    assert!(!readable(fd, 0), "the descriptor stayed readable");

    for socket in [push, pull, handler] {
        zmq_close(socket);
    }
    zmq_ctx_term(ctx);
}

/// `ZMQ_FD` is level-triggered. Once a ZAP-authenticated socket has no
/// message left, the descriptor is not readable; otherwise an event loop
/// that watches it spins.
#[cfg(unix)]
#[test]
fn zap_socket_fd_is_not_readable_once_drained() {
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    assert_eq!(zmq_bind(pull, c"tcp://127.0.0.1:0".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(pull);
    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"user");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"pass");
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    helpers::set_timeouts(push, 5000);
    assert_eq!(zmq_send(push, b"hello".as_ptr().cast(), 5, 0), 5);

    let fd = get_i32(pull, ZMQ_FD);
    assert!(readable(fd, 5000), "no message arrived");
    let mut buf = [0u8; 8];
    assert_eq!(
        zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), ZMQ_DONTWAIT),
        5
    );
    assert_eq!(
        zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), ZMQ_DONTWAIT),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
    assert!(!readable(fd, 0), "the descriptor stayed readable");

    zap.join().unwrap();
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// An IPC peer has no IP address. ZAP carries an empty address frame for
/// it, as in libzmq, and the handler decides.
#[cfg(unix)]
#[test]
fn plain_zap_authenticates_over_ipc() {
    let path = format!("/tmp/omq-zap-ipc-{}.sock", std::process::id());
    let endpoint = std::ffi::CString::new(format!("ipc://{path}")).unwrap();
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    assert_eq!(omq_zmq::zmq_bind(pull, endpoint.as_ptr()), 0);
    helpers::set_timeouts(pull, 5000);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"user");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"pass");
    zmq_connect(push, endpoint.as_ptr());
    helpers::set_timeouts(push, 5000);

    assert_eq!(zmq_send(push, b"hello".as_ptr().cast(), 5, 0), 5);
    let mut buf = [0u8; 64];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(
        rc,
        5,
        "PLAIN over ipc failed (errno={})",
        omq_zmq::zmq_errno()
    );

    let request = zap.join().unwrap();
    assert_eq!(request[2], b"global");
    assert_eq!(request[3], [] as [u8; 0]);
    assert_eq!(request[5], b"PLAIN");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
    let _ = std::fs::remove_file(path);
}

#[test]
fn plain_push_pull_tcp() {
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    let addr = helpers::bind_random_tcp(pull);
    helpers::set_timeouts(pull, 5000);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"user");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"pass");
    zmq_connect(push, addr.as_ptr());
    helpers::set_timeouts(push, 5000);

    std::thread::sleep(Duration::from_millis(200));

    let rc = zmq_send(push, b"hello".as_ptr().cast(), 5, 0);
    assert_eq!(rc, 5, "PLAIN send failed (errno={})", omq_zmq::zmq_errno());

    let request = zap.join().unwrap();

    let mut buf = [0u8; 64];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5, "PLAIN recv failed (errno={})", omq_zmq::zmq_errno());
    assert_eq!(&buf[..5], b"hello");

    assert_eq!(request[0], b"1.0");
    assert_eq!(request[2], b"global");
    assert_eq!(request[3], b"127.0.0.1");
    assert_eq!(request[4], [] as [u8; 0]);
    assert_eq!(request[5], b"PLAIN");
    assert_eq!(request[6], b"user");
    assert_eq!(request[7], b"pass");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// `omq_recv_into` on an authenticated socket: small frames land in the
/// buffer, a larger one keeps its ZAP properties in the overflow message.
#[test]
fn recv_into_overflow_keeps_zap_properties() {
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(pull, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_timeouts(push, 5000);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    let large = vec![7u8; 200];
    send_multipart(push, &[b"small", &large]);
    zap.join().unwrap();

    let mut overflow = ZmqMsg::new();
    let mut buf = [0u8; 16];
    let mut info = OmqFrameInfo::default();
    let rc = omq_recv_into(
        pull,
        buf.as_mut_ptr().cast(),
        buf.len(),
        overflow.0.as_mut_ptr().cast(),
        0,
        &mut info,
    );
    assert_eq!((rc, &buf[..5], info.more), (5, &b"small"[..], 1));

    let rc = omq_recv_into(
        pull,
        buf.as_mut_ptr().cast(),
        buf.len(),
        overflow.0.as_mut_ptr().cast(),
        0,
        &mut info,
    );
    assert_eq!((rc, info.more), (200, 0));
    assert_eq!(msg_bytes(&mut overflow), large);
    assert_eq!(msg_property(&overflow, c"User-Id"), Some(b"alice".to_vec()));

    zmq_msg_close(overflow.0.as_mut_ptr().cast());
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// With ZAP, each peer has a receive queue of its own. It keeps the latest
/// message together with the properties of its sender.
#[test]
fn conflating_pull_with_zap_keeps_the_last_message() {
    const LAST: u8 = 100;
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    for (option, value) in [(ZMQ_PLAIN_SERVER, 1), (ZMQ_CONFLATE, 1), (ZMQ_RCVHWM, 8)] {
        helpers::set_int_opt(pull, option, value);
    }
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(pull, 20_000);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_timeouts(push, 20_000);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    for number in 1..=LAST {
        send_multipart(push, &[&[number]]);
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    zap.join().unwrap();

    let mut received = Vec::new();
    while received.last() != Some(&LAST) {
        let mut message = ZmqMsg::new();
        assert_eq!(zmq_msg_recv(message.0.as_mut_ptr().cast(), pull, 0), 1);
        assert_eq!(msg_property(&message, c"User-Id"), Some(b"alice".to_vec()));
        received.push(msg_bytes(&mut message)[0]);
        zmq_msg_close(message.0.as_mut_ptr().cast());
    }
    // The last ones may come while this reads.
    assert!(received.len() < 50, "{received:?}");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_zap_rep_receives_user_id_and_can_reply() {
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let rep = zmq_socket(ctx, ZMQ_REP);
    helpers::set_int_opt(rep, ZMQ_PLAIN_SERVER, 1);
    set_bytes(rep, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(rep, 5000);
    let addr = helpers::bind_random_tcp(rep);

    let req = zmq_socket(ctx, ZMQ_REQ);
    set_bytes(req, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(req, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_timeouts(req, 5000);
    assert_eq!(zmq_connect(req, addr.as_ptr()), 0);
    assert_eq!(zmq_send(req, b"ping".as_ptr().cast(), 4, 0), 4);

    let mut request = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(request.0.as_mut_ptr().cast(), rep, 0), 4);
    assert_eq!(msg_bytes(&mut request), b"ping");
    assert_eq!(msg_property(&request, c"User-Id"), Some(b"alice".to_vec()));
    // A REQ always tells its identity, and this one has none.
    assert_eq!(msg_property(&request, c"Identity"), Some(Vec::new()));
    assert_eq!(msg_property(&request, c"Routing-Id"), None);
    assert_eq!(zmq_send(rep, b"pong".as_ptr().cast(), 4, 0), 4);

    let mut reply = [0; 4];
    assert_eq!(zmq_recv(req, reply.as_mut_ptr().cast(), reply.len(), 0), 4);
    assert_eq!(&reply, b"pong");

    zap.join().unwrap();
    zmq_msg_close(request.0.as_mut_ptr().cast());
    zmq_close(req);
    zmq_close(rep);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_zap_router_receives_user_id_and_can_route_reply() {
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let router = zmq_socket(ctx, ZMQ_ROUTER);
    helpers::set_int_opt(router, ZMQ_PLAIN_SERVER, 1);
    set_bytes(router, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(router, 5000);
    let addr = helpers::bind_random_tcp(router);

    let dealer = zmq_socket(ctx, ZMQ_DEALER);
    set_bytes(dealer, ZMQ_IDENTITY, b"client");
    set_bytes(dealer, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(dealer, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_timeouts(dealer, 5000);
    assert_eq!(zmq_connect(dealer, addr.as_ptr()), 0);
    assert_eq!(zmq_send(dealer, b"ping".as_ptr().cast(), 4, 0), 4);

    let mut identity = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(identity.0.as_mut_ptr().cast(), router, 0), 6);
    assert_eq!(msg_bytes(&mut identity), b"client");
    assert_eq!(msg_property(&identity, c"User-Id"), Some(b"alice".to_vec()));
    assert_eq!(zmq_msg_more(identity.0.as_ptr().cast()), 1);

    let mut request = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(request.0.as_mut_ptr().cast(), router, 0), 4);
    assert_eq!(msg_bytes(&mut request), b"ping");
    assert_eq!(msg_property(&request, c"User-Id"), Some(b"alice".to_vec()));
    send_multipart(router, &[b"client", b"pong"]);

    let mut reply = [0; 4];
    assert_eq!(
        zmq_recv(dealer, reply.as_mut_ptr().cast(), reply.len(), 0),
        4
    );
    assert_eq!(&reply, b"pong");

    zap.join().unwrap();
    zmq_msg_close(request.0.as_mut_ptr().cast());
    zmq_msg_close(identity.0.as_mut_ptr().cast());
    zmq_close(dealer);
    zmq_close(router);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_zap_router_exposes_and_requires_routing_envelope() {
    let ctx = zmq_ctx_new();
    let zap = start_zap_handler(ctx, ZMQ_ROUTER, |request| {
        assert_eq!(request.len(), 10);
        assert_eq!(request[0].len(), size_of::<u64>());
        assert_eq!(request[1], [] as [u8; 0]);

        vec![
            request[0].clone(),
            Vec::new(),
            b"1.0".to_vec(),
            request[3].clone(),
            b"200".to_vec(),
            b"OK".to_vec(),
            b"alice".to_vec(),
            Vec::new(),
        ]
    });

    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    set_bytes(pull, ZMQ_IDENTITY, b"server-id");
    helpers::set_timeouts(pull, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_timeouts(push, 5000);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    assert_eq!(zmq_send(push, b"routed".as_ptr().cast(), 6, 0), 6);

    let request = zap.join().unwrap();
    assert_eq!(request[2], b"1.0");
    assert_eq!(request[4], b"global");
    assert_eq!(request[5], b"127.0.0.1");
    assert_eq!(request[6], b"server-id");
    assert_eq!(request[7], b"PLAIN");
    assert_eq!(request[8], b"alice");
    assert_eq!(request[9], b"secret");

    let mut buf = [0u8; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 6);
    assert_eq!(&buf[..6], b"routed");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn malformed_zap_router_reply_fails_authentication_closed() {
    let ctx = zmq_ctx_new();
    let (sent_tx, sent) = std::sync::mpsc::channel();
    let zap = start_zap_handler(ctx, ZMQ_ROUTER, move |request| {
        // The refusal ends the client's route, and with it the send queue.
        sent.recv().unwrap();
        vec![
            request[0].clone(),
            b"1.0".to_vec(),
            request[3].clone(),
            b"200".to_vec(),
            b"OK".to_vec(),
            b"alice".to_vec(),
            Vec::new(),
        ]
    });

    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(pull, 300);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_timeouts(push, 300);
    helpers::set_int_opt(push, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    assert_eq!(zmq_send(push, b"blocked".as_ptr().cast(), 7, 0), 7);
    sent_tx.send(()).unwrap();

    zap.join().unwrap();
    let mut buf = [0; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn zap_user_id_and_metadata_are_attached_to_every_received_frame() {
    let ctx = zmq_ctx_new();
    let zap = start_zap_handler(ctx, ZMQ_REP, |request| {
        let mut metadata = vec![4];
        metadata.extend_from_slice(b"Role");
        metadata.extend_from_slice(&5u32.to_be_bytes());
        metadata.extend_from_slice(b"admin");

        vec![
            b"1.0".to_vec(),
            request[1].clone(),
            b"200".to_vec(),
            b"OK".to_vec(),
            b"alice".to_vec(),
            metadata,
        ]
    });

    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(pull, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    helpers::set_timeouts(push, 5000);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    send_multipart(push, &[b"one", b"two"]);
    zap.join().unwrap();

    let mut first = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(first.0.as_mut_ptr().cast(), pull, 0), 3);
    assert_eq!(zmq_msg_more(first.0.as_ptr().cast()), 1);
    assert_eq!(msg_property(&first, c"User-Id"), Some(b"alice".to_vec()));
    assert_eq!(msg_property(&first, c"Role"), Some(b"admin".to_vec()));
    assert_eq!(msg_property(&first, c"Socket-Type"), Some(b"PUSH".to_vec()));

    let mut copied = ZmqMsg::new();
    assert_eq!(
        zmq_msg_copy(copied.0.as_mut_ptr().cast(), first.0.as_ptr().cast()),
        0
    );
    assert_eq!(msg_property(&copied, c"User-Id"), Some(b"alice".to_vec()));

    let mut second = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(second.0.as_mut_ptr().cast(), pull, 0), 3);
    assert_eq!(zmq_msg_more(second.0.as_ptr().cast()), 0);
    assert_eq!(msg_property(&second, c"Role"), Some(b"admin".to_vec()));

    zmq_msg_close(second.0.as_mut_ptr().cast());
    zmq_msg_close(copied.0.as_mut_ptr().cast());
    zmq_msg_close(first.0.as_mut_ptr().cast());
    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// Speak raw ZMTP: a NULL handshake whose READY claims `User-Id` and `Role`
/// in several spellings, then one "hello" message.
fn send_null_ready_with_spoofed_properties(peer: &mut std::net::TcpStream) {
    use std::io::{Read, Write};

    use bytes::{Bytes, BytesMut};
    use omq_tokio::proto::{Command, Greeting, MechanismName, PeerProperties, command, frame};
    use omq_tokio::{Frame, FrameFlags, Message, Payload, SocketType};

    let mut wire = BytesMut::new();
    Greeting::current(MechanismName::NULL, false).encode(&mut wire);
    peer.write_all(&wire).unwrap();
    peer.read_exact(&mut [0; 64]).unwrap();
    wire.clear();

    let mut properties = PeerProperties::default().with_socket_type(SocketType::Push);
    for name in [
        "User-Id",
        "user-id",
        "USER-ID",
        "Role",
        "role",
        "ROLE",
        "Peer-Address",
    ] {
        properties.add(name, Bytes::from_static(b"admin"));
    }

    properties.add("X-Application", Bytes::from_static(b"client"));

    let mut ready = BytesMut::new();
    command::encode(&Command::Ready(properties), &mut ready);
    frame::encode_frame(
        &Frame {
            flags: FrameFlags::COMMAND,
            payload: Payload::from_bytes(ready.freeze()),
        },
        &mut wire,
    );
    frame::encode_message_flat(&Message::single("hello"), &mut wire);
    peer.write_all(&wire).unwrap();
}

#[test]
fn zap_metadata_cannot_be_shadowed_by_peer_properties() {
    use std::net::TcpStream;

    let ctx = zmq_ctx_new();
    let zap = start_zap_handler(ctx, ZMQ_REP, |request| {
        assert_eq!(request[5], b"NULL");
        vec![
            b"1.0".to_vec(),
            request[1].clone(),
            b"200".to_vec(),
            b"OK".to_vec(),
            b"alice".to_vec(),
            b"\x04Role\x00\x00\x00\x06reader".to_vec(),
        ]
    });

    let pull = zmq_socket(ctx, ZMQ_PULL);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(pull, 5000);
    let endpoint = helpers::bind_random_tcp(pull);
    let address = endpoint.to_str().unwrap().strip_prefix("tcp://").unwrap();
    let mut peer = TcpStream::connect(address).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    peer.set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    send_null_ready_with_spoofed_properties(&mut peer);
    zap.join().unwrap();

    // ZAP's User-Id and Role win, peer spellings of them are dropped, and
    // unrelated peer properties pass through.
    let mut message = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(message.0.as_mut_ptr().cast(), pull, 0), 5);
    assert_eq!(msg_property(&message, c"User-Id"), Some(b"alice".to_vec()));
    assert_eq!(msg_property(&message, c"Role"), Some(b"reader".to_vec()));
    assert_eq!(
        msg_property(&message, c"Peer-Address"),
        Some(b"127.0.0.1".to_vec())
    );

    for name in [c"user-id", c"USER-ID", c"role", c"ROLE"] {
        assert_eq!(msg_property(&message, name), None);
    }

    assert_eq!(
        msg_property(&message, c"X-Application"),
        Some(b"client".to_vec())
    );
    assert_eq!(
        msg_property(&message, c"Socket-Type"),
        Some(b"PUSH".to_vec())
    );
    zmq_msg_close(message.0.as_mut_ptr().cast());
    drop(peer);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// ZAP ROUTER that reads two requests before answering either, so both
/// handshakes must be in flight at once. Returns the requests.
fn spawn_pipelined_zap_router(ctx: *mut c_void) -> std::thread::JoinHandle<[Vec<Vec<u8>>; 2]> {
    let handler_ctx = ctx as usize;
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);

    let zap = std::thread::spawn(move || {
        let ctx = handler_ctx as *mut c_void;
        let router = zmq_socket(ctx, ZMQ_ROUTER);
        helpers::set_timeouts(router, 5000);
        assert_eq!(zmq_bind(router, c"inproc://zeromq.zap.01".as_ptr()), 0);
        ready_tx.send(()).unwrap();

        let requests = [recv_multipart(router), recv_multipart(router)];
        assert_ne!(requests[0][0], requests[1][0]);

        for request in &requests {
            // [route, delimiter, version, request id, status, text, user id, metadata]
            let response = [
                request[0].as_slice(),
                b"",
                b"1.0",
                request[3].as_slice(),
                b"200",
                b"OK",
                request[8].as_slice(),
                b"",
            ];

            send_multipart(router, &response);
        }

        zmq_close(router);
        requests
    });

    ready_rx.recv().unwrap();
    zap
}

/// One PLAIN PUSH client per context; each sends its username as the body.
fn connect_plain_clients(
    addr: &std::ffi::CStr,
    contexts: [*mut c_void; 2],
    credentials: [(&[u8], &[u8]); 2],
) -> [*mut c_void; 2] {
    std::array::from_fn(|index| {
        let ctx = contexts[index];
        let (username, password) = credentials[index];
        let push = zmq_socket(ctx, ZMQ_PUSH);
        set_bytes(push, ZMQ_PLAIN_USERNAME, username);
        set_bytes(push, ZMQ_PLAIN_PASSWORD, password);
        helpers::set_timeouts(push, 5000);
        assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
        assert_eq!(
            zmq_send(push, username.as_ptr().cast(), username.len(), 0),
            i32::try_from(username.len()).unwrap()
        );

        push
    })
}

#[test]
fn zap_router_can_pipeline_requests_from_multiple_servers() {
    let server_ctx = zmq_ctx_new();
    assert_eq!(zmq_ctx_set(server_ctx, ZMQ_IO_THREADS, 2), 0);
    let zap = spawn_pipelined_zap_router(server_ctx);

    let pull = zmq_socket(server_ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(pull, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let client_contexts = [zmq_ctx_new(), zmq_ctx_new()];
    let credentials = [
        (b"alice".as_slice(), b"secret".as_slice()),
        (b"bob".as_slice(), b"hunter2".as_slice()),
    ];
    let clients = connect_plain_clients(&addr, client_contexts, credentials);

    let requests = zap.join().unwrap();
    assert_eq!(requests[0][7], b"PLAIN");
    assert_eq!(requests[1][7], b"PLAIN");
    let mut received = std::collections::HashSet::new();

    for _ in 0..2 {
        let mut message = ZmqMsg::new();
        assert!(zmq_msg_recv(message.0.as_mut_ptr().cast(), pull, 0) > 0);
        let body = msg_bytes(&mut message);
        let user_id = msg_property(&message, c"User-Id").unwrap();
        assert_eq!(body, user_id);
        received.insert(body);
        zmq_msg_close(message.0.as_mut_ptr().cast());
    }

    assert_eq!(
        received,
        [b"alice".to_vec(), b"bob".to_vec()].into_iter().collect()
    );

    for (push, ctx) in clients.into_iter().zip(client_contexts) {
        zmq_close(push);
        zmq_ctx_term(ctx);
    }

    zmq_close(pull);
    zmq_ctx_term(server_ctx);
}

#[test]
fn null_zap_request_has_no_credentials() {
    let ctx = zmq_ctx_new();
    let zap = start_zap_handler(ctx, ZMQ_REP, |request| {
        assert_eq!(request.len(), 6);
        vec![
            b"1.0".to_vec(),
            request[1].clone(),
            b"200".to_vec(),
            b"OK".to_vec(),
            b"guest".to_vec(),
            Vec::new(),
        ]
    });

    let pull = zmq_socket(ctx, ZMQ_PULL);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"public");
    helpers::set_timeouts(pull, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    helpers::set_timeouts(push, 5000);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    assert_eq!(zmq_send(push, b"null".as_ptr().cast(), 4, 0), 4);

    let request = zap.join().unwrap();
    assert_eq!(request[0], b"1.0");
    assert_eq!(request[2], b"public");
    assert_eq!(request[3], b"127.0.0.1");
    assert_eq!(request[5], b"NULL");
    let mut message = ZmqMsg::new();
    assert_eq!(zmq_msg_recv(message.0.as_mut_ptr().cast(), pull, 0), 4);
    assert_eq!(msg_bytes(&mut message), b"null");
    assert_eq!(msg_property(&message, c"User-Id"), Some(b"guest".to_vec()));
    assert_eq!(
        msg_property(&message, c"Socket-Type"),
        Some(b"PUSH".to_vec())
    );
    assert_eq!(msg_property(&message, c"Identity"), None);
    zmq_msg_close(message.0.as_mut_ptr().cast());

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn curve_zap_request_carries_raw_client_public_key() {
    let mut server_public = [0u8; 41];
    let mut server_secret = [0u8; 41];
    zmq_curve_keypair(
        server_public.as_mut_ptr().cast(),
        server_secret.as_mut_ptr().cast(),
    );
    let mut client_public = [0u8; 41];
    let mut client_secret = [0u8; 41];
    zmq_curve_keypair(
        client_public.as_mut_ptr().cast(),
        client_secret.as_mut_ptr().cast(),
    );
    let mut raw_client_public = [0u8; 32];
    assert!(
        !zmq_z85_decode(
            raw_client_public.as_mut_ptr(),
            client_public.as_ptr().cast()
        )
        .is_null()
    );

    let ctx = zmq_ctx_new();
    let zap = start_zap_handler(ctx, ZMQ_REP, |request| {
        assert_eq!(request.len(), 7);
        vec![
            b"1.0".to_vec(),
            request[1].clone(),
            b"200".to_vec(),
            b"OK".to_vec(),
            b"curve-user".to_vec(),
            Vec::new(),
        ]
    });

    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_CURVE_SERVER, 1);
    set_bytes(pull, ZMQ_CURVE_SECRETKEY, &server_secret[..40]);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"secure");
    helpers::set_timeouts(pull, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_CURVE_PUBLICKEY, &client_public[..40]);
    set_bytes(push, ZMQ_CURVE_SECRETKEY, &client_secret[..40]);
    set_bytes(push, ZMQ_CURVE_SERVERKEY, &server_public[..40]);
    helpers::set_timeouts(push, 5000);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    assert_eq!(zmq_send(push, b"curve".as_ptr().cast(), 5, 0), 5);

    let request = zap.join().unwrap();
    assert_eq!(request[2], b"secure");
    assert_eq!(request[5], b"CURVE");
    assert_eq!(request[6], raw_client_public);
    let mut buf = [0u8; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 5);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_server_without_zap_fails_closed() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 300);
    helpers::set_int_opt(pull, ZMQ_LINGER, 0);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"user");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"pass");
    helpers::set_int_opt(push, ZMQ_SNDTIMEO, 300);
    helpers::set_int_opt(push, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    // Authentication can reject the peer before the message enters its pipe.
    // A muted PUSH then waits for a usable peer until its send timeout.
    let sent = zmq_send(push, b"denied".as_ptr().cast(), 6, 0);

    if sent == -1 {
        assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
    } else {
        assert_eq!(sent, 6);
    }

    let mut buf = [0u8; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

/// A refusal is final for the client, a server without an answer is not.
#[test]
fn a_client_tries_again_until_the_zap_handler_answers() {
    for bad_answer_first in [false, true] {
        let ctx = zmq_ctx_new();
        let bad = bad_answer_first.then(|| start_zap_handler(ctx, ZMQ_REP, |_| vec![vec![]]));
        let pull = zmq_socket(ctx, ZMQ_PULL);
        helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
        helpers::set_timeouts(pull, 5000);
        let addr = helpers::bind_random_tcp(pull);

        let push = zmq_socket(ctx, ZMQ_PUSH);
        set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
        set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
        helpers::set_timeouts(push, 5000);
        assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
        match bad {
            Some(bad) => drop(bad.join().unwrap()),
            None => std::thread::sleep(std::time::Duration::from_millis(100)),
        }

        let zap = start_plain_zap_handler(ctx);
        assert_eq!(zmq_send(push, b"late".as_ptr().cast(), 4, 0), 4);
        let mut buf = [0u8; 16];
        assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 4);

        zap.join().unwrap();
        zmq_close(push);
        zmq_close(pull);
        zmq_ctx_term(ctx);
    }
}

#[test]
fn zap_endpoint_requires_a_dedicated_rep_or_router_socket() {
    let ctx = zmq_ctx_new();

    let push = zmq_socket(ctx, ZMQ_PUSH);
    assert_eq!(zmq_bind(push, c"inproc://zeromq.zap.01".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    let zap = zmq_socket(ctx, ZMQ_REP);
    assert_eq!(zmq_bind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);
    assert_eq!(zmq_bind(zap, c"tcp://127.0.0.1:0".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(zmq_unbind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);
    assert_eq!(zmq_bind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);

    assert_eq!(zmq_unbind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);
    let router = zmq_socket(ctx, ZMQ_ROUTER);
    assert_eq!(zmq_bind(router, c"inproc://zeromq.zap.01".as_ptr()), 0);

    let regular = zmq_socket(ctx, ZMQ_REP);
    let _ = helpers::bind_random_tcp(regular);
    assert_eq!(zmq_bind(regular, c"inproc://zeromq.zap.01".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(regular);
    zmq_close(router);
    zmq_close(zap);
    zmq_close(push);
    zmq_ctx_term(ctx);
}

#[test]
fn zap_and_plain_string_options_enforce_rfc_limits() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, ZMQ_PULL);
    let too_long = [b'x'; 256];
    let non_ascii = [0x80u8];

    assert_eq!(
        zmq_setsockopt(
            socket,
            ZMQ_ZAP_DOMAIN,
            too_long.as_ptr().cast(),
            too_long.len(),
        ),
        -1
    );

    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(
        zmq_setsockopt(
            socket,
            ZMQ_ZAP_DOMAIN,
            non_ascii.as_ptr().cast(),
            non_ascii.len(),
        ),
        -1
    );

    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(
        zmq_setsockopt(socket, ZMQ_PLAIN_USERNAME, b"has space".as_ptr().cast(), 9,),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(
        zmq_setsockopt(
            socket,
            ZMQ_IDENTITY,
            too_long.as_ptr().cast(),
            too_long.len(),
        ),
        -1
    );

    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    let enforced = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(enforced, ZMQ_ZAP_ENFORCE_DOMAIN, 1);
    assert_eq!(get_i32(enforced, ZMQ_ZAP_ENFORCE_DOMAIN), 1);
    assert_eq!(zmq_bind(enforced, c"tcp://127.0.0.1:0".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(enforced);
    zmq_close(socket);
    zmq_ctx_term(ctx);
}

/// Bind a CURVE server without a ZAP domain, send it one message, and return
/// what the handler was asked and what the server received.
fn curve_server_without_domain(status: &'static [u8], late_handler: bool) -> (Vec<Vec<u8>>, i32) {
    let mut keys = [[0u8; 41]; 4];
    for [public, secret] in keys.as_chunks_mut().0 {
        zmq_curve_keypair(public.as_mut_ptr().cast(), secret.as_mut_ptr().cast());
    }
    let [server_public, server_secret, client_public, client_secret] = &keys;

    let ctx = zmq_ctx_new();
    let handler = || {
        start_zap_handler(ctx, ZMQ_REP, move |request| {
            vec![
                b"1.0".to_vec(),
                request[1].clone(),
                status.to_vec(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ]
        })
    };
    let early = (!late_handler).then(handler);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_CURVE_SERVER, 1);
    set_bytes(pull, ZMQ_CURVE_SECRETKEY, &server_secret[..40]);
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 500);
    helpers::set_int_opt(pull, ZMQ_LINGER, 0);
    let addr = helpers::bind_random_tcp(pull);
    let zap = early.unwrap_or_else(handler);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_CURVE_PUBLICKEY, &client_public[..40]);
    set_bytes(push, ZMQ_CURVE_SECRETKEY, &client_secret[..40]);
    set_bytes(push, ZMQ_CURVE_SERVERKEY, &server_public[..40]);
    helpers::set_int_opt(push, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    let _ = zmq_send(push, b"curve".as_ptr().cast(), 5, 0);

    let request = zap.join().unwrap();
    let mut buf = [0u8; 16];
    let received = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
    (request, received)
}

/// As in libzmq, a CURVE server asks a bound handler also without a domain. An
/// allowlist would otherwise let every key pair in.
#[test]
fn curve_server_without_a_domain_asks_the_zap_handler() {
    for late_handler in [false, true] {
        for (status, expected) in [(b"400", -1), (b"200", 5)] {
            let (request, received) = curve_server_without_domain(status, late_handler);
            assert_eq!(request[2], b"", "the domain");
            assert_eq!(request[5], b"CURVE");
            assert_eq!(received, expected, "late handler: {late_handler}");
        }
    }
}

#[test]
fn plain_server_without_a_domain_asks_the_zap_handler() {
    let ctx = zmq_ctx_new();
    let zap = start_plain_zap_handler(ctx);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    helpers::set_timeouts(pull, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"secret");
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    assert_eq!(zmq_send(push, b"plain".as_ptr().cast(), 5, 0), 5);

    let request = zap.join().unwrap();
    assert_eq!(request[2], b"", "the domain");
    assert_eq!(request[6], b"alice");
    let mut buf = [0u8; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), 5);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_server_honors_zap_rejection() {
    let ctx = zmq_ctx_new();
    let (refuse, refusal) = std::sync::mpsc::channel();
    let zap = start_plain_zap_handler_with_status(ctx, b"400", refusal);
    let pull = zmq_socket(ctx, ZMQ_PULL);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 300);
    helpers::set_int_opt(pull, ZMQ_LINGER, 0);
    let addr = helpers::bind_random_tcp(pull);

    let push = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(push, ZMQ_PLAIN_USERNAME, b"mallory");
    set_bytes(push, ZMQ_PLAIN_PASSWORD, b"wrong");
    helpers::set_int_opt(push, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(push, addr.as_ptr()), 0);
    // Queue it first: a refusal ends the connect, and then a send waits for
    // another peer.
    assert_eq!(zmq_send(push, b"denied".as_ptr().cast(), 6, 0), 6);
    refuse.send(()).unwrap();
    let request = zap.join().unwrap();
    assert_eq!(request[6], b"mallory");
    assert_eq!(request[7], b"wrong");

    let mut buf = [0u8; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn a_curve_key_does_not_replace_a_fixed_plain_allowlist() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let credentials = [plain_credential(b"alice", b"secret")];
    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, credentials.as_ptr(), credentials.len()),
        0
    );
    set_bytes(pull, ZMQ_CURVE_SECRETKEY, &[7; 32]);
    assert_eq!(get_i32(pull, ZMQ_CURVE_SERVER), 0);
    assert_eq!(zmq_bind(pull, c"tcp://127.0.0.1:*".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn omq_fixed_plain_credential_allowlist_is_enforced_without_zap() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let credentials = [
        plain_credential(b"alice", b"secret"),
        plain_credential(b"bob", b"hunter2"),
    ];
    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, credentials.as_ptr(), credentials.len()),
        0
    );
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 5000);
    let addr = helpers::bind_random_tcp(pull);

    let alice = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(alice, ZMQ_PLAIN_USERNAME, b"alice");
    set_bytes(alice, ZMQ_PLAIN_PASSWORD, b"secret");
    assert_eq!(zmq_connect(alice, addr.as_ptr()), 0);
    assert_eq!(zmq_send(alice, b"alice".as_ptr().cast(), 5, 0), 5);

    let bob = zmq_socket(ctx, ZMQ_PUSH);
    set_bytes(bob, ZMQ_PLAIN_USERNAME, b"bob");
    set_bytes(bob, ZMQ_PLAIN_PASSWORD, b"hunter2");
    assert_eq!(zmq_connect(bob, addr.as_ptr()), 0);
    assert_eq!(zmq_send(bob, b"bob".as_ptr().cast(), 3, 0), 3);

    let mut buf = [0u8; 16];
    let first_len = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert!(matches!(first_len, 3 | 5));
    let first = buf[..first_len as usize].to_vec();
    let second_len = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert!(matches!(second_len, 3 | 5));
    let second = buf[..second_len as usize].to_vec();
    assert!((first == b"alice" && second == b"bob") || (first == b"bob" && second == b"alice"));

    zmq_close(alice);
    zmq_close(bob);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn omq_fixed_plain_credentials_validate_c_inputs() {
    let ctx = zmq_ctx_new();
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let valid = plain_credential(b"alice", b"secret");

    assert_eq!(
        omq_socket_set_plain_server_credentials(std::ptr::null_mut(), &raw const valid, 1),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, std::ptr::null(), 1),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    let null_username = OmqPlainCredential {
        username: std::ptr::null(),
        username_size: 1,
        password: b"secret".as_ptr(),
        password_size: 6,
    };
    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, &raw const null_username, 1),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EFAULT);

    let invalid_ascii = plain_credential(b"alice smith", b"secret");
    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, &raw const invalid_ascii, 1),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    let non_ascii = plain_credential(b"alice", b"secr\xc3\xa9t");
    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, &raw const non_ascii, 1),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    let overlong = OmqPlainCredential {
        username: b"x".as_ptr(),
        username_size: 256,
        password: b"secret".as_ptr(),
        password_size: 6,
    };
    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, &raw const overlong, 1),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, std::ptr::null(), 0),
        0
    );
    assert_eq!(get_i32(pull, ZMQ_PLAIN_SERVER), 1);

    let _addr = helpers::bind_random_tcp(pull);
    assert_eq!(
        omq_socket_set_plain_server_credentials(pull, std::ptr::null(), 0),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn plain_zap_rep_keeps_queued_request_routes_and_properties_together() {
    let ctx = zmq_ctx_new();
    let context_address = ctx as usize;
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);

    let zap = std::thread::spawn(move || {
        let handler = zmq_socket(context_address as *mut c_void, ZMQ_REP);
        helpers::set_timeouts(handler, 5000);
        assert_eq!(zmq_bind(handler, c"inproc://zeromq.zap.01".as_ptr()), 0);
        ready_tx.send(()).unwrap();

        for _ in 0..2 {
            let request = recv_multipart(handler);
            assert_eq!(request.len(), 8);
            send_multipart(
                handler,
                &[b"1.0", &request[1], b"200", b"OK", &request[6], b""],
            );
        }

        assert_eq!(zmq_close(handler), 0);
    });

    ready_rx.recv().unwrap();
    let rep = zmq_socket(ctx, ZMQ_REP);
    helpers::set_int_opt(rep, ZMQ_LINGER, 0);
    helpers::set_int_opt(rep, ZMQ_PLAIN_SERVER, 1);
    set_bytes(rep, ZMQ_ZAP_DOMAIN, b"global");
    helpers::set_timeouts(rep, 5000);
    let endpoint = helpers::bind_random_tcp(rep);
    let clients = [zmq_socket(ctx, ZMQ_REQ), zmq_socket(ctx, ZMQ_REQ)];

    for (client, user) in clients.iter().zip([b"alice".as_slice(), b"bob".as_slice()]) {
        helpers::set_int_opt(*client, ZMQ_LINGER, 0);
        set_bytes(*client, ZMQ_PLAIN_USERNAME, user);
        set_bytes(*client, ZMQ_PLAIN_PASSWORD, b"secret");
        helpers::set_timeouts(*client, 5000);
        assert_eq!(zmq_connect(*client, endpoint.as_ptr()), 0);
        assert_eq!(
            zmq_send(*client, user.as_ptr().cast(), user.len(), 0),
            i32::try_from(user.len()).unwrap()
        );
    }

    zap.join().unwrap();
    // Both connections have queued requests; each body keeps its own ZAP ID.
    for _ in 0..2 {
        let mut request = ZmqMsg::new();
        assert!(zmq_msg_recv(request.0.as_mut_ptr().cast(), rep, 0) > 0);
        let body = msg_bytes(&mut request);
        assert_eq!(msg_property(&request, c"User-Id"), Some(body.clone()));
        assert_eq!(
            zmq_send(rep, body.as_ptr().cast(), body.len(), 0),
            i32::try_from(body.len()).unwrap()
        );
        assert_eq!(zmq_msg_close(request.0.as_mut_ptr().cast()), 0);
    }

    for (client, expected) in clients.iter().zip([b"alice".as_slice(), b"bob".as_slice()]) {
        let mut reply = [0_u8; 8];
        assert_eq!(
            zmq_recv(*client, reply.as_mut_ptr().cast(), reply.len(), 0),
            i32::try_from(expected.len()).unwrap()
        );
        assert_eq!(&reply[..expected.len()], expected);
        assert_eq!(zmq_close(*client), 0);
    }

    assert_eq!(zmq_close(rep), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}
