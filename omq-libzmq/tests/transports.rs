//! Transport tests: IPC, IPC abstract namespace, lz4+tcp, zstd+tcp.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CString, c_void};
use std::time::{Duration, Instant};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_disconnect, zmq_recv,
    zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PUSH: i32 = 8;
const ZMQ_PULL: i32 = 7;
const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_WSS_KEY_PEM: i32 = 103;
const ZMQ_WSS_CERT_PEM: i32 = 104;
const ZMQ_WSS_TRUST_PEM: i32 = 105;
const ZMQ_WSS_HOSTNAME: i32 = 106;
const ZMQ_WSS_TRUST_SYSTEM: i32 = 107;
const OMQ_CONNECT_RESOLVE: i32 = 1022;

/// Publish `msg` until `sub` receives it. PUB drops messages sent before
/// the subscription arrives, so a single send races the connection.
fn publish_until_received(pub_: *mut c_void, sub: *mut c_void, msg: &[u8]) {
    helpers::set_timeouts(sub, 100);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut buf = [0u8; 64];

    loop {
        let len = i32::try_from(msg.len()).unwrap();
        assert_eq!(zmq_send(pub_, msg.as_ptr().cast(), msg.len(), 0), len);
        let rc = zmq_recv(sub, buf.as_mut_ptr().cast(), buf.len(), 0);

        if rc >= 0 {
            assert_eq!(&buf[..usize::try_from(rc).unwrap()], msg);
            return;
        }

        assert!(Instant::now() < deadline, "SUB never received the message");
    }
}

fn set_bytes(sock: *mut c_void, opt: i32, data: &[u8]) {
    assert_eq!(
        zmq_setsockopt(sock, opt, data.as_ptr().cast(), data.len()),
        0,
        "setsockopt {opt} failed, errno={}",
        omq_zmq::zmq_errno()
    );
}

fn test_tls_chain() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let mut ca_params = rcgen::CertificateParams::default();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = rcgen::Issuer::new(ca_params, ca_key);

    let server_key = rcgen::KeyPair::generate().unwrap();
    let mut server_params = rcgen::CertificateParams::new(vec!["127.0.0.1".into()]).unwrap();
    server_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let server_cert = server_params.signed_by(&server_key, &ca_issuer).unwrap();

    (
        server_cert.pem().into_bytes(),
        server_key.serialize_pem().into_bytes(),
        ca_cert.pem().into_bytes(),
    )
}

/// Generate platform-specific IPC endpoint for testing.
/// - Windows: named pipe format (`ipc://name`)
/// - Linux: abstract namespace (`ipc://@name`)
/// - Other Unix: filesystem (`ipc:///tmp/name.sock`)
fn ipc_test_endpoint(name: &str) -> String {
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let suffix = format!("{name}-{pid}-{nanos}");

    #[cfg(target_os = "windows")]
    {
        format!("ipc://omq-libzmq-{suffix}")
    }

    #[cfg(target_os = "linux")]
    {
        format!("ipc://@omq-libzmq-{suffix}")
    }

    #[cfg(not(any(target_os = "windows", target_os = "linux")))]
    {
        format!("ipc:///tmp/omq-libzmq-{suffix}.sock")
    }
}

// --- IPC (cross-platform) ---

#[cfg(unix)]
#[test]
fn an_ipc_path_that_no_socket_address_holds_is_refused() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let long = CString::new(format!("ipc:///tmp/{}", "x".repeat(200))).unwrap();

    assert_eq!(zmq_bind(push, long.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::ENAMETOOLONG);
    assert_eq!(zmq_connect(push, long.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::ENAMETOOLONG);

    zmq_close(push);
    zmq_ctx_term(ctx);
}

/// The dial goes on until the name resolves, and it is there to be ended.
#[test]
fn a_connect_does_not_need_the_host_name_to_resolve() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let endpoint = c"tcp://omq-later.invalid:5555".as_ptr();

    assert_eq!(zmq_connect(push, endpoint), 0);
    assert_eq!(zmq_disconnect(push, endpoint), 0);
    // This is no name, so it never will.
    assert_eq!(zmq_connect(push, c"tcp://*:5555".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);

    // A program can also ask for the answer of the first lookup.
    helpers::set_int_opt(push, OMQ_CONNECT_RESOLVE, 1);
    assert_eq!(zmq_connect(push, endpoint), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EIO);
    zmq_close(push);
    zmq_ctx_term(ctx);
}

/// `ipc://*` binds a path that nobody else has.
#[test]
fn an_ipc_wildcard_binds_a_path_of_its_own() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let bound = [(); 2].map(|()| {
        let pull = zmq_socket(ctx, ZMQ_PULL);
        helpers::set_timeouts(pull, 5000);
        assert_eq!(zmq_bind(pull, c"ipc://*".as_ptr()), 0);
        let endpoint = helpers::last_endpoint(pull);
        #[cfg(unix)]
        assert_user_only(ipc_path(&endpoint));
        (pull, endpoint)
    });
    assert_ne!(bound[0].1, bound[1].1);

    assert_eq!(zmq_connect(push, bound[1].1.as_ptr()), 0);
    assert_eq!(zmq_send(push, [7].as_ptr().cast(), 1, 0), 1);
    assert_eq!(recv_byte(bound[1].0), Some(7));

    zmq_close(push);
    for (pull, endpoint) in bound {
        zmq_close(pull);
        assert!(!ipc_path(&endpoint).exists());
    }
    zmq_ctx_term(ctx);
}

fn ipc_path(endpoint: &std::ffi::CStr) -> &std::path::Path {
    let path = endpoint.to_str().unwrap().strip_prefix("ipc://").unwrap();
    std::path::Path::new(path)
}

/// With a umask of 0, as many daemons have, every user could connect.
#[cfg(unix)]
fn assert_user_only(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "{mode:o}");
}

#[test]
fn ipc_push_pull() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new(ipc_test_endpoint("push-pull")).unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));
    helpers::set_timeouts(push, 2000);
    helpers::set_timeouts(pull, 2000);

    let rc = zmq_send(push, b"ipc-msg".as_ptr().cast(), 7, 0);
    assert_eq!(rc, 7);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 7);
    assert_eq!(&buf[..7], b"ipc-msg");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

// --- IPC PUB/SUB (cross-platform) ---

#[test]
fn ipc_pub_sub() {
    let ctx = zmq_ctx_new();
    let pub_ = zmq_socket(ctx, ZMQ_PUB);
    let sub = zmq_socket(ctx, ZMQ_SUB);

    let addr = CString::new(ipc_test_endpoint("pub-sub")).unwrap();
    zmq_bind(pub_, addr.as_ptr());
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0);
    zmq_connect(sub, addr.as_ptr());
    publish_until_received(pub_, sub, b"ipc-pub");

    zmq_close(sub);
    zmq_close(pub_);
    zmq_ctx_term(ctx);
}

// --- IPC (abstract namespace, Linux) ---

#[cfg(target_os = "linux")]
#[test]
fn ipc_abstract_namespace() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = CString::new(format!("ipc://@omq-libzmq-abstract-{}", std::process::id())).unwrap();
    zmq_bind(pull, addr.as_ptr());
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));
    helpers::set_timeouts(push, 2000);
    helpers::set_timeouts(pull, 2000);

    let rc = zmq_send(push, b"abstract".as_ptr().cast(), 8, 0);
    assert_eq!(rc, 8);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 8);
    assert_eq!(&buf[..8], b"abstract");

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[cfg(target_os = "linux")]
#[test]
fn ipc_abstract_pub_sub() {
    let ctx = zmq_ctx_new();
    let pub_ = zmq_socket(ctx, ZMQ_PUB);
    let sub = zmq_socket(ctx, ZMQ_SUB);

    let addr = CString::new(format!(
        "ipc://@omq-libzmq-abstract-ps-{}",
        std::process::id()
    ))
    .unwrap();
    zmq_bind(pub_, addr.as_ptr());
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0);
    zmq_connect(sub, addr.as_ptr());
    publish_until_received(pub_, sub, b"ipc-pub");

    zmq_close(sub);
    zmq_close(pub_);
    zmq_ctx_term(ctx);
}

// --- tcp pub/sub (cross-platform) ---

#[test]
fn tcp_pub_sub() {
    let ctx = zmq_ctx_new();
    let pub_ = zmq_socket(ctx, ZMQ_PUB);
    let sub = zmq_socket(ctx, ZMQ_SUB);

    let addr = helpers::bind_random_tcp(pub_);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0);
    zmq_connect(sub, addr.as_ptr());
    publish_until_received(pub_, sub, b"tcp-pub");

    zmq_close(sub);
    zmq_close(pub_);
    zmq_ctx_term(ctx);
}

#[test]
fn tcp_pub_sub_multiple_subscribers() {
    let ctx = zmq_ctx_new();
    let pub_ = zmq_socket(ctx, ZMQ_PUB);
    let sub1 = zmq_socket(ctx, ZMQ_SUB);
    let sub2 = zmq_socket(ctx, ZMQ_SUB);

    let addr = helpers::bind_random_tcp(pub_);
    zmq_setsockopt(sub1, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0);
    zmq_setsockopt(sub2, ZMQ_SUBSCRIBE, b"".as_ptr().cast(), 0);
    zmq_connect(sub1, addr.as_ptr());
    zmq_connect(sub2, addr.as_ptr());
    publish_until_received(pub_, sub1, b"multi");
    publish_until_received(pub_, sub2, b"multi");

    zmq_close(sub1);
    zmq_close(sub2);
    zmq_close(pub_);
    zmq_ctx_term(ctx);
}

// --- WSS TLS option wiring ---

#[test]
fn wss_push_pull_with_tls_options() {
    let (cert_pem, key_pem, ca_pem) = test_tls_chain();

    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    helpers::set_int_opt(push, ZMQ_LINGER, 0);
    helpers::set_int_opt(pull, ZMQ_LINGER, 0);
    helpers::set_timeouts(push, 2000);
    helpers::set_timeouts(pull, 2000);

    set_bytes(pull, ZMQ_WSS_CERT_PEM, &cert_pem);
    set_bytes(pull, ZMQ_WSS_KEY_PEM, &key_pem);

    let bind_addr = CString::new("wss://127.0.0.1:0/").unwrap();
    assert_eq!(
        zmq_bind(pull, bind_addr.as_ptr()),
        0,
        "wss bind failed, errno={}",
        omq_zmq::zmq_errno()
    );
    let addr = helpers::last_endpoint(pull);

    helpers::set_int_opt(push, ZMQ_WSS_TRUST_SYSTEM, 0);
    set_bytes(push, ZMQ_WSS_TRUST_PEM, &ca_pem);
    set_bytes(push, ZMQ_WSS_HOSTNAME, b"127.0.0.1");

    assert_eq!(
        zmq_connect(push, addr.as_ptr()),
        0,
        "wss connect failed, errno={}",
        omq_zmq::zmq_errno()
    );
    std::thread::sleep(Duration::from_millis(300));

    let payload = b"wss-c-abi";
    assert_eq!(
        zmq_send(push, payload.as_ptr().cast(), payload.len(), 0),
        i32::try_from(payload.len()).unwrap(),
        "wss send failed, errno={}",
        omq_zmq::zmq_errno()
    );

    let mut buf = [0u8; 64];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(
        rc,
        i32::try_from(payload.len()).unwrap(),
        "wss recv failed, errno={}",
        omq_zmq::zmq_errno()
    );
    assert_eq!(&buf[..payload.len()], payload);

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

// --- lz4+tcp compression ---

#[test]
fn lz4_tcp_push_pull() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = helpers::bind_random_lz4_tcp(pull);
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(100));
    helpers::set_timeouts(push, 2000);
    helpers::set_timeouts(pull, 2000);

    let payload = vec![0x42u8; 4096];
    let rc = zmq_send(push, payload.as_ptr().cast(), payload.len(), 0);
    assert_eq!(rc, 4096);

    let mut buf = vec![0u8; 8192];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 4096);
    assert!(buf[..4096].iter().all(|&b| b == 0x42));

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

#[test]
fn lz4_tcp_multiple_messages() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = helpers::bind_random_lz4_tcp(pull);
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(100));
    helpers::set_timeouts(push, 2000);
    helpers::set_timeouts(pull, 2000);

    for i in 0u8..10 {
        let msg = vec![i; 256];
        zmq_send(push, msg.as_ptr().cast(), msg.len(), 0);
    }

    let mut buf = [0u8; 512];
    for i in 0u8..10 {
        let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!(rc, 256, "lz4 recv {i}");
        assert!(buf[..256].iter().all(|&b| b == i), "lz4 content {i}");
    }

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

// --- zstd+tcp compression ---

#[test]
fn zstd_tcp_push_pull() {
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    let pull = zmq_socket(ctx, ZMQ_PULL);

    let addr = helpers::bind_random_zstd_tcp(pull);
    zmq_connect(push, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(100));
    helpers::set_timeouts(push, 2000);
    helpers::set_timeouts(pull, 2000);

    let payload = vec![0x37u8; 4096];
    let rc = zmq_send(push, payload.as_ptr().cast(), payload.len(), 0);
    assert_eq!(rc, 4096);

    let mut buf = vec![0u8; 8192];
    let rc = zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 4096);
    assert!(buf[..4096].iter().all(|&b| b == 0x37));

    zmq_close(push);
    zmq_close(pull);
    zmq_ctx_term(ctx);
}

// --- Endpoints that go ---

fn send_byte(sock: *mut c_void, byte: u8) -> i32 {
    // More than a connection takes at once.
    let body = vec![byte; 50_000];
    zmq_send(sock, body.as_ptr().cast(), body.len(), ZMQ_DONTWAIT)
}

fn recv_byte(sock: *mut c_void) -> Option<u8> {
    let mut byte = 0;
    let rc = zmq_recv(sock, (&raw mut byte).cast(), 1, 0);
    (rc > 0).then_some(byte)
}

#[test]
fn an_endpoint_in_use_has_the_errno_of_libzmq() {
    let ctx = zmq_ctx_new();
    let [first, second] = [(); 2].map(|()| zmq_socket(ctx, ZMQ_PULL));
    let ipc = CString::new(ipc_test_endpoint("in-use")).unwrap();
    assert_eq!(zmq_bind(first, ipc.as_ptr()), 0);
    let tcp = helpers::bind_random_tcp(first);

    for endpoint in [ipc, tcp] {
        assert_eq!(zmq_bind(second, endpoint.as_ptr()), -1, "{endpoint:?}");
        assert_eq!(omq_zmq::zmq_errno(), libc::EADDRINUSE, "{endpoint:?}");
    }

    zmq_close(first);
    zmq_close(second);
    zmq_ctx_term(ctx);
}

/// `zmq_close()` frees the endpoints of a socket before it returns, also if
/// its output lingers. A Windows pipe keeps its name as long as a connection.
#[test]
fn a_closed_socket_leaves_its_endpoint_to_the_next_one() {
    let ctx = zmq_ctx_new();
    let ipc = CString::new(ipc_test_endpoint("rebind")).unwrap();
    let transports = if cfg!(windows) {
        &[true][..]
    } else {
        &[false, true]
    };
    for &tcp in transports {
        let old = zmq_socket(ctx, ZMQ_PUSH);
        let pull = zmq_socket(ctx, ZMQ_PULL);
        helpers::set_timeouts(old, 5000);
        helpers::set_timeouts(pull, 5000);
        helpers::set_int_opt(pull, ZMQ_RCVHWM, 1);
        let addr = if tcp {
            helpers::bind_random_tcp(old)
        } else {
            assert_eq!(zmq_bind(old, ipc.as_ptr()), 0);
            ipc.clone()
        };
        assert_eq!(zmq_connect(pull, addr.as_ptr()), 0);
        assert_eq!(zmq_send(old, [0].as_ptr().cast(), 1, 0), 1);
        for byte in 1..250 {
            assert_eq!(send_byte(old, byte), 50_000);
        }
        zmq_close(old);

        let new = zmq_socket(ctx, ZMQ_PUSH);
        assert_eq!(zmq_bind(new, addr.as_ptr()), 0);
        for byte in 0..250 {
            assert_eq!(recv_byte(pull), Some(byte));
        }

        zmq_close(new);
        zmq_close(pull);
    }
    zmq_ctx_term(ctx);
}
