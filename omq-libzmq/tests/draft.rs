//! Draft socket types: SERVER/CLIENT, RADIO/DISH, SCATTER/GATHER, PEER, CHANNEL.
#![allow(clippy::borrow_as_ptr, clippy::ref_as_ptr)]

mod helpers;

use std::ffi::{CString, c_void};
use std::mem::size_of;
use std::time::{Duration, Instant};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_connect_peer, zmq_ctx_new, zmq_ctx_term,
    zmq_disconnect_peer, zmq_getsockopt, zmq_join, zmq_leave, zmq_msg_close, zmq_msg_data,
    zmq_msg_group, zmq_msg_init, zmq_msg_init_buffer, zmq_msg_recv, zmq_msg_routing_id,
    zmq_msg_send, zmq_msg_set_group, zmq_msg_set_routing_id, zmq_msg_size, zmq_recv, zmq_send,
    zmq_setsockopt, zmq_socket, zmq_unbind,
};

const ZMQ_IPV6: i32 = 42;
const ZMQ_SERVER: i32 = 12;
const ZMQ_CLIENT: i32 = 13;
const ZMQ_RADIO: i32 = 14;
const ZMQ_DISH: i32 = 15;
const ZMQ_GATHER: i32 = 16;
const ZMQ_SCATTER: i32 = 17;
const ZMQ_PEER: i32 = 19;
const ZMQ_CHANNEL: i32 = 20;
const ZMQ_RCVMORE: i32 = 13;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_TYPE: i32 = 16;
const ZMQ_IDENTITY: i32 = 5;
const ZMQ_ROUTER_MANDATORY: i32 = 33;
const ZMQ_ZAP_DOMAIN: i32 = 55;

const ZMQ_MSG_WORDS: usize = 64 / size_of::<usize>();

#[repr(C)]
struct ZmqMsg([usize; ZMQ_MSG_WORDS]);

impl ZmqMsg {
    fn zeroed() -> Self {
        Self([0; ZMQ_MSG_WORDS])
    }
}

fn radio_send(sock: *mut c_void, group: &std::ffi::CStr, data: &[u8]) -> i32 {
    let mut m = ZmqMsg::zeroed();
    zmq_msg_init_buffer(m.0.as_mut_ptr().cast(), data.as_ptr().cast(), data.len());
    zmq_msg_set_group(m.0.as_mut_ptr().cast(), group.as_ptr());
    let rc = zmq_msg_send(m.0.as_mut_ptr().cast(), sock, 0);

    if rc < 0 {
        zmq_msg_close(m.0.as_mut_ptr().cast());
    }

    rc
}

fn get_type(sock: *mut c_void) -> i32 {
    let mut v: i32 = 0;
    let mut sz = size_of::<i32>();
    zmq_getsockopt(sock, ZMQ_TYPE, (&mut v as *mut i32).cast(), &mut sz);

    v
}

fn rcvmore(sock: *mut c_void) -> bool {
    let mut v: i32 = 0;
    let mut sz = size_of::<i32>();
    zmq_getsockopt(sock, ZMQ_RCVMORE, (&mut v as *mut i32).cast(), &mut sz);

    v != 0
}

/// Sends `[identity, body]` from a PEER with `ZMQ_ROUTER_MANDATORY` set. A
/// send fails with `EHOSTUNREACH` until the socket has registered the route
/// to `identity`, so this retries until it routes or two seconds pass.
fn send_when_routable(sock: *mut c_void, identity: &[u8], body: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(2);

    loop {
        let rc = zmq_send(sock, identity.as_ptr().cast(), identity.len(), ZMQ_SNDMORE);
        let rc = if rc < 0 {
            rc
        } else {
            zmq_send(sock, body.as_ptr().cast(), body.len(), 0)
        };

        if rc >= 0 {
            assert_eq!(rc as usize, body.len());
            return;
        }

        let errno = omq_zmq::zmq_errno();
        assert_eq!(
            errno,
            libc::EHOSTUNREACH,
            "PEER send failed (errno={errno})"
        );
        assert!(Instant::now() < deadline, "no route to {identity:?}");

        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn peer_connect_peer_stubs_return_enotsup() {
    let ctx = zmq_ctx_new();
    let peer = zmq_socket(ctx, ZMQ_PEER);
    assert!(!peer.is_null());

    let addr = CString::new("inproc://peer-connect-peer-stub").unwrap();
    assert_eq!(zmq_connect_peer(peer, addr.as_ptr()), 0);
    assert_eq!(omq_zmq::zmq_errno(), libc::ENOTSUP);
    assert_eq!(zmq_disconnect_peer(peer, 1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::ENOTSUP);

    zmq_close(peer);
    zmq_ctx_term(ctx);
}

/// SERVER/CLIENT: SERVER receives and replies with routing metadata.
#[test]
fn server_client_roundtrip() {
    let ctx = zmq_ctx_new();
    let server = zmq_socket(ctx, ZMQ_SERVER);
    let client = zmq_socket(ctx, ZMQ_CLIENT);
    assert_eq!(get_type(server), ZMQ_SERVER);
    assert_eq!(get_type(client), ZMQ_CLIENT);

    let addr = CString::new("inproc://test-server-client").unwrap();
    zmq_bind(server, addr.as_ptr());
    zmq_connect(client, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_timeouts(server, 2000);
    helpers::set_timeouts(client, 2000);

    let rc = zmq_send(client, b"request".as_ptr().cast(), 7, 0);
    assert_eq!(rc, 7);

    // SERVER receives one body carrying a nonzero routing ID.
    let mut request = ZmqMsg::zeroed();
    assert_eq!(zmq_msg_init(request.0.as_mut_ptr().cast()), 0);
    assert_eq!(zmq_msg_recv(request.0.as_mut_ptr().cast(), server, 0), 7);
    let routing_id = zmq_msg_routing_id(request.0.as_ptr().cast());
    assert_ne!(routing_id, 0);
    assert_eq!(zmq_msg_size(request.0.as_ptr().cast()), 7);
    let request_data = zmq_msg_data(request.0.as_mut_ptr().cast()).cast::<u8>();
    // SAFETY: the message owns seven readable bytes until it is closed.
    assert_eq!(
        unsafe { std::slice::from_raw_parts(request_data, 7) },
        b"request"
    );
    zmq_msg_close(request.0.as_mut_ptr().cast());

    // SERVER replies by setting the received routing ID on one body.
    let mut reply = ZmqMsg::zeroed();
    assert_eq!(
        zmq_msg_init_buffer(reply.0.as_mut_ptr().cast(), b"reply".as_ptr().cast(), 5),
        0
    );
    assert_eq!(
        zmq_msg_set_routing_id(reply.0.as_mut_ptr().cast(), routing_id),
        0
    );
    assert_eq!(zmq_msg_send(reply.0.as_mut_ptr().cast(), server, 0), 5);

    let mut buf = [0u8; 64];
    let rc = zmq_recv(client, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 5);
    assert_eq!(&buf[..5], b"reply");

    zmq_close(client);
    zmq_close(server);
    zmq_ctx_term(ctx);
}

/// A SERVER message without a routing ID has no peer, as one with the routing ID
/// of a peer that is not there.
#[test]
fn server_message_without_a_peer_fails_with_ehostunreach() {
    let ctx = zmq_ctx_new();
    let server = zmq_socket(ctx, ZMQ_SERVER);
    let addr = CString::new("inproc://test-server-no-peer").unwrap();
    assert_eq!(zmq_bind(server, addr.as_ptr()), 0);

    assert_eq!(zmq_send(server, b"reply".as_ptr().cast(), 5, 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EHOSTUNREACH);

    let mut reply = ZmqMsg::zeroed();
    let msg = reply.0.as_mut_ptr().cast();
    assert_eq!(zmq_msg_init_buffer(msg, b"reply".as_ptr().cast(), 5), 0);
    for routing_id in [0, 1234] {
        if routing_id != 0 {
            assert_eq!(zmq_msg_set_routing_id(msg, routing_id), 0);
        }
        assert_eq!(zmq_msg_send(msg, server, 0), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EHOSTUNREACH);
        assert_eq!(zmq_msg_size(msg), 5, "the message is kept");
    }
    assert_eq!(zmq_msg_close(msg), 0);

    zmq_close(server);
    zmq_ctx_term(ctx);
}

/// Send from CLIENT until SERVER receives, and return the routing ID.
fn server_routing_id(server: *mut c_void, client: *mut c_void) -> u32 {
    for _ in 0..50 {
        assert_eq!(zmq_send(client, b"ping".as_ptr().cast(), 4, 0), 4);
        let mut msg = ZmqMsg::zeroed();
        assert_eq!(zmq_msg_init(msg.0.as_mut_ptr().cast()), 0);
        let rc = zmq_msg_recv(msg.0.as_mut_ptr().cast(), server, 0);
        let routing_id = zmq_msg_routing_id(msg.0.as_ptr().cast());
        zmq_msg_close(msg.0.as_mut_ptr().cast());

        if rc == 4 {
            return routing_id;
        }
    }

    panic!("SERVER received nothing");
}

/// SERVER closes one peer by routing ID; the CLIENT redials under a new one.
#[test]
fn server_disconnect_peer_by_routing_id() {
    let ctx = zmq_ctx_new();
    let server = zmq_socket(ctx, ZMQ_SERVER);
    let client = zmq_socket(ctx, ZMQ_CLIENT);
    let addr = helpers::bind_random_tcp(server);
    zmq_connect(client, addr.as_ptr());
    helpers::set_timeouts(server, 100);
    helpers::set_timeouts(client, 2000);

    let first = server_routing_id(server, client);
    assert_eq!(zmq_disconnect_peer(server, first), 0);
    assert_eq!(zmq_disconnect_peer(server, first), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EHOSTUNREACH);
    assert_eq!(zmq_disconnect_peer(server, 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EHOSTUNREACH);
    assert_eq!(zmq_disconnect_peer(client, 1), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::ENOTSUP);

    let second = server_routing_id(server, client);
    assert_ne!(second, first);

    zmq_close(client);
    zmq_close(server);
    zmq_ctx_term(ctx);
}

/// SCATTER/GATHER over TCP.
#[test]
fn scatter_gather_tcp() {
    let ctx = zmq_ctx_new();
    let scatter = zmq_socket(ctx, ZMQ_SCATTER);
    let gather = zmq_socket(ctx, ZMQ_GATHER);
    assert_eq!(get_type(scatter), ZMQ_SCATTER);
    assert_eq!(get_type(gather), ZMQ_GATHER);

    let addr = helpers::bind_random_tcp(gather);
    zmq_connect(scatter, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(100));
    helpers::set_timeouts(scatter, 2000);
    helpers::set_timeouts(gather, 2000);

    for i in 0u8..5 {
        let msg = [i; 4];
        let rc = zmq_send(scatter, msg.as_ptr().cast(), 4, 0);
        assert_eq!(rc, 4, "scatter send {i}");
    }

    let mut buf = [0u8; 64];
    for i in 0u8..5 {
        let rc = zmq_recv(gather, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert_eq!(rc, 4, "gather recv {i}");
        assert!(buf[..4].iter().all(|&b| b == i));
    }

    zmq_close(scatter);
    zmq_close(gather);
    zmq_ctx_term(ctx);
}

/// omq-libzmq SCATTER to native omq-tokio GATHER with a large single frame.
#[test]
fn scatter_to_tokio_gather_large_tcp() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .unwrap();

    rt.block_on(async {
        let gather =
            omq_tokio::Socket::new(omq_tokio::SocketType::Gather, omq_tokio::Options::default());
        let endpoint = gather.bind("tcp://127.0.0.1:0").await.unwrap();
        let endpoint = CString::new(endpoint.to_string()).unwrap();
        let payload = vec![0x5au8; 157_197];
        let expected = payload.clone();

        let sender = std::thread::spawn(move || {
            let ctx = zmq_ctx_new();
            let scatter = zmq_socket(ctx, ZMQ_SCATTER);
            helpers::set_timeouts(scatter, 2_000);
            assert_eq!(zmq_connect(scatter, endpoint.as_ptr()), 0);
            std::thread::sleep(Duration::from_millis(100));

            let expected_len = i32::try_from(payload.len()).unwrap();
            let rc = zmq_send(scatter, payload.as_ptr().cast(), payload.len(), 0);
            assert_eq!(rc, expected_len, "scatter send failed");

            zmq_close(scatter);
            zmq_ctx_term(ctx);
        });

        let msg = tokio::time::timeout(Duration::from_secs(2), gather.recv())
            .await
            .expect("GATHER receive timed out")
            .expect("GATHER receive failed");
        assert_eq!(msg.part_slice(0), Some(expected.as_slice()));
        sender.join().unwrap();
    });
}

/// RADIO/DISH with group membership.
#[test]
fn radio_dish_inproc() {
    let ctx = zmq_ctx_new();
    let radio = zmq_socket(ctx, ZMQ_RADIO);
    let dish = zmq_socket(ctx, ZMQ_DISH);
    assert_eq!(get_type(radio), ZMQ_RADIO);
    assert_eq!(get_type(dish), ZMQ_DISH);

    let addr = CString::new("inproc://test-radio-dish").unwrap();
    zmq_bind(radio, addr.as_ptr());

    let group = CString::new("weather").unwrap();
    zmq_join(dish, group.as_ptr());
    zmq_connect(dish, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));
    helpers::set_timeouts(dish, 2000);

    radio_send(radio, c"weather", b"weather sunny");

    let mut buf = [0u8; 64];
    let rc = zmq_recv(dish, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 13, "dish recv failed (errno={})", omq_zmq::zmq_errno());
    assert_eq!(&buf[..13], b"weather sunny");

    zmq_close(dish);
    zmq_close(radio);
    zmq_ctx_term(ctx);
}

/// RADIO/DISH: messages to non-joined groups are filtered.
#[test]
fn radio_dish_filtered() {
    let ctx = zmq_ctx_new();
    let radio = zmq_socket(ctx, ZMQ_RADIO);
    let dish = zmq_socket(ctx, ZMQ_DISH);

    let addr = CString::new("inproc://test-radio-dish-filter").unwrap();
    zmq_bind(radio, addr.as_ptr());

    let sports = CString::new("sports").unwrap();
    zmq_join(dish, sports.as_ptr());
    zmq_connect(dish, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(50));
    helpers::set_timeouts(dish, 500);

    radio_send(radio, c"news", b"news headline");
    radio_send(radio, c"sports", b"sports goal");

    let mut buf = [0u8; 64];
    let rc = zmq_recv(dish, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 11);
    assert_eq!(&buf[..11], b"sports goal");

    zmq_close(dish);
    zmq_close(radio);
    zmq_ctx_term(ctx);
}

/// Every socket takes `ZMQ_INVERT_MATCHING`, but it is about topics.
#[test]
fn a_radio_matches_groups_whatever_the_matching_of_topics() {
    const ZMQ_INVERT_MATCHING: i32 = 74;

    for endpoint in ["inproc://inverted-radio", "tcp://127.0.0.1:0"] {
        let ctx = zmq_ctx_new();
        let radio = zmq_socket(ctx, ZMQ_RADIO);
        let endpoint = CString::new(endpoint).unwrap();
        assert_eq!(zmq_bind(radio, endpoint.as_ptr()), 0);
        let dish = zmq_socket(ctx, ZMQ_DISH);
        helpers::set_timeouts(dish, 100);
        assert_eq!(zmq_join(dish, c"sports".as_ptr()), 0);
        let endpoint = helpers::last_endpoint(radio);
        assert_eq!(zmq_connect(dish, endpoint.as_ptr()), 0);
        assert_eq!(recv_in_group(radio, dish, c"sports"), b"body");

        for inverted in [1, 0] {
            helpers::set_int_opt(radio, ZMQ_INVERT_MATCHING, inverted);
            radio_send(radio, c"news", b"news headline");
            radio_send(radio, c"sports", b"sports goal");
            let mut buf = [0u8; 64];
            let rc = zmq_recv(dish, buf.as_mut_ptr().cast(), buf.len(), 0);
            assert_eq!(rc, 11, "{endpoint:?} {inverted}");
            assert_eq!(&buf[..11], b"sports goal");
        }

        zmq_close(dish);
        zmq_close(radio);
        zmq_ctx_term(ctx);
    }
}

/// Send `body` to `group` until the DISH receives a message of that group;
/// return the body it got. A RADIO drops messages until the join arrived.
fn recv_in_group(radio: *mut c_void, dish: *mut c_void, group: &std::ffi::CStr) -> Vec<u8> {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        assert!(radio_send(radio, group, b"body") >= 0);
        let mut m = ZmqMsg::zeroed();
        let msg = m.0.as_mut_ptr().cast();
        zmq_msg_init(msg);
        if zmq_msg_recv(msg, dish, 0) >= 0 {
            // SAFETY: the live message owns its group string and payload.
            let (got, body) = unsafe {
                (
                    std::ffi::CStr::from_ptr(zmq_msg_group(msg)).to_owned(),
                    std::slice::from_raw_parts(zmq_msg_data(msg).cast::<u8>(), zmq_msg_size(msg))
                        .to_vec(),
                )
            };
            zmq_msg_close(msg);
            if got.as_c_str() == group {
                return body;
            }
            assert!(!got.is_empty(), "DISH receive dropped the group");
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no message in {group:?}"
        );
    }
}

/// `zmq_msg_group` reports the group of a received DISH message, also one
/// longer than the 11 bytes that fit inline in `zmq_msg_t`.
#[test]
fn dish_recv_reports_the_group() {
    let ctx = zmq_ctx_new();
    let radio = zmq_socket(ctx, ZMQ_RADIO);
    let dish = zmq_socket(ctx, ZMQ_DISH);
    let addr = CString::new("inproc://test-dish-group").unwrap();
    assert_eq!(zmq_bind(radio, addr.as_ptr()), 0);

    let long = CString::new("g".repeat(255)).unwrap();
    let groups = [c"weather", c"twelve-bytes", long.as_c_str()];
    for group in groups {
        assert_eq!(zmq_join(dish, group.as_ptr()), 0);
    }
    assert_eq!(zmq_connect(dish, addr.as_ptr()), 0);
    helpers::set_timeouts(dish, 100);

    for group in groups {
        assert_eq!(recv_in_group(radio, dish, group), b"body");
    }

    zmq_close(dish);
    zmq_close(radio);
    zmq_ctx_term(ctx);
}

/// A datagram has no handshake, so ZAP does not concern it. A DISH with a ZAP
/// domain receives its messages with metadata, and datagrams without any.
#[test]
fn dish_with_a_zap_domain_receives_datagrams() {
    let ctx = zmq_ctx_new();
    let radio = zmq_socket(ctx, ZMQ_RADIO);
    let dish = zmq_socket(ctx, ZMQ_DISH);
    let domain = b"global";
    let rc = zmq_setsockopt(dish, ZMQ_ZAP_DOMAIN, domain.as_ptr().cast(), domain.len());
    assert_eq!(rc, 0);
    helpers::set_timeouts(dish, 100);
    assert_eq!(zmq_join(dish, c"weather".as_ptr()), 0);
    assert_eq!(zmq_bind(dish, c"udp://127.0.0.1:*".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(dish);
    assert_eq!(zmq_connect(radio, endpoint.as_ptr()), 0);

    assert_eq!(recv_in_group(radio, dish, c"weather"), b"body");

    zmq_close(dish);
    zmq_close(radio);
    zmq_ctx_term(ctx);
}

/// With `ZMQ_IPV6`, a wildcard means both families on every transport. A
/// datagram to an address that nobody listens on is lost without an error.
#[test]
fn wildcard_bind_with_ipv6_receives_from_both_families() {
    if std::net::UdpSocket::bind("[::1]:0").is_err() {
        return;
    }

    let ctx = zmq_ctx_new();
    let bind = |kind, endpoint: &std::ffi::CStr| {
        let sock = zmq_socket(ctx, kind);
        helpers::set_int_opt(sock, ZMQ_IPV6, 1);
        assert_eq!(zmq_bind(sock, endpoint.as_ptr()), 0, "{endpoint:?}");
        let bound = helpers::last_endpoint(sock).into_string().unwrap();
        (sock, bound)
    };
    for endpoint in [
        c"tcp://*:*",
        c"lz4+tcp://*:*",
        c"zstd+tcp://*:*",
        c"ws://*:*",
    ] {
        let (sock, bound) = bind(ZMQ_GATHER, endpoint);
        assert!(bound.contains("://[::]:"), "{bound}");
        // Unbind takes the wildcard as well.
        let requested = CString::new(bound.replace("[::]", "*")).unwrap();
        assert_eq!(zmq_unbind(sock, requested.as_ptr()), 0, "{requested:?}");
        zmq_close(sock);
    }

    let (dish, bound) = bind(ZMQ_DISH, c"udp://*:*");
    helpers::set_timeouts(dish, 100);
    assert_eq!(zmq_join(dish, c"g".as_ptr()), 0);
    let port = bound.strip_prefix("udp://[::]:").expect("an IPv6 wildcard");
    for host in ["[::1]", "127.0.0.1"] {
        let radio = zmq_socket(ctx, ZMQ_RADIO);
        let target = CString::new(format!("udp://{host}:{port}")).unwrap();
        assert_eq!(zmq_connect(radio, target.as_ptr()), 0);
        assert_eq!(recv_in_group(radio, dish, c"g"), b"body");
        zmq_close(radio);
    }

    zmq_close(dish);
    zmq_ctx_term(ctx);
}

/// A host without IPv6 has no wildcard for it, so the IPv4 one stays.
#[cfg(all(
    target_os = "linux",
    target_endian = "little",
    target_pointer_width = "64"
))]
#[test]
fn wildcard_bind_with_ipv6_takes_ipv4_on_a_host_without() {
    /// From here on, this thread and those it starts cannot create IPv6 sockets.
    fn deny_ipv6() {
        use libc::{BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W};
        let step = |code: u32, jf, k| libc::sock_filter {
            code: u16::try_from(code).unwrap(),
            jt: 0,
            jf,
            k,
        };
        // Offsets 0 and 16 of `seccomp_data`: the call and its first argument.
        let mut steps = [
            step(BPF_LD | BPF_W | BPF_ABS, 0, 0),
            step(BPF_JMP | BPF_JEQ | BPF_K, 3, libc::SYS_socket as u32),
            step(BPF_LD | BPF_W | BPF_ABS, 0, 16),
            step(BPF_JMP | BPF_JEQ | BPF_K, 1, libc::AF_INET6 as u32),
            step(
                BPF_RET | BPF_K,
                0,
                libc::SECCOMP_RET_ERRNO | libc::EAFNOSUPPORT as u32,
            ),
            step(BPF_RET | BPF_K, 0, libc::SECCOMP_RET_ALLOW),
        ];
        let program = libc::sock_fprog {
            len: u16::try_from(steps.len()).unwrap(),
            filter: steps.as_mut_ptr(),
        };
        // SAFETY: the kernel copies the program, which outlives the call.
        unsafe {
            assert_eq!(libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), 0);
            assert_eq!(
                libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program),
                0
            );
        }
    }

    let host = std::thread::spawn(|| {
        deny_ipv6();
        assert!(std::net::UdpSocket::bind("[::1]:0").is_err());
        let ctx = zmq_ctx_new();
        for (kind, endpoint) in [
            (ZMQ_GATHER, c"tcp://*:*"),
            (ZMQ_GATHER, c"ws://*:*"),
            (ZMQ_DISH, c"udp://*:*"),
        ] {
            let sock = zmq_socket(ctx, kind);
            helpers::set_int_opt(sock, ZMQ_IPV6, 1);
            assert_eq!(zmq_bind(sock, endpoint.as_ptr()), 0, "{endpoint:?}");
            let bound = helpers::last_endpoint(sock).into_string().unwrap();
            assert!(bound.contains("://0.0.0.0:"), "{bound}");
            zmq_close(sock);
        }
        zmq_ctx_term(ctx);
    });
    host.join().unwrap();
}

/// `zmq_msg_set_group` takes up to `ZMQ_GROUP_MAX_LENGTH` bytes.
#[test]
fn msg_set_group_accepts_255_bytes_and_rejects_more() {
    let mut m = ZmqMsg::zeroed();
    let msg = m.0.as_mut_ptr().cast();
    zmq_msg_init(msg);
    for length in [0, 11, 12, 255] {
        let group = CString::new("g".repeat(length)).unwrap();
        assert_eq!(zmq_msg_set_group(msg, group.as_ptr()), 0, "{length} bytes");
        // SAFETY: the live message owns its group string.
        let got = unsafe { std::ffi::CStr::from_ptr(zmq_msg_group(msg)) };
        assert_eq!(got, group.as_c_str());
    }
    let too_long = CString::new("g".repeat(256)).unwrap();
    assert_eq!(zmq_msg_set_group(msg, too_long.as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    // The rejected call left the 255-byte group in place.
    // SAFETY: as above.
    assert_eq!(
        unsafe { std::ffi::CStr::from_ptr(zmq_msg_group(msg)) }.count_bytes(),
        255
    );
    assert_eq!(zmq_msg_close(msg), 0);
}

/// A DISH joins a group once and leaves only what it joined, before and after
/// its first bind. A refused call changes nothing.
#[test]
fn join_and_leave_refuse_what_changes_nothing() {
    let ctx = zmq_ctx_new();
    let radio = zmq_socket(ctx, ZMQ_RADIO);
    let dish = zmq_socket(ctx, ZMQ_DISH);
    let result = |rc| (rc, if rc < 0 { omq_zmq::zmq_errno() } else { 0 });
    let refused = (-1, libc::EINVAL);

    // A group name is bytes, not text.
    helpers::set_timeouts(dish, 100);
    let group = c"Gr\xfcn";
    let longest = CString::new([b'g'; 255]).unwrap();
    let too_long = CString::new([b'g'; 256]).unwrap();
    for bound in [false, true] {
        if bound {
            assert_eq!(zmq_bind(dish, c"inproc://join-errors".as_ptr()), 0);
            assert_eq!(zmq_connect(radio, c"inproc://join-errors".as_ptr()), 0);
        }

        for name in [group, &longest] {
            assert_eq!(result(zmq_leave(dish, name.as_ptr())), refused);
            assert_eq!(result(zmq_join(dish, name.as_ptr())), (0, 0));
            assert_eq!(result(zmq_join(dish, name.as_ptr())), refused);
            assert_eq!(result(zmq_leave(dish, name.as_ptr())), (0, 0));
            assert_eq!(result(zmq_leave(dish, name.as_ptr())), refused);
        }
        assert_eq!(result(zmq_join(dish, too_long.as_ptr())), refused);
        assert_eq!(result(zmq_leave(dish, too_long.as_ptr())), refused);
        assert_eq!(result(zmq_join(radio, group.as_ptr())), (-1, libc::ENOTSUP));
        assert_eq!(
            result(zmq_leave(radio, group.as_ptr())),
            (-1, libc::ENOTSUP)
        );
    }

    assert_eq!(zmq_join(dish, group.as_ptr()), 0);
    assert_eq!(result(zmq_join(dish, group.as_ptr())), refused);
    assert_eq!(recv_in_group(radio, dish, group), b"body");

    zmq_close(radio);
    zmq_close(dish);
    zmq_ctx_term(ctx);
}

/// These types send single frames only. The refused frame is not kept, so it
/// is not in front of the next message.
#[test]
fn sndmore_is_refused_where_messages_have_one_frame() {
    let pairs = [
        (ZMQ_CLIENT, ZMQ_SERVER),
        (ZMQ_SERVER, ZMQ_CLIENT),
        (ZMQ_SCATTER, ZMQ_GATHER),
        (ZMQ_CHANNEL, ZMQ_CHANNEL),
        (ZMQ_RADIO, ZMQ_DISH),
    ];
    for (kind, peer_kind) in pairs {
        let ctx = zmq_ctx_new();
        let sender = zmq_socket(ctx, kind);
        let peer = zmq_socket(ctx, peer_kind);
        helpers::set_timeouts(sender, 2000);
        helpers::set_timeouts(peer, 2000);

        // Without a peer too, where a send would otherwise wait for one.
        let refused = || {
            let rc = zmq_send(sender, b"part".as_ptr().cast(), 4, ZMQ_SNDMORE);
            assert_eq!((rc, omq_zmq::zmq_errno()), (-1, libc::EINVAL), "{kind}");
        };
        refused();
        let addr = helpers::bind_random_tcp(peer);
        assert_eq!(zmq_connect(sender, addr.as_ptr()), 0);
        refused();

        if matches!(kind, ZMQ_CLIENT | ZMQ_SCATTER | ZMQ_CHANNEL) {
            assert_eq!(zmq_send(sender, b"whole".as_ptr().cast(), 5, 0), 5);
            let mut buf = [0u8; 16];
            assert_eq!(zmq_recv(peer, buf.as_mut_ptr().cast(), buf.len(), 0), 5);
            assert_eq!(&buf[..5], b"whole");
            assert!(!rcvmore(peer));
        }

        zmq_close(sender);
        zmq_close(peer);
        zmq_ctx_term(ctx);
    }
}

/// CHANNEL: bidirectional, like PAIR.
#[test]
fn channel_inproc() {
    let ctx = zmq_ctx_new();
    let a = zmq_socket(ctx, ZMQ_CHANNEL);
    let b = zmq_socket(ctx, ZMQ_CHANNEL);
    assert_eq!(get_type(a), ZMQ_CHANNEL);

    let addr = CString::new("inproc://test-channel").unwrap();
    zmq_bind(a, addr.as_ptr());
    zmq_connect(b, addr.as_ptr());
    std::thread::sleep(Duration::from_millis(20));
    helpers::set_timeouts(a, 1000);
    helpers::set_timeouts(b, 1000);

    zmq_send(a, b"chan-a".as_ptr().cast(), 6, 0);
    zmq_send(b, b"chan-b".as_ptr().cast(), 6, 0);

    let mut buf = [0u8; 32];
    let rc = zmq_recv(b, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 6);
    assert_eq!(&buf[..6], b"chan-a");

    let rc = zmq_recv(a, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 6);
    assert_eq!(&buf[..6], b"chan-b");

    zmq_close(a);
    zmq_close(b);
    zmq_ctx_term(ctx);
}

/// PEER: identity-routed, bidirectional. Both peers need explicit identities.
#[test]
fn peer_inproc() {
    let ctx = zmq_ctx_new();
    let a = zmq_socket(ctx, ZMQ_PEER);
    let b = zmq_socket(ctx, ZMQ_PEER);
    assert_eq!(get_type(a), ZMQ_PEER);
    assert_eq!(get_type(b), ZMQ_PEER);

    zmq_setsockopt(a, ZMQ_IDENTITY, b"peer-a".as_ptr().cast(), 6);
    zmq_setsockopt(b, ZMQ_IDENTITY, b"peer-b".as_ptr().cast(), 6);
    helpers::set_int_opt(a, ZMQ_ROUTER_MANDATORY, 1);
    helpers::set_int_opt(b, ZMQ_ROUTER_MANDATORY, 1);

    let addr = CString::new("inproc://test-peer").unwrap();
    zmq_bind(a, addr.as_ptr());
    zmq_connect(b, addr.as_ptr());
    helpers::set_timeouts(a, 2000);
    helpers::set_timeouts(b, 2000);

    // B sends to A: [target_identity="peer-a", body].
    send_when_routable(b, b"peer-a", b"hello-a");

    // A receives: [sender_identity="peer-b", body].
    let mut buf = [0u8; 64];
    let rc = zmq_recv(a, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert!(
        rc > 0,
        "peer A recv identity failed (errno={})",
        omq_zmq::zmq_errno()
    );
    assert_eq!(&buf[..rc as usize], b"peer-b");
    assert!(rcvmore(a));

    let rc = zmq_recv(a, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 7);
    assert_eq!(&buf[..7], b"hello-a");

    // A replies to B: [target_identity="peer-b", body].
    send_when_routable(a, b"peer-b", b"hello-b");

    // B receives: [sender_identity="peer-a", body].
    let rc = zmq_recv(b, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert!(
        rc > 0,
        "peer B recv identity failed (errno={})",
        omq_zmq::zmq_errno()
    );
    assert_eq!(&buf[..rc as usize], b"peer-a");
    assert!(rcvmore(b));

    let rc = zmq_recv(b, buf.as_mut_ptr().cast(), buf.len(), 0);
    assert_eq!(rc, 7);
    assert_eq!(&buf[..7], b"hello-b");

    zmq_close(a);
    zmq_close(b);
    zmq_ctx_term(ctx);
}

/// SERVER/CLIENT over TCP with multiple clients.
#[test]
fn server_multiple_clients_tcp() {
    let ctx = zmq_ctx_new();
    let server = zmq_socket(ctx, ZMQ_SERVER);
    let addr = helpers::bind_random_tcp(server);
    helpers::set_timeouts(server, 2000);

    let mut clients = Vec::new();
    for _ in 0..3 {
        let c = zmq_socket(ctx, ZMQ_CLIENT);
        zmq_connect(c, addr.as_ptr());
        helpers::set_timeouts(c, 2000);
        clients.push(c);
    }

    std::thread::sleep(Duration::from_millis(100));

    // Each client sends one message.
    for (i, c) in clients.iter().enumerate() {
        let msg = format!("req{i}");
        zmq_send(*c, msg.as_ptr().cast(), msg.len(), 0);
    }

    let mut buf = [0u8; 64];
    // Server receives and echoes back.
    for _ in 0..3 {
        let mut message = ZmqMsg::zeroed();
        assert_eq!(zmq_msg_init(message.0.as_mut_ptr().cast()), 0);
        assert!(zmq_msg_recv(message.0.as_mut_ptr().cast(), server, 0) > 0);
        assert_ne!(zmq_msg_routing_id(message.0.as_ptr().cast()), 0);
        assert!(zmq_msg_send(message.0.as_mut_ptr().cast(), server, 0) > 0);
    }

    // Each client receives its echo.
    for (i, c) in clients.iter().enumerate() {
        let rc = zmq_recv(*c, buf.as_mut_ptr().cast(), buf.len(), 0);
        assert!(rc > 0, "client {i} recv failed");
        let got = std::str::from_utf8(&buf[..rc as usize]).unwrap();
        assert_eq!(got, format!("req{i}"));
    }

    for c in clients {
        zmq_close(c);
    }

    zmq_close(server);
    zmq_ctx_term(ctx);
}
