//! PLAIN, CURVE, and ZAP options set between two endpoints of one socket. Each
//! endpoint keeps the security that the socket had at its bind or connect.

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use helpers::{bind_random_tcp, set_int_opt, set_rcvtimeo, set_sndtimeo, set_timeouts};
use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_curve_keypair, zmq_disconnect,
    zmq_errno, zmq_getsockopt, zmq_msg_close, zmq_msg_data, zmq_msg_gets, zmq_msg_init,
    zmq_msg_more, zmq_msg_recv, zmq_msg_size, zmq_poll, zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_REQ: i32 = 3;
const ZMQ_REP: i32 = 4;
const ZMQ_DEALER: i32 = 5;
const ZMQ_ROUTER: i32 = 6;
const ZMQ_PULL: i32 = 7;
const ZMQ_PUSH: i32 = 8;
const ZMQ_XPUB: i32 = 9;
const ZMQ_SERVER: i32 = 12;
const ZMQ_CLIENT: i32 = 13;
const ZMQ_PEER: i32 = 19;

const ZMQ_IDENTITY: i32 = 5;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_ROUTER_MANDATORY: i32 = 33;
const ZMQ_MECHANISM: i32 = 43;
const ZMQ_PLAIN_SERVER: i32 = 44;
const ZMQ_PLAIN_USERNAME: i32 = 45;
const ZMQ_PLAIN_PASSWORD: i32 = 46;
const ZMQ_CURVE_SERVER: i32 = 47;
const ZMQ_CURVE_PUBLICKEY: i32 = 48;
const ZMQ_CURVE_SECRETKEY: i32 = 49;
const ZMQ_CURVE_SERVERKEY: i32 = 50;
const ZMQ_ZAP_DOMAIN: i32 = 55;
const ZMQ_WSS_KEY_PEM: i32 = 103;
const ZMQ_WSS_CERT_PEM: i32 = 104;
const ZMQ_WSS_TRUST_PEM: i32 = 105;
const ZMQ_WSS_TRUST_SYSTEM: i32 = 107;

const ZMQ_SNDMORE: i32 = 2;
const ZMQ_POLLIN: i16 = 1;

const TIMEOUT_MS: i32 = 5000;
const BODY: &[u8] = b"readable without CURVE ";

/// A context with its sockets, which it closes in the end.
struct Sockets {
    ctx: *mut c_void,
    open: Vec<*mut c_void>,
}

impl Sockets {
    fn new() -> Self {
        Self {
            ctx: zmq_ctx_new(),
            open: Vec::new(),
        }
    }

    fn socket(&mut self, kind: i32) -> *mut c_void {
        let socket = zmq_socket(self.ctx, kind);
        assert!(!socket.is_null());
        set_int_opt(socket, ZMQ_LINGER, 0);
        set_timeouts(socket, TIMEOUT_MS);
        if kind == ZMQ_SUB {
            set_bytes(socket, ZMQ_SUBSCRIBE, b"");
        }
        self.open.push(socket);
        socket
    }

    /// Answer ZAP requests until the context ends: everybody with the password
    /// "right" may come in, under their own name.
    fn zap_handler(&self) {
        let handler = zmq_socket(self.ctx, ZMQ_REP);
        assert_eq!(zmq_bind(handler, c"inproc://zeromq.zap.01".as_ptr()), 0);
        let handler = handler as usize;
        std::thread::spawn(move || {
            let handler = handler as *mut c_void;
            while let Ok(request) = receive(handler) {
                let [version, id, _, _, _, _, user, password] = &request.parts[..] else {
                    panic!("no PLAIN request: {:?}", request.parts);
                };
                let status: &[u8] = if password == b"right" { b"200" } else { b"400" };
                send(handler, &[version, id, status, b"", user, b""]);
            }
            zmq_close(handler);
        });
    }
}

impl Drop for Sockets {
    fn drop(&mut self) {
        for socket in self.open.drain(..) {
            zmq_close(socket);
        }
        zmq_ctx_term(self.ctx);
    }
}

#[repr(C)]
struct PollItem {
    socket: *mut c_void,
    #[cfg(windows)]
    fd: usize,
    #[cfg(not(windows))]
    fd: i32,
    events: i16,
    revents: i16,
}

struct Part {
    body: Vec<u8>,
    user: Option<Vec<u8>>,
    more: bool,
}

#[derive(Debug, PartialEq)]
struct Received {
    parts: Vec<Vec<u8>>,
    /// From the ZAP handler, on each part.
    user: Option<Vec<u8>>,
}

fn receive_part(socket: *mut c_void) -> Result<Part, i32> {
    let mut storage = [0_u64; 8];
    let message = storage.as_mut_ptr().cast();
    assert_eq!(zmq_msg_init(message), 0);
    if zmq_msg_recv(message, socket, 0) < 0 {
        return Err(zmq_errno());
    }

    let data = zmq_msg_data(message).cast::<u8>();
    let body = match zmq_msg_size(message) {
        0 => Vec::new(),
        // SAFETY: the message has so many bytes there until it is closed.
        size => unsafe { std::slice::from_raw_parts(data, size) }.to_vec(),
    };
    let user = zmq_msg_gets(message, c"User-Id".as_ptr());
    // SAFETY: a property ends with a NUL and lives as long as the message.
    let user = (!user.is_null()).then(|| unsafe { CStr::from_ptr(user) }.to_bytes().to_vec());
    let more = zmq_msg_more(message) != 0;
    zmq_msg_close(message);

    Ok(Part { body, user, more })
}

fn receive(socket: *mut c_void) -> Result<Received, i32> {
    let mut part = receive_part(socket)?;
    let user = part.user.take();
    let mut parts = vec![part.body];
    while part.more {
        part = receive_part(socket)?;
        assert_eq!(part.user, user);
        parts.push(part.body);
    }

    Ok(Received { parts, user })
}

fn send(socket: *mut c_void, parts: &[&[u8]]) -> bool {
    parts.iter().enumerate().all(|(index, part)| {
        let last = index + 1 == parts.len();
        let flags = if last { 0 } else { ZMQ_SNDMORE };
        zmq_send(socket, part.as_ptr().cast(), part.len(), flags) >= 0
    })
}

fn set_bytes(socket: *mut c_void, option: i32, value: &[u8]) {
    let set = zmq_setsockopt(socket, option, value.as_ptr().cast(), value.len());
    assert_eq!(set, 0, "option {option}, errno {}", zmq_errno());
}

fn connect(socket: *mut c_void, endpoint: &CStr) {
    let connected = zmq_connect(socket, endpoint.as_ptr());
    assert_eq!(connected, 0, "errno {}", zmq_errno());
}

fn set_login(socket: *mut c_void, user: &[u8], password: &[u8]) {
    set_bytes(socket, ZMQ_PLAIN_USERNAME, user);
    set_bytes(socket, ZMQ_PLAIN_PASSWORD, password);
}

/// Bind without security, and then again with PLAIN.
fn bind_open_and_guarded(socket: *mut c_void) -> [CString; 2] {
    let open = bind_random_tcp(socket);
    set_int_opt(socket, ZMQ_PLAIN_SERVER, 1);
    set_bytes(socket, ZMQ_ZAP_DOMAIN, b"members");
    [open, bind_random_tcp(socket)]
}

/// A TCP relay that keeps the bytes of each direction.
struct Wire {
    endpoint: CString,
    seen: [Arc<Mutex<Vec<u8>>>; 2],
}

impl Wire {
    fn to(target: &CStr) -> Self {
        let target = target.to_str().unwrap().replace("tcp://", "");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
        let seen = <[Arc<Mutex<Vec<u8>>>; 2]>::default();
        let kept = seen.clone();
        std::thread::spawn(move || {
            let (near, _) = listener.accept().unwrap();
            let far = TcpStream::connect(target).unwrap();
            let [there, back] = kept;
            let (from, to) = (near.try_clone().unwrap(), far.try_clone().unwrap());
            std::thread::spawn(move || relay(from, to, &there));
            relay(far, near, &back);
        });

        Self {
            endpoint: CString::new(endpoint).unwrap(),
            seen,
        }
    }

    fn shows(&self, text: &[u8]) -> bool {
        let shows = |seen: &Vec<u8>| seen.windows(text.len()).any(|bytes| bytes == text);
        self.seen.iter().any(|seen| shows(&seen.lock().unwrap()))
    }

    fn bytes(&self) -> usize {
        self.seen
            .iter()
            .map(|seen| seen.lock().unwrap().len())
            .sum()
    }
}

fn relay(mut from: TcpStream, mut to: TcpStream, seen: &Mutex<Vec<u8>>) {
    let mut buffer = vec![0; 64 * 1024];
    while let Ok(size @ 1..) = from.read(&mut buffer) {
        seen.lock().unwrap().extend_from_slice(&buffer[..size]);
        if to.write_all(&buffer[..size]).is_err() {
            break;
        }
    }
    let _ = to.shutdown(std::net::Shutdown::Both);
}

struct Keys {
    public: [u8; 41],
    secret: [u8; 41],
}

impl Keys {
    fn new() -> Self {
        let (mut public, mut secret) = ([0; 41], [0; 41]);
        zmq_curve_keypair(public.as_mut_ptr().cast(), secret.as_mut_ptr().cast());
        Self { public, secret }
    }

    fn serve(&self, socket: *mut c_void) {
        set_int_opt(socket, ZMQ_CURVE_SERVER, 1);
        set_bytes(socket, ZMQ_CURVE_SECRETKEY, &self.secret[..40]);
    }

    fn connect_to(&self, server: &Self, socket: *mut c_void) {
        set_bytes(socket, ZMQ_CURVE_SERVERKEY, &server.public[..40]);
        set_bytes(socket, ZMQ_CURVE_PUBLICKEY, &self.public[..40]);
        set_bytes(socket, ZMQ_CURVE_SECRETKEY, &self.secret[..40]);
    }
}

/// Send `body` until each of the peers has got it, through every route.
fn send_to_both(kind: i32, socket: *mut c_void, peers: [*mut c_void; 2], body: &[u8]) {
    if matches!(kind, ZMQ_REP | ZMQ_ROUTER) {
        for peer in peers {
            assert!(send(peer, &[b"request"]));
            let request = receive(socket).unwrap();
            let mut reply: Vec<&[u8]> = request.parts.iter().map(Vec::as_slice).collect();
            *reply.last_mut().unwrap() = body;
            assert!(send(socket, &reply));
            assert!(receive(peer).unwrap().parts[0] == body);
        }
        return;
    }

    // CURVE is slow in a debug build on a busy machine.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut reached = [false; 2];
    while reached != [true; 2] {
        assert!(Instant::now() < deadline, "type {kind}: {reached:?}");
        send(socket, &[body]);
        for (peer, reached) in peers.into_iter().zip(&mut reached) {
            set_rcvtimeo(peer, 10);
            while let Ok(received) = receive(peer) {
                *reached |= received.parts[0] == body;
                if kind == ZMQ_REQ {
                    assert!(send(peer, &[b"reply"]));
                    receive(socket).unwrap();
                }
            }
        }
    }
}

/// Every way to send: round-robin, to all, in turns, back, and by identity.
const SENDERS: [(i32, i32); 7] = [
    (ZMQ_PUSH, ZMQ_PULL),
    (ZMQ_DEALER, ZMQ_DEALER),
    (ZMQ_PUB, ZMQ_SUB),
    (ZMQ_XPUB, ZMQ_SUB),
    (ZMQ_REQ, ZMQ_REP),
    (ZMQ_REP, ZMQ_REQ),
    (ZMQ_ROUTER, ZMQ_DEALER),
];

fn check_wires(kind: i32, socket: *mut c_void, peers: [*mut c_void; 2], wires: &[Wire; 2]) {
    let large = BODY.repeat(5000);
    for body in [BODY, &large] {
        send_to_both(kind, socket, peers, body);
    }

    let [open, encrypted] = wires;
    assert!(open.shows(BODY), "type {kind}");
    assert!(encrypted.bytes() > large.len(), "type {kind}");
    assert!(!encrypted.shows(BODY), "type {kind}");
}

#[test]
fn curve_between_two_binds_encrypts_the_second() {
    let (server, client) = (Keys::new(), Keys::new());
    for (kind, peer_kind) in SENDERS {
        let mut sockets = Sockets::new();
        let socket = sockets.socket(kind);
        let open = Wire::to(&bind_random_tcp(socket));
        server.serve(socket);
        let encrypted = Wire::to(&bind_random_tcp(socket));

        let peers = [sockets.socket(peer_kind), sockets.socket(peer_kind)];
        connect(peers[0], &open.endpoint);
        client.connect_to(&server, peers[1]);
        connect(peers[1], &encrypted.endpoint);

        check_wires(kind, socket, peers, &[open, encrypted]);
    }
}

#[test]
fn curve_between_two_connects_encrypts_the_second() {
    let (server, client) = (Keys::new(), Keys::new());
    for (kind, peer_kind) in SENDERS {
        let mut sockets = Sockets::new();
        let peers = [sockets.socket(peer_kind), sockets.socket(peer_kind)];
        let open = Wire::to(&bind_random_tcp(peers[0]));
        server.serve(peers[1]);
        let encrypted = Wire::to(&bind_random_tcp(peers[1]));

        let socket = sockets.socket(kind);
        connect(socket, &open.endpoint);
        client.connect_to(&server, socket);
        connect(socket, &encrypted.endpoint);

        check_wires(kind, socket, peers, &[open, encrypted]);
    }
}

/// The first endpoint stays open to everybody. At the second, the handler
/// decides, and messages carry the name that it gave.
#[test]
fn plain_between_two_binds_guards_the_second() {
    for (kind, client_kind) in [
        (ZMQ_PULL, ZMQ_PUSH),
        (ZMQ_REP, ZMQ_REQ),
        (ZMQ_ROUTER, ZMQ_DEALER),
        (ZMQ_DEALER, ZMQ_DEALER),
    ] {
        let mut sockets = Sockets::new();
        sockets.zap_handler();
        let server = sockets.socket(kind);
        let [open, guarded] = bind_open_and_guarded(server);

        for name in ["mallory", "nobody", "alice", "anyone"] {
            let client = sockets.socket(client_kind);
            match name {
                "mallory" => set_login(client, b"mallory", b"wrong"),
                "alice" => set_login(client, b"alice", b"right"),
                _ => {}
            }
            connect(client, if name == "anyone" { &open } else { &guarded });
            // A client that was turned away may have no route any more.
            let welcome = matches!(name, "alice" | "anyone");
            set_sndtimeo(client, if welcome { TIMEOUT_MS } else { 0 });
            assert!(send(client, &[name.as_bytes()]) || !welcome);
        }

        let mut names = Vec::new();
        for _ in 0..2 {
            let received = receive(server).unwrap();
            names.push((received.parts.last().unwrap().clone(), received.user));
            if kind == ZMQ_REP {
                assert!(send(server, &[b"welcome"]));
            }
        }
        names.sort();
        let alice = b"alice".to_vec();
        let expected = [(alice.clone(), Some(alice)), (b"anyone".to_vec(), None)];
        assert_eq!(names, expected, "type {kind}");

        set_rcvtimeo(server, 100);
        assert_eq!(receive(server), Err(libc::EAGAIN), "type {kind}");
    }
}

/// Clients of both endpoints send more than the receive queues hold.
#[test]
fn zap_between_two_binds_loses_no_message() {
    const MESSAGES: usize = 300;

    for (kind, client_kind) in [(ZMQ_PULL, ZMQ_PUSH), (ZMQ_ROUTER, ZMQ_DEALER)] {
        let mut sockets = Sockets::new();
        sockets.zap_handler();
        let server = sockets.socket(kind);
        set_int_opt(server, ZMQ_RCVHWM, 2);
        let [open, guarded] = bind_open_and_guarded(server);

        let clients = [&open, &guarded].map(|endpoint| {
            let client = sockets.socket(client_kind);
            if endpoint == &guarded {
                set_login(client, b"alice", b"right");
            }
            connect(client, endpoint);
            client as usize
        });
        let senders = clients.map(|client| {
            std::thread::spawn(move || {
                let client = client as *mut c_void;
                (0..MESSAGES).all(|number| send(client, &[b"part", &number.to_le_bytes()]))
            })
        });

        let mut next = [0_usize; 2];
        for _ in 0..2 * MESSAGES {
            let mut item = PollItem {
                socket: server,
                fd: 0,
                events: ZMQ_POLLIN,
                revents: 0,
            };
            assert_eq!(zmq_poll((&raw mut item).cast(), 1, 5000), 1);
            let received = receive(server).unwrap();
            let sender = usize::from(received.user.is_some());
            assert_eq!(
                received.parts.last().unwrap(),
                &next[sender].to_le_bytes(),
                "type {kind}"
            );
            next[sender] += 1;
        }
        assert_eq!(next, [MESSAGES; 2]);
        assert_eq!(senders.map(|sender| sender.join().unwrap()), [true; 2]);
    }
}

#[test]
fn zap_after_the_first_part_keeps_the_others() {
    let mut sockets = Sockets::new();
    sockets.zap_handler();
    let pull = sockets.socket(ZMQ_PULL);
    let open = bind_random_tcp(pull);
    let push = sockets.socket(ZMQ_PUSH);
    connect(push, &open);
    assert!(send(push, &[b"1", b"2", b"3"]));
    assert!(send(push, &[b"next"]));
    assert_eq!(receive_part(pull).unwrap().body, b"1");

    set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_ZAP_DOMAIN, b"members");
    bind_random_tcp(pull);

    assert_eq!(receive(pull).unwrap().parts, [b"2", b"3"]);
    assert_eq!(receive(pull).unwrap().parts, [b"next"]);
}

fn mechanism(socket: *mut c_void) -> i32 {
    let (mut value, mut size) = (-1_i32, size_of::<i32>());
    let value_ptr = (&raw mut value).cast();
    let got = zmq_getsockopt(socket, ZMQ_MECHANISM, value_ptr, &raw mut size);
    assert_eq!(got, 0);
    value
}

/// Another thread waits in a receive meanwhile, and one has the rest of a message
/// left.
#[test]
fn zap_reaches_the_other_threads_of_a_thread_safe_socket() {
    for (kind, peer_kind) in [(ZMQ_SERVER, ZMQ_CLIENT), (ZMQ_PEER, ZMQ_PEER)] {
        let body: &[&[u8]] = match kind {
            ZMQ_PEER => &[b"bound", b"message"],
            _ => &[b"message"],
        };
        let mut sockets = Sockets::new();
        sockets.zap_handler();
        let [bound, open, member] = [kind, peer_kind, peer_kind].map(|kind| sockets.socket(kind));
        set_bytes(bound, ZMQ_IDENTITY, b"bound");
        set_bytes(open, ZMQ_IDENTITY, b"open");
        set_bytes(member, ZMQ_IDENTITY, b"member");
        if kind == ZMQ_PEER {
            // It has no route before the handshake.
            for peer in [open, member] {
                set_int_opt(peer, ZMQ_ROUTER_MANDATORY, 1);
            }
        }
        connect(open, &bind_random_tcp(bound));
        let send_soon = |peer| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !send(peer, body) {
                assert!(Instant::now() < deadline, "errno {}", zmq_errno());
                std::thread::sleep(Duration::from_millis(5));
            }
        };

        let (next, stages) = std::sync::mpsc::channel();
        let shared = bound as usize;
        std::thread::scope(|scope| {
            let halfway = scope.spawn(move || {
                let first = receive_part(shared as *mut c_void).unwrap();
                next.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(100));
                (first.more).then(|| receive_part(shared as *mut c_void).unwrap().body)
            });
            send_soon(open);
            stages.recv().unwrap();

            let waiting = scope.spawn(move || {
                let messages = [(); 2].map(|()| receive(shared as *mut c_void).unwrap());
                messages.map(|message| (message.parts.last().unwrap().clone(), message.user))
            });
            std::thread::sleep(Duration::from_millis(30));
            set_int_opt(bound, ZMQ_PLAIN_SERVER, 1);
            set_bytes(bound, ZMQ_ZAP_DOMAIN, b"members");
            set_login(member, b"ada", b"right");
            connect(member, &bind_random_tcp(bound));
            send_soon(member);
            std::thread::sleep(Duration::from_millis(30));
            send_soon(open);

            let mut users = waiting.join().unwrap().map(|(body, user)| {
                assert_eq!(body, b"message", "type {kind}");
                user
            });
            // The messages of two connections can arrive in either order.
            users.sort();
            assert_eq!(users, [None, Some(b"ada".to_vec())], "type {kind}");
            let rest = halfway.join().unwrap();
            assert_eq!(rest.is_some(), kind == ZMQ_PEER);
            assert!(rest.is_none_or(|rest| rest == b"message"));
        });
    }
}

/// Without a value, either option of a PLAIN client takes PLAIN back.
#[test]
fn a_null_login_takes_the_mechanism_back() {
    for option in [ZMQ_PLAIN_USERNAME, ZMQ_PLAIN_PASSWORD] {
        let mut sockets = Sockets::new();
        let pull = sockets.socket(ZMQ_PULL);
        let endpoint = bind_random_tcp(pull);

        let push = sockets.socket(ZMQ_PUSH);
        set_login(push, b"alice", b"right");
        assert_eq!(mechanism(push), 1);
        assert_eq!(zmq_setsockopt(push, option, std::ptr::null(), 0), 0);
        assert_eq!(mechanism(push), 0);
        connect(push, &endpoint);
        assert!(send(push, &[b"open"]));
        assert_eq!(receive(pull).unwrap().parts, [b"open"]);
    }
}

fn open_push(sockets: &mut Sockets, endpoint: &CStr) -> *mut c_void {
    let push = sockets.socket(ZMQ_PUSH);
    connect(push, endpoint);
    push
}

/// The secret key of a server stays when it has endpoints without CURVE.
#[test]
fn a_curve_server_keeps_its_key_while_it_is_off() {
    let (server, client) = (Keys::new(), Keys::new());
    let mut sockets = Sockets::new();
    let pull = sockets.socket(ZMQ_PULL);
    server.serve(pull);
    bind_random_tcp(pull);

    set_int_opt(pull, ZMQ_CURVE_SERVER, 0);
    let open = open_push(&mut sockets, &bind_random_tcp(pull));
    assert!(send(open, &[b"open"]));
    assert_eq!(receive(pull).unwrap().parts, [b"open"]);

    let mut check_encrypted = || {
        let encrypted = sockets.socket(ZMQ_PUSH);
        client.connect_to(&server, encrypted);
        connect(encrypted, &bind_random_tcp(pull));
        assert!(send(encrypted, &[b"encrypted"]));
        assert_eq!(receive(pull).unwrap().parts, [b"encrypted"]);
    };
    set_int_opt(pull, ZMQ_CURVE_SERVER, 1);
    check_encrypted();

    // A PLAIN server stays a server when it gets the key.
    set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    set_bytes(pull, ZMQ_CURVE_SECRETKEY, &server.secret[..40]);
    check_encrypted();
}

/// A client needs only the key of the server to return to CURVE, and a server
/// that turns client can set its own keys first.
#[test]
fn a_curve_client_keeps_its_keys_from_another_mechanism_or_role() {
    let (server, client) = (Keys::new(), Keys::new());
    let mut sockets = Sockets::new();
    let pull = sockets.socket(ZMQ_PULL);
    let open = bind_random_tcp(pull);
    server.serve(pull);
    let encrypted = bind_random_tcp(pull);

    let push = sockets.socket(ZMQ_PUSH);
    client.connect_to(&server, push);
    assert_eq!(
        zmq_setsockopt(push, ZMQ_PLAIN_USERNAME, std::ptr::null(), 0),
        0
    );
    connect(push, &open);
    assert!(send(push, &[b"open"]));
    assert_eq!(receive(pull).unwrap().parts, [b"open"]);
    assert_eq!(zmq_disconnect(push, open.as_ptr()), 0);
    set_bytes(push, ZMQ_CURVE_SERVERKEY, &server.public[..40]);
    connect(push, &encrypted);
    assert!(send(push, &[b"client"]));
    assert_eq!(receive(pull).unwrap().parts, [b"client"]);

    let push = sockets.socket(ZMQ_PUSH);
    Keys::new().serve(push);
    bind_random_tcp(push);
    set_bytes(push, ZMQ_CURVE_PUBLICKEY, &client.public[..40]);
    set_bytes(push, ZMQ_CURVE_SECRETKEY, &client.secret[..40]);
    set_bytes(push, ZMQ_CURVE_SERVERKEY, &server.public[..40]);
    connect(push, &encrypted);
    assert!(send(push, &[b"former server"]));
    assert_eq!(receive(pull).unwrap().parts, [b"former server"]);
}

/// A listener shows the certificate from its bind, and a connect trusts the
/// one from its own time.
#[test]
fn wss_certificates_between_two_endpoints_hold_for_the_second() {
    let certificates: [_; 2] = std::array::from_fn(|_| {
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap()
    });
    let mut sockets = Sockets::new();
    let pull = sockets.socket(ZMQ_PULL);
    let push = sockets.socket(ZMQ_PUSH);
    set_int_opt(push, ZMQ_WSS_TRUST_SYSTEM, 0);

    let endpoints = certificates.each_ref().map(|certificate| {
        let key = certificate.signing_key.serialize_pem();
        set_bytes(pull, ZMQ_WSS_CERT_PEM, certificate.cert.pem().as_bytes());
        set_bytes(pull, ZMQ_WSS_KEY_PEM, key.as_bytes());
        assert_eq!(zmq_bind(pull, c"wss://127.0.0.1:0/".as_ptr()), 0);
        helpers::last_endpoint(pull)
    });
    for (certificate, endpoint) in certificates.iter().zip(&endpoints) {
        set_bytes(push, ZMQ_WSS_TRUST_PEM, certificate.cert.pem().as_bytes());
        connect(push, endpoint);
    }

    // One for each connection.
    assert!(send(push, &[b"1"]) && send(push, &[b"2"]));
    let mut received = [(); 2].map(|()| receive(pull).unwrap().parts.remove(0));
    received.sort();
    assert_eq!(received, [b"1", b"2"]);
}
