//! `ZMQ_CONFLATE` on a receiver keeps the last message of each peer.

mod helpers;

use std::ffi::{CStr, CString, c_void};
use std::time::{Duration, Instant};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_getsockopt, zmq_join,
    zmq_msg_close, zmq_msg_data, zmq_msg_gets, zmq_msg_init, zmq_msg_init_size, zmq_msg_recv,
    zmq_msg_send, zmq_msg_set_group, zmq_msg_size, zmq_poll, zmq_recv, zmq_send, zmq_setsockopt,
    zmq_socket,
};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_REP: i32 = 4;
const ZMQ_DEALER: i32 = 5;
const ZMQ_PULL: i32 = 7;
const ZMQ_PUSH: i32 = 8;
const ZMQ_RADIO: i32 = 14;
const ZMQ_DISH: i32 = 15;
const ZMQ_GATHER: i32 = 16;
const ZMQ_SCATTER: i32 = 17;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SNDMORE: i32 = 2;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_RCVMORE: i32 = 13;
#[cfg(unix)]
const ZMQ_FD: i32 = 14;
const ZMQ_EVENTS: i32 = 15;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_PLAIN_SERVER: i32 = 44;
const ZMQ_PLAIN_USERNAME: i32 = 45;
const ZMQ_PLAIN_PASSWORD: i32 = 46;
const ZMQ_CONFLATE: i32 = 54;
const ZMQ_ZAP_DOMAIN: i32 = 55;

const KINDS: [[i32; 2]; 5] = [
    [ZMQ_PUB, ZMQ_SUB],
    [ZMQ_PUSH, ZMQ_PULL],
    [ZMQ_DEALER, ZMQ_DEALER],
    [ZMQ_SCATTER, ZMQ_GATHER],
    [ZMQ_RADIO, ZMQ_DISH],
];
const PEERS: usize = 3;

/// A message: which sender it is from, and its number there.
type Numbered = (usize, u8);

#[repr(C)]
#[derive(Default)]
struct ZmqMsg([usize; 64 / size_of::<usize>()]);

impl ZmqMsg {
    /// As the message type that a function takes.
    fn as_mut<T>(&mut self) -> *mut T {
        self.0.as_mut_ptr().cast()
    }
}

#[cfg(unix)]
type ZmqFd = i32;
#[cfg(windows)]
type ZmqFd = usize;

#[repr(C)]
struct PollItem {
    socket: *mut c_void,
    fd: ZmqFd,
    events: i16,
    revents: i16,
}

#[derive(Clone, Copy, Debug)]
struct Setup {
    kinds: [i32; 2],
    transport: &'static str,
    /// Whether the receiver binds and the senders connect.
    receiver_binds: bool,
    /// Whether a ZAP handler lets the senders in. Their names are `0` to `2`.
    zap: bool,
}

/// Several senders to one conflating receiver.
struct Fan {
    ctx: *mut c_void,
    kinds: [i32; 2],
    senders: Vec<*mut c_void>,
    receiver: *mut c_void,
    zap: bool,
}

impl Fan {
    fn connect(setup: Setup) -> Self {
        let ctx = zmq_ctx_new();
        let [sending, receiving] = setup.kinds;
        let receiver = zmq_socket(ctx, receiving);
        for (option, value) in [(ZMQ_CONFLATE, 1), (ZMQ_RCVHWM, 8), (ZMQ_LINGER, 0)] {
            helpers::set_int_opt(receiver, option, value);
        }
        helpers::set_timeouts(receiver, 20_000);
        if setup.zap {
            start_zap_handler(ctx);
            helpers::set_int_opt(receiver, ZMQ_PLAIN_SERVER, 1);
            set_bytes(receiver, ZMQ_ZAP_DOMAIN, b"global");
        }
        match receiving {
            ZMQ_SUB => set_bytes(receiver, ZMQ_SUBSCRIBE, b""),
            ZMQ_DISH => assert_eq!(zmq_join(receiver, c"t".as_ptr()), 0),
            _ => {}
        }

        let endpoint = setup.receiver_binds.then(|| bind(receiver, setup, PEERS));
        let senders = (0..PEERS).map(|index| {
            let sender = zmq_socket(ctx, sending);
            helpers::set_int_opt(sender, ZMQ_LINGER, 20_000);
            helpers::set_timeouts(sender, 20_000);
            if setup.zap {
                set_bytes(sender, ZMQ_PLAIN_USERNAME, index.to_string().as_bytes());
                set_bytes(sender, ZMQ_PLAIN_PASSWORD, b"secret");
            }
            if let Some(endpoint) = &endpoint {
                assert_eq!(zmq_connect(sender, endpoint.as_ptr()), 0);
            } else {
                let endpoint = bind(sender, setup, index);
                assert_eq!(zmq_connect(receiver, endpoint.as_ptr()), 0);
            }

            sender
        });

        let fan = Self {
            ctx,
            kinds: setup.kinds,
            senders: senders.collect(),
            receiver,
            zap: setup.zap,
        };
        fan.wait_until_connected();
        fan
    }

    /// A PUB does not tell when it knows a subscription, nor does a RADIO.
    fn wait_until_connected(&self) {
        let start = Instant::now();
        for sender in 0..PEERS {
            while !matches!(self.receive(ZMQ_DONTWAIT), Some((from, _)) if from == sender) {
                assert!(start.elapsed() < Duration::from_secs(60), "sender {sender}");
                self.try_send((sender, 0), ZMQ_DONTWAIT);
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        // Later ones of these.
        std::thread::sleep(Duration::from_millis(20));
        while self.receive(ZMQ_DONTWAIT).is_some() {}
    }

    fn try_send(&self, (sender, number): Numbered, flags: i32) -> bool {
        let body = [u8::try_from(sender).unwrap(), number];
        let mut message = ZmqMsg::default();
        assert_eq!(zmq_msg_init_size(message.as_mut(), body.len()), 0);
        // SAFETY: the message owns two writable bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(body.as_ptr(), zmq_msg_data(message.as_mut()).cast(), 2);
        }
        if self.kinds[0] == ZMQ_RADIO {
            assert_eq!(zmq_msg_set_group(message.as_mut(), c"t".as_ptr()), 0);
        }

        let sent = zmq_msg_send(message.as_mut(), self.senders[sender], flags) == 2;
        if !sent {
            zmq_msg_close(message.as_mut());
        }
        sent
    }

    fn send(&self, message: Numbered) {
        assert!(self.try_send(message, 0), "errno={}", omq_zmq::zmq_errno());
    }

    fn receive(&self, flags: i32) -> Option<Numbered> {
        let mut message = ZmqMsg::default();
        assert_eq!(zmq_msg_init(message.as_mut()), 0);
        if zmq_msg_recv(message.as_mut(), self.receiver, flags) < 0 {
            return None;
        }

        assert_eq!(zmq_msg_size(message.as_mut()), 2);
        // SAFETY: the message holds two bytes until it closes.
        let body = unsafe { *zmq_msg_data(message.as_mut()).cast::<[u8; 2]>() };
        let user = zmq_msg_gets(message.as_mut(), c"User-Id".as_ptr());
        if self.zap {
            // SAFETY: the property lives as long as the message.
            let user = unsafe { CStr::from_ptr(user) };
            assert_eq!(user.to_bytes(), body[0].to_string().as_bytes());
        } else {
            assert!(user.is_null());
        }
        zmq_msg_close(message.as_mut());

        Some((body[0].into(), body[1]))
    }

    /// Check what `ZMQ_EVENTS`, `zmq_poll` and `ZMQ_FD` say.
    fn expect_readable(&self, readable: bool) {
        let kinds = self.kinds;
        let events = get_int(self.receiver, ZMQ_EVENTS) & 1 != 0;
        assert_eq!(events, readable, "{kinds:?}: ZMQ_EVENTS");
        assert_eq!(poll(self.receiver, 0), readable, "{kinds:?}: zmq_poll");
        #[cfg(unix)]
        {
            let fd = get_int(self.receiver, ZMQ_FD);
            let fd_readable = poll(std::ptr::null_mut(), fd);
            assert_eq!(fd_readable, readable, "{kinds:?}: ZMQ_FD");
        }
    }

    fn close_senders(&mut self) {
        for sender in self.senders.drain(..) {
            zmq_close(sender);
        }
    }
}

impl Drop for Fan {
    fn drop(&mut self) {
        self.close_senders();
        zmq_close(self.receiver);
        zmq_ctx_term(self.ctx);
    }
}

fn get_int(socket: *mut c_void, option: i32) -> i32 {
    let (mut value, mut length) = (0_i32, size_of::<i32>());
    let result = zmq_getsockopt(socket, option, (&raw mut value).cast(), &raw mut length);
    assert_eq!(result, 0);
    value
}

/// Whether the socket has a message, or without a socket the descriptor data.
fn poll(socket: *mut c_void, fd: ZmqFd) -> bool {
    let mut item = PollItem {
        socket,
        fd,
        events: 1,
        revents: 0,
    };
    zmq_poll((&raw mut item).cast(), 1, 0) == 1
}

fn set_bytes(socket: *mut c_void, option: i32, value: &[u8]) {
    let result = zmq_setsockopt(socket, option, value.as_ptr().cast(), value.len());
    assert_eq!(result, 0, "option {option}");
}

/// Bind to an endpoint that no other test uses.
fn bind(socket: *mut c_void, setup: Setup, index: usize) -> CString {
    let Setup {
        kinds,
        transport,
        receiver_binds,
        zap,
    } = setup;
    let name = format!("{}-{receiver_binds}-{zap}-{index}", kinds[1]);
    let endpoint = match transport {
        "inproc" => format!("inproc://{name}"),
        "ipc" => format!("ipc://@omq-conflate-{}-{name}", std::process::id()),
        "shm" => {
            let folder = std::env::temp_dir();
            format!(
                "shm://{}/omq-c-{}-{name}",
                folder.display(),
                std::process::id()
            )
        }
        _ => format!("{transport}://127.0.0.1:0"),
    };

    let endpoint = CString::new(endpoint).unwrap();
    let bound = zmq_bind(socket, endpoint.as_ptr());
    assert_eq!(bound, 0, "{endpoint:?}: {}", omq_zmq::zmq_errno());
    helpers::last_endpoint(socket)
}

/// Lets everyone in, with the user name as the user ID. Ends with the context.
fn start_zap_handler(ctx: *mut c_void) {
    let zap = zmq_socket(ctx, ZMQ_REP);
    helpers::set_int_opt(zap, ZMQ_LINGER, 0);
    assert_eq!(zmq_bind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);
    let zap = zap as usize;
    std::thread::spawn(move || {
        let zap = zap as *mut c_void;
        let mut request: Vec<Vec<u8>> = Vec::new();
        loop {
            let mut part = [0_u8; 256];
            let length = zmq_recv(zap, part.as_mut_ptr().cast(), part.len(), 0);
            let Ok(length) = usize::try_from(length) else {
                break;
            };
            request.push(part[..length].to_vec());
            if get_int(zap, ZMQ_RCVMORE) != 0 {
                continue;
            }

            let reply = [b"1.0", &request[1][..], b"200", b"OK", &request[6][..], b""];
            for (index, part) in reply.iter().enumerate() {
                let more = i32::from(index + 1 < reply.len()) * ZMQ_SNDMORE;
                zmq_send(zap, part.as_ptr().cast(), part.len(), more);
            }
            request.clear();
        }
        zmq_close(zap);
    });
}

/// Messages come with pauses, so that each could reach the application's queue
/// before the next one. All senders are gone before the first receive.
fn check_departed_senders(transport: &'static str) {
    const LAST: u8 = 30;
    // These two refuse ZAP.
    let with_zap = !matches!(transport, "inproc" | "shm");
    for (kinds, zap) in KINDS
        .into_iter()
        .flat_map(|kinds| [(kinds, false), (kinds, true)])
        .filter(|(_, zap)| with_zap || !zap)
    {
        for receiver_binds in [true, false] {
            let setup = Setup {
                kinds,
                transport,
                receiver_binds,
                zap,
            };
            let mut fan = Fan::connect(setup);
            for number in 1..=LAST {
                for sender in 0..PEERS {
                    fan.send((sender, number));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            fan.close_senders();
            std::thread::sleep(Duration::from_millis(100));

            let mut received = [const { Vec::new() }; PEERS];
            while received.iter().any(|numbers| numbers.last() != Some(&LAST)) {
                let message = fan.receive(0);
                let (sender, number) = message.unwrap_or_else(|| panic!("{setup:?}: {received:?}"));
                received[sender].push(number);
            }
            // On a slow machine the last ones may come while this reads.
            for numbers in &received {
                assert!(numbers.is_sorted(), "{setup:?}: {numbers:?}");
                assert!(numbers.len() < 15, "{setup:?}: {numbers:?}");
            }
            fan.expect_readable(false);
            assert_eq!(fan.receive(ZMQ_DONTWAIT), None, "{setup:?}");
        }
    }
}

#[test]
fn last_message_of_each_departed_sender_arrives_over_tcp() {
    check_departed_senders("tcp");
}

#[test]
fn last_message_of_each_departed_sender_arrives_over_inproc() {
    check_departed_senders("inproc");
}

#[test]
fn last_message_of_each_departed_sender_arrives_over_websocket() {
    check_departed_senders("ws");
}

#[cfg(target_os = "linux")]
#[test]
fn last_message_of_each_departed_sender_arrives_over_ipc() {
    check_departed_senders("ipc");
}

#[cfg(target_os = "linux")]
#[test]
fn last_message_of_each_departed_sender_arrives_over_shm() {
    check_departed_senders("shm");
}

/// An inproc message has arrived when the send returns. So a receive must
/// return the newest message of a sender, and the senders take turns.
#[test]
fn receive_returns_the_newest_message_of_each_sender_in_turn() {
    for kinds in KINDS {
        let fan = Fan::connect(Setup {
            kinds,
            transport: "inproc",
            receiver_binds: true,
            zap: false,
        });
        for round in 0..50 {
            let number = round * 5;
            for message in [(0, 1), (1, 1), (0, 2), (2, 1), (1, 2), (0, 3)] {
                fan.send((message.0, number + message.1));
            }
            fan.expect_readable(true);
            assert_eq!(
                fan.receive(ZMQ_DONTWAIT),
                Some((0, number + 3)),
                "{kinds:?}"
            );

            fan.send((0, number + 4));
            fan.send((1, number + 5));
            for next in [(1, number + 5), (2, number + 1), (0, number + 4)] {
                fan.expect_readable(true);
                assert_eq!(fan.receive(ZMQ_DONTWAIT), Some(next), "{kinds:?}");
            }
            fan.expect_readable(false);
            assert_eq!(fan.receive(ZMQ_DONTWAIT), None, "{kinds:?}");
        }
    }
}
