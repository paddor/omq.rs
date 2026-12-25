//! `ZMQ_CONFLATE`: a slow receiver gets the last message.

mod helpers;

use std::ffi::{CStr, CString, c_long, c_void};
use std::time::Duration;

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_poll, zmq_recv, zmq_send,
    zmq_setsockopt, zmq_socket,
};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_DEALER: i32 = 5;
const ZMQ_PULL: i32 = 7;
const ZMQ_PUSH: i32 = 8;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_POLLIN: i16 = 1;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_CONFLATE: i32 = 54;

/// Endpoints for one pair of sockets each. The tests run at the same time, so
/// each has a `name` of its own.
fn endpoints(name: &str) -> Vec<CString> {
    let mut endpoints = vec!["tcp://127.0.0.1:0".into(), format!("inproc://{name}")];
    if cfg!(target_os = "linux") {
        endpoints.push(format!("ipc://@omq-{name}-{}", std::process::id()));
    }

    let endpoints = endpoints.into_iter();
    endpoints.map(|text| CString::new(text).unwrap()).collect()
}

/// `zmq_pollitem_t`.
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

/// Two connected sockets, of which one conflates. A SUB subscribes to `m`.
struct Pair {
    ctx: *mut c_void,
    sender: *mut c_void,
    receiver: *mut c_void,
}

impl Pair {
    fn connect(kinds: [i32; 2], conflates: [i32; 2], endpoint: &CStr) -> Self {
        let ctx = zmq_ctx_new();
        let [sender, receiver] = kinds.map(|kind| zmq_socket(ctx, kind));
        for (socket, conflate) in [sender, receiver].into_iter().zip(conflates) {
            helpers::set_int_opt(socket, ZMQ_CONFLATE, conflate);
            helpers::set_int_opt(socket, ZMQ_LINGER, 20_000);
            helpers::set_timeouts(socket, 20_000);
        }

        assert_eq!(zmq_bind(sender, endpoint.as_ptr()), 0);
        if kinds[1] == ZMQ_SUB {
            let prefix = b"m".as_ptr().cast();
            assert_eq!(zmq_setsockopt(receiver, ZMQ_SUBSCRIBE, prefix, 1), 0);
        }
        helpers::set_int_opt(receiver, ZMQ_RCVHWM, 8);
        let endpoint = helpers::last_endpoint(sender);
        assert_eq!(zmq_connect(receiver, endpoint.as_ptr()), 0);

        let pair = Self {
            ctx,
            sender,
            receiver,
        };
        // A PUB does not tell when it knows the subscription.
        while kinds[0] == ZMQ_PUB && pair.receive(ZMQ_DONTWAIT).is_none() {
            pair.send("m0");
            std::thread::yield_now();
        }

        pair
    }

    fn send(&self, text: &str) {
        let sent = zmq_send(self.sender, text.as_ptr().cast(), text.len(), 0);
        assert_eq!(usize::try_from(sent), Ok(text.len()));
    }

    /// The number of the next message, if there is one. Spaces may follow it.
    fn receive(&self, flags: i32) -> Option<u32> {
        let mut body = [0_u8; 16];
        let length = zmq_recv(self.receiver, body.as_mut_ptr().cast(), body.len(), flags);
        let length = usize::try_from(length).ok()?.min(body.len());
        let text = str::from_utf8(&body[1..length]).unwrap();
        Some(text.trim_end().parse().unwrap())
    }

    fn receive_to(&self, last: u32) -> Vec<u32> {
        let mut numbers = Vec::new();
        while numbers.last() != Some(&last)
            && let Some(number) = self.receive(0)
        {
            numbers.push(number);
        }

        numbers
    }

    fn readable(&self, timeout: c_long) -> bool {
        let mut item = PollItem {
            socket: self.receiver,
            fd: 0,
            events: ZMQ_POLLIN,
            revents: 0,
        };
        let ready = zmq_poll((&raw mut item).cast(), 1, timeout);
        assert_eq!(ready == 1, item.revents == ZMQ_POLLIN);
        ready == 1
    }
}

#[test]
fn slow_sub_of_a_conflating_pub_ends_on_the_last_message() {
    const LAST: u32 = 20_000;
    for endpoint in endpoints("conflating-pub") {
        let pair = Pair::connect([ZMQ_PUB, ZMQ_SUB], [1, 0], &endpoint);
        for number in 1..=LAST {
            // So large that the buffers of the kernel hold only a part.
            pair.send(&format!("m{number:<4000}"));
            // Another topic replaces no message that the SUB asked for.
            pair.send(&format!("x{number}"));
        }
        zmq_close(pair.sender);

        let numbers = pair.receive_to(LAST);
        assert_eq!(numbers.last(), Some(&LAST), "{endpoint:?}");
        assert!(numbers.is_sorted(), "{endpoint:?}");
        assert!(numbers.len() < 10_000, "{endpoint:?}: {}", numbers.len());

        zmq_close(pair.receiver);
        zmq_ctx_term(pair.ctx);
    }
}

/// With pauses in between, each message reaches the queue that the application
/// reads before the next one comes, and that one must still replace it.
#[test]
fn conflating_receiver_gets_the_last_of_messages_sent_one_by_one() {
    const LAST: u32 = 100;
    for kinds in [
        [ZMQ_PUB, ZMQ_SUB],
        [ZMQ_PUSH, ZMQ_PULL],
        [ZMQ_DEALER, ZMQ_DEALER],
    ] {
        for endpoint in endpoints(&format!("conflating-{}", kinds[1])) {
            let pair = Pair::connect(kinds, [0, 1], &endpoint);
            for number in 1..=LAST {
                pair.send(&format!("m{number}"));
                std::thread::sleep(Duration::from_millis(2));
            }

            assert!(pair.readable(20_000));
            let numbers = pair.receive_to(LAST);
            assert_eq!(numbers.last(), Some(&LAST), "{kinds:?} {endpoint:?}");
            // The last ones may come while this reads.
            assert!(numbers.len() < 50, "{kinds:?} {endpoint:?}: {numbers:?}");

            // The socket is readable again with the next message only.
            assert!(!pair.readable(0));
            pair.send("m101");
            assert!(pair.readable(20_000));
            assert_eq!(pair.receive(ZMQ_DONTWAIT), Some(101));

            zmq_close(pair.sender);
            zmq_close(pair.receiver);
            zmq_ctx_term(pair.ctx);
        }
    }
}
