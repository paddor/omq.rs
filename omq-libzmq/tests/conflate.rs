//! `ZMQ_CONFLATE` on publishers: a slow SUB gets the last message.

mod helpers;

use std::ffi::{CStr, c_void};

use omq_zmq::{
    zmq_bind, zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_recv, zmq_send,
    zmq_setsockopt, zmq_socket,
};

const ZMQ_PUB: i32 = 1;
const ZMQ_SUB: i32 = 2;
const ZMQ_DONTWAIT: i32 = 1;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_LINGER: i32 = 17;
const ZMQ_RCVHWM: i32 = 24;
const ZMQ_CONFLATE: i32 = 54;

/// A conflating PUB and a SUB to `m`.
struct Pair {
    ctx: *mut c_void,
    publisher: *mut c_void,
    subscriber: *mut c_void,
}

impl Pair {
    fn connect(endpoint: &CStr) -> Self {
        let ctx = zmq_ctx_new();
        let [publisher, subscriber] = [ZMQ_PUB, ZMQ_SUB].map(|kind| zmq_socket(ctx, kind));
        helpers::set_int_opt(publisher, ZMQ_CONFLATE, 1);
        helpers::set_int_opt(publisher, ZMQ_LINGER, 20_000);
        helpers::set_int_opt(subscriber, ZMQ_RCVHWM, 8);
        for socket in [publisher, subscriber] {
            helpers::set_rcvtimeo(socket, 20_000);
        }

        assert_eq!(zmq_bind(publisher, endpoint.as_ptr()), 0);
        let prefix = b"m".as_ptr().cast();
        assert_eq!(zmq_setsockopt(subscriber, ZMQ_SUBSCRIBE, prefix, 1), 0);
        let endpoint = helpers::last_endpoint(publisher);
        assert_eq!(zmq_connect(subscriber, endpoint.as_ptr()), 0);

        Self {
            ctx,
            publisher,
            subscriber,
        }
    }

    fn send(&self, text: &str) {
        let sent = zmq_send(
            self.publisher,
            text.as_ptr().cast(),
            text.len(),
            ZMQ_DONTWAIT,
        );
        assert_eq!(usize::try_from(sent), Ok(text.len()));
    }

    /// The number of the next message, if there is one. Spaces may follow it.
    fn receive(&self, flags: i32) -> Option<u32> {
        let mut body = [0_u8; 16];
        let length = zmq_recv(self.subscriber, body.as_mut_ptr().cast(), body.len(), flags);
        let length = usize::try_from(length).ok()?.min(body.len());
        let text = str::from_utf8(&body[1..length]).unwrap();
        Some(text.trim_end().parse().unwrap())
    }

    /// Publish 1 to `last` while nobody reads, close the publisher, and
    /// return what the SUB then gets.
    fn publish_and_read(self, last: u32) -> Vec<u32> {
        for number in 1..=last {
            // So large that the buffers of the kernel hold only a part.
            self.send(&format!("m{number:<4000}"));
            // Another topic replaces no message that the SUB asked for.
            self.send(&format!("x{number}"));
        }
        zmq_close(self.publisher);

        let mut numbers = Vec::new();
        while numbers.last() != Some(&last)
            && let Some(number) = self.receive(0)
        {
            numbers.push(number);
        }

        zmq_close(self.subscriber);
        zmq_ctx_term(self.ctx);
        numbers
    }
}

#[test]
fn slow_sub_of_a_conflating_pub_ends_on_the_last_message() {
    const LAST: u32 = 20_000;
    for endpoint in [
        c"tcp://127.0.0.1:0",
        #[cfg(target_os = "linux")]
        c"ipc://@omq-conflating-pub",
        c"inproc://conflating-pub",
    ] {
        let pair = Pair::connect(endpoint);
        // A PUB does not tell when it knows the subscription.
        while pair.receive(ZMQ_DONTWAIT).is_none() {
            pair.send("m0");
            std::thread::yield_now();
        }

        let numbers = pair.publish_and_read(LAST);
        assert_eq!(numbers.last(), Some(&LAST), "{endpoint:?}");
        assert!(numbers.is_sorted(), "{endpoint:?}");
        assert!(numbers.len() < 10_000, "{endpoint:?}: {}", numbers.len());
    }
}
