//! Waiting with a time limit on a thread that is outside any Tokio runtime.

use std::pin::pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use omq_tokio::{Context, Error, Message, Options, SocketType};

const NOT_REACHED: Duration = Duration::from_secs(10);
const SHORT: Duration = Duration::from_millis(50);

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut future = pin!(future);

    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut TaskContext::from_waker(&waker)) {
            return output;
        }
        std::thread::park();
    }
}

#[test]
fn wait_connected_returns_or_times_out() {
    let ctx = Context::new();
    block_on(async {
        let pull = ctx.socket(SocketType::Pull, Options::default());
        let endpoint = pull.bind("tcp://127.0.0.1:0").await.unwrap();
        let waited = pull.wait_connected(1, SHORT).await;
        assert!(matches!(waited, Err(Error::Timeout)), "{waited:?}");

        let push = ctx.socket(SocketType::Push, Options::default());
        push.connect(endpoint).await.unwrap();
        assert_eq!(push.wait_connected(1, NOT_REACHED).await.unwrap(), 1);
    });
}

#[test]
fn wait_subscribed_returns_or_times_out() {
    let ctx = Context::new();
    block_on(async {
        let publisher = ctx.socket(SocketType::Pub, Options::default());
        let endpoint = publisher.bind("tcp://127.0.0.1:0").await.unwrap();
        let waited = publisher.wait_subscribed(1, SHORT).await;
        assert!(matches!(waited, Err(Error::Timeout)), "{waited:?}");

        let sub = ctx.socket(SocketType::Sub, Options::default());
        sub.subscribe("").await.unwrap();
        sub.connect(endpoint).await.unwrap();
        assert_eq!(publisher.wait_subscribed(1, NOT_REACHED).await.unwrap(), 1);
    });
}

#[test]
fn close_lingers() {
    let ctx = Context::new();
    block_on(async {
        let pull = ctx.socket(SocketType::Pull, Options::default());
        let endpoint = pull.bind("tcp://127.0.0.1:0").await.unwrap();
        let push = ctx.socket(SocketType::Push, Options::default().linger(NOT_REACHED));
        push.connect(endpoint).await.unwrap();
        push.send(Message::single("last")).await.unwrap();

        push.close().await.unwrap();
        assert_eq!(&pull.recv().await.unwrap()[0], b"last");
    });
}

#[test]
fn close_gives_up_after_the_linger() {
    let ctx = Context::new();
    block_on(async {
        let push = ctx.socket(SocketType::Push, Options::default().linger(SHORT));
        // Nobody listens on port 1.
        push.connect("tcp://127.0.0.1:1").await.unwrap();
        push.send(Message::single("stuck")).await.unwrap();

        let started = Instant::now();
        push.close().await.unwrap();
        assert!(started.elapsed() < NOT_REACHED);
    });
}
