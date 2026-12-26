//! The blocking API called directly from a Tokio task. It holds up that
//! thread of the runtime, but must not hang.

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Context, Message, Options, SocketType};
use tokio::runtime::{Builder, Runtime};

const DEADLINE: Duration = Duration::from_secs(30);

fn runtimes() -> [Runtime; 2] {
    [
        Builder::new_current_thread().enable_all().build().unwrap(),
        Builder::new_multi_thread().enable_all().build().unwrap(),
    ]
}

/// Run `call` in one poll of a task, and fail if it does not return.
fn in_a_task(call: fn()) {
    for runtime in runtimes() {
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            runtime.block_on(async {
                tokio::spawn(async move { call() }).await.unwrap();
            });
            done.send(()).unwrap();
        });

        finished
            .recv_timeout(DEADLINE)
            .expect("the blocking calls did not return");
    }
}

/// More calls than Tokio lets a task receive from its channels per poll.
#[test]
fn control_calls_do_not_run_out_of_the_budget_of_the_task() {
    in_a_task(|| {
        let context = Context::new();
        let publisher = context.blocking_socket(SocketType::XPub, Options::default());
        let subscriber = context.blocking_socket(SocketType::Sub, Options::default());
        let endpoint = publisher.bind("tcp://127.0.0.1:0").unwrap();
        subscriber.connect(endpoint).unwrap();

        for topic in 0..500 {
            subscriber.subscribe(format!("topic {topic}")).unwrap();
        }

        publisher.wait_subscribed(500, DEADLINE).unwrap();
        subscriber.close().unwrap();
        publisher.close().unwrap();
    });
}

/// A send that waits for space gives way to other tasks from time to time.
#[test]
fn waiting_sends_go_on_after_they_yielded() {
    in_a_task(|| {
        const MESSAGES: u32 = 1_000;
        let context = Context::new();
        let options = || Options::default().send_hwm(8).recv_hwm(8);
        let push = context.blocking_socket(SocketType::Push, options());
        let pull = context.blocking_socket(SocketType::Pull, options());
        let endpoint = push.bind("tcp://127.0.0.1:0").unwrap();
        pull.connect(endpoint).unwrap();

        let receiver = std::thread::spawn(move || {
            for expected in 0..MESSAGES {
                // Slower than the sender, which thus waits for space.
                if expected % 16 == 0 {
                    std::thread::sleep(Duration::from_millis(2));
                }

                let message = pull.recv_timeout(DEADLINE).unwrap();
                assert_eq!(message.part_slice(0).unwrap()[..4], expected.to_le_bytes());
            }

            pull.close().unwrap();
        });

        for sequence in 0..MESSAGES {
            let mut body = vec![0; 64 * 1024];
            body[..4].copy_from_slice(&sequence.to_le_bytes());
            push.send(Message::single(Bytes::from(body))).unwrap();
        }

        receiver.join().unwrap();
        push.close().unwrap();
    });
}
