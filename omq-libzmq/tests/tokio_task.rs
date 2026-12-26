//! C API calls from a task of the application's own Tokio runtime. libzmq
//! knows nothing of such runtimes, so a port to this library may do that.

mod helpers;

use std::time::Duration;

use omq_zmq::{
    zmq_close, zmq_connect, zmq_ctx_new, zmq_ctx_term, zmq_send, zmq_setsockopt, zmq_socket,
};

const ZMQ_SUB: i32 = 2;
const ZMQ_XPUB: i32 = 9;
const ZMQ_XSUB: i32 = 10;
const ZMQ_SUBSCRIBE: i32 = 6;
const ZMQ_LINGER: i32 = 17;

/// Every call waits for OMQ's own runtime. Tokio lets a task receive only 128
/// results from its channels before the task has to return.
#[test]
fn hundreds_of_calls_in_one_task_return() {
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            tokio::spawn(async { subscribe_a_lot() }).await.unwrap();
        });
        done.send(()).unwrap();
    });

    finished
        .recv_timeout(Duration::from_secs(30))
        .expect("the calls did not return");
}

fn subscribe_a_lot() {
    let ctx = zmq_ctx_new();
    let publisher = zmq_socket(ctx, ZMQ_XPUB);
    let endpoint = helpers::bind_random_tcp(publisher);
    let sub = zmq_socket(ctx, ZMQ_SUB);
    let xsub = zmq_socket(ctx, ZMQ_XSUB);
    for subscriber in [sub, xsub] {
        helpers::set_int_opt(subscriber, ZMQ_LINGER, 0);
        assert_eq!(zmq_connect(subscriber, endpoint.as_ptr()), 0);
    }

    for number in 0..500 {
        let topic = format!("\x01topic {number}");
        let name = &topic[1..];
        let rc = zmq_setsockopt(sub, ZMQ_SUBSCRIBE, name.as_ptr().cast(), name.len());
        assert_eq!(rc, 0);
        let sent = zmq_send(xsub, topic.as_ptr().cast(), topic.len(), 0);
        assert_eq!(usize::try_from(sent), Ok(topic.len()));
    }

    for socket in [sub, xsub, publisher] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}
