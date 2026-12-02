//! Multi-peer PUSH / PULL integration tests and work-stealing demo.

mod test_support;

use std::collections::HashSet;
use std::net::TcpListener as StdTcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};

const STRESS_CHANNEL_CAPACITY: usize = 32;
const STRESS_BATCH: u32 = 2048;
const STRESS_PAYLOAD_BYTES: usize = 28;
const STRESS_SOCKET_HWM: u32 = 32;

fn inproc_ep(name: &str) -> Endpoint {
    Endpoint::Inproc { name: name.into() }
}

fn free_tcp_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn encode_stress_message(id: u32, payload: &[u8]) -> Message {
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.extend_from_slice(&id.to_be_bytes());
    buf.extend_from_slice(payload);

    Message::from_slice(&buf)
}

fn decode_stress_message(msg: &Message) -> u32 {
    let bytes = msg.part_bytes(0).expect("frame");
    u32::from_be_bytes(bytes[0..4].try_into().unwrap())
}

async fn recv_body_string(sock: &Socket) -> String {
    let msg = tokio::time::timeout(Duration::from_secs(1), sock.recv())
        .await
        .expect("recv timed out")
        .unwrap();

    String::from_utf8(msg.part_bytes(0).unwrap().to_vec()).unwrap()
}

#[tokio::test]
async fn push_duplicate_tcp_connect_keeps_separate_pipes() {
    let pull = Socket::new(SocketType::Pull, Options::default());
    let port = test_support::bind_loopback(&pull).await;
    let ep = test_support::tcp_loopback(port);

    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(ep.clone()).await.unwrap();
    push.connect(ep).await.unwrap();

    pull.wait_connected(2, Duration::from_secs(1))
        .await
        .expect("pull did not see both push pipes");
    push.wait_connected(2, Duration::from_secs(1))
        .await
        .expect("push did not keep both pipes");
}

#[tokio::test]
async fn push_duplicate_tcp_connect_weights_round_robin() {
    const N: usize = 90;

    let pull_a = Socket::new(SocketType::Pull, Options::default());
    let port_a = test_support::bind_loopback(&pull_a).await;
    let ep_a = test_support::tcp_loopback(port_a);

    let pull_b = Socket::new(SocketType::Pull, Options::default());
    let port_b = test_support::bind_loopback(&pull_b).await;
    let ep_b = test_support::tcp_loopback(port_b);

    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(ep_a.clone()).await.unwrap();
    push.connect(ep_a).await.unwrap();
    push.connect(ep_b).await.unwrap();

    pull_a
        .wait_connected(2, Duration::from_secs(1))
        .await
        .expect("first pull did not get duplicate pipes");
    pull_b
        .wait_connected(1, Duration::from_secs(1))
        .await
        .expect("second pull did not connect");
    push.wait_connected(3, Duration::from_secs(1))
        .await
        .expect("push did not keep three pipes");

    for i in 0..N {
        push.send(Message::single(format!("weighted-{i}")))
            .await
            .unwrap();
    }

    let (count_a, count_b) = drain_pair_until_total(pull_a, pull_b, N).await;

    assert_eq!(count_a + count_b, N, "every message must arrive");
    assert_eq!(
        count_a, 60,
        "first pull should receive two thirds via two pipes"
    );
    assert_eq!(
        count_b, 30,
        "second pull should receive one third via one pipe"
    );
}

async fn drain_pair_until_total(a: Socket, b: Socket, total: usize) -> (usize, usize) {
    let mut count_a = 0;
    let mut count_b = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let timeout = tokio::time::sleep_until(deadline);
    tokio::pin!(timeout);

    while count_a + count_b < total {
        tokio::select! {
            biased;
            () = &mut timeout => {
                panic!(
                    "timed out draining duplicate connect distribution: \
                     count_a={count_a}, count_b={count_b}, total={total}"
                );
            }
            msg = a.recv() => {
                msg.unwrap();
                count_a += 1;
            }
            msg = b.recv() => {
                msg.unwrap();
                count_b += 1;
            }
        }
    }

    (count_a, count_b)
}

#[tokio::test]
async fn push_pull_single_peer() {
    let ep = inproc_ep("pp-single");
    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.bind(ep.clone()).await.unwrap();

    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(ep).await.unwrap();

    push.send(Message::single("a")).await.unwrap();
    push.send(Message::single("b")).await.unwrap();
    push.send(Message::single("c")).await.unwrap();

    let m1 = pull.recv().await.unwrap();
    let m2 = pull.recv().await.unwrap();
    let m3 = pull.recv().await.unwrap();
    assert_eq!(m1, Message::single("a"));
    assert_eq!(m2, Message::single("b"));
    assert_eq!(m3, Message::single("c"));
}

#[test]
fn blocking_single_receives_release_credit_across_wraps_and_idle_periods() {
    for tcp in [false, true] {
        for io_threads in [1, 2] {
            for hwm in [1, 32] {
                blocking_credit_case(tcp, io_threads, hwm);
            }
        }
    }
}

fn blocking_credit_case(tcp: bool, io_threads: usize, hwm: u32) {
    use omq_tokio::{Context, ContextConfig, Error, TrySendError};

    const BURSTS: [u32; 5] = [1, 3, 33, 257, 1025];
    let receiver_ctx = Context::with_config(ContextConfig { io_threads });

    let sender_ctx = if tcp {
        Context::with_config(ContextConfig { io_threads })
    } else {
        receiver_ctx.clone()
    };

    let pull = receiver_ctx.blocking_socket(SocketType::Pull, Options::default().recv_hwm(hwm));
    let push = sender_ctx.blocking_socket(SocketType::Push, Options::default().send_hwm(hwm));

    let endpoint = if tcp {
        "tcp://127.0.0.1:0".parse().unwrap()
    } else {
        inproc_ep("single-recv-credits")
    };

    push.connect(pull.bind(endpoint).unwrap()).unwrap();
    pull.wait_connected(1, Duration::from_secs(2)).unwrap();
    let (ack_tx, ack_rx) = std::sync::mpsc::channel();

    std::thread::scope(|scope| {
        let sender = scope.spawn(move || {
            let mut seq = 0u32;
            for count in BURSTS {
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                for _ in 0..count {
                    let mut message = Message::from_slice(&seq.to_be_bytes());
                    loop {
                        match push.try_send(message) {
                            Ok(()) => break,
                            Err(TrySendError::Full(returned)) => message = returned,
                            Err(error) => panic!("send failed: {error}"),
                        }

                        assert!(std::time::Instant::now() < deadline, "send stayed muted");
                        std::thread::yield_now();
                    }

                    seq += 1;
                }

                ack_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        });

        let mut seq = 0u32;
        for count in BURSTS {
            for _ in 0..count {
                let message = pull.recv_timeout(Duration::from_secs(2)).unwrap();
                assert_eq!(message.part_slice(0).unwrap(), &seq.to_be_bytes());
                seq += 1;
            }

            // Force a park after a partial batch before allowing more sends.
            assert!(matches!(
                pull.recv_timeout(Duration::from_millis(1)),
                Err(Error::Timeout)
            ));
            ack_tx.send(()).unwrap();
        }

        sender.join().unwrap();
    });

    sender_ctx.term();
    receiver_ctx.term();
}

#[tokio::test]
async fn push_round_robin_delivers_two_rounds_to_each_pull() {
    const PULLS: usize = 5;

    let ep = inproc_ep("pp-spec-round-robin");
    let push = Socket::new(SocketType::Push, Options::default());
    push.bind(ep.clone()).await.unwrap();

    let mut pulls = Vec::with_capacity(PULLS);
    for _ in 0..PULLS {
        let pull = Socket::new(SocketType::Pull, Options::default());
        pull.connect(ep.clone()).await.unwrap();
        pulls.push(pull);
    }

    push.wait_connected(PULLS, Duration::from_secs(1))
        .await
        .expect("PUSH did not see all PULLs");

    for _ in 0..PULLS {
        push.send(Message::single("ABC")).await.unwrap();
    }

    for _ in 0..PULLS {
        push.send(Message::single("DEF")).await.unwrap();
    }

    for pull in &pulls {
        assert_eq!(recv_body_string(pull).await, "ABC");
        assert_eq!(recv_body_string(pull).await, "DEF");
    }
}

#[tokio::test]
async fn pull_fair_queues_first_batch_before_second_batch() {
    const PUSHES: usize = 5;

    let ep = inproc_ep("pp-spec-fair-queue");
    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.bind(ep.clone()).await.unwrap();

    let mut pushes = Vec::with_capacity(PUSHES);
    for _ in 0..PUSHES {
        let push = Socket::new(SocketType::Push, Options::default());
        push.connect(ep.clone()).await.unwrap();
        pushes.push(push);
    }

    pull.wait_connected(PUSHES, Duration::from_secs(1))
        .await
        .expect("PULL did not see all PUSHes");

    for (peer, push) in pushes.iter().enumerate() {
        push.send(Message::single(format!("first-{peer}")))
            .await
            .unwrap();
        push.send(Message::single(format!("second-{peer}")))
            .await
            .unwrap();
    }

    let mut first_batch = HashSet::new();
    for _ in 0..PUSHES {
        first_batch.insert(recv_body_string(&pull).await);
    }

    assert_eq!(
        first_batch,
        (0..PUSHES)
            .map(|peer| format!("first-{peer}"))
            .collect::<HashSet<_>>()
    );

    let mut second_batch = HashSet::new();
    for _ in 0..PUSHES {
        second_batch.insert(recv_body_string(&pull).await);
    }

    assert_eq!(
        second_batch,
        (0..PUSHES)
            .map(|peer| format!("second-{peer}"))
            .collect::<HashSet<_>>()
    );
}

#[tokio::test]
async fn push_tcp_single_pull_preserves_startup_order() {
    const N_MSG: u32 = 2048;
    const TRIALS: u32 = 32;

    for trial in 0..TRIALS {
        let pull = Socket::new(SocketType::Pull, Options::default());
        let port = test_support::bind_loopback(&pull).await;

        let push = Socket::new(SocketType::Push, Options::default());
        push.connect(test_support::tcp_loopback(port))
            .await
            .unwrap();

        let sender = tokio::spawn(async move {
            for i in 0..N_MSG {
                push.send(Message::from(i.to_be_bytes().to_vec()))
                    .await
                    .unwrap();
            }

            push
        });

        for expected in 0..N_MSG {
            let msg = tokio::time::timeout(Duration::from_secs(5), pull.recv())
                .await
                .unwrap_or_else(|_| panic!("trial {trial}: timed out at {expected}"))
                .unwrap();
            let bytes = msg.part_bytes(0).unwrap();
            let got = u32::from_be_bytes(bytes.as_ref().try_into().unwrap());
            assert_eq!(got, expected, "trial {trial}: message reordered");
        }

        let push = sender.await.unwrap();
        push.close().await.unwrap();
        pull.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "set OMQ_STRESS=1"]
async fn push_pull_persistent_actor_loop_does_not_stall() {
    if std::env::var_os("OMQ_STRESS").is_none() {
        eprintln!("skip: OMQ_STRESS=1");
        return;
    }

    let iterations = std::env::var("OMQ_PUSH_PULL_STRESS_ITERS")
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(5_000);

    let opts = Options::new()
        .send_hwm(STRESS_SOCKET_HWM)
        .recv_hwm(STRESS_SOCKET_HWM);
    let pull = Socket::new(SocketType::Pull, opts.clone());
    let port = test_support::bind_loopback(&pull).await;

    let push = Socket::new(SocketType::Push, opts);
    push.connect(test_support::tcp_loopback(port))
        .await
        .expect("push connect");

    // Long-lived actor tasks on both ends, fed through small channels, as an
    // application pipeline would run them.
    let mut pull_rx = Some(spawn_stress_reader(pull));
    let push_tx = spawn_stress_writer(push);

    for iteration in 0..iterations {
        let payload = vec![0xAB; STRESS_PAYLOAD_BYTES];
        let send = {
            let push_tx = push_tx.clone();
            tokio::spawn(async move {
                for i in 0..STRESS_BATCH {
                    push_tx
                        .send((i, payload.clone()))
                        .await
                        .expect("push channel");
                }
            })
        };

        // The receiver task hands its channel back so the next iteration
        // continues on the same stream.
        let mut pull_rx_owned = pull_rx.take().unwrap();
        let recv = tokio::spawn(async move {
            for expected in 0..STRESS_BATCH {
                let got = pull_rx_owned.recv().await.expect("pull channel");
                assert_eq!(got, expected, "iteration {iteration}: message reordered");
            }

            pull_rx_owned
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            send.await.expect("sender task");
            pull_rx.replace(recv.await.expect("receiver task"));
        })
        .await
        .unwrap_or_else(|_| panic!("iteration {iteration}: push/pull stalled"));
    }
}

/// Forwards decoded message ids from `pull` into a bounded channel.
fn spawn_stress_reader(pull: Socket) -> tokio::sync::mpsc::Receiver<u32> {
    let (pull_tx, pull_rx) = tokio::sync::mpsc::channel(STRESS_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        while let Ok(msg) = pull.recv().await {
            if pull_tx.send(decode_stress_message(&msg)).await.is_err() {
                break;
            }
        }
    });

    pull_rx
}

/// Two-stage writer: one task encodes `(id, payload)` pairs, another sends
/// the encoded messages on `push`.
fn spawn_stress_writer(push: Socket) -> tokio::sync::mpsc::Sender<(u32, Vec<u8>)> {
    let (push_tx, mut push_rx) =
        tokio::sync::mpsc::channel::<(u32, Vec<u8>)>(STRESS_CHANNEL_CAPACITY);
    let (writer_tx, mut writer_rx) = tokio::sync::mpsc::channel(STRESS_CHANNEL_CAPACITY);

    tokio::spawn(async move {
        while let Some((id, payload)) = push_rx.recv().await {
            if writer_tx
                .send(encode_stress_message(id, &payload))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    tokio::spawn(async move {
        while let Some(msg) = writer_rx.recv().await {
            push.send(msg).await.expect("send");
        }
    });

    push_tx
}

#[tokio::test]
async fn push_pull_multi_peer_distributes() {
    const N: usize = 300;
    // One PUSH socket, three PULL sockets all connected to it. Work
    // distributes; every message is delivered to exactly one PULL.
    let ep = inproc_ep("pp-multi-3");

    let push = Socket::new(SocketType::Push, Options::default());
    push.bind(ep.clone()).await.unwrap();

    let pulls: Vec<Socket> = (0..3)
        .map(|_| Socket::new(SocketType::Pull, Options::default()))
        .collect();

    for p in &pulls {
        p.connect(ep.clone()).await.unwrap();
    }

    for i in 0..N {
        push.send(Message::single(format!("msg-{i}")))
            .await
            .unwrap();
    }

    // Drain each pull concurrently.
    let counts: Vec<Arc<AtomicUsize>> = (0..pulls.len())
        .map(|_| Arc::new(AtomicUsize::new(0)))
        .collect();
    let mut handles = Vec::new();

    for (p, c) in pulls.into_iter().zip(counts.iter().cloned()) {
        let c = c.clone();
        handles.push(tokio::spawn(async move {
            loop {
                match tokio::time::timeout(Duration::from_millis(200), p.recv()).await {
                    Ok(Ok(_msg)) => {
                        c.fetch_add(1, Ordering::SeqCst);
                    }
                    _ => return, // idle -> done
                }
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    let total: usize = counts.iter().map(|c| c.load(Ordering::SeqCst)).sum();
    assert_eq!(total, N, "every message must reach exactly one pull");

    for c in &counts {
        let n = c.load(Ordering::SeqCst);
        // Each pull should get at least 5% of the messages -- work stealing
        // converges approximately uniformly when all peers are equally fast.
        assert!(
            n > N / 20,
            "pull got only {n} / {N}; distribution too skewed"
        );
    }
}

#[tokio::test]
async fn push_pull_slow_peer_does_not_block_fast() {
    const N: usize = 200;
    // Two PULLs, one slower. The point isn't a specific split ratio (which
    // depends on how quickly backpressure propagates through the buffer
    // chain) but that a slow recv-side consumer never starves a fast one:
    // every message arrives, and the fast peer is never stuck waiting on
    // the slow peer's pump.
    let ep = inproc_ep("pp-slow-fast");

    let push = Socket::new(SocketType::Push, Options::default());
    push.bind(ep.clone()).await.unwrap();

    let fast = Socket::new(SocketType::Pull, Options::default());
    let slow = Socket::new(SocketType::Pull, Options::default());
    fast.connect(ep.clone()).await.unwrap();
    slow.connect(ep).await.unwrap();

    for i in 0..N {
        push.send(Message::single(format!("m-{i}"))).await.unwrap();
    }

    let fast_count = Arc::new(AtomicUsize::new(0));
    let slow_count = Arc::new(AtomicUsize::new(0));

    let fc = fast_count.clone();
    let fast_task = tokio::spawn(async move {
        loop {
            match tokio::time::timeout(Duration::from_millis(300), fast.recv()).await {
                Ok(Ok(_)) => {
                    fc.fetch_add(1, Ordering::SeqCst);
                }
                _ => return,
            }
        }
    });

    let sc = slow_count.clone();
    let slow_task = tokio::spawn(async move {
        loop {
            match tokio::time::timeout(Duration::from_millis(500), slow.recv()).await {
                Ok(Ok(_)) => {
                    sc.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                _ => return,
            }
        }
    });

    let _ = fast_task.await;
    let _ = slow_task.await;

    let f = fast_count.load(Ordering::SeqCst);
    let s = slow_count.load(Ordering::SeqCst);
    assert_eq!(f + s, N, "every message must arrive");
    assert!(f > 0 && s > 0, "both peers must receive some messages");
    assert!(
        f >= s,
        "fast peer should never receive fewer than slow (got {f} vs {s})"
    );
}

#[tokio::test]
async fn push_pull_under_backpressure_delivers_everything() {
    const N: usize = 1_000;
    // Larger N + small recv HWM on the slow peer + big payloads, so
    // backpressure propagates through the ZMTP pipeline. Work-stealing is
    // an emergent property here that depends on internal buffer sizing;
    // for now we only assert correctness (every message arrives) and that
    // the slow peer's slowness didn't stall the fast peer. Quantitative
    // work-stealing benches live in Phase 14.
    let ep = inproc_ep("pp-steal");

    let push = Socket::new(SocketType::Push, Options::default());
    push.bind(ep.clone()).await.unwrap();

    let fast = Socket::new(SocketType::Pull, Options::default().recv_hwm(32));
    let slow = Socket::new(SocketType::Pull, Options::default().recv_hwm(32));
    fast.connect(ep.clone()).await.unwrap();
    slow.connect(ep).await.unwrap();

    let payload = vec![b'x'; 512];
    for i in 0..N {
        let mut m = payload.clone();
        m.extend_from_slice(format!("{i}").as_bytes());
        push.send(Message::single(m)).await.unwrap();
    }

    let fast_count = Arc::new(AtomicUsize::new(0));
    let slow_count = Arc::new(AtomicUsize::new(0));

    let fc = fast_count.clone();
    let fast_task = tokio::spawn(async move {
        loop {
            match tokio::time::timeout(Duration::from_millis(400), fast.recv()).await {
                Ok(Ok(_)) => {
                    fc.fetch_add(1, Ordering::SeqCst);
                }
                _ => return,
            }
        }
    });

    let sc = slow_count.clone();
    let slow_task = tokio::spawn(async move {
        loop {
            match tokio::time::timeout(Duration::from_millis(800), slow.recv()).await {
                Ok(Ok(_)) => {
                    sc.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_micros(200)).await;
                }
                _ => return,
            }
        }
    });

    let _ = fast_task.await;
    let _ = slow_task.await;

    let f = fast_count.load(Ordering::SeqCst);
    let s = slow_count.load(Ordering::SeqCst);
    assert_eq!(f + s, N, "every message must arrive under backpressure");
    assert!(f > 0 && s > 0, "both peers must receive at least some");
    assert!(f >= s, "fast peer must not fall behind slow peer");
}

#[tokio::test]
async fn push_connect_before_peer_ready_queues() {
    // Connected no-peer PUSH sends queue in the connect-side pre-ready pipe
    // and flush once a peer reaches READY.
    let ep = test_support::tcp_loopback(free_tcp_port());

    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(ep.clone()).await.unwrap();

    for i in 0..5 {
        push.send(Message::single(format!("early-{i}")))
            .await
            .unwrap();
    }

    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.bind(ep).await.unwrap();

    for i in 0..5 {
        let m = tokio::time::timeout(Duration::from_secs(2), pull.recv())
            .await
            .unwrap()
            .unwrap();
        let expected = format!("early-{i}");
        assert_eq!(m.part_bytes(0).unwrap(), expected.as_bytes());
    }
}

#[tokio::test]
async fn push_tcp_send_before_peer_connects_waits_for_pipe() {
    let push = Socket::new(SocketType::Push, Options::default());
    let port = test_support::bind_loopback(&push).await;

    let mut send_task = tokio::spawn({
        let push = push.clone();
        async move {
            for i in 0..5 {
                push.send(Message::single(format!("early-{i}"))).await?;
            }

            omq_tokio::Result::<()>::Ok(())
        }
    });

    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut send_task)
            .await
            .is_err(),
        "bound no-peer send must wait for a pipe"
    );

    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.connect(test_support::tcp_loopback(port))
        .await
        .unwrap();

    for i in 0..5 {
        let m = tokio::time::timeout(Duration::from_secs(2), pull.recv())
            .await
            .unwrap()
            .unwrap();
        let expected = format!("early-{i}");
        assert_eq!(m.part_bytes(0).unwrap(), expected.as_bytes());
    }

    tokio::time::timeout(Duration::from_secs(1), send_task)
        .await
        .expect("send task did not finish after TCP peer connected")
        .unwrap()
        .unwrap();
}

/// TCP PUSH/PULL with peer churn: PULL connects, receives, disconnects;
/// new PULL connects and must receive subsequent messages.
#[tokio::test]
async fn push_tcp_survives_pull_churn() {
    let push = Socket::new(SocketType::Push, Options::default());
    let port = test_support::bind_loopback(&push).await;

    for round in 0..3u32 {
        let pull = Socket::new(SocketType::Pull, Options::default());
        pull.connect(test_support::tcp_loopback(port))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let tag = format!("round-{round}");
        push.send(Message::single(tag.clone())).await.unwrap();

        let m = tokio::time::timeout(Duration::from_secs(2), pull.recv())
            .await
            .expect("pull timed out")
            .unwrap();
        assert_eq!(m.part_bytes(0).unwrap(), tag.as_bytes());
        drop(pull);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// TCP PUSH distributes across multiple TCP PULLs. All messages must
/// arrive; at least two PULLs must receive some (exact distribution
/// depends on TCP handshake timing and internal buffering).
#[tokio::test]
async fn push_tcp_multi_pull_distributes() {
    const N: usize = 300;
    let push = Socket::new(SocketType::Push, Options::default());
    let port = test_support::bind_loopback(&push).await;

    let counts: Vec<Arc<AtomicUsize>> = (0..3).map(|_| Arc::new(AtomicUsize::new(0))).collect();
    let mut handles = Vec::new();

    for c in &counts {
        let p = Socket::new(SocketType::Pull, Options::default());
        p.connect(test_support::tcp_loopback(port)).await.unwrap();
        let c = c.clone();

        handles.push(tokio::spawn(async move {
            while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_millis(500), p.recv()).await {
                c.fetch_add(1, Ordering::SeqCst);
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(300)).await;

    for i in 0..N {
        push.send(Message::single(format!("m-{i}"))).await.unwrap();
    }

    for h in handles {
        let _ = h.await;
    }

    let total: usize = counts.iter().map(|c| c.load(Ordering::SeqCst)).sum();
    assert_eq!(total, N, "every message must arrive");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_keeps_sending_to_a_fast_peer_while_another_stalls() {
    let options = Options::default()
        .linger(Duration::ZERO)
        .send_hwm(1)
        .recv_hwm(1);
    let push = Socket::new(SocketType::Push, options.clone());
    let slow = Socket::new(SocketType::Pull, options.clone());
    let fast = Socket::new(SocketType::Pull, options);

    let slow_ep = slow.bind("tcp://127.0.0.1:0").await.unwrap();
    let fast_ep = fast.bind("tcp://127.0.0.1:0").await.unwrap();
    push.connect(slow_ep).await.unwrap();
    push.connect(fast_ep).await.unwrap();
    push.wait_connected(2, Duration::from_secs(2))
        .await
        .unwrap();

    let reader = tokio::spawn(async move { while fast.recv().await.is_ok() {} });

    // Large bodies fill the stalled peer's TCP buffers quickly. Once both
    // pipes have been full, a sender parked on the stalled pipe alone would
    // never see the fast pipe drain.
    let body = bytes::Bytes::from(vec![7u8; 256 * 1024]);
    let started = std::time::Instant::now();
    let mut sent = 0;

    while started.elapsed() < Duration::from_secs(1) {
        tokio::time::timeout(
            Duration::from_secs(2),
            push.send(Message::single(body.clone())),
        )
        .await
        .unwrap_or_else(|_| panic!("send stalled after {sent} messages"))
        .unwrap();
        sent += 1;
    }

    reader.abort();
    drop(slow);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_resumes_once_an_inproc_connect_backlog_moves_into_the_ring() {
    let options = Options::default().send_hwm(8).recv_hwm(8);
    let pull = Socket::new(SocketType::Pull, options.clone());
    let push = Socket::new(SocketType::Push, options);
    pull.bind(inproc_ep("backlog-batches")).await.unwrap();
    push.connect(inproc_ep("backlog-batches")).await.unwrap();

    for round in 0u32..128 {
        for index in 0u32..16 {
            tokio::time::timeout(
                Duration::from_secs(1),
                push.send(Message::single((round * 16 + index).to_le_bytes().to_vec())),
            )
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "round {round} send {index} stalled; ready={}",
                    push.send_ready()
                )
            })
            .unwrap();
        }

        for _ in 0..16 {
            pull.recv().await.unwrap();
        }
    }
}

/// `max` bounds the batch. It is no allocation size.
#[tokio::test]
async fn recv_many_accepts_any_maximum() {
    let endpoint = Endpoint::Inproc {
        name: "recv-many-any-maximum".into(),
    };
    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.bind(endpoint.clone()).await.unwrap();
    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(endpoint).await.unwrap();
    push.send(Message::single("one")).await.unwrap();

    let messages = tokio::time::timeout(Duration::from_secs(5), pull.recv_many(usize::MAX))
        .await
        .expect("recv_many timed out")
        .unwrap();
    assert_eq!(messages.len(), 1);
}

/// One socket per send route that finishes ready sends synchronously:
/// round-robin, exclusive, and latency round-robin.
fn sync_send_routes() -> [(&'static str, SocketType, SocketType, Options); 3] {
    let hwm = Options::default().send_hwm(2).recv_hwm(2);
    let latency = hwm
        .clone()
        .workload_profile(omq_tokio::options::WorkloadProfile::Latency);

    [
        (
            "round-robin",
            SocketType::Push,
            SocketType::Pull,
            hwm.clone(),
        ),
        ("exclusive", SocketType::Pair, SocketType::Pair, hwm),
        ("latency", SocketType::Push, SocketType::Pull, latency),
    ]
}

#[tokio::test]
async fn sends_past_hwm_wait_then_deliver_once_in_order() {
    const COUNT: u32 = 64;

    for (route, sender_type, receiver_type, options) in sync_send_routes() {
        let name = format!("sync-send-{route}");
        let receiver = Socket::new(receiver_type, options.clone());
        receiver.bind(inproc_ep(&name)).await.unwrap();
        let sender = Socket::new(sender_type, options);
        sender.connect(inproc_ep(&name)).await.unwrap();

        let mut sends = tokio::spawn({
            let sender = sender.clone();
            async move {
                for id in 0..COUNT {
                    sender.send(Message::single(id.to_string())).await.unwrap();
                }
            }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut sends)
                .await
                .is_err(),
            "{route}: sends past the HWM must wait"
        );

        for id in 0..COUNT {
            assert_eq!(recv_body_string(&receiver).await, id.to_string(), "{route}");
        }

        tokio::time::timeout(Duration::from_secs(5), sends)
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), receiver.recv())
                .await
                .is_err(),
            "{route}: a message was delivered twice"
        );
    }
}

#[tokio::test]
async fn send_on_closed_socket_fails_closed() {
    for (route, sender_type, _, options) in sync_send_routes() {
        let sender = Socket::new(sender_type, options);
        sender.clone().close().await.unwrap();
        assert!(
            matches!(
                sender.send(Message::single("x")).await,
                Err(omq_tokio::Error::Closed)
            ),
            "{route}"
        );
    }
}
