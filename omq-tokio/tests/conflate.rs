//! `Options::conflate`: a queue holds only the latest message.
//! `conflate_publish.rs` covers PUB, XPUB, and RADIO.

mod test_support;

use std::time::Duration;

use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};

const DEADLINE: Duration = Duration::from_secs(20);

fn inproc(name: &str) -> Endpoint {
    Endpoint::Inproc { name: name.into() }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_conflate_keeps_only_latest() {
    // PUSH conflate: accumulate messages while no peer is connected
    // so the cap-1 DropOldest queue actually has work to do. Then
    // bind PULL and confirm only the LAST message comes through -
    // unlike a normal queue which would have buffered them all.
    let ep = inproc("conflate-push-pull");
    let push = Socket::new(SocketType::Push, Options::default().conflate(true));
    push.connect(ep.clone()).await.unwrap();

    // No peer yet: every send goes straight into the cap-1 queue
    // and replaces whatever was there.
    for i in 0..100u32 {
        push.send(Message::single(format!("m-{i:03}")))
            .await
            .unwrap();
    }

    // Now wire up the PULL side.
    let pull = Socket::new(SocketType::Pull, Options::default());
    pull.bind(ep.clone()).await.unwrap();

    let mut received = Vec::new();
    while let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_millis(200), pull.recv()).await {
        received.push(String::from_utf8_lossy(&msg.part_bytes(0).unwrap()).into_owned());
        if received.len() >= 5 {
            break;
        }
    }

    // With conflate the queue held at most one message at a time
    // while the burst was running. The pump may have drained the
    // queue once or twice during the burst - but no more than a
    // handful of messages can have made it through, and the last
    // (m-099) MUST be one of them.
    assert!(
        received.len() < 100,
        "conflate dropped nothing on PUSH side (got {received:?})"
    );
    assert!(
        received.iter().any(|s| s == "m-099"),
        "latest message must be visible; got {received:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pull_conflate_keeps_only_latest() {
    const N: u32 = 5_000;

    let pull = Socket::new(SocketType::Pull, Options::default().conflate(true));
    let port = test_support::bind_loopback(&pull).await;

    let push = Socket::new(SocketType::Push, Options::default());
    push.connect(test_support::tcp_loopback(port))
        .await
        .unwrap();
    pull.wait_connected(1, Duration::from_secs(1))
        .await
        .expect("PULL did not see PUSH");
    push.wait_connected(1, Duration::from_secs(1))
        .await
        .expect("PUSH did not connect");

    for i in 0..N {
        push.send(Message::single(format!("m-{i:05}")))
            .await
            .unwrap();
    }

    let latest = format!("m-{:05}", N - 1);
    let mut received = Vec::new();

    while received.len() < N as usize {
        let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(1), pull.recv()).await else {
            break;
        };

        received.push(String::from_utf8_lossy(&msg.part_bytes(0).unwrap()).into_owned());
        if received.last() == Some(&latest) {
            break;
        }
    }

    assert!(
        received.len() < N as usize,
        "PULL-side conflate dropped nothing; sent {N}, received {}",
        received.len()
    );
    assert!(
        received.iter().any(|s| s == &latest),
        "latest message must be visible; got {received:?}"
    );
    push.close().await.unwrap();
}

/// A conflating sender replaces, so it is never full, whatever the profile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dealer_never_waits_for_a_peer_that_reads_nothing() {
    const N: u32 = 2000;

    for profile in [WorkloadProfile::Latency, WorkloadProfile::Throughput] {
        for endpoint in [
            inproc(&format!("conflate-dealer-{profile:?}")),
            test_support::ipc_endpoint(&format!("conflate-dealer-{profile:?}")),
            "tcp://127.0.0.1:0".parse().unwrap(),
        ] {
            let context = format!("{profile:?} over {endpoint}");
            let options = Options {
                send_buffer_size: Some(16 * 1024),
                recv_buffer_size: Some(16 * 1024),
                ..Options::default().workload_profile(profile).recv_hwm(8)
            };
            let receiver = Socket::new(SocketType::Dealer, options.clone());
            let endpoint = receiver.bind(endpoint).await.unwrap();
            let sender = Socket::new(SocketType::Dealer, options.conflate(true).send_hwm(8));
            sender.connect(endpoint).await.unwrap();

            for number in 0..N {
                if number == N / 2 {
                    sender.wait_connected(1, DEADLINE).await.unwrap();
                }
                let sent = sender.try_send(numbered(number)).is_ok();
                assert!(sent, "{context}: message {number} was refused");
            }

            let mut count = 0;
            let mut latest = None;
            while latest != Some(N - 1) {
                let message = tokio::time::timeout(DEADLINE, receiver.recv()).await;
                let message = message.unwrap_or_else(|_| panic!("{context}: ended on {latest:?}"));
                latest = Some(number(&message.unwrap()));
                count += 1;
            }
            assert!(count < N / 2, "{context}: {count} old messages were kept");

            sender.close().await.unwrap();
            receiver.close().await.unwrap();
        }
    }
}

/// A DISH takes its groups on different paths: over streams through the socket's
/// driver, over UDP and DART from their own tasks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dish_conflate_keeps_only_latest() {
    // A UDP socket holds this many while the DISH does not get to run.
    const N: u32 = 40;

    #[allow(unused_mut)]
    let mut endpoints = vec![
        inproc("conflate-dish"),
        test_support::ipc_endpoint("conflate-dish"),
        "tcp://127.0.0.1:0".parse().unwrap(),
        "udp://127.0.0.1:0".parse().unwrap(),
    ];
    #[cfg(target_os = "linux")]
    endpoints.push(
        format!("shm:///tmp/omq-conflate-dish-{}.sock", std::process::id())
            .parse()
            .unwrap(),
    );
    #[cfg(feature = "ws")]
    endpoints.push("ws://127.0.0.1:0/".parse().unwrap());
    #[cfg(feature = "dart")]
    endpoints.push("dart://127.0.0.1:0".parse().unwrap());

    for endpoint in endpoints {
        let is_udp = matches!(endpoint, Endpoint::Udp { .. });
        let dish = Socket::new(SocketType::Dish, Options::default().conflate(true));
        dish.join("t").await.unwrap();
        let endpoint = dish.bind(endpoint).await.unwrap();
        let radio = Socket::new(SocketType::Radio, Options::default());
        radio.connect(endpoint.clone()).await.unwrap();
        if !is_udp {
            radio.wait_connected(1, DEADLINE).await.unwrap();
            dish.wait_connected(1, DEADLINE).await.unwrap();
        }

        // The DISH's groups may reach the RADIO after its connection.
        let mut first = None;
        while first.is_none() {
            radio.send(numbered(u32::MAX)).await.unwrap();
            let received = tokio::time::timeout(Duration::from_millis(50), dish.recv());
            first = received.await.ok();
        }

        for number in 0..N {
            radio.send(numbered(number)).await.unwrap();
        }
        // Time for all of them to reach the DISH, which must not keep them.
        tokio::time::sleep(Duration::from_millis(300)).await;

        let mut received = Vec::new();
        while received.last() != Some(&(N - 1)) {
            let message = tokio::time::timeout(DEADLINE, dish.recv()).await;
            let message = message.unwrap_or_else(|_| panic!("{endpoint}: {received:?}"));
            received.push(number(&message.unwrap()));
        }
        assert!(received.len() < 10, "{endpoint}: kept {received:?}");

        radio.close().await.unwrap();
        dish.close().await.unwrap();
    }
}

fn numbered(number: u32) -> Message {
    let mut body = vec![0; 1024];
    body[..4].copy_from_slice(&number.to_le_bytes());
    Message::multipart([bytes::Bytes::from_static(b"t"), body.into()])
}

fn number(message: &Message) -> u32 {
    let body = message.part_slice(1).unwrap();
    u32::from_le_bytes(body[..4].try_into().unwrap())
}

#[test]
#[should_panic(expected = "Options::conflate(true)")]
fn conflate_panics_on_req() {
    let _ = Socket::new(SocketType::Req, Options::default().conflate(true));
}

#[test]
#[should_panic(expected = "Options::conflate(true)")]
fn conflate_panics_on_router() {
    let _ = Socket::new(SocketType::Router, Options::default().conflate(true));
}
