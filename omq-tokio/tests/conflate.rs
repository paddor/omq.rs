//! `Options::conflate`: a queue holds only the latest message.
//! `conflate_publish.rs` covers PUB, XPUB, and RADIO.

mod test_support;

use std::time::Duration;

use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};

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
