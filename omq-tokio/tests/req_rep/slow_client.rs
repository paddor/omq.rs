//! A client that does not read its replies loses those beyond the send HWM, as
//! with libzmq. The REP goes on answering the others.

use super::test_support::{inproc, ipc_endpoint};
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};
use std::time::Duration;

const HWM: u32 = 100;
const REQUESTS: usize = 2_000;
/// The kernel and the client's receive queue hold a part of the replies.
const SIZE: usize = 50_000;
const WAIT: Duration = Duration::from_secs(10);

fn reply(number: usize) -> Message {
    let mut body = number.to_le_bytes().to_vec();
    body.resize(SIZE, 0);
    Message::single(body)
}

/// Answer all requests of the slow client, and the ten of a REQ among them.
async fn serve(rep: Socket, name: String) -> Socket {
    let mut number = 0;
    for _ in 0..REQUESTS + 10 {
        let request = rep.recv().await.unwrap();
        assert!(rep.send_ready(), "{name}");
        if request == Message::single("other") {
            rep.try_send(Message::single("answer")).unwrap();
            continue;
        }

        tokio::time::timeout(WAIT, rep.send(reply(number)))
            .await
            .unwrap_or_else(|_| panic!("{name}: reply {number} waits for the client"))
            .unwrap();
        number += 1;
    }

    rep
}

async fn check(profile: WorkloadProfile, endpoint: Endpoint) {
    let name = format!("{profile:?} over {endpoint}");
    let options = Options::default()
        .send_hwm(HWM)
        .recv_hwm(10)
        .workload_profile(profile);
    let rep = Socket::new(SocketType::Rep, options.clone());
    let endpoint = rep.bind(endpoint).await.unwrap();
    let server = tokio::spawn(serve(rep, name.clone()));

    let slow = Socket::new(SocketType::Dealer, options);
    slow.connect(endpoint.clone()).await.unwrap();
    for _ in 0..REQUESTS {
        let request = slow.send(Message::multipart(["", "request"]));
        tokio::time::timeout(WAIT, request)
            .await
            .unwrap_or_else(|_| panic!("{name}: the REP stopped"))
            .unwrap();
    }

    let req = Socket::new(SocketType::Req, Options::default());
    req.connect(endpoint).await.unwrap();
    for _ in 0..10 {
        req.send(Message::single("other")).await.unwrap();
        let answer = tokio::time::timeout(WAIT, req.recv()).await;
        let answer = answer.unwrap_or_else(|_| panic!("{name}: no answer for the other client"));
        assert_eq!(answer.unwrap(), Message::single("answer"));
    }

    let _rep = server.await.unwrap();
    check_replies(&slow, &name).await;
}

/// The first replies are all there and in order. Some later ones are lost.
async fn check_replies(slow: &Socket, name: &str) {
    let mut numbers = Vec::new();
    while let Ok(message) = tokio::time::timeout(Duration::from_secs(1), slow.recv()).await {
        let body = message.unwrap().part_bytes(1).unwrap();
        numbers.push(usize::from_le_bytes(body[..8].try_into().unwrap()));
    }

    let kept = HWM as usize;
    assert!(numbers.len() >= kept, "{name}: {} replies", numbers.len());
    assert!(numbers.len() < REQUESTS, "{name}: all replies were queued");
    assert!(numbers[..kept].iter().copied().eq(0..kept), "{name}");
    assert!(numbers.is_sorted_by(|a, b| a < b), "{name}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_reads_no_replies_does_not_stop_the_rep() {
    for profile in [WorkloadProfile::Latency, WorkloadProfile::Throughput] {
        check(profile, "tcp://127.0.0.1:0".parse().unwrap()).await;
        check(profile, ipc_endpoint("rep-slow-client")).await;
        check(profile, inproc(&format!("rep-slow-client-{profile:?}"))).await;
        #[cfg(feature = "ws")]
        check(profile, "ws://127.0.0.1:0/".parse().unwrap()).await;
    }
}
