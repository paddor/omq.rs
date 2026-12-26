//! A client with at most `send_hwm` unanswered requests loses no reply, also
//! when it has read some whose places in the inproc queue are not free yet.

use super::test_support::inproc;
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Message, Options, Socket, SocketType};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);

/// The client asks, and the server answers, `numbers`.
async fn exchange(server: &Socket, client: &Socket, numbers: std::ops::Range<usize>) {
    for number in numbers.clone() {
        let request = Message::multipart([String::new(), number.to_string()]);
        client.send(request).await.unwrap();
    }

    for _ in numbers {
        let request = tokio::time::timeout(WAIT, server.recv()).await.unwrap();
        server.send(request.unwrap()).await.unwrap();
    }
}

async fn read(client: &Socket, numbers: std::ops::Range<usize>, name: &str) {
    for number in numbers {
        let reply = tokio::time::timeout(WAIT, client.recv()).await;
        let reply = reply.unwrap_or_else(|_| panic!("{name}: lost {number}"));
        let body = reply.unwrap().part_bytes(1).unwrap();
        assert_eq!(body, number.to_string().as_bytes(), "{name}");
    }
}

/// Reads only part of the replies each time, and then fills the window again.
async fn check(server: SocketType, profile: WorkloadProfile, send_hwm: usize, recv_hwm: u32) {
    let name = format!("{server:?} {profile:?} {send_hwm} {recv_hwm}");
    let options = Options::default().workload_profile(profile);
    let window = u32::try_from(send_hwm).unwrap();
    let server = Socket::new(server, options.clone().send_hwm(window));
    let endpoint = server.bind(inproc(&format!("window {name}"))).await;
    let options = options.send_hwm(window).recv_hwm(recv_hwm);
    let client = Socket::new(SocketType::Dealer, options);
    client.connect(endpoint.unwrap()).await.unwrap();

    let step = send_hwm * 3 / 5;
    exchange(&server, &client, 0..send_hwm).await;
    for turn in 0..5 {
        let first = turn * step;
        read(&client, first..first + step, &name).await;
        exchange(&server, &client, first + send_hwm..first + step + send_hwm).await;
    }

    read(&client, 5 * step..5 * step + send_hwm, &name).await;
}

#[tokio::test]
async fn a_client_within_the_send_hwm_loses_no_inproc_reply() {
    for server in [SocketType::Rep, SocketType::Router] {
        for profile in [WorkloadProfile::Latency, WorkloadProfile::Throughput] {
            check(server, profile, 100, 1).await;
            check(server, profile, 1000, 10).await;
            check(server, profile, 3000, 1000).await;
        }
    }
}
