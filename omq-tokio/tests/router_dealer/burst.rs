//! Without `router_mandatory`, a message for a peer with a full queue is lost.
//! That queue holds `send_hwm` messages.

use super::test_support::{inproc, ipc_endpoint};
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};
use std::time::Duration;

const BURST: usize = 900;
/// The DEALER receives only after the burst. Its receive queue and the kernel
/// hold a part of these messages, and the ROUTER has to hold the rest.
const SIZE: usize = 20_000;

async fn burst(profile: WorkloadProfile, endpoint: Endpoint) {
    let name = format!("{profile:?} over {endpoint}");
    let options = Options::default()
        .send_hwm(1000)
        .recv_hwm(10)
        .workload_profile(profile);
    let router = Socket::new(SocketType::Router, options.clone());
    let endpoint = router.bind(endpoint).await.unwrap();
    let dealer = Socket::new(SocketType::Dealer, options.identity("dealer"));
    dealer.connect(endpoint).await.unwrap();
    dealer.send(Message::single("ready")).await.unwrap();
    router.recv().await.unwrap();

    for number in 0..BURST {
        let mut body = number.to_le_bytes().to_vec();
        body.resize(SIZE, 0);
        let message = Message::multipart([b"dealer".to_vec(), body]);
        router.send(message).await.unwrap();
    }

    for number in 0..BURST {
        let message = tokio::time::timeout(Duration::from_secs(5), dealer.recv()).await;
        let message = message.unwrap_or_else(|_| panic!("{name}: lost {number}"));
        let body = message.unwrap().part_bytes(0).unwrap();
        assert_eq!(body[..8], number.to_le_bytes(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_router_queues_a_burst_up_to_its_hwm() {
    for profile in [WorkloadProfile::Throughput, WorkloadProfile::Latency] {
        burst(profile, ipc_endpoint("router-burst")).await;
        burst(profile, "tcp://127.0.0.1:0".parse().unwrap()).await;
    }
}

/// With a probe, the task of the inproc connection carries the messages. It
/// does not run during the burst here, so they all wait in its queue.
#[tokio::test]
async fn a_probing_router_queues_a_burst_for_an_inproc_peer() {
    for profile in [WorkloadProfile::Throughput, WorkloadProfile::Latency] {
        let options = Options::default().workload_profile(profile);
        let probing = Options {
            probe_router: true,
            ..options.clone()
        };
        let router = Socket::new(SocketType::Router, probing);
        let endpoint = router.bind(inproc(&format!("probe-burst-{profile:?}")));
        let dealer = Socket::new(SocketType::Dealer, options.identity("dealer"));
        dealer.connect(endpoint.await.unwrap()).await.unwrap();
        assert_eq!(dealer.recv().await.unwrap(), Message::single(""));

        for number in 0..BURST {
            let message = Message::multipart(["dealer".to_string(), number.to_string()]);
            router.try_send(message).unwrap();
        }

        for number in 0..BURST {
            let message = tokio::time::timeout(Duration::from_secs(5), dealer.recv()).await;
            let message = message.unwrap_or_else(|_| panic!("{profile:?}: lost {number}"));
            assert_eq!(message.unwrap(), Message::single(number.to_string()));
        }
    }
}
