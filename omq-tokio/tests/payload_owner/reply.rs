//! A REP keeps the envelope of a request until it replies, and drops the
//! replies that a client does not read.

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{Context, Message, Options, SocketType};
use tokio::sync::mpsc::channel;

use super::{DEADLINE, IDENTITY, MESSAGES, Owner, check_each, new_endpoint};

/// For the next request, which a payload may have received instead.
const PATIENCE: Duration = Duration::from_millis(2);

#[derive(Debug, Clone, Copy)]
struct Case {
    scheme: &'static str,
    profile: WorkloadProfile,
}

/// Answer clients that read nothing and leave in the middle.
async fn run(case: Case) {
    let context = Context::new();
    let options = Options::default()
        .send_hwm(10)
        .recv_hwm(10)
        .workload_profile(case.profile);
    let rep = context.socket(SocketType::Rep, options.clone());
    let endpoint = rep.bind(new_endpoint(case.scheme)).await.unwrap();
    let (alive, mut last_ended) = channel(1);
    let mut replies = 0;

    for _ in 0..3 {
        let client = context.socket(SocketType::Dealer, options.clone());
        client.connect(endpoint.clone()).await.unwrap();
        client.wait_connected(1, DEADLINE).await.unwrap();
        let sockets = [rep.clone(), client.clone()];

        for number in 0..MESSAGES {
            let len = [100, 3000, 20_000][number % 3];
            let owned = |bytes| Owner::payload(bytes, &sockets, &alive);
            let request = [owned(IDENTITY.to_vec()), Bytes::new(), owned(vec![7; len])];
            let _ = client.try_send(Message::multipart(request));
            if tokio::time::timeout(PATIENCE, rep.recv()).await.is_ok() {
                let _ = rep.try_send(Message::single(owned(vec![7; len])));
                replies += 1;
            }
            if number == MESSAGES * 2 / 3 {
                client.clone().close().await.unwrap();
            }
        }
    }

    assert!(replies > 0, "{case:?}");
    rep.close().await.unwrap();
    drop(alive);
    assert_eq!(last_ended.recv().await, None);
}

#[test]
fn a_reply_uses_its_sockets() {
    let mut cases = Vec::new();
    for (scheme, supported) in [
        ("inproc", true),
        ("tcp", true),
        ("ipc", cfg!(unix)),
        ("shm", cfg!(target_os = "linux")),
    ] {
        if !supported {
            continue;
        }

        for profile in [WorkloadProfile::Throughput, WorkloadProfile::Latency] {
            cases.push(Case { scheme, profile });
        }
    }
    check_each(&cases, run);
}
