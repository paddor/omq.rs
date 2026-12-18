use super::*;
use omq_proto::{Message, MonitorEvent, Options, SocketType};
use std::time::Duration;

#[tokio::test]
async fn message_size_limit_accepts_the_boundary_and_rejects_an_extra_byte() {
    tokio::time::timeout(Duration::from_secs(15), async {
        for parts in [
            vec![vec![]],
            vec![vec![5; 4096]],
            vec![vec![], vec![6; 80_000]],
        ] {
            check_message_limit(parts).await;
        }
    })
    .await
    .unwrap();
}

async fn check_message_limit(mut parts: Vec<Vec<u8>>) {
    let message = Message::multipart(parts.clone());
    let limit = message.max_message_size_len();
    let (receiver, sender) = patterns::pair_with_options(
        SocketType::Pull,
        SocketType::Push,
        Options::default().max_message_size(limit),
        Options::default(),
    )
    .await;
    let mut monitor = receiver.monitor();
    sender.send(message.clone()).await.unwrap();
    assert_eq!(receiver.recv().await.unwrap(), message);
    parts.last_mut().unwrap().push(7);
    sender.send(Message::multipart(parts)).await.unwrap();
    loop {
        if matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::Disconnected { .. }
        ) {
            break;
        }
    }
    assert!(matches!(receiver.try_recv(), Err(Error::WouldBlock)));
    sender.close().await.unwrap();
    receiver.close().await.unwrap();
}
