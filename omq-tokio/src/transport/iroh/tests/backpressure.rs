use omq_proto::{Message, Options, SocketType};
use std::time::Duration;

#[tokio::test]
async fn active_hwm_blocks_sends_and_draining_resumes_without_loss_or_reordering() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let options = Options::default()
            .send_hwm(2)
            .recv_hwm(2)
            .send_buffer_size(4096)
            .recv_buffer_size(4096);
        let (pull, push) = super::patterns::pair_with_options(
            SocketType::Pull,
            SocketType::Push,
            options.clone(),
            options,
        )
        .await;
        let mut blocked = false;
        for sequence in 0_u32..64 {
            let sending = push.send(message(sequence));
            tokio::pin!(sending);
            if let Ok(result) = tokio::time::timeout(Duration::from_millis(200), &mut sending).await
            {
                result.unwrap();
            } else {
                // Retain the pending send: cancelling it would discard its
                // message and turn a backpressure test into a loss test.
                let drain = async {
                    for expected in 0..=sequence {
                        assert_eq!(pull.recv().await.unwrap(), message(expected));
                    }
                };
                let (sent, ()) = tokio::join!(sending, drain);
                sent.unwrap();
                blocked = true;
                break;
            }
        }
        assert!(blocked, "small active queues must apply backpressure");
        push.send(message(99)).await.unwrap();
        assert_eq!(pull.recv().await.unwrap(), message(99));
        push.close().await.unwrap();
        pull.close().await.unwrap();
    })
    .await
    .unwrap();
}

fn message(sequence: u32) -> Message {
    Message::multipart([sequence.to_be_bytes().to_vec(), vec![], vec![51; 80_000]])
}

#[tokio::test]
async fn unlimited_linger_waits_for_queued_data_then_finishes_without_peer_socket_close() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let server = Options::default().recv_hwm(2).recv_buffer_size(4096);
        let mut client = Options::default().send_hwm(128).send_buffer_size(4096);
        client.linger = None;
        let (pull, push) =
            super::patterns::pair_with_options(SocketType::Pull, SocketType::Push, server, client)
                .await;
        for sequence in 0..32 {
            push.send(message(sequence)).await.unwrap();
        }
        let closing = push.close();
        tokio::pin!(closing);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut closing)
                .await
                .is_err(),
            "unlimited linger must retain queued messages while the reader is blocked"
        );
        let draining = async {
            for sequence in 0..32 {
                assert_eq!(pull.recv().await.unwrap(), message(sequence));
            }
        };
        let (closed, ()) = tokio::join!(closing, draining);
        closed.unwrap();
        // The remote socket is still open when the local close completes.
        pull.close().await.unwrap();
    })
    .await
    .unwrap();
}
