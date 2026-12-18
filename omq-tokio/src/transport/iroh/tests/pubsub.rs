use omq_proto::{Message, SocketType};
use std::time::Duration;

#[tokio::test]
async fn pub_sub_filters_multipart_by_first_frame() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (publisher, subscriber) = super::patterns::pair(SocketType::Pub, SocketType::Sub).await;
        subscriber.subscribe("keep/").await.unwrap();
        publisher
            .wait_subscribed(1, Duration::from_secs(3))
            .await
            .unwrap();
        publisher
            .send(Message::multipart(["drop/a", "keep/ignored"]))
            .await
            .unwrap();
        let wanted = Message::multipart(["keep/a", "", "payload"]);
        publisher.send(wanted.clone()).await.unwrap();
        assert_eq!(subscriber.recv().await.unwrap(), wanted);
        subscriber.close().await.unwrap();
        publisher.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xsub_forwards_subscription_frames_and_cancellation() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (publisher, subscriber) =
            super::patterns::pair(SocketType::XPub, SocketType::XSub).await;
        subscriber
            .send(Message::single(b"\x01topic".as_slice()))
            .await
            .unwrap();
        assert_eq!(
            publisher.recv().await.unwrap(),
            Message::single(b"\x01topic".as_slice())
        );
        let wanted = Message::multipart(["topic/data", "payload"]);
        publisher.send(wanted.clone()).await.unwrap();
        assert_eq!(subscriber.recv().await.unwrap(), wanted);
        subscriber
            .send(Message::single(b"\x00topic".as_slice()))
            .await
            .unwrap();
        assert_eq!(
            publisher.recv().await.unwrap(),
            Message::single(b"\x00topic".as_slice())
        );
        subscriber.close().await.unwrap();
        publisher.close().await.unwrap();
    })
    .await
    .unwrap();
}
