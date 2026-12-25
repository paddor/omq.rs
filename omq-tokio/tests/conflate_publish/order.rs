//! Order of a conflating publisher: several clones, subscription changes,
//! reconnects, and subscribers that do not wait for each other.

use std::time::Duration;

use omq_tokio::{Message, ReconnectPolicy, Socket, SocketType};

use super::{
    Link, MESSAGES, links, number, numbered, pair, publish, read_to_last, receive,
    wait_for_interest,
};

/// Each clone's messages arrive in its order, and the last message of all is
/// the last one of some clone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn latest_message_of_several_clones_wins() {
    const CLONES: usize = 4;
    const TOPICS: [&str; CLONES] = ["t0", "t1", "t2", "t3"];

    for link in links("clones") {
        let context = format!("clones over {}", link.endpoint);
        let (publisher, subscriber) = pair(SocketType::Pub, link).await;
        let mut senders = tokio::task::JoinSet::new();
        for topic in TOPICS {
            let publisher = publisher.clone();
            senders.spawn(async move { publish(&publisher, topic).await });
        }
        while let Some(sent) = senders.join_next().await {
            sent.unwrap();
        }
        publisher.send(numbered("t-end", 0)).await.unwrap();

        let mut latest = [None; CLONES];
        let mut received = 0;
        loop {
            let message = receive(&subscriber).await;
            let topic = message.part_slice(0).unwrap();
            if topic == b"t-end" {
                break;
            }

            let clone = usize::from(topic[1] - b'0');
            let number = number(&message);
            assert!(
                latest[clone] < Some(number),
                "{context}: clone {clone} went from {:?} to {number}",
                latest[clone]
            );
            latest[clone] = Some(number);
            received += 1;
        }
        assert!(received < MESSAGES, "{context}: {received} messages kept");

        publisher.close().await.unwrap();
        subscriber.close().await.unwrap();
    }
}

/// XPUB reports a subscription change once it applies to the next message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_follow_the_subscription_change_before_them() {
    for link in links("changes") {
        let (publisher, subscriber) = pair(SocketType::XPub, link).await;
        assert_eq!(receive(&publisher).await, Message::single("\u{1}t"));

        for round in 0..20 {
            subscriber.subscribe("u").await.unwrap();
            assert_eq!(receive(&publisher).await, Message::single("\u{1}u"));
            publisher.send(numbered("u", round)).await.unwrap();
            assert_eq!(receive(&subscriber).await, numbered("u", round));

            subscriber.unsubscribe("u").await.unwrap();
            assert_eq!(receive(&publisher).await, Message::single("\u{0}u"));
            publisher.send(numbered("t", round)).await.unwrap();
            publisher.send(numbered("u", MESSAGES)).await.unwrap();
            assert_eq!(receive(&subscriber).await, numbered("t", round));
        }

        publisher.close().await.unwrap();
        subscriber.close().await.unwrap();
    }
}

/// A subscriber that reads nothing keeps neither the publisher nor another
/// subscriber waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stuck_subscriber_holds_up_nobody() {
    for link in links("stuck") {
        let context = format!("beside a stuck subscriber over {}", link.endpoint);
        let options = link.subscriber.clone();
        let mut publisher_options = link.publisher.clone();
        publisher_options.xpub_nodrop = true;
        let link = Link {
            publisher: publisher_options,
            ..link
        };
        let (publisher, stuck) = pair(SocketType::Pub, link).await;
        publish(&publisher, "t").await;

        let endpoint = publisher.connections().await.unwrap()[0].endpoint.clone();
        let reader = Socket::new(SocketType::Sub, options);
        reader.subscribe("t").await.unwrap();
        let mut monitor = publisher.monitor();
        reader.connect(endpoint).await.unwrap();
        wait_for_interest(&mut monitor).await;

        for round in 0..100 {
            publisher.send(numbered("t", round)).await.unwrap();
            assert_eq!(number(&receive(&reader).await), round, "{context}");
        }

        publisher.close().await.unwrap();
        stuck.close().await.unwrap();
        reader.close().await.unwrap();
    }
}

/// A subscriber that comes back gets its own queue with the latest message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn returning_subscriber_ends_on_the_last_message() {
    for mut link in links("return") {
        let context = format!("after a reconnect over {}", link.endpoint);
        link.subscriber = link
            .subscriber
            .reconnect(ReconnectPolicy::Fixed(Duration::from_millis(5)));
        let (publisher, subscriber) = pair(SocketType::Pub, link).await;

        for _ in 0..3 {
            let mut monitor = publisher.monitor();
            let peer = publisher.connections().await.unwrap()[0].connection_id;
            publisher.disconnect_peer(peer).await.unwrap();
            wait_for_interest(&mut monitor).await;

            publish(&publisher, "t").await;
            read_to_last(&subscriber, &context).await;
        }

        publisher.close().await.unwrap();
        subscriber.close().await.unwrap();
    }
}

/// A publisher that dials its subscriber starts over on each connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redialing_publisher_ends_on_the_last_message() {
    let link = Link::new("tcp://127.0.0.1:0");
    let subscriber = Socket::new(SocketType::Sub, link.subscriber);
    subscriber.subscribe("t").await.unwrap();
    let endpoint = subscriber.bind(link.endpoint).await.unwrap();
    let publisher = Socket::new(
        SocketType::Pub,
        link.publisher
            .reconnect(ReconnectPolicy::Fixed(Duration::from_millis(5))),
    );
    let mut monitor = publisher.monitor();
    publisher.connect(endpoint).await.unwrap();
    wait_for_interest(&mut monitor).await;

    for _ in 0..3 {
        let peer = subscriber.connections().await.unwrap()[0].connection_id;
        subscriber.disconnect_peer(peer).await.unwrap();
        wait_for_interest(&mut monitor).await;

        publish(&publisher, "t").await;
        read_to_last(&subscriber, "redialing publisher").await;
    }

    publisher.close().await.unwrap();
    subscriber.close().await.unwrap();
}
