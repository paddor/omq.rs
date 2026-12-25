//! `Options::conflate` on PUB, XPUB, and RADIO: a subscriber that is behind
//! gets the latest message, not an old one from a full queue.

#[path = "conflate_publish/groups.rs"]
mod groups;
#[path = "conflate_publish/order.rs"]
mod order;
mod test_support;

use std::time::Duration;

use omq_tokio::{Endpoint, Message, MonitorEvent, MonitorStream, Options, Socket, SocketType};
use test_support::ipc_endpoint;

const DEADLINE: Duration = Duration::from_secs(20);
/// More than the queues, sockets, and streams below hold together.
const MESSAGES: u32 = 4000;
const BODY: usize = 1024;

/// One transport, with the options its two sides need.
struct Link {
    endpoint: Endpoint,
    publisher: Options,
    subscriber: Options,
}

fn small_buffers() -> Options {
    Options {
        send_buffer_size: Some(16 * 1024),
        recv_buffer_size: Some(16 * 1024),
        ..Options::default()
    }
}

impl Link {
    fn new(endpoint: &str) -> Self {
        Self::to(endpoint.parse().unwrap())
    }

    fn to(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            publisher: small_buffers().conflate(true),
            subscriber: small_buffers().recv_hwm(8),
        }
    }
}

/// Transports for every publishing type.
fn links(name: &str) -> Vec<Link> {
    let inproc = format!("inproc://conflate-publish-{name}");
    #[allow(unused_mut)]
    let mut links = vec![
        Link::new(&inproc),
        Link::to(ipc_endpoint(name)),
        Link::new("tcp://127.0.0.1:0"),
    ];

    #[cfg(target_os = "linux")]
    links.push(Link::new(&format!(
        "shm:///tmp/omq-conflate-{name}-{}.sock",
        std::process::id()
    )));
    #[cfg(feature = "ws")]
    links.push(Link::new("ws://127.0.0.1:0/"));
    #[cfg(feature = "lz4")]
    links.push(Link::new("lz4+tcp://127.0.0.1:0"));
    #[cfg(feature = "zstd")]
    links.push(Link::new("zstd+tcp://127.0.0.1:0"));
    #[cfg(feature = "plain")]
    links.push(plain());
    #[cfg(feature = "curve")]
    links.push(curve());
    #[cfg(feature = "quic")]
    links.push(quic());

    links
}

#[cfg(feature = "plain")]
fn plain() -> Link {
    let mut link = Link::new("tcp://127.0.0.1:0");
    link.publisher = link.publisher.plain_server(|_| true);
    link.subscriber = link.subscriber.plain_client("alice", "secret");
    link
}

#[cfg(feature = "curve")]
fn curve() -> Link {
    let mut link = Link::new("tcp://127.0.0.1:0");
    let server = omq_tokio::CurveKeypair::generate();
    let public = server.public;
    link.publisher = link.publisher.curve_server(server);
    link.subscriber = link
        .subscriber
        .curve_client(omq_tokio::CurveKeypair::generate(), public);
    link
}

#[cfg(feature = "quic")]
fn quic() -> Link {
    use omq_proto::options::QuicOptions;

    let mut link = Link::new("quic://127.0.0.1:0");
    let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    let certificate = certified.cert.pem().into_bytes();
    link.publisher.quic = QuicOptions {
        server_cert_pem: Some(certificate.clone()),
        server_key_pem: Some(certified.signing_key.serialize_pem().into_bytes()),
        ..QuicOptions::default()
    };
    link.subscriber.quic = QuicOptions {
        trust_pem: Some(certificate),
        trust_system: false,
        ..QuicOptions::default()
    };
    link
}

/// Message `number` under `topic`, which is also its group.
fn numbered(topic: &'static str, number: u32) -> Message {
    let mut body = vec![0; BODY];
    body[..4].copy_from_slice(&number.to_le_bytes());
    Message::multipart([bytes::Bytes::from_static(topic.as_bytes()), body.into()])
}

fn number(message: &Message) -> u32 {
    let body = message.part_slice(1).unwrap();
    u32::from_le_bytes(body[..4].try_into().unwrap())
}

async fn receive(socket: &Socket) -> Message {
    tokio::time::timeout(DEADLINE, socket.recv())
        .await
        .expect("no message arrived")
        .unwrap()
}

async fn wait_for_interest(monitor: &mut MonitorStream) {
    let interest = async {
        loop {
            match monitor.recv().await.unwrap() {
                MonitorEvent::SubscribeReceived { .. } | MonitorEvent::JoinReceived { .. } => break,
                _ => {}
            }
        }
    };

    tokio::time::timeout(DEADLINE, interest)
        .await
        .expect("no subscription arrived");
}

/// A publisher of `kind`, and one subscriber to topic or group `t`.
async fn pair(kind: SocketType, link: Link) -> (Socket, Socket) {
    let publisher = Socket::new(kind, link.publisher);
    let endpoint = publisher.bind(link.endpoint).await.unwrap();
    let mut monitor = publisher.monitor();
    let subscriber = if kind == SocketType::Radio {
        let dish = Socket::new(SocketType::Dish, link.subscriber);
        dish.join("t").await.unwrap();
        dish
    } else {
        let sub = Socket::new(SocketType::Sub, link.subscriber);
        sub.subscribe("t").await.unwrap();
        sub
    };
    subscriber.connect(endpoint).await.unwrap();
    wait_for_interest(&mut monitor).await;

    (publisher, subscriber)
}

async fn publish(publisher: &Socket, topic: &'static str) {
    for number in 0..MESSAGES {
        tokio::time::timeout(DEADLINE, publisher.send(numbered(topic, number)))
            .await
            .expect("a conflating publisher waited")
            .unwrap();
    }
}

/// Reads until the last published message is there. What came before it is in
/// order, and most of it was replaced. Returns how many messages arrived.
async fn read_to_last(subscriber: &Socket, context: &str) -> u32 {
    let mut received = 0;
    let mut latest = None;

    while latest != Some(MESSAGES - 1) {
        let message = tokio::time::timeout(DEADLINE, subscriber.recv())
            .await
            .unwrap_or_else(|_| panic!("{context}: ended on {latest:?} after {received}"))
            .unwrap();
        let number = number(&message);
        assert!(
            latest < Some(number),
            "{context}: {number} after {latest:?}"
        );
        latest = Some(number);
        received += 1;
    }

    assert!(
        received < MESSAGES / 2,
        "{context}: {received} old messages were kept"
    );
    received
}

async fn slow_subscriber_ends_on_the_last_message(kind: SocketType, name: &str) {
    for link in links(name) {
        let context = format!("{kind:?} over {}", link.endpoint);
        let (publisher, subscriber) = pair(kind, link).await;

        publish(&publisher, "t").await;
        read_to_last(&subscriber, &context).await;

        publisher.close().await.unwrap();
        subscriber.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_subscriber_of_a_pub_ends_on_the_last_message() {
    slow_subscriber_ends_on_the_last_message(SocketType::Pub, "pub").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_subscriber_of_an_xpub_ends_on_the_last_message() {
    slow_subscriber_ends_on_the_last_message(SocketType::XPub, "xpub").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_dish_of_a_radio_ends_on_the_last_message() {
    slow_subscriber_ends_on_the_last_message(SocketType::Radio, "radio").await;
}

/// The last message is still in the publisher when it closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_message_arrives_from_a_closing_publisher() {
    for mut link in links("close") {
        let context = format!("close over {}", link.endpoint);
        link.publisher = link.publisher.linger(DEADLINE);
        let (publisher, subscriber) = pair(SocketType::Pub, link).await;

        publish(&publisher, "t").await;
        let (closed, _) = tokio::join!(publisher.close(), read_to_last(&subscriber, &context));
        closed.unwrap();
        subscriber.close().await.unwrap();
    }
}

/// Messages that a subscriber did not ask for leave its message in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_topics_do_not_replace_a_message() {
    for link in links("topics") {
        let context = format!("other topics over {}", link.endpoint);
        let (publisher, subscriber) = pair(SocketType::Pub, link).await;

        publish(&publisher, "t").await;
        publish(&publisher, "other").await;
        read_to_last(&subscriber, &context).await;

        publisher.close().await.unwrap();
        subscriber.close().await.unwrap();
    }
}

/// A conflating publisher replaces, so it is never full: neither a strict
/// PUB nor a blocking RADIO waits for a subscriber that reads nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_queues_never_hold_a_conflating_publisher() {
    for kind in [SocketType::Pub, SocketType::XPub, SocketType::Radio] {
        for mut link in links("nodrop") {
            let context = format!("{kind:?} without drops over {}", link.endpoint);
            link.publisher = link.publisher.send_hwm(1).on_mute(omq_tokio::OnMute::Block);
            link.publisher.xpub_nodrop = true;
            let (publisher, subscriber) = pair(kind, link).await;

            for number in 0..MESSAGES {
                publisher
                    .try_send(numbered("t", number))
                    .unwrap_or_else(|error| panic!("{context}: {number}: {error:?}"));
            }
            read_to_last(&subscriber, &context).await;

            publisher.close().await.unwrap();
            subscriber.close().await.unwrap();
        }
    }
}

/// Inproc peers have no socket buffers in between. Nothing else may hold old
/// messages where they cannot be replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_inproc_peer_gets_few_old_messages() {
    for kind in [SocketType::Pub, SocketType::Radio, SocketType::Push] {
        for connects in [false, true] {
            let context = format!("{kind:?} connects={connects}");
            let link = Link::new(&format!("inproc://conflate-few-{kind:?}-{connects}"));
            let receiver = Socket::new(
                match kind {
                    SocketType::Pub => SocketType::Sub,
                    SocketType::Radio => SocketType::Dish,
                    _ => SocketType::Pull,
                },
                link.subscriber,
            );
            match kind {
                SocketType::Pub => receiver.subscribe("t").await.unwrap(),
                SocketType::Radio => receiver.join("t").await.unwrap(),
                _ => {}
            }

            let sender = Socket::new(kind, link.publisher);
            let (binder, connector) = if connects {
                (&receiver, &sender)
            } else {
                (&sender, &receiver)
            };
            binder.bind(link.endpoint.clone()).await.unwrap();
            connector.connect(link.endpoint).await.unwrap();
            sender.wait_connected(1, DEADLINE).await.unwrap();

            publish(&sender, "t").await;
            let count = read_to_last(&receiver, &context).await;
            assert!(count <= 32, "{context}: {count} messages");

            sender.close().await.unwrap();
            receiver.close().await.unwrap();
        }
    }
}

/// UDP has no subscriptions and may lose datagrams, but the sender keeps
/// only the latest message while its rate limit holds it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rate_limited_udp_radio_ends_on_the_last_message() {
    let context = omq_tokio::Context::with_config(omq_tokio::ContextConfig { io_threads: 1 });
    context
        .set_network_rate_limits(omq_tokio::NetworkRateLimits {
            ingress: None,
            egress: Some(omq_tokio::ByteRateLimit::new(64 * 1024, 65_507)),
        })
        .unwrap();
    let dish = Socket::new(SocketType::Dish, Options::default());
    dish.join("t").await.unwrap();
    let endpoint = dish
        .bind("udp://127.0.0.1:0".parse::<Endpoint>().unwrap())
        .await
        .unwrap();
    let options = Options::default().conflate(true).linger(DEADLINE);
    let radio = context.socket(SocketType::Radio, options);
    radio.connect(endpoint).await.unwrap();

    publish(&radio, "t").await;
    let (closed, _) = tokio::join!(radio.close(), read_to_last(&dish, "RADIO over UDP"));
    closed.unwrap();
    dish.close().await.unwrap();
}

/// DART's send window holds what was submitted before the last message.
#[cfg(feature = "dart")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_dish_over_dart_ends_on_the_last_message() {
    let mut link = Link::new("dart://127.0.0.1:0");
    link.publisher = link.publisher.linger(DEADLINE);
    let dish = Socket::new(SocketType::Dish, link.subscriber);
    dish.join("t").await.unwrap();
    let endpoint = dish.bind(link.endpoint).await.unwrap();
    let radio = Socket::new(SocketType::Radio, link.publisher);
    radio.connect(endpoint).await.unwrap();
    radio.wait_connected(1, DEADLINE).await.unwrap();

    publish(&radio, "t").await;
    let (closed, _) = tokio::join!(radio.close(), read_to_last(&dish, "RADIO over DART"));
    closed.unwrap();
    dish.close().await.unwrap();
}
