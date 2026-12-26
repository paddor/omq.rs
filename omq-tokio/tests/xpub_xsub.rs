//! XPUB / XSUB subscription propagation:
//! - SUB → PUB: SUBSCRIBE / CANCEL drives PUB-side filtering.
//! - SUB → XPUB: SUBSCRIBE surfaces as a `\x01<topic>` message at
//!   `XPUB.recv()`, CANCEL as `\x00<topic>`.
//! - A subscriber that disconnects surfaces `\x00<topic>` for each
//!   subscription it still held.
//! - XSUB to XPUB: `XSUB.subscribe()` sends SUBSCRIBE commands upstream.
//! - XSUB to XPUB: other messages reach every XPUB as they are.
//! - ZMTP 3.0 compatibility: PUB accepts `\x01<topic>` data-frame subscriptions
//!   from legacy peers that do not use the SUBSCRIBE command.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use omq_proto::endpoint::Host;
use omq_tokio::{
    Endpoint, Error, Message, MonitorEvent, MonitorStream, Options, Socket, SocketType,
};

// READY command as a SUB socket (body = 25 bytes).
const SUB_READY: &[u8] = &[
    0x04, 0x19, // short COMMAND, body = 25 bytes
    0x05, b'R', b'E', b'A', b'D', b'Y', // name_len=5, "READY"
    0x0B, b'S', b'o', b'c', b'k', b'e', b't', b'-', b'T', b'y', b'p', b'e', // "Socket-Type"
    0x00, 0x00, 0x00, 0x03, // value length = 3
    b'S', b'U', b'B', // "SUB"
];

fn tcp_loopback(port: u16) -> Endpoint {
    Endpoint::Tcp {
        host: Host::Ip(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
        port,
    }
}

#[tokio::test]
async fn xpub_full_notifications_preserve_fifo_and_allow_another_peer() {
    for transport in [
        "tcp",
        "inproc",
        #[cfg(feature = "ws")]
        "ws",
    ] {
        check_xpub_full_notifications(transport).await;
    }
}

/// Subscribes to 512 topics, then cancels them all, from one busy SUB.
/// Returns the SUB once every command has been accepted.
fn spawn_subscription_churn(busy: Socket) -> tokio::task::JoinHandle<Socket> {
    tokio::spawn(async move {
        for tag in [1, 0] {
            for index in 0..512 {
                let topic = format!("topic-{index:04}");
                if tag == 1 {
                    busy.subscribe(topic).await.unwrap();
                } else {
                    busy.unsubscribe(topic).await.unwrap();
                }
            }
        }

        busy
    })
}

/// Connects a SUB for "fresh" and waits until XPUB has processed its
/// subscription, even though another peer's notifications fill XPUB.
async fn connect_fresh_subscriber(publisher: &Socket, endpoint: Endpoint) -> Socket {
    let mut monitor = publisher.monitor();
    let fresh = Socket::new(SocketType::Sub, Options::default().linger(Duration::ZERO));
    fresh.subscribe("fresh").await.unwrap();
    fresh.connect(endpoint).await.unwrap();
    publisher
        .wait_connected(2, Duration::from_secs(1))
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let omq_tokio::MonitorEvent::SubscribeReceived { prefix, .. } =
                monitor.recv().await.unwrap()
                && prefix.as_ref() == b"fresh"
            {
                break;
            }
        }
    })
    .await
    .expect("fresh subscription blocked by another peer's notifications");

    fresh
}

/// Receives all 1025 notifications (1024 from the busy peer, one from
/// "fresh") and closes the busy SUB once its producer finishes.
async fn drain_notifications(
    publisher: &Socket,
    producer: tokio::task::JoinHandle<Socket>,
) -> (Vec<bytes::Bytes>, usize) {
    let mut busy_notifications = Vec::new();
    let mut fresh_notifications = 0;

    tokio::time::timeout(Duration::from_secs(5), async {
        for _ in 0..1025 {
            let notification = publisher.recv().await.unwrap();
            let bytes = notification.part_bytes(0).unwrap();

            if bytes.as_ref() == b"\x01fresh" {
                fresh_notifications += 1;
            } else {
                busy_notifications.push(bytes);
            }
        }

        let busy = producer.await.unwrap();
        busy.close().await.unwrap();
    })
    .await
    .expect("XPUB notifications were lost or their producer remained blocked");

    (busy_notifications, fresh_notifications)
}

async fn check_xpub_full_notifications(transport: &str) {
    // recv_hwm 1 keeps XPUB's notification queue full almost immediately.
    let publisher = Socket::new(
        SocketType::XPub,
        Options::default().recv_hwm(1).linger(Duration::ZERO),
    );

    let endpoint = if transport == "inproc" {
        "inproc://xpub-full-notifications".to_owned()
    } else {
        format!("{transport}://127.0.0.1:0")
    };

    let endpoint = publisher.bind(endpoint).await.unwrap();

    let busy = Socket::new(SocketType::Sub, Options::default().linger(Duration::ZERO));
    busy.connect(endpoint.clone()).await.unwrap();
    busy.wait_connected(1, Duration::from_secs(1))
        .await
        .unwrap();

    let producer = spawn_subscription_churn(busy);
    publisher
        .wait_subscribed(200, Duration::from_secs(2))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // A second peer's subscription and data still flow while the busy
    // peer's notifications are blocked behind the full queue.
    let fresh = connect_fresh_subscriber(&publisher, endpoint).await;
    publisher.send(Message::single("fresh body")).await.unwrap();
    let body = tokio::time::timeout(Duration::from_secs(1), fresh.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(body.part_slice(0), Some(b"fresh body".as_slice()));

    // Nothing is lost, and the busy peer's notifications keep their order:
    // 512 subscribes, then 512 cancels.
    let (busy_notifications, fresh_notifications) = drain_notifications(&publisher, producer).await;
    assert_eq!(fresh_notifications, 1);

    for (index, notification) in busy_notifications.into_iter().enumerate() {
        let tag = u8::from(index < 512);
        let mut expected = vec![tag];
        expected.extend_from_slice(format!("topic-{:04}", index % 512).as_bytes());
        assert_eq!(
            notification.as_ref(),
            expected,
            "{transport}, notification {index}"
        );
    }

    fresh.close().await.unwrap();
    publisher.close().await.unwrap();
}

#[tokio::test]
async fn pub_filters_by_subscriber_prefix() {
    let pub_ = Socket::new(SocketType::Pub, Options::default());
    let mut pub_mon = pub_.monitor();
    pub_.bind(tcp_loopback(0)).await.unwrap();

    let port = match tokio::time::timeout(Duration::from_secs(1), pub_mon.recv())
        .await
        .unwrap()
        .unwrap()
    {
        omq_tokio::MonitorEvent::Listening {
            endpoint: Endpoint::Tcp { port, .. },
        } => port,
        other => panic!("{other:?}"),
    };

    let news = Socket::new(SocketType::Sub, Options::default());
    news.subscribe("news.").await.unwrap();
    news.connect(tcp_loopback(port)).await.unwrap();

    let sports = Socket::new(SocketType::Sub, Options::default());
    sports.subscribe("sports.").await.unwrap();
    sports.connect(tcp_loopback(port)).await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let mut news_got = false;
    let mut sports_got = false;

    while !(news_got && sports_got) && std::time::Instant::now() < deadline {
        let _ = pub_.send(Message::single("news.alpha")).await;
        let _ = pub_.send(Message::single("sports.beta")).await;

        if !news_got
            && let Ok(Ok(m)) = tokio::time::timeout(Duration::from_millis(20), news.recv()).await
        {
            let bytes = m.part_bytes(0).unwrap();
            assert!(bytes.starts_with(b"news."), "news got non-news: {bytes:?}");
            news_got = true;
        }

        if !sports_got
            && let Ok(Ok(m)) = tokio::time::timeout(Duration::from_millis(20), sports.recv()).await
        {
            let bytes = m.part_bytes(0).unwrap();
            assert!(
                bytes.starts_with(b"sports."),
                "sports got non-sports: {bytes:?}"
            );
            sports_got = true;
        }
    }

    assert!(news_got, "news SUB never received its subscription");
    assert!(sports_got, "sports SUB never received its subscription");
}

#[tokio::test]
async fn xpub_surfaces_subscribe_messages() {
    let xpub = Socket::new(SocketType::XPub, Options::default());
    let mut xmon = xpub.monitor();
    xpub.bind(tcp_loopback(0)).await.unwrap();

    let port = match tokio::time::timeout(Duration::from_secs(1), xmon.recv())
        .await
        .unwrap()
        .unwrap()
    {
        omq_tokio::MonitorEvent::Listening {
            endpoint: Endpoint::Tcp { port, .. },
        } => port,
        other => panic!("{other:?}"),
    };

    let sub = Socket::new(SocketType::Sub, Options::default());
    sub.connect(tcp_loopback(port)).await.unwrap();
    sub.subscribe("foo.").await.unwrap();

    let m = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
        .await
        .unwrap()
        .unwrap();
    let body = m.part_bytes(0).unwrap();
    assert_eq!(&body[..], b"\x01foo.");
}

#[tokio::test]
async fn xpub_surfaces_sub_unsubscribe_messages() {
    let xpub = Socket::new(SocketType::XPub, Options::default());
    let endpoint: Endpoint = "inproc://xpub-sub-unsubscribe".parse().unwrap();
    xpub.bind(endpoint.clone()).await.unwrap();

    let sub = Socket::new(SocketType::Sub, Options::default());
    sub.connect(endpoint).await.unwrap();
    sub.subscribe("news").await.unwrap();

    let subscribe = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
        .await
        .expect("XPUB subscribe notification timed out")
        .unwrap();
    assert_eq!(subscribe.part_bytes(0).unwrap().as_ref(), b"\x01news");

    sub.unsubscribe("news").await.unwrap();

    let unsubscribe = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
        .await
        .expect("XPUB unsubscribe notification timed out")
        .unwrap();
    assert_eq!(unsubscribe.part_bytes(0).unwrap().as_ref(), b"\x00news");
}

#[tokio::test]
async fn xsub_subscribe_filters_messages_from_xpub() {
    // XSUB.subscribe() sends a ZMTP SUBSCRIBE command to connected XPUB.
    // XPUB should then only forward matching messages to the XSUB.
    let pub_socket =
        omq_tokio::Socket::new(omq_tokio::SocketType::XPub, omq_tokio::Options::default());
    let mut xmon = pub_socket.monitor();
    pub_socket.bind(tcp_loopback(0)).await.unwrap();

    let port = match tokio::time::timeout(Duration::from_secs(1), xmon.recv())
        .await
        .unwrap()
        .unwrap()
    {
        omq_tokio::MonitorEvent::Listening {
            endpoint: omq_tokio::Endpoint::Tcp { port, .. },
        } => port,
        other => panic!("{other:?}"),
    };

    let sub_socket =
        omq_tokio::Socket::new(omq_tokio::SocketType::XSub, omq_tokio::Options::default());
    sub_socket.connect(tcp_loopback(port)).await.unwrap();
    sub_socket.subscribe("news.").await.unwrap();

    // Consume the subscription notification at XPUB.
    let sub_notif = tokio::time::timeout(Duration::from_secs(2), pub_socket.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&sub_notif.part_bytes(0).unwrap()[..], b"\x01news.");

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let _ = pub_socket
            .send(omq_tokio::Message::single("news.alpha"))
            .await;
        let _ = pub_socket
            .send(omq_tokio::Message::single("sports.beta"))
            .await;

        if let Ok(Ok(m)) = tokio::time::timeout(Duration::from_millis(20), sub_socket.recv()).await
        {
            let bytes = m.part_bytes(0).unwrap();
            assert!(
                bytes.starts_with(b"news."),
                "XSUB received non-subscribed message: {bytes:?}"
            );

            return;
        }

        assert!(
            std::time::Instant::now() < deadline,
            "XSUB never received its subscribed messages"
        );
    }
}

#[tokio::test]
async fn xsub_send_raw_subscribe_commands() {
    let publisher_side = Socket::new(SocketType::XPub, Options::default());
    let subscriber_side = Socket::new(SocketType::XSub, Options::default());
    let endpoint: Endpoint = "inproc://xsub-send-raw-subscribe".parse().unwrap();

    publisher_side.bind(endpoint).await.unwrap();
    subscriber_side
        .connect("inproc://xsub-send-raw-subscribe")
        .await
        .unwrap();

    subscriber_side
        .send(Message::single(b"\x01topic".as_ref()))
        .await
        .unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(2), publisher_side.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&msg.part_bytes(0).unwrap()[..], b"\x01topic");

    subscriber_side
        .send(Message::single(b"\x00topic".as_ref()))
        .await
        .unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(2), publisher_side.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&msg.part_bytes(0).unwrap()[..], b"\x00topic");
}

/// XSUB sends a message that is no subscription to every publisher.
#[tokio::test]
async fn messages_of_an_xsub_reach_every_xpub() {
    let options = || Options::default().linger(Duration::ZERO);
    let first = Socket::new(SocketType::XPub, options());
    let second = Socket::new(SocketType::XPub, options());
    let xsub = Socket::new(SocketType::XSub, options());

    let tcp = first.bind(tcp_loopback(0)).await.unwrap();
    let inproc = "inproc://messages-of-an-xsub".parse::<Endpoint>().unwrap();
    second.bind(inproc.clone()).await.unwrap();
    xsub.connect(tcp).await.unwrap();
    xsub.connect(inproc).await.unwrap();
    xsub.wait_connected(2, Duration::from_secs(5))
        .await
        .unwrap();

    let messages = [
        Message::single("\x02single"),
        Message::multipart(["header", "\x01body"]),
        Message::single(""),
    ];
    xsub.send(messages[0].clone()).await.unwrap();
    xsub.try_send(messages[1].clone()).unwrap();
    xsub.send(messages[2].clone()).await.unwrap();

    for xpub in [&first, &second] {
        for message in &messages {
            let received = tokio::time::timeout(Duration::from_secs(5), xpub.recv())
                .await
                .expect("a message is missing")
                .unwrap();
            assert_eq!(&received, message);
        }
    }
}

// Raw ZMTP bytes for a ZMTP 3.0 SUB greeting and READY command.
fn zmtp30_sub_greeting() -> [u8; 64] {
    let mut g = [0u8; 64];
    g[0] = 0xFF;
    g[9] = 0x7F;
    g[10] = 3; // major = 3
    g[11] = 0; // minor = 0 → ZMTP 3.0
    g[12..16].copy_from_slice(b"NULL");

    g
}

fn read_zmtp_frame(stream: &mut std::net::TcpStream) -> Vec<u8> {
    use std::io::Read;
    let mut flags = [0u8; 1];
    stream.read_exact(&mut flags).unwrap();

    let body_len = if flags[0] & 0x02 != 0 {
        let mut len_buf = [0u8; 8];
        stream.read_exact(&mut len_buf).unwrap();
        u64::from_be_bytes(len_buf) as usize
    } else {
        let mut len_buf = [0u8; 1];
        stream.read_exact(&mut len_buf).unwrap();
        len_buf[0] as usize
    };

    let mut body = vec![0u8; body_len];
    stream.read_exact(&mut body).unwrap();
    body
}

/// Connects a raw ZMTP 3.0 SUB peer to `addr` and exchanges greetings and
/// READY commands. Reads time out after 3 s.
fn zmtp30_sub_handshake(addr: std::net::SocketAddr) -> std::net::TcpStream {
    use std::io::{Read, Write};

    let mut stream = std::net::TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();

    stream.write_all(&zmtp30_sub_greeting()).unwrap();
    let mut peer_greeting = [0u8; 64];
    stream.read_exact(&mut peer_greeting).unwrap();

    stream.write_all(SUB_READY).unwrap();
    let _ = read_zmtp_frame(&mut stream);

    stream
}

#[tokio::test]
async fn pub_accepts_zmtp30_message_form_subscribe() {
    // A raw ZMTP 3.0 SUB peer connects to PUB. Instead of sending a SUBSCRIBE
    // command (ZMTP 3.1+), it sends a DATA frame with \x01<topic> (ZMTP 3.0
    // message-form subscription). PUB must honor this and route matching messages.
    use std::io::Write;

    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let p = l.local_addr().unwrap().port();
        drop(l);

        p
    };

    let pub_ = omq_tokio::Socket::new(omq_tokio::SocketType::Pub, omq_tokio::Options::default());
    pub_.bind(tcp_loopback(port)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Synchronisation: raw peer signals when subscription frame is sent.
    let (sub_sent_tx, sub_sent_rx) = tokio::sync::oneshot::channel::<()>();
    // Result: the first message body the raw peer receives.
    let (result_tx, result_rx) = tokio::sync::oneshot::channel::<Vec<u8>>();

    let addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
    std::thread::spawn(move || {
        let mut stream = zmtp30_sub_handshake(addr);

        // Send \x01foo as a message-form subscription (ZMTP 3.0 style).
        let sub_frame: &[u8] = &[0x00, 0x04, 0x01, b'f', b'o', b'o']; // DATA \x01foo
        stream.write_all(sub_frame).unwrap();

        // Signal that the subscription is sent.
        let _ = sub_sent_tx.send(());

        // Read the first published message.
        let body = read_zmtp_frame(&mut stream);
        let _ = result_tx.send(body);
    });

    // Wait for the raw peer to send its subscription.
    tokio::time::timeout(Duration::from_secs(2), sub_sent_rx)
        .await
        .expect("raw peer never sent subscription")
        .unwrap();

    // Give PUB actor time to process the message-form subscription.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Send a matching and a non-matching message.
    pub_.send(omq_tokio::Message::single("foo.topic.1"))
        .await
        .unwrap();
    pub_.send(omq_tokio::Message::single("bar.other"))
        .await
        .unwrap();

    let received = tokio::time::timeout(Duration::from_secs(3), result_rx)
        .await
        .expect("raw peer never received a message")
        .unwrap();

    assert!(
        received.starts_with(b"foo."),
        "ZMTP 3.0 message-form subscription must route 'foo.*' messages; \
         got: {received:?}"
    );
}

#[tokio::test]
async fn xpub_reports_zmtp30_message_form_subscriptions_like_commands() {
    // A message-form subscription counts like a SUBSCRIBE command: XPUB
    // reports a prefix's first subscribe and last cancel among its peers.
    use std::io::Write;

    async fn next(xpub: &Socket) -> Vec<u8> {
        let message = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
            .await
            .expect("no XPUB notification")
            .unwrap();

        message.part_bytes(0).unwrap().to_vec()
    }

    let xpub = Socket::new(SocketType::XPub, Options::default().linger(Duration::ZERO));
    let endpoint = xpub.bind("tcp://127.0.0.1:0".to_owned()).await.unwrap();
    let Endpoint::Tcp { port, .. } = endpoint else {
        panic!("{endpoint:?}");
    };
    let sub = Socket::new(SocketType::Sub, Options::default().linger(Duration::ZERO));
    sub.connect(endpoint).await.unwrap();
    sub.subscribe("foo").await.unwrap();
    assert_eq!(next(&xpub).await, b"\x01foo");

    let addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
    let raw = tokio::task::spawn_blocking(move || {
        let mut stream = zmtp30_sub_handshake(addr);
        stream
            .write_all(&[0x00, 0x04, 0x01, b'f', b'o', b'o'])
            .unwrap();
        stream
            .write_all(&[0x00, 0x04, 0x01, b'b', b'a', b'r'])
            .unwrap();
        stream
            .write_all(&[0x00, 0x04, 0x00, b'f', b'o', b'o'])
            .unwrap();
        stream
            .write_all(&[0x00, 0x04, 0x00, b'b', b'a', b'r'])
            .unwrap();
        stream
    })
    .await
    .unwrap();

    assert_eq!(next(&xpub).await, b"\x01bar");
    assert_eq!(next(&xpub).await, b"\x00bar");

    sub.unsubscribe("foo").await.unwrap();
    assert_eq!(next(&xpub).await, b"\x00foo");

    drop(raw);
    sub.close().await.unwrap();
    xpub.close().await.unwrap();
}

/// A libzmq SUB counts its subscriptions to a prefix. It sends each of them,
/// but only one cancel, when the last one ends.
#[tokio::test]
async fn one_cancel_ends_repeated_subscriptions_of_a_peer() {
    use std::io::Write;

    let xpub = Socket::new(SocketType::XPub, Options::default().linger(Duration::ZERO));
    let Endpoint::Tcp { port, .. } = xpub.bind(tcp_loopback(0)).await.unwrap() else {
        panic!("no TCP endpoint");
    };
    let addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
    let raw = tokio::task::spawn_blocking(move || {
        let mut stream = zmtp30_sub_handshake(addr);
        for frame in [b"\x01a", b"\x01a", b"\x00a", b"\x01b"] {
            stream.write_all(&[0x00, 0x02]).unwrap();
            stream.write_all(frame).unwrap();
        }
        stream
    })
    .await
    .unwrap();

    assert_eq!(recv_notices(&xpub, 3).await, [b"\x01a", b"\x00a", b"\x01b"]);
    let (_, peers) = xpub.monitor_with_subscriptions().await.unwrap();
    assert_eq!(peers[0].prefixes, ["b"]);

    drop(raw);
    xpub.close().await.unwrap();
}

/// XPUB with subscriber churn over TCP. Exercises subscription cache
/// invalidation across connect/subscribe/disconnect cycles.
#[tokio::test]
async fn xpub_tcp_subscriber_churn() {
    let xpub = Socket::new(SocketType::XPub, Options::default());
    let mut mon = xpub.monitor();
    xpub.bind(tcp_loopback(0)).await.unwrap();

    let port = loop {
        match mon.recv().await {
            Ok(omq_tokio::MonitorEvent::Listening {
                endpoint: Endpoint::Tcp { port, .. },
            }) => break port,
            Ok(_) => {}
            other => panic!("expected Listening, got {other:?}"),
        }
    };

    for round in 0..3u32 {
        let sub = Socket::new(SocketType::Sub, Options::default());
        sub.subscribe("").await.unwrap();
        sub.connect(tcp_loopback(port)).await.unwrap();

        // Drain XPUB subscribe notification.
        let sub_notif = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
            .await
            .expect("XPUB subscribe notification timed out")
            .unwrap();
        assert_eq!(sub_notif.part_bytes(0).unwrap()[0], 1, "expected subscribe");

        let tag = format!("xp-{round}");
        xpub.send(Message::single(tag.clone())).await.unwrap();

        let m = tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .expect("sub timed out")
            .unwrap();
        assert_eq!(m.part_bytes(0).unwrap(), tag.as_bytes());

        // The lost subscriber's subscription comes back as an unsubscribe.
        drop(sub);
        let unsub_notif = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
            .await
            .expect("XPUB unsubscribe notification timed out")
            .unwrap();
        assert_eq!(unsub_notif.part_bytes(0).unwrap().as_ref(), b"\x00");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sub_control_stays_responsive_when_an_xpub_never_reads() {
    let xpub = Socket::new(SocketType::XPub, Options::default());
    xpub.bind("inproc://xpub-never-reads").await.unwrap();
    let sub = Socket::new(SocketType::Sub, Options::default());
    sub.connect("inproc://xpub-never-reads").await.unwrap();
    sub.wait_connected(1, Duration::from_secs(2)).await.unwrap();

    // The XPUB never receives its subscription messages, so queues toward it
    // fill and subscribe() feels backpressure. The actor must not.
    let flooding = sub.clone();
    let flood = tokio::spawn(async move {
        for topic in 0..10_000 {
            if flooding.subscribe(format!("t{topic}")).await.is_err() {
                return;
            }
        }
    });

    tokio::time::sleep(Duration::from_millis(200)).await;
    tokio::time::timeout(Duration::from_secs(2), sub.connections())
        .await
        .expect("socket commands waited behind a stalled peer")
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), sub.close())
        .await
        .expect("close waited for a stalled peer")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), flood)
        .await
        .expect("backpressured subscribe outlived close")
        .unwrap();
}

/// Admits "allowed" prefixes from the peer whose identity is "sub-a".
fn admit_allowed_from_sub_a() -> Options {
    Options::default().subscription_admission(|request| {
        request.prefix.starts_with(b"allowed")
            && request.peer.identity.as_deref() == Some(b"sub-a".as_slice())
    })
}

#[tokio::test]
async fn pub_subscription_admission_skips_rejected_prefixes() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://pub-subscription-admission"] {
        let pub_ = Socket::new(SocketType::Pub, admit_allowed_from_sub_a());
        let endpoint = pub_.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default().identity("sub-a"));
        // Rejected first: once the accepted one counts, both were checked.
        sub.subscribe("denied.").await.unwrap();
        sub.subscribe("allowed.").await.unwrap();
        sub.connect(endpoint).await.unwrap();
        let subscribed = pub_
            .wait_subscribed(1, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(subscribed, 1);

        pub_.send(Message::single("denied.x")).await.unwrap();
        pub_.send(Message::single("allowed.x")).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received.part_bytes(0).unwrap().as_ref(), b"allowed.x");
    }
}

#[tokio::test]
async fn xpub_hides_rejected_subscriptions() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://xpub-subscription-admission"] {
        let xpub = Socket::new(SocketType::XPub, admit_allowed_from_sub_a());
        let endpoint = xpub.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default().identity("sub-a"));
        sub.subscribe("denied.").await.unwrap();
        sub.subscribe("allowed.").await.unwrap();
        sub.connect(endpoint).await.unwrap();

        let notification = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            notification.part_bytes(0).unwrap().as_ref(),
            b"\x01allowed."
        );
    }
}

#[tokio::test]
async fn rejected_subscription_reaches_monitors() {
    for endpoint in [
        "tcp://127.0.0.1:0",
        "inproc://subscription-rejection-monitor",
    ] {
        let pub_ = Socket::new(SocketType::Pub, admit_allowed_from_sub_a());
        let mut monitor = pub_.monitor();
        let endpoint = pub_.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default().identity("sub-a"));
        sub.subscribe("denied.").await.unwrap();
        sub.subscribe("allowed.").await.unwrap();
        sub.connect(endpoint).await.unwrap();

        let (mut rejected, mut received) = (None, None);
        tokio::time::timeout(Duration::from_secs(2), async {
            while rejected.is_none() || received.is_none() {
                match monitor.recv().await.unwrap() {
                    MonitorEvent::SubscribeRejected {
                        connection_id,
                        prefix,
                    } => {
                        assert_eq!(prefix.as_ref(), b"denied.");
                        rejected = Some(connection_id);
                    }
                    MonitorEvent::SubscribeReceived {
                        connection_id,
                        prefix,
                    } => {
                        assert_eq!(prefix.as_ref(), b"allowed.");
                        received = Some(connection_id);
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("subscription monitor events");

        let connections = pub_.connections().await.unwrap();
        assert_eq!(connections.len(), 1);
        assert_eq!(rejected, Some(connections[0].connection_id));
        assert_eq!(received, rejected);
    }
}

/// A lost subscriber never sends CANCEL. XPUB reports the prefixes it still
/// held as unsubscribes, so a forwarder can drop them upstream. A prefix
/// the peer subscribed to twice is reported once, as libzmq does.
#[tokio::test]
async fn xpub_reports_unsubscribes_for_a_lost_subscriber() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://xpub-lost-subscriber"] {
        let xpub = Socket::new(SocketType::XPub, Options::default());
        let endpoint = xpub.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default());
        sub.subscribe("a").await.unwrap();
        sub.subscribe("b").await.unwrap();
        sub.subscribe("b").await.unwrap();
        sub.connect(endpoint.clone()).await.unwrap();
        let mut subscribed = recv_notices(&xpub, 2).await;
        subscribed.sort();
        assert_eq!(subscribed, [b"\x01a".to_vec(), b"\x01b".to_vec()]);

        sub.close().await.unwrap();

        let mut unsubscribed = recv_notices(&xpub, 2).await;
        unsubscribed.sort();
        assert_eq!(
            unsubscribed,
            [b"\x00a".to_vec(), b"\x00b".to_vec()],
            "{endpoint}"
        );
        xpub.close().await.unwrap();
    }
}

/// The unsubscribes wait for receive space like any XPUB message, and the
/// peer is only retired once all of them are delivered.
#[tokio::test]
async fn xpub_unsubscribes_for_a_lost_subscriber_wait_for_receive_space() {
    const TOPICS: usize = 200;
    let xpub = Socket::new(SocketType::XPub, Options::default().recv_hwm(1));
    let mut monitor = xpub.monitor();
    let endpoint = xpub.bind("tcp://127.0.0.1:0").await.unwrap();
    let sub = Socket::new(SocketType::Sub, Options::default());
    for topic in 0..TOPICS {
        sub.subscribe(format!("t{topic}")).await.unwrap();
    }
    sub.connect(endpoint).await.unwrap();
    let subscribed = recv_notices(&xpub, TOPICS).await;
    assert!(subscribed.iter().all(|notice| notice[0] == 1));

    sub.close().await.unwrap();

    let mut unsubscribed = recv_notices(&xpub, TOPICS).await;
    assert!(unsubscribed.iter().all(|notice| notice[0] == 0));
    unsubscribed.sort();
    unsubscribed.dedup();
    assert_eq!(unsubscribed.len(), TOPICS);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::Disconnected { .. }
        ) {}
    })
    .await
    .expect("lost subscriber was never retired");
    assert!(xpub.connections().await.unwrap().is_empty());
    xpub.close().await.unwrap();
}

/// A subscriber that the XPUB drops itself is lost to a forwarder, too.
#[tokio::test]
async fn xpub_reports_unsubscribes_for_a_peer_it_disconnects() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://xpub-disconnect-peer"] {
        let xpub = Socket::new(SocketType::XPub, Options::default());
        let endpoint = xpub.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default());
        sub.subscribe("a").await.unwrap();
        sub.subscribe("b").await.unwrap();
        sub.connect(endpoint.clone()).await.unwrap();
        recv_notices(&xpub, 2).await;

        let dropped = xpub.connections().await.unwrap()[0].connection_id;
        xpub.disconnect_peer(dropped).await.unwrap();

        // The subscriber connects again, and subscribes after that.
        let notices = recv_notices(&xpub, 2).await;
        assert_eq!(notices, [b"\x00a", b"\x00b"], "{endpoint}");
        let mut notices = recv_notices(&xpub, 2).await;
        notices.sort();
        assert_eq!(notices, [b"\x01a", b"\x01b"], "{endpoint}");
    }
}

/// `disconnect` of a dialed SUB reports what no other SUB holds.
#[tokio::test]
async fn xpub_reports_unsubscribes_for_a_sub_it_disconnects() {
    for (kept, dropped) in [
        ("tcp://127.0.0.1:0", "tcp://127.0.0.1:0"),
        ("inproc://xpub-keeps-sub", "inproc://xpub-drops-sub"),
    ] {
        let xpub = Socket::new(SocketType::XPub, Options::default());
        let (a, b) = (
            Socket::new(SocketType::Sub, Options::default()),
            Socket::new(SocketType::Sub, Options::default()),
        );
        let kept = a.bind(kept).await.unwrap();
        let dropped = b.bind(dropped).await.unwrap();
        a.subscribe("both").await.unwrap();
        b.subscribe("both").await.unwrap();
        b.subscribe("b").await.unwrap();
        xpub.connect(kept).await.unwrap();
        assert_eq!(recv_notices(&xpub, 1).await, [b"\x01both"]);
        xpub.connect(dropped.clone()).await.unwrap();
        assert_eq!(recv_notices(&xpub, 1).await, [b"\x01b"]);

        xpub.disconnect(dropped.clone()).await.unwrap();

        assert_eq!(recv_notices(&xpub, 1).await, [b"\x00b"], "{dropped}");
        a.unsubscribe("both").await.unwrap();
        assert_eq!(recv_notices(&xpub, 1).await, [b"\x00both"], "{dropped}");
    }
}

/// Also these unsubscribes wait for receive space.
#[tokio::test]
async fn xpub_unsubscribes_for_a_sub_it_disconnects_wait_for_receive_space() {
    const TOPICS: usize = 200;
    let xpub = Socket::new(SocketType::XPub, Options::default().recv_hwm(1));
    let sub = Socket::new(SocketType::Sub, Options::default());
    let endpoint = sub.bind("tcp://127.0.0.1:0").await.unwrap();
    for topic in 0..TOPICS {
        sub.subscribe(format!("t{topic}")).await.unwrap();
    }
    xpub.connect(endpoint.clone()).await.unwrap();
    recv_notices(&xpub, TOPICS).await;

    xpub.disconnect(endpoint).await.unwrap();

    assert!(xpub.connections().await.unwrap().is_empty());
    let mut unsubscribed = recv_notices(&xpub, TOPICS).await;
    assert!(unsubscribed.iter().all(|notice| notice[0] == 0));
    unsubscribed.sort();
    unsubscribed.dedup();
    assert_eq!(unsubscribed.len(), TOPICS);
    xpub.close().await.unwrap();
}

/// The next `count` subscription messages an XPUB surfaces.
async fn recv_notices(xpub: &Socket, count: usize) -> Vec<Vec<u8>> {
    let mut notices = Vec::new();
    for _ in 0..count {
        let message = tokio::time::timeout(Duration::from_secs(2), xpub.recv())
            .await
            .expect("timed out waiting for a subscription message")
            .unwrap();
        notices.push(message.part_bytes(0).unwrap().to_vec());
    }
    notices
}

/// Disconnecting a peer revokes its subscriptions: its reconnect resubscribes
/// through admission, which now rejects the prefix.
#[tokio::test]
async fn pub_disconnect_peer_revokes_subscription() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://pub-disconnect-peer-revokes"] {
        let allowed = Arc::new(AtomicBool::new(true));
        let admission = allowed.clone();
        let pub_ = Socket::new(
            SocketType::Pub,
            Options::default().subscription_admission(move |_| admission.load(Ordering::Acquire)),
        );
        let mut monitor = pub_.monitor();
        let endpoint = pub_.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default());
        sub.subscribe("topic").await.unwrap();
        sub.connect(endpoint).await.unwrap();
        pub_.wait_subscribed(1, Duration::from_secs(2))
            .await
            .unwrap();

        pub_.send(Message::single("topic.1")).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received.part_bytes(0).unwrap().as_ref(), b"topic.1");

        allowed.store(false, Ordering::Release);
        let revoked = pub_.connections().await.unwrap()[0].connection_id;
        pub_.disconnect_peer(revoked).await.unwrap();
        assert!(matches!(
            pub_.disconnect_peer(revoked).await,
            Err(Error::Unroutable)
        ));

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let MonitorEvent::SubscribeRejected { connection_id, .. } =
                    monitor.recv().await.unwrap()
                {
                    assert_ne!(connection_id, revoked);
                    break;
                }
            }
        })
        .await
        .expect("reconnect did not resubscribe");

        pub_.send(Message::single("topic.2")).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), sub.recv())
                .await
                .is_err(),
            "revoked subscription still delivered"
        );
    }
}

/// The snapshot lists every ready peer, subscribed or not, and the stream
/// carries only the changes after it.
#[tokio::test]
async fn monitor_with_subscriptions_snapshots_ready_peers() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://monitor-with-subscriptions"] {
        let pub_ = Socket::new(SocketType::Pub, Options::default());
        let endpoint = pub_.bind(endpoint).await.unwrap();

        let quiet = Socket::new(SocketType::Sub, Options::default().identity("quiet"));
        quiet.connect(endpoint.clone()).await.unwrap();

        let busy = Socket::new(SocketType::Sub, Options::default().identity("busy"));
        busy.subscribe("b.").await.unwrap();
        busy.subscribe("a.").await.unwrap();
        busy.connect(endpoint.clone()).await.unwrap();

        pub_.wait_connected(2, Duration::from_secs(2))
            .await
            .unwrap();
        pub_.wait_subscribed(2, Duration::from_secs(2))
            .await
            .unwrap();

        let (mut monitor, mut peers) = pub_.monitor_with_subscriptions().await.unwrap();
        peers.sort_by_key(|p| p.peer.peer_identity.clone());
        let snapshot: Vec<_> = peers
            .iter()
            .map(|p| (p.peer.peer_identity.clone().unwrap(), p.prefixes.clone()))
            .collect();
        assert_eq!(
            snapshot,
            [
                ("busy".into(), vec!["a.".into(), "b.".into()]),
                ("quiet".into(), vec![]),
            ]
        );
        let busy_id = peers[0].peer.connection_id;
        let quiet_id = peers[1].peer.connection_id;

        quiet.subscribe("c.").await.unwrap();
        drop(busy);
        let late = Socket::new(SocketType::Sub, Options::default().identity("late"));
        late.connect(endpoint).await.unwrap();

        let (mut subscribed, mut disconnected, mut handshaked) = (false, false, false);
        tokio::time::timeout(Duration::from_secs(2), async {
            while !(subscribed && disconnected && handshaked) {
                match monitor.recv().await.unwrap() {
                    MonitorEvent::SubscribeReceived {
                        connection_id,
                        prefix,
                    } => {
                        assert_eq!((connection_id, prefix.as_ref()), (quiet_id, &b"c."[..]));
                        subscribed = true;
                    }
                    MonitorEvent::Disconnected { peer, .. } => {
                        assert_eq!(peer.connection_id, busy_id);
                        disconnected = true;
                    }
                    MonitorEvent::HandshakeSucceeded { peer, .. } => {
                        assert_eq!(peer.peer_identity.as_deref(), Some(&b"late"[..]));
                        handshaked = true;
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("changes after the snapshot");
    }
}

#[tokio::test]
async fn monitor_with_subscriptions_requires_pub_or_xpub() {
    let sub = Socket::new(SocketType::Sub, Options::default());
    assert!(matches!(
        sub.monitor_with_subscriptions().await,
        Err(Error::Protocol(_))
    ));
}

/// The next `count` subscribe, reject, and cancel monitor events.
async fn subscription_events(
    monitor: &mut MonitorStream,
    count: usize,
) -> Vec<(&'static str, u64, Vec<u8>)> {
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        while events.len() < count {
            let (kind, connection_id, prefix) = match monitor.recv().await.unwrap() {
                MonitorEvent::SubscribeRejected {
                    connection_id,
                    prefix,
                } => ("rejected", connection_id, prefix),
                MonitorEvent::SubscribeReceived {
                    connection_id,
                    prefix,
                } => ("subscribed", connection_id, prefix),
                MonitorEvent::UnsubscribeReceived {
                    connection_id,
                    prefix,
                } => ("unsubscribed", connection_id, prefix),
                _ => continue,
            };

            events.push((kind, connection_id, prefix.to_vec()));
        }
    })
    .await
    .expect("subscription monitor events");

    events
}

#[tokio::test]
async fn pub_subscription_admission_applies_to_zmtp30_subscribe() {
    use std::io::Write;

    let pub_ = Socket::new(
        SocketType::Pub,
        Options::default().subscription_admission(|request| request.prefix != b"foo"),
    );
    let mut monitor = pub_.monitor();

    let Endpoint::Tcp { port, .. } = pub_.bind(tcp_loopback(0)).await.unwrap() else {
        unreachable!("TCP bind");
    };

    let addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
    let (result_tx, result_rx) = tokio::sync::oneshot::channel::<Vec<u8>>();
    let (cancel_tx, cancel_rx) = std::sync::mpsc::channel::<()>();

    std::thread::spawn(move || {
        let mut stream = zmtp30_sub_handshake(addr);

        // DATA \x01foo (rejected), then DATA \x01bar (admitted).
        stream
            .write_all(&[0x00, 0x04, 0x01, b'f', b'o', b'o'])
            .unwrap();
        stream
            .write_all(&[0x00, 0x04, 0x01, b'b', b'a', b'r'])
            .unwrap();
        let _ = result_tx.send(read_zmtp_frame(&mut stream));

        // DATA \x00bar cancels. Stay connected until the test ends.
        if cancel_rx.recv().is_ok() {
            stream
                .write_all(&[0x00, 0x04, 0x00, b'b', b'a', b'r'])
                .unwrap();
        }

        let _ = cancel_rx.recv();
    });

    // The rejected subscription arrives first, so one counted subscription
    // means both were processed.
    pub_.wait_subscribed(1, Duration::from_secs(3))
        .await
        .unwrap();
    pub_.send(Message::single("foo.x")).await.unwrap();
    pub_.send(Message::single("bar.x")).await.unwrap();
    let received = tokio::time::timeout(Duration::from_secs(3), result_rx)
        .await
        .expect("raw peer received nothing")
        .unwrap();
    assert_eq!(received, b"bar.x");
    cancel_tx.send(()).unwrap();

    let connection_id = pub_.connections().await.unwrap()[0].connection_id;
    assert_eq!(
        subscription_events(&mut monitor, 3).await,
        [
            ("rejected", connection_id, b"foo".to_vec()),
            ("subscribed", connection_id, b"bar".to_vec()),
            ("unsubscribed", connection_id, b"bar".to_vec()),
        ]
    );
}

/// A PUB or XPUB that lets one peer hold `limit` prefixes.
fn limited(socket_type: SocketType, limit: usize) -> Socket {
    Socket::new(
        socket_type,
        Options::default().max_peer_subscriptions(Some(limit)),
    )
}

#[tokio::test]
async fn pub_limits_the_prefixes_one_peer_holds() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://peer-subscription-limit"] {
        let pub_ = limited(SocketType::Pub, 2);
        let mut monitor = pub_.monitor();
        let endpoint = pub_.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default());
        sub.subscribe("a.").await.unwrap();
        sub.subscribe("b.").await.unwrap();
        sub.connect(endpoint).await.unwrap();
        let mut held = subscription_events(&mut monitor, 2).await;
        held.sort();
        let connection_id = pub_.connections().await.unwrap()[0].connection_id;
        assert_eq!(
            held,
            [
                ("subscribed", connection_id, b"a.".to_vec()),
                ("subscribed", connection_id, b"b.".to_vec()),
            ]
        );

        // A third prefix is over the limit. Dropping one makes room.
        sub.subscribe("c.").await.unwrap();
        sub.unsubscribe("a.").await.unwrap();
        sub.subscribe("d.").await.unwrap();
        assert_eq!(
            subscription_events(&mut monitor, 3).await,
            [
                ("rejected", connection_id, b"c.".to_vec()),
                ("unsubscribed", connection_id, b"a.".to_vec()),
                ("subscribed", connection_id, b"d.".to_vec()),
            ]
        );

        pub_.wait_subscribed(3, Duration::from_secs(2))
            .await
            .unwrap();
        for topic in ["c.x", "b.x", "d.x"] {
            pub_.send(Message::single(topic)).await.unwrap();
        }
        for expected in [&b"b.x"[..], b"d.x"] {
            let message = tokio::time::timeout(Duration::from_secs(2), sub.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(message.part_bytes(0).unwrap().as_ref(), expected);
        }
    }
}

#[tokio::test]
async fn xpub_hides_subscriptions_over_the_peer_limit() {
    for endpoint in ["tcp://127.0.0.1:0", "inproc://xpub-peer-subscription-limit"] {
        let xpub = limited(SocketType::XPub, 1);
        let endpoint = xpub.bind(endpoint).await.unwrap();
        let sub = Socket::new(SocketType::Sub, Options::default());
        sub.subscribe("a.").await.unwrap();
        sub.connect(endpoint).await.unwrap();
        assert_eq!(recv_notices(&xpub, 1).await, [b"\x01a.".to_vec()]);

        sub.subscribe("b.").await.unwrap();
        sub.unsubscribe("a.").await.unwrap();
        sub.subscribe("c.").await.unwrap();
        assert_eq!(
            recv_notices(&xpub, 2).await,
            [b"\x00a.".to_vec(), b"\x01c.".to_vec()]
        );
    }
}

#[tokio::test]
async fn pub_peer_limit_applies_to_zmtp30_subscribe() {
    use std::io::{Read, Write};

    let pub_ = limited(SocketType::Pub, 1);
    let mut monitor = pub_.monitor();
    let Endpoint::Tcp { port, .. } = pub_.bind(tcp_loopback(0)).await.unwrap() else {
        unreachable!("TCP bind");
    };
    let addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        stream.write_all(&zmtp30_sub_greeting()).unwrap();
        let mut peer_greeting = [0u8; 64];
        stream.read_exact(&mut peer_greeting).unwrap();
        stream.write_all(SUB_READY).unwrap();
        let _ = read_zmtp_frame(&mut stream);
        // foo is held, bar is over the limit, and baz takes foo's place.
        for frame in [b"\x01foo", b"\x01bar", b"\x00foo", b"\x01baz"] {
            stream.write_all(&[0x00, 0x04]).unwrap();
            stream.write_all(frame).unwrap();
        }
        let _ = done_rx.recv();
    });

    let events = subscription_events(&mut monitor, 4).await;
    let connection_id = pub_.connections().await.unwrap()[0].connection_id;
    assert_eq!(
        events,
        [
            ("subscribed", connection_id, b"foo".to_vec()),
            ("rejected", connection_id, b"bar".to_vec()),
            ("unsubscribed", connection_id, b"foo".to_vec()),
            ("subscribed", connection_id, b"baz".to_vec()),
        ]
    );
    drop(done_tx);
}
