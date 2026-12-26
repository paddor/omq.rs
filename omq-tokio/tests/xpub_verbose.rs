//! XPUB reports a prefix's first subscribe and last cancel among its peers,
//! as libzmq does. `xpub_verbose` reports every subscribe, `xpub_verboser`
//! every cancel too.

use std::time::Duration;

use omq_tokio::{Endpoint, Message, MonitorEvent, MonitorStream, Options, Socket, SocketType};

const TRANSPORTS: [&str; 2] = ["inproc", "tcp"];
const TIMEOUT: Duration = Duration::from_secs(2);

/// An XPUB bound on `transport`, its endpoint and its monitor.
async fn bind_xpub(
    transport: &str,
    name: &str,
    options: Options,
) -> (Socket, Endpoint, MonitorStream) {
    let xpub = Socket::new(SocketType::XPub, options.linger(Duration::ZERO));
    let monitor = xpub.monitor();
    let endpoint = if transport == "inproc" {
        format!("inproc://xpub-verbose-{name}")
    } else {
        "tcp://127.0.0.1:0".to_owned()
    };
    let endpoint = xpub.bind(endpoint).await.unwrap();

    (xpub, endpoint, monitor)
}

/// A SUB connected to `endpoint` that finished its handshake.
async fn connect_sub(endpoint: &Endpoint) -> Socket {
    let sub = Socket::new(SocketType::Sub, Options::default().linger(Duration::ZERO));
    sub.connect(endpoint.clone()).await.unwrap();
    sub.wait_connected(1, TIMEOUT).await.unwrap();

    sub
}

/// The next notification XPUB reports.
async fn next(xpub: &Socket) -> Vec<u8> {
    let message = tokio::time::timeout(TIMEOUT, xpub.recv())
        .await
        .expect("no XPUB notification")
        .unwrap();

    message.part_bytes(0).unwrap().to_vec()
}

/// Closes `sub` and waits until XPUB handled the disconnect, which reports
/// the cancels for what `sub` still held.
async fn close_sub(sub: Socket, monitor: &mut MonitorStream) {
    sub.close().await.unwrap();

    tokio::time::timeout(TIMEOUT, async {
        while !matches!(
            monitor.recv().await.unwrap(),
            MonitorEvent::Disconnected { .. }
        ) {}
    })
    .await
    .expect("XPUB never saw the SUB disconnect");
}

#[tokio::test]
async fn xpub_reports_first_subscribe_and_last_cancel_among_peers() {
    for transport in TRANSPORTS {
        let (xpub, endpoint, _monitor) = bind_xpub(transport, "dedup", Options::default()).await;
        let a = connect_sub(&endpoint).await;
        let b = connect_sub(&endpoint).await;

        a.subscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01news", "{transport}");

        // A later notification from the same peer shows the earlier one
        // was not reported: one peer's commands arrive in order.
        b.subscribe("news").await.unwrap();
        b.subscribe("b").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01b", "{transport}");

        a.unsubscribe("news").await.unwrap();
        a.subscribe("a").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01a", "{transport}");

        b.unsubscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x00news", "{transport}");

        a.close().await.unwrap();
        b.close().await.unwrap();
        xpub.close().await.unwrap();
    }
}

#[tokio::test]
async fn xpub_reports_a_lost_peers_cancel_only_for_prefixes_no_peer_holds() {
    for transport in TRANSPORTS {
        let (xpub, endpoint, mut monitor) = bind_xpub(transport, "lost", Options::default()).await;
        let a = connect_sub(&endpoint).await;
        let b = connect_sub(&endpoint).await;

        a.subscribe("news").await.unwrap();
        a.subscribe("a").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01news", "{transport}");
        assert_eq!(next(&xpub).await, b"\x01a", "{transport}");
        b.subscribe("news").await.unwrap();
        b.subscribe("b").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01b", "{transport}");

        close_sub(a, &mut monitor).await;
        assert_eq!(next(&xpub).await, b"\x00a", "{transport}");
        b.subscribe("after").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01after", "{transport}");

        close_sub(b, &mut monitor).await;
        let mut lost = vec![next(&xpub).await, next(&xpub).await, next(&xpub).await];
        lost.sort();
        assert_eq!(
            lost,
            [&b"\x00after"[..], b"\x00b", b"\x00news"],
            "{transport}"
        );

        xpub.close().await.unwrap();
    }
}

#[tokio::test]
async fn xpub_verbose_reports_every_subscribe() {
    for transport in TRANSPORTS {
        let options = Options::default().xpub_verbose(true);
        let (xpub, endpoint, _monitor) = bind_xpub(transport, "verbose", options).await;
        let a = connect_sub(&endpoint).await;
        let b = connect_sub(&endpoint).await;

        a.subscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01news", "{transport}");
        b.subscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01news", "{transport}");

        a.unsubscribe("news").await.unwrap();
        a.subscribe("a").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01a", "{transport}");

        b.unsubscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x00news", "{transport}");

        a.close().await.unwrap();
        b.close().await.unwrap();
        xpub.close().await.unwrap();
    }
}

#[tokio::test]
async fn xpub_verboser_reports_every_subscribe_and_cancel() {
    for transport in TRANSPORTS {
        let options = Options::default().xpub_verboser(true);
        let (xpub, endpoint, mut monitor) = bind_xpub(transport, "verboser", options).await;
        let a = connect_sub(&endpoint).await;
        let b = connect_sub(&endpoint).await;

        a.subscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01news", "{transport}");
        b.subscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01news", "{transport}");

        a.unsubscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x00news", "{transport}");

        a.subscribe("news").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01news", "{transport}");
        close_sub(a, &mut monitor).await;
        assert_eq!(next(&xpub).await, b"\x00news", "{transport}");

        b.close().await.unwrap();
        xpub.close().await.unwrap();
    }
}

/// A SUB needs as many cancels as it made subscriptions. It tells its
/// publishers of the last one only, for that one ends the prefix there.
#[tokio::test]
async fn a_prefix_ends_with_the_last_of_its_subscriptions() {
    for transport in TRANSPORTS {
        let options = Options::default().xpub_verboser(true);
        let (xpub, endpoint, _monitor) = bind_xpub(transport, "count", options).await;
        // A new publisher gets each prefix once.
        let sub = Socket::new(SocketType::Sub, Options::default().linger(Duration::ZERO));
        for prefix in ["a", "b", "a"] {
            sub.subscribe(prefix).await.unwrap();
        }
        sub.connect(endpoint).await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01a", "{transport}");
        assert_eq!(next(&xpub).await, b"\x01b", "{transport}");
        sub.subscribe("a").await.unwrap();
        assert_eq!(next(&xpub).await, b"\x01a", "{transport}");
        let (_, peers) = xpub.monitor_with_subscriptions().await.unwrap();
        assert_eq!(peers[0].prefixes, ["a", "b"], "{transport}");

        for left in (0..3).rev() {
            sub.unsubscribe("a").await.unwrap();
            // The cancel of a prefix that is not held says nothing.
            sub.unsubscribe("unknown").await.unwrap();
            if left == 0 {
                assert_eq!(next(&xpub).await, b"\x00a", "{transport}");
            }
            sub.subscribe("b").await.unwrap();
            assert_eq!(next(&xpub).await, b"\x01b", "{transport}");

            for topic in ["a", "b"] {
                xpub.send(Message::single(topic)).await.unwrap();
            }
            let expected: &[&str] = if left > 0 { &["a", "b"] } else { &["b"] };
            for &topic in expected {
                let message = tokio::time::timeout(TIMEOUT, sub.recv()).await;
                let message = message.expect("a held prefix still matches").unwrap();
                assert_eq!(message, Message::single(topic), "{transport}, {left} left");
            }
        }

        let (_, peers) = xpub.monitor_with_subscriptions().await.unwrap();
        assert_eq!(peers[0].prefixes, ["b"], "{transport}");
        sub.close().await.unwrap();
        xpub.close().await.unwrap();
    }
}
