//! What a subscriber gets when its connection ends while publications for it
//! are still queued: none of them twice, and all that its connect is due.

mod test_support;

use std::ops::Range;
use std::time::Duration;

use omq_tokio::{
    Context, ContextConfig, Endpoint, Message, MonitorEvent, MonitorStream, Options, Socket,
    SocketType,
};
use test_support::{inproc, tcp_loopback};

const TIMEOUT: Duration = Duration::from_secs(20);
const COUNT: u32 = 60;
/// A lane goes on only this far while a subscriber is stuck, or less. What it
/// has given to a connection that ends may be lost.
const STUCK_BEFORE: u32 = 30;
const BODY: usize = 64 * 1024;

/// A few messages fill such a connection.
fn small_buffers() -> Options {
    Options::default()
        .recv_hwm(1)
        .recv_buffer_size(16 * 1024)
        .send_buffer_size(16 * 1024)
}

fn sequence(message: &Message) -> u32 {
    u32::from_be_bytes(message.part_bytes(0).unwrap()[..4].try_into().unwrap())
}

/// Receive the first `COUNT` messages.
async fn recv_all(receiver: &Socket) {
    for expected in 0..COUNT {
        let message = tokio::time::timeout(TIMEOUT, receiver.recv()).await;
        let message = message.expect("no queue holds it up").unwrap();
        assert_eq!(sequence(&message), expected);
    }
}

/// Receive until the last connection ended. Returns what came, in the order
/// of publication: messages of the last connection can overtake others.
async fn recv_rest(receiver: &Socket) -> Vec<u32> {
    let mut arrived = Vec::new();
    let drained = async {
        while !receiver.connections().await.unwrap().is_empty() {
            match receiver.try_recv() {
                Ok(message) => arrived.push(sequence(&message)),
                Err(_) => tokio::task::yield_now().await,
            }
        }
    };
    tokio::time::timeout(TIMEOUT, drained)
        .await
        .expect("the connection ends");
    let rest = std::iter::from_fn(|| receiver.try_recv().ok());
    arrived.extend(rest.map(|message| sequence(&message)));
    arrived.sort_unstable();
    arrived
}

/// A publisher that waits for full subscribers. One of them does not read, so
/// what is published stays queued in the lane that serves it.
struct Publisher {
    socket: Socket,
    _own: Context,
    /// Of the subscribers. With several lanes they have their own, or their
    /// connections would add to the load of the lanes.
    context: Context,
    monitor: MonitorStream,
    stuck: Socket,
}

impl Publisher {
    async fn new(kind: SocketType, io_threads: usize) -> Self {
        Self::with_options(kind, io_threads, small_buffers()).await
    }

    async fn with_options(kind: SocketType, io_threads: usize, options: Options) -> Self {
        let mut options = options.linger(TIMEOUT);
        options.xpub_nodrop = true;
        let own = Context::with_config(ContextConfig { io_threads });
        let socket = own.socket(kind, options);
        let context = if io_threads == 1 {
            own.clone()
        } else {
            Context::with_config(ContextConfig { io_threads: 1 })
        };
        let stuck = context.socket(SocketType::Sub, small_buffers());
        stuck.subscribe("").await.unwrap();
        let mut publisher = Self {
            _own: own,
            context,
            monitor: socket.monitor(),
            socket,
            stuck: stuck.clone(),
        };
        publisher.dial(&stuck, tcp_loopback(0)).await;
        publisher
    }

    /// A subscriber that has room for everything.
    async fn subscriber(&self) -> Socket {
        self.subscriber_with(Options::default()).await
    }

    async fn subscriber_with(&self, options: Options) -> Socket {
        let subscriber = self.context.socket(SocketType::Sub, options);
        subscriber.subscribe("").await.unwrap();
        subscriber
    }

    /// What `wanted` finds in the next monitor event that has it.
    async fn event<T>(&mut self, wanted: impl Fn(&MonitorEvent) -> Option<T>) -> T {
        let found = async {
            loop {
                if let Some(found) = wanted(&self.monitor.recv().await.unwrap()) {
                    return found;
                }
            }
        };
        tokio::time::timeout(TIMEOUT, found)
            .await
            .expect("the event arrives")
    }

    /// The ID of the next connection that subscribes.
    async fn subscribed(&mut self) -> u64 {
        self.event(|event| match event {
            MonitorEvent::SubscribeReceived { connection_id, .. } => Some(*connection_id),
            _ => None,
        })
        .await
    }

    /// The next connection ends.
    async fn lost(&mut self) {
        let lost = |event: &MonitorEvent| match event {
            MonitorEvent::Disconnected { .. } => Some(()),
            _ => None,
        };
        self.event(lost).await;
    }

    /// Bind `subscriber` and connect the publisher to it.
    async fn dial(&mut self, subscriber: &Socket, endpoint: Endpoint) -> (Endpoint, u64) {
        let endpoint = subscriber.bind(endpoint).await.unwrap();
        self.socket.connect(endpoint.clone()).await.unwrap();
        (endpoint, self.subscribed().await)
    }

    async fn disconnect(&self, endpoint: Endpoint) {
        self.socket.disconnect(endpoint).await.unwrap();
    }

    /// The connection is lost, and dialed again.
    async fn lose(&mut self, connection: u64) {
        self.socket.disconnect_peer(connection).await.unwrap();
        self.subscribed().await;
    }

    async fn publish(&self, range: Range<u32>) {
        for sequence in range {
            let mut body = sequence.to_be_bytes().to_vec();
            body.resize(BODY, 0);
            tokio::time::timeout(TIMEOUT, self.socket.send(Message::single(body)))
                .await
                .expect("the queue has space")
                .unwrap();
        }
    }

    /// Close, and deliver what is queued. The subscriber that did not read
    /// gets everything once. Returns what `subscriber` gets.
    async fn finish(self, published: u32, subscriber: &Socket) -> Vec<u32> {
        let closing = tokio::spawn(self.socket.close());
        let (stuck, arrived) = tokio::join!(recv_rest(&self.stuck), recv_rest(subscriber));
        closing.await.unwrap().unwrap();
        assert_eq!(stuck, Vec::from_iter(0..published));
        assert!(arrived.is_sorted_by(|a, b| a < b), "{arrived:?}");
        arrived
    }
}

/// The publisher disconnects from another subscriber before it loses the
/// connection to this one. That must not touch what is queued for this one: its
/// connect goes on, and so does its queue.
async fn a_subscriber_dialed_again_keeps_its_queue(
    mut publisher: Publisher,
    subscriber: Socket,
    endpoint: Endpoint,
) {
    let left = publisher.subscriber().await;
    let (left_at, _) = publisher.dial(&left, tcp_loopback(0)).await;
    let (_, connection) = publisher.dial(&subscriber, endpoint).await;

    publisher.publish(0..COUNT).await;
    publisher.disconnect(left_at).await;
    publisher.lose(connection).await;
    publisher.publish(COUNT..COUNT + 10).await;

    let arrived = publisher.finish(COUNT + 10, &subscriber).await;
    let queued = Vec::from_iter(STUCK_BEFORE..COUNT + 10);
    assert!(arrived.ends_with(&queued), "{arrived:?}");
}

#[tokio::test]
async fn a_sub_dialed_again_keeps_its_queue_when_another_one_leaves() {
    let publisher = Publisher::new(SocketType::Pub, 1).await;
    let subscriber = publisher.subscriber().await;
    a_subscriber_dialed_again_keeps_its_queue(publisher, subscriber, tcp_loopback(0)).await;
}

#[tokio::test]
async fn an_xpub_keeps_the_queue_of_a_sub_when_another_one_leaves() {
    let publisher = Publisher::new(SocketType::XPub, 1).await;
    let subscriber = publisher.subscriber().await;
    a_subscriber_dialed_again_keeps_its_queue(publisher, subscriber, tcp_loopback(0)).await;
}

/// The subscriber shares the lane of the stuck one. The other lane lost its
/// only connection, and yet the subscriber does not move there.
#[tokio::test]
async fn a_sub_dialed_again_goes_on_in_its_lane() {
    let publisher = Publisher::new(SocketType::Pub, 2).await;
    let subscriber = publisher.subscriber().await;
    a_subscriber_dialed_again_keeps_its_queue(publisher, subscriber, tcp_loopback(0)).await;
}

/// A QUIC connection gets its IO thread before its handshake.
#[cfg(feature = "quic")]
#[tokio::test]
async fn a_sub_dialed_again_over_quic_goes_on_in_its_lane() {
    let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert = certified.cert.pem().into_bytes();
    let mut dials = small_buffers();
    dials.quic.trust_pem = Some(cert.clone());
    dials.quic.trust_system = false;
    let mut accepts = Options::default();
    accepts.quic.server_cert_pem = Some(cert);
    accepts.quic.server_key_pem = Some(certified.signing_key.serialize_pem().into_bytes());

    let publisher = Publisher::with_options(SocketType::Pub, 2, dials).await;
    let subscriber = publisher.subscriber_with(accepts).await;
    let endpoint = "quic://127.0.0.1:0".parse().unwrap();
    a_subscriber_dialed_again_keeps_its_queue(publisher, subscriber, endpoint).await;
}

/// A `disconnect()` drops what is queued. The next connection
/// to the same subscriber gets what is published after that.
#[tokio::test]
async fn a_sub_connected_again_does_not_get_what_disconnect_dropped() {
    for kind in [SocketType::Pub, SocketType::XPub] {
        let mut publisher = Publisher::new(kind, 1).await;
        let subscriber = publisher.subscriber().await;
        let (endpoint, _) = publisher.dial(&subscriber, tcp_loopback(0)).await;

        publisher.publish(0..COUNT).await;
        publisher.disconnect(endpoint).await;
        publisher.dial(&subscriber, tcp_loopback(0)).await;
        publisher.publish(COUNT..COUNT + 10).await;

        let arrived = publisher.finish(COUNT + 10, &subscriber).await;
        let (old, new) = arrived.split_at(arrived.len() - 10);
        assert!(new.iter().copied().eq(COUNT..COUNT + 10), "{arrived:?}");
        assert!(old.iter().all(|old| *old < STUCK_BEFORE), "{arrived:?}");
    }
}

/// The `first` connection is served outside of the lanes, so it gets everything
/// at once. The next one gets a lane that still has all that queued.
async fn a_sub_moved_to_tcp_gets_nothing_twice(first: Endpoint) {
    let mut publisher = Publisher::new(SocketType::Pub, 1).await;
    let subscriber = publisher.subscriber().await;
    let (first, _) = publisher.dial(&subscriber, first).await;

    publisher.publish(0..COUNT).await;
    recv_all(&subscriber).await;
    publisher.disconnect(first).await;
    publisher.dial(&subscriber, tcp_loopback(0)).await;
    publisher.publish(COUNT..COUNT + 10).await;

    let arrived = publisher.finish(COUNT + 10, &subscriber).await;
    assert_eq!(arrived, Vec::from_iter(COUNT..COUNT + 10));
}

#[tokio::test]
async fn a_sub_moved_from_inproc_to_tcp_gets_nothing_twice() {
    a_sub_moved_to_tcp_gets_nothing_twice(inproc("fan-out-moved")).await;
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn a_sub_moved_from_ws_to_tcp_gets_nothing_twice() {
    a_sub_moved_to_tcp_gets_nothing_twice("ws://127.0.0.1:0/".parse().unwrap()).await;
}

/// The subscriber connects to another endpoint of the publisher, and only then
/// closes its old connection.
#[tokio::test]
async fn a_sub_that_moves_itself_gets_nothing_twice() {
    let mut publisher = Publisher::new(SocketType::Pub, 1).await;
    let subscriber = publisher.subscriber().await;
    let mut endpoints = Vec::new();
    for endpoint in [inproc("fan-out-moves-itself"), tcp_loopback(0)] {
        endpoints.push(publisher.socket.bind(endpoint).await.unwrap());
    }
    subscriber.connect(endpoints[0].clone()).await.unwrap();
    publisher.subscribed().await;

    publisher.publish(0..COUNT).await;
    subscriber.connect(endpoints[1].clone()).await.unwrap();
    publisher.subscribed().await;
    subscriber.disconnect(endpoints[0].clone()).await.unwrap();
    publisher.lost().await;
    publisher.publish(COUNT..COUNT + 10).await;

    let arrived = publisher.finish(COUNT + 10, &subscriber).await;
    assert_eq!(arrived, Vec::from_iter(0..COUNT + 10));
}

/// Two lanes, and one is behind. The subscriber gets everything over the other
/// one, until its connection is lost. By then that lane has more load, so a new
/// connection goes to the one that is behind.
async fn a_lost_subscriber_gets_nothing_twice(kind: SocketType, publisher_dials: bool) {
    let mut publisher = Publisher::new(kind, 2).await;
    let subscriber = publisher.subscriber().await;
    let connection = if publisher_dials {
        publisher.dial(&subscriber, tcp_loopback(0)).await.1
    } else {
        let endpoint = publisher.socket.bind(tcp_loopback(0)).await.unwrap();
        subscriber.connect(endpoint).await.unwrap();
        publisher.subscribed().await
    };
    let mut others = Vec::new();
    for _ in 0..4 {
        let other = publisher
            .context
            .socket(SocketType::Sub, Options::default());
        other.subscribe("none").await.unwrap();
        let (endpoint, _) = publisher.dial(&other, tcp_loopback(0)).await;
        others.push((other, endpoint));
    }
    for index in [0, 2] {
        let endpoint = others[index].1.clone();
        publisher.disconnect(endpoint).await;
    }

    publisher.publish(0..COUNT).await;
    recv_all(&subscriber).await;
    publisher.lose(connection).await;
    publisher.publish(COUNT..COUNT + 10).await;

    let arrived = publisher.finish(COUNT + 10, &subscriber).await;
    assert_eq!(arrived, Vec::from_iter(COUNT..COUNT + 10));
}

#[tokio::test]
async fn a_lost_sub_dialed_again_gets_nothing_twice() {
    a_lost_subscriber_gets_nothing_twice(SocketType::Pub, true).await;
}

#[tokio::test]
async fn a_lost_sub_that_dials_again_gets_nothing_twice() {
    a_lost_subscriber_gets_nothing_twice(SocketType::XPub, false).await;
}
