use super::*;
use crate::engine::{AuthenticatedRecvReceiver, RecvSink, RecvSinkConfig, StateSignal};
use omq_proto::{Message, Options, SocketType};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Default)]
struct Delivered {
    count: AtomicUsize,
    changed: StateSignal,
}

impl Delivered {
    async fn wait(&self, target: usize) {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let seen = self.changed.generation();
                if self.count.load(Ordering::Acquire) >= target {
                    return;
                }
                self.changed.changed_after(seen).await;
            }
        })
        .await
        .expect("a full busy-peer lane must not block quiet-peer delivery");
    }
}

fn receiving_socket(
    registry: Arc<Registry>,
    delivered: &Arc<Delivered>,
) -> (crate::Socket, AuthenticatedRecvReceiver) {
    let delivered = delivered.clone();
    let notify: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        delivered.count.fetch_add(1, Ordering::Release);
        delivered.changed.notify_changed();
    });
    let (sink, receiver) = RecvSink::authenticated(2, notify.clone());
    let config = Arc::new(RecvSinkConfig::new(
        sink,
        notify,
        Arc::new(StateSignal::new()),
        2,
    ));
    let socket = crate::Socket::new_in(
        SocketType::Pull,
        Options {
            iroh: options(51),
            ..Default::default()
        },
        crate::socket::handle::Build::native(Some(config)),
        crate::socket::handle::Placement {
            io_pool: &crate::context::IoPoolHandle::none(),
            inproc_registry: Arc::new(crate::transport::inproc::InprocRegistry::new()),
            iroh_registry: registry,
        },
    );
    (socket, receiver)
}

async fn sending_socket(
    registry: Arc<Registry>,
    endpoint: &omq_proto::Endpoint,
    direct: std::net::SocketAddr,
    seed: u8,
) -> crate::Socket {
    let mut opts = Options {
        iroh: options(seed),
        ..Default::default()
    };
    opts.iroh.connect_addr = Some(direct);
    let socket = typed_socket(registry, opts, SocketType::Push);
    socket.connect(endpoint.clone()).await.unwrap();
    socket
        .wait_connected(1, Duration::from_secs(3))
        .await
        .unwrap();
    socket
}

#[tokio::test]
async fn metadata_receive_lanes_isolate_a_full_peer_on_real_quic() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let registry = Arc::new(Registry::default());
        let delivered = Arc::new(Delivered::default());
        let (pull, mut receiver) = receiving_socket(registry.clone(), &delivered);
        let endpoint = pull.bind("iroh://*/fairness").await.unwrap();
        let node = registry.acquire(&options(51)).unwrap();
        let direct = node
            .endpoint()
            .await
            .unwrap()
            .addr()
            .ip_addrs()
            .find(|addr| addr.is_ipv4())
            .map(|addr| std::net::SocketAddr::from(([127, 0, 0, 1], addr.port())))
            .unwrap();
        let busy = sending_socket(registry.clone(), &endpoint, direct, 52).await;
        let quiet = sending_socket(registry, &endpoint, direct, 53).await;
        busy.send(Message::single("first")).await.unwrap();
        busy.send(Message::single("second")).await.unwrap();
        delivered.wait(2).await;
        quiet.send(Message::single("quiet")).await.unwrap();
        delivered.wait(3).await;
        for (body, seed) in [("first", 52), ("quiet", 53), ("second", 52)] {
            let (message, properties) = receiver.try_recv().unwrap().into_parts();
            assert_eq!(message, Message::single(body));
            assert_eq!(
                properties.authentication.public_key,
                Some(omq_proto::PeerPublicKey::Iroh(
                    options(seed).public_key().unwrap()
                ))
            );
        }
        busy.close().await.unwrap();
        quiet.close().await.unwrap();
        pull.close().await.unwrap();
    })
    .await
    .unwrap();
}
