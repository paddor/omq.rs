//! A PEER client that sends, closes and starts again under one identity while
//! the server is behind with its receives.
mod test_support;

use bytes::Bytes;
use omq_tokio::options::WorkloadProfile;
use omq_tokio::{
    Context, ContextConfig, Endpoint, Message, MonitorEvent, MonitorStream, Options,
    ReconnectPolicy, Socket, SocketType,
};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const DEADLINE: Duration = Duration::from_secs(20);
const MESSAGES: u32 = 50;

fn options(identity: &'static str) -> Options {
    Options::default()
        .identity(Bytes::from_static(identity.as_bytes()))
        .router_mandatory(true)
        .recv_hwm(4)
        .reconnect(ReconnectPolicy::Disabled)
        .linger(DEADLINE)
}

fn numbered(number: u32) -> Message {
    let number = Bytes::copy_from_slice(&number.to_be_bytes());
    Message::multipart([Bytes::from_static(b"server"), number])
}

fn number(message: &Message) -> u32 {
    u32::from_be_bytes(message.part_slice(1).unwrap().try_into().unwrap())
}

async fn receive(server: &Socket) -> Message {
    timeout(DEADLINE, server.recv())
        .await
        .expect("a message got lost")
        .unwrap()
}

async fn connect(context: &Context, endpoint: &Endpoint) -> Socket {
    connect_with(options("client"), context, endpoint).await
}

async fn connect_with(options: Options, context: &Context, endpoint: &Endpoint) -> Socket {
    let client = context.socket(SocketType::Peer, options);
    client.connect(endpoint.clone()).await.unwrap();
    client.wait_connected(1, DEADLINE).await.unwrap();
    client
}

/// A client is connected before the server knows it. Over a network, the server
/// can therefore complete two handshakes in another order.
async fn handshake(server: &mut MonitorStream) {
    let completed = async {
        while !matches!(
            server.recv().await.unwrap(),
            MonitorEvent::HandshakeSucceeded { .. }
        ) {}
    };
    timeout(DEADLINE, completed).await.expect("a handshake");
}

/// Start `starts` clients one after another. Each sends [`MESSAGES`] messages
/// and closes. The next one waits for the server if it has a monitor, but never
/// for the close.
async fn restart(
    options: Options,
    context: &Context,
    endpoint: &Endpoint,
    starts: u32,
    mut server: Option<MonitorStream>,
) -> Vec<JoinHandle<()>> {
    let mut closing = Vec::new();
    for start in 0..starts {
        let client = connect_with(options.clone(), context, endpoint).await;
        if let Some(server) = &mut server {
            handshake(server).await;
        }
        for message in 0..MESSAGES {
            let message = numbered(start * MESSAGES + message);
            timeout(DEADLINE, client.send(message))
                .await
                .expect("the client cannot send")
                .unwrap();
        }
        closing.push(tokio::spawn(async move { client.close().await.unwrap() }));
    }

    closing
}

fn endpoints(name: &str) -> Vec<Endpoint> {
    vec![
        test_support::tcp_loopback(0),
        test_support::ipc_endpoint(name),
        test_support::inproc(name),
        #[cfg(target_os = "linux")]
        format!("shm://@omq-{name}-{}", std::process::id())
            .parse()
            .unwrap(),
        #[cfg(feature = "ws")]
        "ws://127.0.0.1:0/restart".parse().unwrap(),
    ]
}

/// The server receives only after the last client has started.
async fn assert_nothing_lost(server_options: Options, name: &str, in_order: bool) {
    const STARTS: u32 = 12;

    for endpoint in endpoints(name) {
        let context = Context::with_config(ContextConfig { io_threads: 2 });
        let server = context.socket(SocketType::Peer, server_options.clone());
        let monitor = in_order.then(|| server.monitor());
        let endpoint = server.bind(endpoint).await.unwrap();

        let closing = restart(options("client"), &context, &endpoint, STARTS, monitor).await;
        let mut received = Vec::new();
        for _ in 0..STARTS * MESSAGES {
            received.push(number(&receive(&server).await));
        }
        if !in_order {
            // Keeps the order within each connection.
            received.sort_by_key(|number| number / MESSAGES);
        }
        assert!(
            received.iter().copied().eq(0..STARTS * MESSAGES),
            "{endpoint}: {received:?}"
        );

        for close in closing {
            timeout(DEADLINE, close).await.unwrap().unwrap();
        }
        server.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_client_that_starts_again_and_again_loses_nothing() {
    assert_nothing_lost(options("server"), "peer-restart", true).await;
}

/// Later clients wait for the end of earlier ones, and so do their handshakes.
#[tokio::test]
async fn a_client_that_starts_too_often_waits_and_loses_nothing() {
    let options = Options {
        peer_max_peers: 2,
        ..options("server")
    };
    assert_nothing_lost(options, "peer-restart-waits", false).await;
}

/// Several identities start again and again while the server receives. The
/// latency profile shares the connections with the sending threads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_that_start_again_with_the_latency_profile_lose_nothing() {
    const STARTS: u32 = 20;
    const CLIENTS: [&str; 3] = ["client", "client2", "client3"];

    for endpoint in endpoints("peer-restart-latency") {
        let context = Context::with_config(ContextConfig { io_threads: 4 });
        let latency = WorkloadProfile::Latency;
        let server_options = options("server").workload_profile(latency);
        let server = context.socket(SocketType::Peer, server_options);
        let endpoint = server.bind(endpoint).await.unwrap();

        let mut clients = Vec::new();
        for client in CLIENTS {
            let options = options(client).workload_profile(latency);
            let (context, endpoint) = (context.clone(), endpoint.clone());
            clients.push(tokio::spawn(async move {
                restart(options, &context, &endpoint, STARTS, None).await
            }));
        }
        let mut received = Vec::new();
        for _ in 0..CLIENTS.len() as u32 * STARTS * MESSAGES {
            received.push(number(&receive(&server).await));
        }
        received.sort_unstable();
        let sent = (0..STARTS * MESSAGES).flat_map(|number| [number; CLIENTS.len()]);
        assert!(received.iter().copied().eq(sent), "{endpoint}");

        for client in clients {
            for close in client.await.unwrap() {
                timeout(DEADLINE, close).await.unwrap().unwrap();
            }
        }
        server.close().await.unwrap();
    }
}

/// PLAIN lets a client connect no earlier than the server has completed the
/// handshake, so that the server has them all when it unbinds. `inproc://` needs
/// no such help, and `shm://` has no PLAIN.
#[cfg(feature = "plain")]
#[tokio::test]
async fn unbind_keeps_the_connections_that_wait() {
    const STARTS: u32 = 6;

    for endpoint in endpoints("peer-restart-unbind") {
        let mut server_options = Options {
            peer_max_peers: 2,
            ..options("server")
        };
        let mut client = options("client");
        match endpoint.scheme() {
            "shm" => continue,
            "inproc" => {}
            _ => {
                server_options = server_options.plain_server(|_| true);
                client = client.plain_client("user", "password");
            }
        }
        let context = Context::with_config(ContextConfig { io_threads: 2 });
        let server = context.socket(SocketType::Peer, server_options);
        let endpoint = server.bind(endpoint).await.unwrap();

        let closing = restart(client, &context, &endpoint, STARTS, None).await;
        server.unbind(endpoint.clone()).await.unwrap();
        for expected in 0..STARTS * MESSAGES {
            assert_eq!(number(&receive(&server).await), expected, "{endpoint}");
        }

        for close in closing {
            timeout(DEADLINE, close).await.unwrap().unwrap();
        }
        server.close().await.unwrap();
    }
}

/// How the application ends the server.
#[derive(Clone, Copy, Debug)]
enum End {
    Close,
    UnbindAndClose,
    UnbindAndDrop,
}

/// Closing the server ends the connections that still deliver and those that
/// wait for them.
#[tokio::test]
async fn closing_the_server_ends_replaced_and_waiting_connections() {
    let server_options = Options {
        peer_max_peers: 2,
        ..options("server")
    };
    for end in [End::Close, End::UnbindAndClose, End::UnbindAndDrop] {
        for endpoint in endpoints("peer-restart-close") {
            let context = Context::with_config(ContextConfig { io_threads: 2 });
            let server = context.socket(SocketType::Peer, server_options.clone());
            let endpoint = server.bind(endpoint).await.unwrap();

            let closing = restart(options("client"), &context, &endpoint, 6, None).await;
            receive(&server).await;
            let ended = async {
                if !matches!(end, End::Close) {
                    server.unbind(endpoint.clone()).await.unwrap();
                }
                if matches!(end, End::UnbindAndDrop) {
                    drop(server);
                } else {
                    server.close().await.unwrap();
                }
                for close in closing {
                    close.await.unwrap();
                }
            };
            timeout(DEADLINE / 4, ended)
                .await
                .unwrap_or_else(|_| panic!("a connection stays: {endpoint}, {end:?}"));
        }
    }
}

/// Nobody closes the first client. The second one takes over all the same.
#[tokio::test]
async fn a_live_duplicate_is_cut_off() {
    for endpoint in endpoints("peer-duplicate") {
        let context = Context::with_config(ContextConfig { io_threads: 2 });
        let server = context.socket(SocketType::Peer, options("server"));
        let endpoint = server.bind(endpoint).await.unwrap();

        let first = connect(&context, &endpoint).await;
        first.send(numbered(0)).await.unwrap();
        assert_eq!(number(&receive(&server).await), 0, "{endpoint}");

        let second = connect(&context, &endpoint).await;
        second.send(numbered(1)).await.unwrap();
        assert_eq!(number(&receive(&server).await), 1, "{endpoint}");

        first.close().await.unwrap();
        second.close().await.unwrap();
        server.close().await.unwrap();
    }
}
