//! Process fixture driven by scripts/test-iroh-isolated.py in separate networks.
use super::*;
use omq_proto::{Message, Options, SocketType};
use std::io::Write;
use std::time::Duration;

fn report(message: &str) {
    println!("IROH_TEST {message}");
    std::io::stdout().flush().unwrap();
}

async fn command() {
    let line = tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        assert!(std::io::stdin().read_line(&mut line).unwrap() > 0);
        line
    })
    .await
    .unwrap();
    assert_eq!(line.trim(), "continue");
}

fn configuration(seed: u8, mode: &str) -> Options {
    let mut opts = Options {
        iroh: options(seed),
        ..Options::default().send_hwm(2).recv_hwm(2)
    };
    if mode == "mdns" || mode == "migration" {
        opts.iroh.discovery = MDNS_ONLY;
    }
    if mode == "relay" || mode == "migration" {
        let url = std::env::var("OMQ_IROH_RELAY").unwrap();
        opts.iroh.relay_mode = IrohRelayMode::Custom;
        opts.iroh.set_relay_url(&url).unwrap();
        opts.iroh.set_connect_relay(&url).unwrap();
    }
    if seed == 122 && (mode == "direct" || mode == "migration") {
        opts.iroh.connect_addr = Some(
            std::env::var("OMQ_IROH_SERVER_ADDR")
                .unwrap()
                .parse()
                .unwrap(),
        );
    }
    opts
}

async fn install_node(registry: &Registry, opts: &Options, mode: &str) -> Arc<Node> {
    let node = registry.acquire(&opts.iroh).unwrap();
    let mut builder = config::builder(&opts.iroh).unwrap().clear_ip_transports();
    if mode != "relay" {
        builder = builder.bind_addr("0.0.0.0:33445").unwrap();
    }
    let endpoint = builder.bind().await.unwrap();
    if mode == "relay" || mode == "migration" {
        endpoint.online().await;
    }
    if mode == "relay" {
        assert_eq!(endpoint.addr().ip_addrs().count(), 0);
    }
    node.endpoint.set(endpoint.clone()).unwrap();
    node.runtime.spawn(accept::run(
        endpoint,
        Arc::downgrade(&node),
        node.cancel.clone(),
    ));
    node
}

fn body(sequence: u32) -> Message {
    Message::multipart([
        sequence.to_be_bytes().to_vec(),
        vec![],
        vec![sequence as u8; 65_536],
    ])
}

async fn peer(role: &str, mode: &str) {
    let registry = Arc::new(Registry::default());
    let server = role == "server";
    let opts = configuration(if server { 121 } else { 122 }, mode);
    let node = install_node(&registry, &opts, mode).await;
    let socket = typed_socket(
        registry.clone(),
        opts,
        if server {
            SocketType::Rep
        } else {
            SocketType::Req
        },
    );
    let mut monitor = socket.monitor();
    if server {
        socket.bind("iroh://*/isolated").await.unwrap();
        report("BOUND");
    } else {
        let address =
            omq_proto::IrohAddress::new(Some(options(121).public_key().unwrap()), "isolated")
                .unwrap();
        socket
            .connect(omq_proto::Endpoint::Iroh(address))
            .await
            .unwrap();
    }
    exchange(&socket, server).await;
    while let Ok(event) = monitor.try_recv() {
        assert!(
            !matches!(event, omq_proto::MonitorEvent::Disconnected { .. }),
            "path recovery must preserve the established session"
        );
    }
    // The final reply is acknowledged before the server tears down.
    if server {
        assert_eq!(socket.recv().await.unwrap(), Message::single("done"));
    } else {
        socket.send(Message::single("done")).await.unwrap();
    }
    report("PASS");
    if !server {
        command().await;
    }
    socket.close().await.unwrap();
    drop(node);
    if let Some(closing) = registry.shutdown() {
        closing.await;
    }
}

async fn relay() {
    let mut config = iroh_relay::server::ServerConfig::default();
    config.relay = Some(iroh_relay::server::RelayConfig::new(([0, 0, 0, 0], 33446)));
    let relay = iroh_relay::server::Server::spawn(config).await.unwrap();
    report("BOUND");
    command().await;
    relay.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "separate-container fixture: use scripts/test-iroh-isolated.py"]
async fn isolated_network_peer() {
    let role = std::env::var("OMQ_IROH_ROLE").expect("runner must provide role");
    tokio::time::timeout(Duration::from_secs(90), async {
        if role == "relay" {
            relay().await;
        } else {
            peer(&role, &std::env::var("OMQ_IROH_MODE").unwrap()).await;
        }
    })
    .await
    .unwrap();
}

async fn exchange(socket: &crate::Socket, server: bool) {
    for sequence in 0..32 {
        if !server && sequence == 8 {
            report("READY");
            command().await;
            report("RESUMING");
        }
        let message = body(sequence);
        if server {
            assert_eq!(socket.recv().await.unwrap(), message);
            socket.send(message).await.unwrap();
        } else {
            socket.send(message.clone()).await.unwrap();
            assert_eq!(socket.recv().await.unwrap(), message);
        }
    }
}
