//! A peer that hangs: its process keeps the connection open, but is stopped.
//! Heartbeats find that out also after the socket has ended.

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use omq_tokio::{Endpoint, Message, Options, Socket, SocketType};

/// The peer has 10 seconds to take output, and a close waits as long before it
/// gives up its input.
const TIMEOUT: Duration = Duration::from_secs(40);
/// More than the small kernel buffers of one connection hold.
const LARGE: usize = 1024 * 1024;
const BUFFER: usize = 4096;
const PEER_ENDPOINT: &str = "OMQ_LINGER_FROZEN_ENDPOINT";
const PEER_SENDS: &str = "OMQ_LINGER_FROZEN_SENDS";

struct Peer(Child);

impl Peer {
    fn spawn(endpoint: &Endpoint, sends: bool) -> Self {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "frozen::peer_process", "--ignored"])
            .env(PEER_ENDPOINT, endpoint.to_string())
            .stdout(Stdio::null());
        if sends {
            command.env(PEER_SENDS, "1");
        }

        Self(command.spawn().unwrap())
    }

    fn freeze(&self) {
        let process = Pid::from_raw(self.0.id().try_into().unwrap());
        kill(process, Signal::SIGSTOP).unwrap();
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
#[ignore = "the peer of the other tests, which start and stop it"]
async fn peer_process() {
    let options = Options::default().recv_buffer_size(BUFFER);
    let peer = Socket::new(SocketType::Dealer, options);
    let endpoint = std::env::var(PEER_ENDPOINT).unwrap();
    peer.connect(endpoint).await.unwrap();
    while std::env::var_os(PEER_SENDS).is_some() {
        peer.send(Message::single("unread")).await.unwrap();
    }
    std::future::pending::<()>().await;
}

async fn ends(endpoint: Endpoint, closes: bool, unread: bool, output: usize) {
    let scheme = endpoint.scheme();
    let options = Options::default()
        .linger_forever()
        .recv_hwm(4)
        .send_hwm(100)
        .send_buffer_size(BUFFER)
        .heartbeat_interval(Duration::from_millis(100))
        .heartbeat_timeout(Duration::from_secs(5));
    let socket = Socket::new(SocketType::Dealer, options);
    let endpoint = socket.bind(endpoint).await.unwrap();
    let peer = Peer::spawn(&endpoint, unread);
    socket.wait_connected(1, TIMEOUT).await.unwrap();
    if unread {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    peer.freeze();
    let message = Message::single(vec![0; LARGE]);
    for _ in 0..output {
        let sent = tokio::time::timeout(TIMEOUT, socket.send(message.clone())).await;
        sent.expect("room for the output").unwrap();
    }

    let mut monitor = socket.monitor();
    if closes {
        tokio::spawn(socket.close());
    } else {
        drop(socket);
    }
    let ended = super::mutual::ended(&mut monitor);
    assert!(
        tokio::time::timeout(TIMEOUT, ended).await.is_ok(),
        "{scheme}: closes: {closes}, unread messages: {unread}, output: {output}"
    );
}

/// The PING cannot get past the output that the peer doesn't take. A single
/// message is with the connection already when the socket ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heartbeats_end_a_socket_whose_peer_hangs() {
    let mut sockets = Vec::new();
    for closes in [false, true] {
        for (unread, output) in [(false, 1), (false, 10), (true, 1), (true, 10)] {
            let test = format!("linger-frozen-{closes}-{unread}-{output}");
            for endpoint in super::mutual::endpoints(&test) {
                if endpoint.scheme() != "dart" {
                    sockets.push(tokio::spawn(ends(endpoint, closes, unread, output)));
                }
            }
        }
    }
    for socket in sockets {
        socket.await.unwrap();
    }
}
