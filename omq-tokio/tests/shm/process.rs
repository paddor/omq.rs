//! Peers in another process that is killed: what they have sent, what they
//! still held, and what waits for them.

use std::io::Read;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use omq_tokio::blocking::Socket;
use omq_tokio::{Context, Endpoint, Message, SocketType, shm_payload_pool};

use super::{DEADLINE, endpoint, filled, options};

const UNREAD: u32 = 60;

#[derive(Debug)]
struct ChildProcess(Child);

impl ChildProcess {
    fn spawn(role: &str, address: &Endpoint) -> Self {
        Self(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "process::child", "--ignored", "--nocapture"])
                .env("OMQ_SHM_CHILD", role)
                .env("OMQ_SHM_ENDPOINT", address.to_string())
                .stdin(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    fn kill(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for ChildProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "helper invoked by process-lifetime tests"]
fn child() {
    let role = std::env::var("OMQ_SHM_CHILD").unwrap();
    let context = Context::new();
    let kind = match role.as_str() {
        "gatherer" => SocketType::Gather,
        "scatterer" => SocketType::Scatter,
        _ => SocketType::Channel,
    };

    let socket = context.blocking_socket(kind, options().send_hwm(1000));
    socket
        .connect(std::env::var("OMQ_SHM_ENDPOINT").unwrap())
        .unwrap();

    if kind != SocketType::Channel {
        stay_unread(&socket, kind);
        return;
    }

    let held = if role == "reader" {
        socket.recv_timeout(DEADLINE).unwrap()
    } else {
        let pool = shm_payload_pool([(128, 1)]).unwrap();
        socket.send(filled(&pool, 128, 0xa5)).unwrap();

        socket.recv_timeout(DEADLINE).unwrap()
    };

    socket.send(Message::from("held")).unwrap();
    // Keep the live borrowed owner across the parent's SIGKILL.
    let mut instruction = [0; 1];
    let _ = std::io::stdin().read(&mut instruction);
    std::hint::black_box(held);
    socket.close().unwrap();
}

/// Send all messages, or receive none, until the parent kills this process.
fn stay_unread(socket: &Socket, kind: SocketType) {
    if kind == SocketType::Scatter {
        for sequence in 0..UNREAD {
            socket.send(numbered(sequence)).unwrap();
        }
    }

    let _ = std::io::stdin().read(&mut [0; 1]);
}

/// Inline, copied, and referenced payloads in turn.
fn numbered(sequence: u32) -> Message {
    let mut bytes = vec![0x5a; [16, 300, 40_000][sequence as usize % 3]];
    bytes[..4].copy_from_slice(&sequence.to_le_bytes());
    Message::from(bytes)
}

/// The socket holds 8 messages, so most of them are still in shared memory
/// when their sender dies. A slow machine gets more time to put them there.
#[test]
fn what_a_killed_process_has_sent_still_arrives() {
    let mut received = 0;
    for pause in [200, 1000, 5000] {
        received = receive_from_killed(Duration::from_millis(pause));
        if received == UNREAD {
            return;
        }
    }

    assert_eq!(received, UNREAD);
}

fn receive_from_killed(pause: Duration) -> u32 {
    let context = Context::new();
    let gather = context.blocking_socket(SocketType::Gather, options());
    let address = gather.bind(endpoint()).unwrap();
    let mut child = ChildProcess::spawn("scatterer", &address);
    assert_eq!(gather.recv_timeout(DEADLINE).unwrap(), numbered(0));

    std::thread::sleep(pause);
    child.kill();
    std::thread::sleep(Duration::from_millis(100));

    let next = context.blocking_socket(SocketType::Scatter, options());
    next.connect(address).unwrap();
    next.send(Message::from("next")).unwrap();

    // Messages of both peers may alternate.
    let (mut received, mut next_arrived) = (1, false);
    while received < UNREAD || !next_arrived {
        match gather.recv_timeout(Duration::from_secs(1)) {
            Ok(message) if message == Message::from("next") => next_arrived = true,
            Ok(message) => {
                assert_eq!(message, numbered(received));
                received += 1;
            }
            Err(_) => break,
        }
    }

    assert!(next_arrived);
    next.close().unwrap();
    gather.close().unwrap();
    received
}

/// Output for a dead process ends its connection, also when it waits for the
/// room that only this process could make.
#[test]
fn a_killed_process_does_not_hold_up_its_sender() {
    let context = Context::new();
    let scatter = context.blocking_socket(SocketType::Scatter, options());
    let address = scatter.bind(endpoint()).unwrap();
    let mut child = ChildProcess::spawn("gatherer", &address);

    let mut sequence = 0;
    while scatter
        .send_timeout(numbered(sequence), Duration::from_secs(1))
        .is_ok()
    {
        sequence += 1;
    }

    child.kill();
    let gather = context.blocking_socket(SocketType::Gather, options());
    gather.connect(address).unwrap();
    scatter.send_timeout(numbered(9_999), DEADLINE).unwrap();
    while gather.recv_timeout(DEADLINE).unwrap() != numbered(9_999) {}

    gather.close().unwrap();
    scatter.close().unwrap();
}

#[test]
fn reader_process_death_reclaims_shared_pool_and_accepts_reconnection() {
    let context = Context::new();
    let sender = context.blocking_socket(SocketType::Channel, options());
    let address = sender.bind(endpoint()).unwrap();
    let pool = shm_payload_pool([(128, 1)]).unwrap();

    for value in [7, 8] {
        let mut child = ChildProcess::spawn("reader", &address);
        sender.send(filled(&pool, 128, value)).unwrap();
        assert_eq!(
            sender.recv_timeout(DEADLINE).unwrap(),
            Message::from("held")
        );
        assert_eq!(pool.available(), 0);
        child.kill();
        let deadline = Instant::now() + DEADLINE;

        while pool.available() == 0 {
            assert!(
                Instant::now() < deadline,
                "reader death did not return pool credit"
            );
            std::thread::yield_now();
        }
    }

    sender.close().unwrap();
}

#[test]
fn writer_process_death_preserves_borrowed_bytes() {
    let context = Context::new();
    let receiver = context.blocking_socket(SocketType::Channel, options());
    let address = receiver.bind(endpoint()).unwrap();
    let mut child = ChildProcess::spawn("writer", &address);

    let held = receiver.recv_timeout(DEADLINE).unwrap();
    let view = held.part_bytes(0).unwrap();
    receiver.send(Message::from("borrowed")).unwrap();
    assert_eq!(
        receiver.recv_timeout(DEADLINE).unwrap(),
        Message::from("held")
    );

    child.kill();
    receiver.close().unwrap();
    drop(context);
    drop(held);
    assert_eq!(view.as_ref(), &[0xa5; 128]);
}
