//! Input that ends a connection in the same read as the peer's READY.

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// What a PULL driver reports of a peer that sends `input` right behind its
/// READY. The actor activates it only then.
async fn events_behind_ready(input: impl FnOnce(&mut Connection) -> Vec<u8>) -> Vec<PeerEvent> {
    let (server_stream, mut client_stream) = tokio::io::duplex(64 * 1024);
    let server = Connection::new(ConnectionConfig::new(Role::Server, SocketType::Pull));
    let (inbox, inbox_rx) = mpsc::channel(16);
    let (events_tx, mut events_rx) = mpsc::channel::<(u64, PeerEvent)>(16);
    let cancel = CancellationToken::new();
    let driver = ConnectionDriver::new(server_stream, server, inbox_rx, events_tx, 0, cancel);
    tokio::spawn(Box::pin(driver.run()));

    let config = ConnectionConfig::new(Role::Client, SocketType::Push);
    let mut client = Connection::new(config.identity(Bytes::from_static(b"x")));
    let greeting = drain_transmit(&mut client);
    client_stream.write_all(&greeting).await.unwrap();
    let mut buf = vec![0u8; 4096];
    while !client.is_ready() {
        let n = client_stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "server closed before handshake");
        client
            .handle_input(Bytes::copy_from_slice(&buf[..n]))
            .unwrap();
    }

    // One write, so that the driver gets it in one read.
    let mut wire = drain_transmit(&mut client);
    wire.extend_from_slice(&input(&mut client));
    client_stream.write_all(&wire).await.unwrap();

    let mut events = Vec::new();
    while let Some((_, event)) = events_rx.recv().await {
        if matches!(event, PeerEvent::Event(Event::HandshakeSucceeded { .. })) {
            _ = inbox.send(PeerDriverCommand::ActivateDataPlane).await;
        }
        let closed = matches!(event, PeerEvent::Closed { .. });
        events.push(event);
        if closed {
            break;
        }
    }

    events
}

/// `handle_input` processes READY (queuing `HandshakeSucceeded`) then returns
/// `Err` on ERROR. The driver must drain pending events before propagating the
/// error so `HandshakeSucceeded` is not lost.
#[tokio::test]
async fn an_error_does_not_hide_the_handshake() {
    let events = events_behind_ready(|client| {
        let reason = "boom".into();
        client.send_command(&Command::Error { reason }).unwrap();
        drain_transmit(client)
    });

    let events = events.await;
    assert!(
        matches!(
            &events[..],
            [
                PeerEvent::Event(Event::HandshakeSucceeded { .. }),
                PeerEvent::Closed { error: Some(_) }
            ]
        ),
        "{events:?}"
    );
}

/// The peer has sent the message before the invalid frame.
#[tokio::test]
async fn a_message_in_front_of_invalid_input_arrives() {
    const RESERVED_FLAGS: &[u8] = &[0xff, 0];

    let events = events_behind_ready(|client| {
        client.send_message(&Message::single("first")).unwrap();
        let mut wire = drain_transmit(client);
        wire.extend_from_slice(RESERVED_FLAGS);
        wire
    });

    let events = events.await;
    assert!(
        matches!(
            &events[..],
            [
                PeerEvent::Event(Event::HandshakeSucceeded { .. }),
                PeerEvent::Event(Event::Message(message)),
                PeerEvent::Closed { error: Some(_) }
            ] if message.byte_len() == 5
        ),
        "{events:?}"
    );
}
