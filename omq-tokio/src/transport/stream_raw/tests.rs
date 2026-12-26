use super::*;
use crate::engine::PeerEvent;
use crate::socket::recv::{BlockingRecvWaker, recv_pipe};
use std::time::{Duration, Instant};

pub(super) fn open_socket() -> Arc<SharedRecvPipe> {
    recv_pipe(1, BlockingRecvWaker::new()).0
}

#[tokio::test]
async fn stream_linger_drains_connect_pipe_before_shutdown() {
    let (stream, mut remote) = tokio::io::duplex(16);
    let (events, _event_inbox) = mpsc::channel(1);
    let (completion, _finished) = CompletionProgress::reserve(7);

    let (mut producer, consumer) = crate::engine::send_pipe(2);
    producer.try_send(Message::single("first")).unwrap();
    producer.try_send(Message::single("second")).unwrap();
    let (handle, task) = spawn(stream, events.into(), completion, 2, Some(consumer));

    // Queue shutdown before the current-thread runtime runs the driver.
    handle
        .inbox
        .try_send(PeerDriverCommand::DrainAndClose {
            deadline: Some(Instant::now() + Duration::from_secs(2)),
        })
        .unwrap();

    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), remote.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, b"firstsecond");
    task.await.unwrap();
}

#[tokio::test]
async fn stream_close_joins_without_reading_the_connect_notification() {
    let (stream, mut remote) = tokio::io::duplex(1024);
    let (events, mut event_inbox) = mpsc::channel(1);
    let (completion, finished) = CompletionProgress::reserve(7);
    let (handle, mut task) = spawn(stream, events.into(), completion, 64, None);

    handle.inbox.try_send(PeerDriverCommand::Close).unwrap();
    tokio::time::timeout(Duration::from_millis(500), &mut task)
        .await
        .expect("STREAM terminal notification trapped teardown")
        .unwrap();

    let result = finished.await.unwrap();
    assert_eq!(result.admitted_events, 1);
    assert_eq!(
        result.stream_disconnect,
        crate::engine::peer_completion::StreamDisconnect::Pending
    );
    assert_eq!(result.reason, omq_proto::DisconnectReason::PeerClosed);
    assert_eq!(remote.read(&mut [0; 1]).await.unwrap(), 0);

    let PeerEvent::Event(ZmtpEvent::Message(message)) = event_inbox.recv().await.unwrap().1 else {
        panic!("missing connect notification");
    };

    assert_eq!(message.len(), 1);
    assert_eq!(message.part_slice(0), Some(b"".as_slice()));
    assert!(event_inbox.recv().await.is_none());
}

#[tokio::test]
async fn full_stream_mailbox_keeps_reverse_writes_and_local_shutdown_reachable() {
    for mode in ["close", "cancel", "linger", "drain"] {
        let (stream, mut remote) = tokio::io::duplex(4096);
        let (events, mut event_inbox) = mpsc::channel(1);
        let (completion, finished) = CompletionProgress::reserve(7);
        let (mut handle, mut task) = spawn(stream, events.into(), completion, 64, None);
        handle.data_inbox =
            crate::engine::data_inbox::SenderLanes::default().bind(&handle.data_inbox);

        assert_reverse_write_with_full_mailbox(&handle, &mut remote, &event_inbox).await;
        let admitted = close_with_full_mailbox(mode, &handle, &mut event_inbox).await;

        tokio::time::timeout(Duration::from_millis(500), &mut task)
            .await
            .expect("STREAM full mailbox trapped shutdown")
            .unwrap();
        let result = finished.await.unwrap();
        assert_eq!(result.admitted_events, admitted);
        assert_eq!(
            result.stream_disconnect,
            crate::engine::peer_completion::StreamDisconnect::Pending
        );
    }
}

/// Leave the connect notification admitted in the one-slot mailbox and
/// input pending behind it, then check reverse output still flows.
async fn assert_reverse_write_with_full_mailbox(
    handle: &ActorPeerDriverHandle,
    remote: &mut tokio::io::DuplexStream,
    event_inbox: &mpsc::Receiver<(u64, PeerEvent)>,
) {
    tokio::time::timeout(Duration::from_millis(500), async {
        while event_inbox.len() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    remote.write_all(b"blocked input").await.unwrap();

    handle
        .data_inbox
        .send(PeerDriverData::SendMessage(Message::single("reverse")))
        .await
        .unwrap();
    let mut reverse = [0; 7];
    tokio::time::timeout(Duration::from_millis(500), remote.read_exact(&mut reverse))
        .await
        .expect("STREAM actor admission trapped reverse output")
        .unwrap();
    assert_eq!(&reverse, b"reverse");
}

/// Close the stream the way `mode` names. Returns how many events the
/// actor admitted before close.
async fn close_with_full_mailbox(
    mode: &str,
    handle: &ActorPeerDriverHandle,
    event_inbox: &mut mpsc::Receiver<(u64, PeerEvent)>,
) -> u64 {
    let mut admitted = 1;
    if mode == "drain" {
        event_inbox.recv().await.unwrap();
        let (_, event) = tokio::time::timeout(Duration::from_millis(500), event_inbox.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event, PeerEvent::Event(ZmtpEvent::Message(message))
            if message.part_slice(0) == Some(b"blocked input".as_slice()))
        );
        admitted += 1;
    }

    match mode {
        "cancel" => handle.cancel.cancel(),
        "linger" => {
            // Fill the transport's outbound side while its reader stops.
            handle
                .data_inbox
                .send(PeerDriverData::SendMessage(Message::single(vec![0; 65536])))
                .await
                .unwrap();
            handle
                .inbox
                .send(PeerDriverCommand::DrainAndClose {
                    deadline: Some(Instant::now() + Duration::from_millis(30)),
                })
                .await
                .unwrap();
        }
        _ => handle.inbox.send(PeerDriverCommand::Close).await.unwrap(),
    }

    admitted
}

/// The peer sends without end and doesn't read, so output waits. Once the
/// socket is closed, the input stays with the peer.
#[tokio::test(start_paused = true)]
async fn a_closed_socket_does_not_read_on_while_its_output_waits() {
    const CAPACITY: usize = 1024;

    let (stream, mut remote) = tokio::io::duplex(CAPACITY);
    let (events, mut event_inbox) = mpsc::channel(1);
    // The actor discards what a closed socket receives.
    tokio::spawn(async move { while event_inbox.recv().await.is_some() {} });
    let (completion, _finished) = CompletionProgress::reserve(7);
    let (io, cancel) = (
        crate::context::IoPoolHandle::none(),
        CancellationToken::new(),
    );
    let socket = open_socket();
    let peer = RawPeer {
        peer_id: 7,
        peer_out: events.into(),
        cancel: &cancel,
        completion,
        capacity: 2,
        pool: None,
        send_pipe: None,
        socket: socket.clone(),
        notify: true,
    };
    let (handle, _task) = spawn_on(stream, peer, &io, io.reserve_thread(), Ok);
    let inbox = crate::engine::data_inbox::SenderLanes::default().bind(&handle.data_inbox);
    let output = Message::single(vec![1; 2 * CAPACITY]);
    let output = PeerDriverData::SendMessage(output);
    inbox.send(output).await.unwrap();
    remote.write_all(&[7; 10 * CAPACITY]).await.unwrap();

    socket.close();
    let flood = remote.write_all(&[7; 10 * CAPACITY]);
    let taken = tokio::time::timeout(Duration::from_secs(1), flood).await;
    assert!(taken.is_err(), "reads on");

    let mut received = [0; 2 * CAPACITY];
    remote.read_exact(&mut received).await.unwrap();
    assert_eq!(received, [1; 2 * CAPACITY]);
}

/// A STREAM connection that has sent `output` and closes, and its peer.
fn closing(
    output: Option<&'static str>,
    linger: Option<Duration>,
) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
    let (stream, remote) = tokio::io::duplex(16);
    let (events, mut event_inbox) = mpsc::channel(1);
    let (completion, finished) = CompletionProgress::reserve(7);
    let (mut producer, consumer) = crate::engine::send_pipe(2);
    if let Some(output) = output {
        producer.try_send(Message::single(output)).unwrap();
    }
    let (handle, task) = spawn(stream, events.into(), completion, 2, Some(consumer));
    let deadline = linger.map(|linger| (tokio::time::Instant::now() + linger).into_std());
    let drain = PeerDriverCommand::DrainAndClose { deadline };
    handle.inbox.try_send(drain).unwrap();

    // The actor's side stays until the connection has ended.
    tokio::spawn(async move {
        while event_inbox.recv().await.is_some() {}
        drop((handle, finished));
    });

    (remote, task)
}

async fn assert_ends_within(limit: Duration, task: &mut tokio::task::JoinHandle<()>) {
    let ended = tokio::time::timeout(limit, task).await;
    ended.expect("waits for its peer").unwrap();
}

/// The peer may still send when it gets the end of the output. An end that is
/// gone by then would reset the connection.
#[tokio::test(start_paused = true)]
async fn a_closing_stream_discards_input_until_its_peer_closes() {
    let (mut remote, mut task) = closing(Some("last"), None);
    let mut received = Vec::new();
    remote.read_to_end(&mut received).await.unwrap();
    assert_eq!(received, b"last");

    remote.write_all(&[7; 1000]).await.unwrap();
    assert!(!task.is_finished());
    drop(remote);
    assert_ends_within(Duration::from_millis(1), &mut task).await;
}

/// It waits only for a peer that goes on sending, for some seconds, and no
/// longer than a shorter linger.
#[tokio::test(start_paused = true)]
async fn a_closing_stream_does_not_wait_for_ever_for_its_peer() {
    let (_silent, mut task) = closing(Some("last"), None);
    assert_ends_within(Duration::from_secs(1), &mut task).await;

    for (linger, limit) in [(None, 10_000), (Some(1), 1_000), (Some(1000), 10_000)] {
        let (mut busy, mut task) = closing(Some("last"), linger.map(Duration::from_secs));
        tokio::spawn(async move {
            while busy.write_all(b"input").await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(limit - 100)).await;
        assert!(!task.is_finished(), "{linger:?}");
        assert_ends_within(Duration::from_millis(200), &mut task).await;
    }
}

/// There is no output to protect, and the peer should hear at once that nobody
/// takes its input.
#[tokio::test(start_paused = true)]
async fn a_closing_stream_that_sent_nothing_does_not_wait() {
    let (mut remote, mut task) = closing(None, None);
    let _ = remote.write_all(b"input").await;
    assert_ends_within(Duration::from_millis(1), &mut task).await;
}
