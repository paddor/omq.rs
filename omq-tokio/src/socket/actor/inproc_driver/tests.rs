use super::*;
use crate::engine::{PeerDriverCommand, PeerEvent};
use omq_proto::inproc::InboundFrame;
use omq_proto::proto::SocketType;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Context for PAIR peer 7 with no sinks, routes, or size limit. Also
/// returns the socket receive pipe and its consumer, which must stay
/// alive for the pipe to accept messages.
fn pair_ctx(
    peer_control: mpsc::Sender<(u64, PeerEvent)>,
    peer_out: crate::engine::actor_output::PeerOutput,
    completion: crate::engine::peer_completion::CompletionProgress,
    cancel: CancellationToken,
) -> (
    InprocDriverCtx,
    Arc<crate::socket::recv::SharedRecvPipe>,
    yring::Consumer<Message>,
) {
    let blocking = crate::socket::recv::BlockingRecvWaker::new();
    let (recv, consumer, _, _) = crate::socket::recv::recv_pipe(16, blocking.clone());

    let ctx = InprocDriverCtx {
        peer_out,
        subscriptions: SubscriptionGate::default(),
        completion,
        peer_id: 7,
        cancel,
        settle: crate::transport::inproc::InprocSettle::pair().0,
        max_message_size: None,
        receive: ReceiveRoutes {
            inbound: None,
            recv_sink: None,
            recv_direct: None,
            socket_close_state: recv.clone(),
        },
        send: SendRoutes::new(None, crate::engine::SendPipeLease::default(), None, false),
        outside: RelayOutside {
            peer_control,
            peer_props: omq_proto::proto::command::PeerProperties::default()
                .with_socket_type(SocketType::Pair),
            blocking_recv_waker: blocking,
        },
    };

    (ctx, recv, consumer)
}

/// Spawn the peer task over the given channel ends.
fn spawn_relay(
    inbox: crate::engine::control_inbox::Receiver,
    data_inbox: crate::engine::data_inbox::Receiver,
    in_rx: crate::transport::inproc::RelayReceiver,
    out: crate::transport::inproc::RelaySender,
    ctx: InprocDriverCtx,
) -> tokio::task::JoinHandle<()> {
    let channels = InprocChannels {
        out,
        in_rx,
        data_inbox,
        inbox,
    };

    tokio::spawn(inproc_peer_driver(channels, ctx))
}

fn unknown_command(name: &'static str) -> InboundFrame {
    InboundFrame::Command(Box::new(omq_proto::proto::Command::Unknown {
        name: name.into(),
        body: bytes::Bytes::new(),
    }))
}

#[tokio::test]
async fn inproc_completion_joins_with_its_handshake_mailbox_full() {
    let (commands, inbox) = crate::engine::control_inbox::channel(1);
    let (_data, data_inbox) = crate::engine::data_inbox::channel(1);
    let (_incoming, in_rx) = crate::transport::inproc::relay_channel(1);
    let (out, mut outgoing) = crate::transport::inproc::relay_channel(1);
    let (peer_out, mut events) = mpsc::channel(1);
    let (completion, finished) = crate::engine::peer_completion::CompletionProgress::reserve(7);
    let (ctx, _recv, _consumer) = pair_ctx(
        peer_out.clone(),
        peer_out.into(),
        completion,
        CancellationToken::new(),
    );
    commands.try_send(PeerDriverCommand::Close).unwrap();

    let mut task = spawn_relay(inbox, data_inbox, in_rx, out, ctx);
    let result = tokio::time::timeout(Duration::from_millis(100), &mut task).await;

    if result.is_err() {
        task.abort();
    }

    result
        .expect("inproc closure waited for data-mailbox credit")
        .unwrap();

    let result = finished.await.unwrap();
    assert_eq!(result.admitted_events, 1);
    assert_eq!(result.reason, omq_proto::DisconnectReason::PeerClosed);
    assert!(outgoing.recv().await.is_none());
    assert!(matches!(
        events.recv().await.unwrap().1,
        PeerEvent::Event(ZmtpEvent::HandshakeSucceeded { .. })
    ));
    assert!(events.recv().await.is_none());
}

#[tokio::test]
async fn inproc_completion_counts_only_admitted_commands_and_messages() {
    for mode in ["close", "cancel", "abort"] {
        let (commands, inbox) = crate::engine::control_inbox::channel(1);
        let (_data, data_inbox) = crate::engine::data_inbox::channel(1);
        let (incoming, in_rx) = crate::transport::inproc::relay_channel(2);
        let (out, _outgoing) = crate::transport::inproc::relay_channel(1);
        let (peer_out, mut events) = mpsc::channel(2);

        let (completion, finished) = crate::engine::peer_completion::CompletionProgress::reserve(7);
        let cancel = CancellationToken::new();
        let (ctx, _recv, _consumer) = pair_ctx(
            peer_out.clone(),
            peer_out.into(),
            completion,
            cancel.clone(),
        );

        let mut task = spawn_relay(inbox, data_inbox, in_rx, out, ctx);
        assert!(matches!(
            events.recv().await.unwrap().1,
            PeerEvent::Event(ZmtpEvent::HandshakeSucceeded { .. })
        ));

        // Admit one command and one message, then stop the task by `mode`.
        commands
            .try_send(PeerDriverCommand::ActivateDataPlane)
            .unwrap();
        incoming.try_send(unknown_command("OLDER")).unwrap();
        incoming
            .try_send(InboundFrame::Message(Message::single("last")))
            .unwrap();

        tokio::time::timeout(Duration::from_millis(500), async {
            while events.len() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        match mode {
            "cancel" => cancel.cancel(),
            "abort" => task.abort(),
            _ => commands.try_send(PeerDriverCommand::Close).unwrap(),
        }

        let result = tokio::time::timeout(Duration::from_millis(500), &mut task)
            .await
            .expect("inproc completion waited for its admitted prefix to drain");

        if mode == "abort" {
            assert!(result.unwrap_err().is_cancelled());
        } else {
            result.unwrap();
        }

        let completion = finished.await.unwrap();
        assert_eq!(completion.admitted_events, 3);
        assert_eq!(
            matches!(completion.reason, omq_proto::DisconnectReason::Error(_)),
            mode == "abort"
        );
        assert!(matches!(events.recv().await.unwrap().1,
            PeerEvent::Event(ZmtpEvent::Command(omq_proto::proto::Command::Unknown { name, .. }))
                if name == "OLDER"));
        assert!(matches!(events.recv().await.unwrap().1,
            PeerEvent::Event(ZmtpEvent::Message(message)) if message.part_slice(0) == Some(b"last".as_slice())));
        assert!(events.recv().await.is_none());
    }
}

#[tokio::test]
async fn inproc_control_progresses_while_actor_data_is_full() {
    for mode in ["actor", "sink", "port"] {
        let (commands, inbox) = crate::engine::control_inbox::channel(1);
        let (_data, data_inbox) = crate::engine::data_inbox::channel(1);
        let (incoming, in_rx) = crate::transport::inproc::relay_channel(2);
        let (out, _outgoing) = crate::transport::inproc::relay_channel(1);
        let (control, mut events) = mpsc::channel(4);

        let (sender, _actor_data) = fanring::mpsc::channel_with_policy(1);
        let mut peer_out = crate::engine::actor_output::PeerOutput::actor(sender);
        peer_out
            .try_send(7, Message::single("occupied"), false)
            .unwrap();

        let (completion, finished) = crate::engine::peer_completion::CompletionProgress::reserve(7);
        let cancel = CancellationToken::new();
        let (mut ctx, recv, _consumer) = pair_ctx(control, peer_out, completion, cancel.clone());

        // Fill every receive route `mode` can use, so data stays blocked.
        for _ in 0..16 {
            recv.try_send(Message::single("occupied")).unwrap();
        }

        ctx.receive.inbound = (mode == "port").then(crate::transport::inproc::InprocPort::new);
        if let Some(port) = &ctx.receive.inbound {
            port.open(crate::transport::inproc::OpenPort {
                sink: crate::engine::RecvSink::Channel(recv.clone()),
                identity: None,
                max_message_size: None,
                cancel,
            });
        }

        ctx.receive.recv_sink =
            (mode == "sink").then(|| crate::engine::RecvSink::Channel(recv.clone()));
        let task = spawn_relay(inbox, data_inbox, in_rx, out, ctx);

        events.recv().await.unwrap();
        commands
            .try_send(PeerDriverCommand::ActivateDataPlane)
            .unwrap();
        incoming
            .try_send(InboundFrame::Message(Message::single("blocked")))
            .unwrap();
        tokio::task::yield_now().await;
        incoming.try_send(unknown_command("CONTROL")).unwrap();

        let event = tokio::time::timeout(Duration::from_millis(500), events.recv())
            .await
            .expect("data backpressure buried inproc control")
            .unwrap();
        assert!(matches!(event.1, PeerEvent::Event(ZmtpEvent::Command(_))));
        commands.try_send(PeerDriverCommand::Close).unwrap();
        tokio::time::timeout(Duration::from_millis(500), task)
            .await
            .expect("data backpressure blocked local close")
            .unwrap();
        assert_eq!(finished.await.unwrap().admitted_events, 2);
    }
}

/// A closing socket can ask a connection to end before it handled the
/// handshake. The connection is never activated then, and the route's queue
/// that it borrowed never drains.
#[tokio::test]
async fn close_before_activation_ends_the_peer_and_returns_its_queue() {
    let (commands, inbox) = crate::engine::control_inbox::channel(1);
    let (_data, data_inbox) = crate::engine::data_inbox::channel(1);
    let (_incoming, in_rx) = crate::transport::inproc::relay_channel(1);
    let (out, _outgoing) = crate::transport::inproc::relay_channel(1);
    let (peer_out, mut events) = mpsc::channel(2);
    let (completion, finished) = crate::engine::peer_completion::CompletionProgress::reserve(7);
    let (mut ctx, _recv, _consumer) = pair_ctx(
        peer_out.clone(),
        peer_out.into(),
        completion,
        CancellationToken::new(),
    );
    let (_queue, rx) = crate::engine::send_pipe(4);
    let home = crate::engine::SendPipeHome::new(rx);
    let port = crate::transport::inproc::InprocPort::new();
    let sender = crate::transport::inproc::InprocSender::new(port, home.lend().unwrap());
    ctx.send.outbound = Some(sender.clone());

    let task = spawn_relay(inbox, data_inbox, in_rx, out, ctx);
    assert!(matches!(
        events.recv().await.unwrap().1,
        PeerEvent::Event(ZmtpEvent::HandshakeSucceeded { .. })
    ));
    commands
        .try_send(PeerDriverCommand::DrainAndClose { deadline: None })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the peer waited for an activation")
        .unwrap();
    assert_eq!(
        finished.await.unwrap().reason,
        omq_proto::DisconnectReason::PeerClosed
    );
    sender.return_backlog();
    assert!(home.lend().is_some());
}

/// A connection that holds back a message for the full ring of its socket.
struct Blocked {
    recv: Arc<crate::socket::recv::SharedRecvPipe>,
    port: Arc<crate::transport::inproc::InprocPort>,
    partner_port: Arc<crate::transport::inproc::InprocPort>,
    incoming: crate::transport::inproc::RelaySender,
    outgoing: crate::transport::inproc::RelayReceiver,
    task: tokio::task::JoinHandle<()>,
    _alive: Alive,
}

/// The other ends of a running connection.
struct Alive {
    _commands: crate::engine::control_inbox::Sender,
    _data: crate::engine::data_inbox::Sender,
    _events: mpsc::Receiver<(u64, PeerEvent)>,
    _receive: [yring::Consumer<Message>; 2],
}

async fn blocked_connection() -> Blocked {
    let (commands, inbox) = crate::engine::control_inbox::channel(1);
    let (data, data_inbox) = crate::engine::data_inbox::channel(1);
    let (incoming, in_rx) = crate::transport::inproc::relay_channel(2);
    let (out, outgoing) = crate::transport::inproc::relay_channel(1);
    let (peer_out, mut events) = mpsc::channel(4);
    let (completion, _finished) = crate::engine::peer_completion::CompletionProgress::reserve(7);
    let cancel = CancellationToken::new();
    let (mut ctx, recv, consumer) = pair_ctx(
        peer_out.clone(),
        peer_out.into(),
        completion,
        cancel.clone(),
    );

    let (producer, unread) = yring::spsc(1);
    let port = crate::transport::inproc::InprocPort::new();
    port.open(crate::transport::inproc::OpenPort {
        sink: crate::engine::RecvSink::Yring(crate::engine::YringSink {
            producer,
            signal: Box::new(|| {}),
            space: Arc::new(crate::engine::signal::StateSignal::new()),
        }),
        identity: None,
        max_message_size: None,
        cancel,
    });
    while port.try_send(Message::single("unread")).is_ok() {}
    ctx.receive.inbound = Some(port.clone());
    let partner_port = crate::transport::inproc::InprocPort::new();
    ctx.send.partner_port = Some(partner_port.clone());

    let task = spawn_relay(inbox, data_inbox, in_rx, out, ctx);
    events.recv().await.unwrap();
    commands
        .try_send(PeerDriverCommand::ActivateDataPlane)
        .unwrap();
    fill(&incoming).await;

    Blocked {
        recv,
        port,
        partner_port,
        incoming,
        outgoing,
        task,
        _alive: Alive {
            _commands: commands,
            _data: data,
            _events: events,
            _receive: [consumer, unread],
        },
    }
}

/// Send until the connection takes no more. Returns how many it took.
async fn fill(incoming: &crate::transport::inproc::RelaySender) -> usize {
    let mut sent = 0;
    for _ in 0..16 {
        let message = InboundFrame::Message(Message::single("held back"));
        sent += usize::from(incoming.try_send(message).is_ok());
        tokio::task::yield_now().await;
    }
    sent
}

/// During linger a closed socket keeps its receive queues, and nobody reads
/// them. A connection that waited for space there never saw its partner leave,
/// so the route was not dialed again and the close did not end.
#[tokio::test]
async fn closed_socket_ends_a_blocked_connection_once_the_partner_left() {
    for partner_leaves_first in [true, false] {
        let blocked = blocked_connection().await;
        let partner = (blocked.incoming, blocked.outgoing);
        if partner_leaves_first {
            drop(partner);
            tokio::task::yield_now().await;
            blocked.recv.close();
        } else {
            blocked.recv.close();
            tokio::task::yield_now().await;
            drop(partner);
        }

        tokio::time::timeout(Duration::from_secs(5), blocked.task)
            .await
            .expect("the connection waits for space in a closed socket")
            .unwrap();
    }
}

/// When both sockets of a connection closed with full queues, each side holds
/// back a message and nobody frees space. Neither may wait for the other.
#[tokio::test]
async fn closed_socket_ends_a_blocked_connection_once_the_partner_is_blocked_too() {
    use crate::transport::inproc::InprocPort;
    use futures::FutureExt as _;

    for partner_ends in [InprocPort::abandon, InprocPort::close] {
        let blocked = blocked_connection().await;
        partner_ends(&blocked.partner_port);
        tokio::task::yield_now().await;
        assert!(!blocked.task.is_finished(), "the socket still receives");
        assert!(blocked.port.left().now_or_never().is_none());

        blocked.recv.close();
        tokio::time::timeout(Duration::from_secs(5), async {
            blocked.port.left().await;
            blocked.task.await.unwrap();
        })
        .await
        .expect("the connection waits for a partner that takes nothing");
    }
}

/// The next socket at this endpoint can still take what the partner sends.
#[tokio::test]
async fn closed_socket_takes_nothing_more_from_a_live_partner() {
    let blocked = blocked_connection().await;
    blocked.recv.close();
    tokio::task::yield_now().await;

    assert_eq!(fill(&blocked.incoming).await, 0);
    assert!(!blocked.task.is_finished());
    // The partner learns that it need not wait for this side.
    tokio::time::timeout(Duration::from_secs(5), blocked.port.left())
        .await
        .expect("a full queue of a closed socket is abandoned");
}
