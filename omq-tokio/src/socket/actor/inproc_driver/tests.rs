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
        messages: ConnectionMessages::default(),
        outside: RelayOutside {
            peer_control,
            peer_props: Arc::new(
                omq_proto::proto::command::PeerProperties::default()
                    .with_socket_type(SocketType::Pair),
            ),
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

/// The relay of PEER client "client", up to the point where it delivers.
struct PeerRelay {
    incoming: crate::transport::inproc::RelaySender,
    outgoing: crate::transport::inproc::RelayReceiver,
    task: tokio::task::JoinHandle<()>,
    commands: crate::engine::control_inbox::Sender,
    data: crate::engine::data_inbox::Sender,
    events: mpsc::Receiver<(u64, PeerEvent)>,
}

const CLIENT: bytes::Bytes = bytes::Bytes::from_static(b"client");

impl PeerRelay {
    /// Connect, and activate the data plane without letting the relay run.
    fn connect(routes: &mut crate::socket::peer_recv::PeerRecvRoutes) -> Self {
        Self::connect_with_pipe(routes, crate::engine::SendPipeLease::default())
    }

    fn connect_with_pipe(
        routes: &mut crate::socket::peer_recv::PeerRecvRoutes,
        pipe: crate::engine::SendPipeLease,
    ) -> Self {
        let (commands, inbox) = crate::engine::control_inbox::channel(1);
        let (data, data_inbox) = crate::engine::data_inbox::channel(1);
        let data = crate::engine::data_inbox::SenderLanes::default().bind(&data);
        let (incoming, in_rx) = crate::transport::inproc::relay_channel(16);
        let (out, outgoing) = crate::transport::inproc::relay_channel(1);
        let (peer_out, events) = mpsc::channel(1);
        let (completion, _) = crate::engine::peer_completion::CompletionProgress::reserve(7);
        let cancel = CancellationToken::new();
        let actor = peer_out.clone().into();
        let (mut ctx, ..) = pair_ctx(peer_out, actor, completion, cancel.clone());
        ctx.send = SendRoutes::new(None, pipe, None, false);

        let task = spawn_relay(inbox, data_inbox, in_rx, out, ctx);
        let sink = crate::engine::RecvSink::Peer(routes.register(CLIENT, cancel).unwrap());
        let activation = PeerDriverCommand::ActivateWithRecvSink(Box::new(sink));
        commands.try_send(activation).unwrap();

        Self {
            incoming,
            outgoing,
            task,
            commands,
            data,
            events,
        }
    }

    /// The client closed its socket. What it sent waits in the relay.
    fn close_partner(&mut self) {
        (self.incoming, _) = crate::transport::inproc::relay_channel(1);
        (_, self.outgoing) = crate::transport::inproc::relay_channel(1);
    }

    /// Wait until the relay reported its handshake.
    async fn reported(mut self) -> Self {
        self.events.recv().await.unwrap();
        self
    }

    fn send(&self, bodies: std::ops::Range<u8>) {
        for body in bodies {
            let message = InboundFrame::Message(Message::from_slice(&[body]));
            self.incoming.try_send(message).unwrap();
        }
    }
}

/// The socket side of `peer_recv` with `recv_hwm` 4.
fn peer_socket() -> (
    crate::socket::peer_recv::PeerRecvRoutes,
    Arc<crate::engine::receive_cell::ReceiveCell<crate::socket::peer_recv::PeerReceiver>>,
) {
    let blocking = crate::socket::recv::BlockingRecvWaker::new();
    let mut handles = crate::socket::recv::SpscHandles::new(blocking, false);
    let routes = handles.init_peer_recv(4, &omq_proto::Options::default());

    (routes, handles.peer_recv.unwrap())
}

/// The bodies of the next `count` messages. The relays run while it waits.
async fn receive_bodies(
    receiver: &crate::engine::receive_cell::ReceiveCell<crate::socket::peer_recv::PeerReceiver>,
    count: usize,
) -> Vec<u8> {
    let mut bodies = Vec::new();
    let receive = async {
        while bodies.len() < count {
            let message = receiver.lock().try_recv();
            match message {
                Ok(message) => bodies.push(message.part_slice(1).unwrap()[0]),
                Err(_) => tokio::task::yield_now().await,
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(5), receive).await;
    bodies
}

/// A PEER client can close and connect again before the relays of its earlier
/// connections moved their messages or even reported their handshakes, also
/// behind a full receive queue.
#[tokio::test]
async fn replaced_connections_deliver_what_they_took_in() {
    for (partner_left, reported) in [(true, true), (true, false), (false, true), (false, false)] {
        let (mut routes, receiver) = peer_socket();
        let mut replaced = Vec::new();
        for connection in 0..3 {
            let mut relay = PeerRelay::connect(&mut routes);
            if reported {
                relay = relay.reported().await;
            }
            relay.send(connection * 8..(connection + 1) * 8);
            replaced.push(relay);
        }
        let current = PeerRelay::connect(&mut routes).reported().await;
        current.send(24..32);
        if partner_left {
            replaced.iter_mut().for_each(PeerRelay::close_partner);
        }

        let bodies = receive_bodies(&receiver, 32).await;
        assert_eq!(bodies, (0..32).collect::<Vec<_>>());
        for relay in replaced {
            tokio::time::timeout(Duration::from_secs(5), relay.task)
                .await
                .expect("a replaced connection ends")
                .unwrap();
        }
        assert!(!current.task.is_finished());
        drop((current.commands, current.events));
    }
}

/// A client can close before the socket answers it. Neither an answer nor a
/// command that cannot reach it may end the relay while its messages wait.
#[tokio::test]
async fn output_for_a_closed_partner_loses_none_of_its_messages() {
    for (command, replaced) in [(false, false), (false, true), (true, false), (true, true)] {
        let (mut routes, receiver) = peer_socket();
        let mut relay = PeerRelay::connect(&mut routes).reported().await;
        relay.send(0..8);
        relay.close_partner();
        if command {
            let command = omq_proto::proto::Command::Subscribe(CLIENT);
            let command = PeerDriverCommand::SendCommand(command);
            relay.commands.send(command).await.unwrap();
        } else {
            // The relay takes and drops every answer. A sender may wait.
            for _ in 0..4 {
                let answer = Message::single("answer");
                let answer = crate::engine::PeerDriverData::SendMessage(answer);
                let sent = tokio::time::timeout(Duration::from_secs(5), relay.data.send(answer));
                sent.await.expect("the relay takes answers").unwrap();
            }
        }
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(!relay.task.is_finished(), "the receive queue is full");

        let _current = replaced.then(|| PeerRelay::connect(&mut routes));
        assert_eq!(receive_bodies(&receiver, 8).await, [0, 1, 2, 3, 4, 5, 6, 7]);
        tokio::time::timeout(Duration::from_secs(5), relay.task)
            .await
            .expect("the relay ends with its last message")
            .unwrap();
    }
}

/// The queue of a connect route outlives its connections. The relay takes one
/// batch from it before it learns that the partner is gone.
#[tokio::test]
async fn a_closed_partner_leaves_the_queue_of_its_route() {
    const QUEUED: usize = crate::routing::OUTBOUND_BATCH_MAX_MSGS + 1;
    let (mut routes, receiver) = peer_socket();
    let (mut queue, consumer) = crate::engine::send_pipe(2 * QUEUED);
    let home = crate::engine::SendPipeHome::new(consumer);
    for _ in 0..QUEUED {
        queue.try_send(Message::single("queued")).unwrap();
    }

    let mut relay = PeerRelay::connect_with_pipe(&mut routes, home.lend().unwrap());
    relay.send(0..8);
    relay.close_partner();
    let relay = relay.reported().await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!relay.task.is_finished(), "the receive queue is full");
    assert!(home.holds_messages(), "the next connection takes them");
    assert_eq!(receive_bodies(&receiver, 8).await, [0, 1, 2, 3, 4, 5, 6, 7]);
}

/// A client can start again while its last socket still closes. The rest of its
/// messages comes after the replacement.
#[tokio::test]
async fn a_replaced_connection_waits_for_a_partner_that_still_closes() {
    let (mut routes, receiver) = peer_socket();
    let mut replaced = PeerRelay::connect(&mut routes).reported().await;
    let current = PeerRelay::connect(&mut routes).reported().await;
    current.send(24..28);

    for part in 0..3 {
        // Its socket would drop the rest once this side is gone.
        let ended = futures::FutureExt::now_or_never(replaced.outgoing.recv());
        assert!(ended.is_none(), "the partner still closes");
        replaced.send(part * 8..(part + 1) * 8);
        let expected: Vec<u8> = (part * 8..(part + 1) * 8).collect();
        assert_eq!(receive_bodies(&receiver, 8).await, expected);
    }
    replaced.close_partner();

    assert_eq!(receive_bodies(&receiver, 4).await, [24, 25, 26, 27]);
}

/// Two live clients with one identity: the first one ends, whether it goes on
/// sending or not.
#[tokio::test(start_paused = true)]
async fn a_replaced_connection_ends_although_its_partner_stays() {
    for sends in [false, true] {
        let (mut routes, receiver) = peer_socket();
        let mut replaced = PeerRelay::connect(&mut routes).reported().await;
        let current = PeerRelay::connect(&mut routes).reported().await;
        current.send(1..2);

        let sender = replaced.incoming.clone();
        let sending = tokio::spawn(async move {
            let message = || InboundFrame::Message(Message::from_slice(&[0]));
            while sends && sender.send(message()).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        let next = async {
            loop {
                match receiver.lock().try_recv() {
                    Ok(message) if message.part_slice(1) == Some([1].as_slice()) => break,
                    _ => {}
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), next)
            .await
            .expect("the new connection waits for ever");
        assert!(replaced.outgoing.recv().await.is_none());
        replaced.task.await.unwrap();
        sending.await.unwrap();
    }
}

/// What waits for the receive queue goes with the socket.
#[tokio::test]
async fn replaced_connections_end_with_their_socket() {
    for close in [true, false] {
        let (mut routes, receiver) = peer_socket();
        let mut relays = Vec::new();
        for _ in 0..3 {
            let relay = PeerRelay::connect(&mut routes).reported().await;
            relay.send(0..8);
            relays.push(relay);
        }
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(relays.iter().all(|relay| !relay.task.is_finished()));

        if close {
            routes.close_receive();
        } else {
            receiver.lock().shutdown();
        }
        relays.pop();
        for relay in relays {
            tokio::time::timeout(Duration::from_secs(5), relay.task)
                .await
                .expect("the socket is gone")
                .unwrap();
        }
    }
}
