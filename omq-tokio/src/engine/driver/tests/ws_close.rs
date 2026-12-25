//! A WebSocket CLOSE that meets unread messages, a dead writer or a drain.

use super::closed_queue::{DEADLINE, MESSAGES, Peer};
use super::*;
use crate::engine::driver::control::{ControlState, handle_pre_activation_inbox_command};
use omq_proto::proto::connection::WsRole;

/// Less than the time that a peer has to read a CLOSE reply.
const AT_ONCE: Duration = Duration::from_secs(5);
/// More than a driver waits for a peer or an application that shows no life.
const PATIENCE: Duration = Duration::from_secs(90);

/// The driver has a connection that the peer dialed.
async fn ws_peer(remote: SocketType, local: SocketType) -> Peer {
    let codecs = ready_ws_pair(remote, local);
    Peer::start_with(codecs, PeerDriverConfig::default()).await
}

/// The driver has a connection that it dialed. The peer has sent more than the
/// receive queue holds, and has closed.
async fn dialed_peer_that_closed() -> Peer {
    let (driver, codec) = ready_ws_pair(SocketType::Dealer, SocketType::Dealer);
    let mut peer = Peer::start_on_route((codec, driver), PeerDriverConfig::default(), true).await;
    peer.write_messages_and_close().await;
    peer.fill_queue().await;

    peer
}

fn ready_ws_pair(remote: SocketType, local: SocketType) -> (Connection, Connection) {
    ready_connections(
        ConnectionConfig::new(Role::Client, remote).ws_role(WsRole::Client),
        ConnectionConfig::new(Role::Server, local).ws_role(WsRole::Server),
    )
}

impl Peer {
    /// Numbered messages, then CLOSE. The queue does not hold them all.
    async fn write_messages_and_close(&mut self) {
        for sequence in 0..MESSAGES {
            self.queue_message(vec![sequence]);
        }

        self.codec.send_ws_close(1000);
        self.write().await;
    }

    /// The peer is gone, and with it whoever would read a reply.
    fn hang_up(&mut self) {
        let (_, wire) = tokio::io::duplex(1);
        self.wire = wire;
    }

    /// Take every message, with a pause before each.
    async fn receive_all(&mut self, pause: Duration) {
        self.receive_rest(0, pause).await;
    }

    async fn receive_rest(&mut self, first: u8, pause: Duration) {
        let mut received = Vec::new();
        while received.len() < usize::from(MESSAGES - first) {
            tokio::time::sleep(pause).await;
            match self.receive() {
                Some(message) => received.extend(message),
                None => assert!(!self.task.is_finished(), "ended after {received:?}"),
            }
        }

        assert_eq!(received, (first..MESSAGES).collect::<Vec<_>>());
    }

    async fn ends_within(&mut self, limit: Duration) {
        tokio::time::timeout(limit, &mut self.task)
            .await
            .expect("the driver goes on")
            .unwrap()
            .unwrap();
    }
}

/// Nobody will read the messages in front of the CLOSE, and queued sends wait
/// for the next connection.
#[tokio::test]
async fn a_closed_socket_acts_on_a_ws_close_behind_its_full_queue() {
    let mut peer = ws_peer(SocketType::Pair, SocketType::Pair).await;
    peer.write_messages_and_close().await;
    peer.fill_queue().await;
    // The driver has read the CLOSE already.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    peer.close();
    peer.ends_within(AT_ONCE).await;
}

/// What an application sends can only leave with the next connection. When it
/// never receives, the messages of the closed peer must not hold that up.
#[tokio::test(start_paused = true)]
async fn unread_messages_of_a_closed_ws_peer_hold_up_no_output() {
    let mut peer = dialed_peer_that_closed().await;
    tokio::time::sleep(Duration::from_hours(1)).await;
    assert!(
        !peer.task.is_finished(),
        "nothing waits for this connection"
    );

    peer.sends.try_send(Message::single("output")).unwrap();
    peer.ends_within(PATIENCE).await;
}

/// The application gets its minute from the first output that waits, however
/// long the peer has been gone by then.
#[tokio::test(start_paused = true)]
async fn an_application_that_starts_late_gets_every_message_before_a_ws_close() {
    let mut peer = dialed_peer_that_closed().await;
    tokio::time::sleep(Duration::from_hours(1)).await;
    peer.sends.try_send(Message::single("output")).unwrap();
    peer.receive_all(Duration::from_secs(50)).await;
}

/// The peer has to dial again, not this end. The output is lost with this
/// connection anyway, so giving up the messages would gain nothing.
#[tokio::test(start_paused = true)]
async fn a_listener_keeps_the_unread_messages_of_a_closed_ws_peer() {
    let mut peer = ws_peer(SocketType::Dealer, SocketType::Dealer).await;
    peer.write_messages_and_close().await;
    peer.fill_queue().await;
    peer.sends.try_send(Message::single("output")).unwrap();
    tokio::time::sleep(Duration::from_hours(1)).await;
    peer.receive_all(Duration::from_mins(1)).await;
}

/// Output waits, but the application receives, and however long it takes for
/// each message, it gets them all. The first receive shows long before a slot
/// comes free.
#[tokio::test(start_paused = true)]
async fn a_slow_application_gets_every_message_before_a_ws_close() {
    let mut peer = dialed_peer_that_closed().await;
    peer.sends.try_send(Message::single("output")).unwrap();
    tokio::time::sleep(Duration::from_secs(50)).await;
    let first = peer.receive().unwrap();
    assert_eq!(first, [0]);
    peer.receive_rest(1, Duration::from_hours(1)).await;
    peer.hang_up();
    peer.ends_within(DEADLINE).await;
}

/// A receive-only socket goes on reading after its writer failed. The CLOSE is
/// the end then, once the application has every message.
#[tokio::test]
async fn a_ws_close_ends_a_connection_that_cannot_write() {
    let mut peer = ws_peer(SocketType::Push, SocketType::Pull).await;
    peer.write_messages_and_close().await;
    // The write did not have to wait, so the driver has not run yet. Its
    // reply will fail.
    peer.hang_up();
    peer.receive_all(Duration::from_millis(10)).await;
    peer.ends_within(AT_ONCE).await;
}

/// The application subscribes while the publisher closes. The driver takes the
/// commands in several turns, and reads the CLOSE between two of them.
#[tokio::test]
async fn a_subscription_behind_a_ws_close_costs_no_messages() {
    let mut peer = ws_peer(SocketType::Pub, SocketType::Sub).await;
    for _ in 0..4 {
        let topic = Bytes::from(vec![7; 64 * 1024]);
        let subscribe = PeerDriverCommand::SendCommand(Command::Subscribe(topic));
        peer.commands.try_send(subscribe).unwrap();
    }

    peer.write_messages_and_close().await;
    peer.receive_all(Duration::from_millis(10)).await;
}

/// The same before the socket has activated the connection.
#[test]
fn a_subscription_behind_an_early_ws_close_is_no_error() {
    let (mut peer, mut connection) = ready_ws_pair(SocketType::XPub, SocketType::Sub);
    peer.send_ws_close(1000);
    let input = Bytes::from(drain_transmit(&mut peer));
    connection.handle_input(input).unwrap();

    let subscribe = PeerDriverCommand::SendCommand(Command::Subscribe(Bytes::new()));
    let step =
        handle_pre_activation_inbox_command(Some(subscribe), &mut connection, &mut None, false);
    assert!(matches!(step, Ok(PreActivationStep::Continue)), "{step:?}");
}

/// The peer closes too while this end still writes what it accepted before its
/// own drain. The codec has staged the CLOSE reply, so there is no other CLOSE
/// to send and no answer to wait for.
#[test]
fn a_ws_close_during_a_drain_ends_both() {
    let (mut peer, mut connection) = ready_ws_pair(SocketType::Pair, SocketType::Pair);
    let mut control = ControlState::default();
    let drain = PeerDriverCommand::DrainAndClose { deadline: None };
    control
        .handle_command(Some(drain), &mut connection, false)
        .unwrap();
    assert!(!control.shutdown_ready(&mut connection, false));

    peer.send_ws_close(1000);
    let input = Bytes::from(drain_transmit(&mut peer));
    connection.handle_input(input).unwrap();
    control.observe_peer_close(&connection, false, None);
    assert!(
        !control.data_plane_open(false),
        "the peer ignores more data"
    );
    assert!(control.peer_closed_first());
    assert!(!control.shutdown_ready(&mut connection, false));
    assert!(control.shutdown_ready(&mut connection, true));
}

/// The peer never reads up to our CLOSE. Everything is written, so the driver
/// does not wait for ever without a linger deadline.
#[tokio::test(start_paused = true)]
async fn a_ws_close_without_a_reply_does_not_wait_for_ever() {
    let mut peer = ws_peer(SocketType::Pair, SocketType::Pair).await;
    peer.sends.try_send(Message::single("output")).unwrap();
    let drain = PeerDriverCommand::DrainAndClose { deadline: None };
    peer.commands.send(drain).await.unwrap();
    // A peer that is busy for so long still gets everything.
    tokio::time::sleep(Duration::from_secs(50)).await;
    assert!(!peer.task.is_finished(), "gave up a busy peer");
    peer.ends_within(PATIENCE).await;

    let mut input = Vec::new();
    peer.wire.read_to_end(&mut input).await.unwrap();
    peer.codec.handle_input(Bytes::from(input)).unwrap();
    let message = peer.codec.poll_message().expect("the output");
    assert_eq!(message.part_slice(0).unwrap(), b"output");
    assert!(peer.codec.is_closed(), "no CLOSE");
}

/// Its application is slow, so the peer has not read up to our CLOSE. But its
/// PINGs show that it is alive. If this end went away, the next one would fail
/// and cost the peer what it has not read.
#[tokio::test(start_paused = true)]
async fn a_ws_close_waits_for_a_slow_peer_that_still_sends() {
    let mut peer = ws_peer(SocketType::Pair, SocketType::Pair).await;
    peer.sends.try_send(Message::single("output")).unwrap();
    let drain = PeerDriverCommand::DrainAndClose { deadline: None };
    peer.commands.send(drain).await.unwrap();
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_secs(50)).await;
        assert!(!peer.task.is_finished(), "gave up a live peer");
        let ping = omq_proto::proto::Command::Ping {
            ttl_deciseconds: 0,
            context: Bytes::new(),
        };
        peer.codec.send_command(&ping).unwrap();
        peer.write().await;
    }

    // A linger deadline that comes later still counts.
    let deadline = Instant::now().checked_add(Duration::from_secs(1));
    let drain = PeerDriverCommand::DrainAndClose { deadline };
    peer.commands.send(drain).await.unwrap();
    peer.ends_within(Duration::from_secs(2)).await;
}

/// The peer answers our CLOSE, but keeps the transport open. That ends the
/// wait for it as over TCP.
#[tokio::test(start_paused = true)]
async fn a_ws_close_reply_limits_the_wait_for_the_end_of_the_transport() {
    let mut peer = ws_peer(SocketType::Pair, SocketType::Pair).await;
    let drain = PeerDriverCommand::DrainAndClose { deadline: None };
    peer.commands.send(drain).await.unwrap();
    tokio::time::sleep(Duration::from_secs(50)).await;
    peer.codec.send_ws_close(1000);
    peer.write().await;
    peer.ends_within(Duration::from_secs(12)).await;
}

/// The endpoint is not dialed again, so nothing would be gained by giving up
/// the messages.
#[tokio::test(start_paused = true)]
async fn a_ws_connection_without_a_next_one_keeps_its_unread_messages() {
    let (driver, codec) = ready_ws_pair(SocketType::Dealer, SocketType::Dealer);
    let mut peer = Peer::start_with((codec, driver), PeerDriverConfig::default()).await;
    peer.write_messages_and_close().await;
    peer.fill_queue().await;
    peer.sends.try_send(Message::single("output")).unwrap();
    tokio::time::sleep(Duration::from_hours(1)).await;
    peer.receive_all(Duration::from_mins(1)).await;
}
