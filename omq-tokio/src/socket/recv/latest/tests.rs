use super::*;

fn message(number: u64, connection: u64) -> LatestMessage {
    LatestMessage {
        message: Message::single(number.to_string()),
        properties: None,
        connection,
    }
}

fn taken(waiting: &mut Waiting) -> Vec<String> {
    let bodies = std::iter::from_fn(|| waiting.take())
        .map(|latest| latest.message.part_bytes(0).unwrap())
        .map(|body| String::from_utf8(body.to_vec()).unwrap());
    let bodies = bodies.collect();
    assert!(waiting.is_empty());
    assert!(waiting.latest.is_empty());
    bodies
}

fn datagrams(port: usize) -> Lane {
    Lane::Datagrams(([127, 0, 0, 1], u16::try_from(port).unwrap()).into())
}

/// A replaced message keeps the turn of its peer. After a take, the peer goes
/// to the back.
#[test]
fn peers_take_turns_in_the_order_of_their_oldest_unread_message() {
    let mut waiting = Waiting::default();
    let [first, second, third] = [Lane::Accepted(1), Lane::Dialed(2), datagrams(3)];
    for lane in [first, second, first, third, second, first] {
        waiting.put(lane, message(1, 1));
    }
    assert!(waiting.put(first, message(2, 1)).is_some());

    let next = waiting.take().unwrap();
    assert_eq!(next.message, Message::single("2"));
    assert!(waiting.put(first, message(3, 1)).is_none());
    assert_eq!(taken(&mut waiting), ["1", "1", "3"]);
}

/// The last message of a connection can take a longer way than the first one
/// of the next connection.
#[test]
fn an_older_connection_does_not_replace_the_message_of_a_newer_one() {
    let mut waiting = Waiting::default();
    let lane = Lane::Dialed(1);
    waiting.put(lane, message(1, 5));
    waiting.put(lane, message(2, 6));
    let refused = waiting.put(lane, message(3, 5)).unwrap();
    assert_eq!(refused.message, Message::single("3"));
    assert_eq!(taken(&mut waiting), ["2"]);
}

#[test]
fn the_oldest_udp_senders_go_first_when_there_are_too_many() {
    let mut waiting = Waiting::default();
    waiting.put(Lane::Accepted(1), message(0, 1));
    for port in 1..=MAX_DATAGRAM_LANES + 1 {
        waiting.put(datagrams(port), message(port as u64, 0));
    }

    let taken = taken(&mut waiting);
    assert_eq!(taken.len(), MAX_DATAGRAM_LANES);
    assert_eq!(taken[..3], ["0", "3", "4"]);
}

#[test]
fn messages_of_departed_peers_count() {
    let mut waiting = Waiting::default();
    for lane in [Lane::Accepted(1), Lane::Accepted(2), Lane::Dialed(3)] {
        waiting.put(lane, message(0, 1));
    }

    assert_eq!(waiting.departed(|peer_id| peer_id == 1), 1);
    waiting.take();
    waiting.take();
    assert_eq!(waiting.departed(|_| false), 0);
}
