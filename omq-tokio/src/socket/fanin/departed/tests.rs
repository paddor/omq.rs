use super::*;
use crate::engine::signal::DataSignal;
use crate::socket::fanin::{BlockingRecvWaker, Producer};
use omq_proto::flow::DrainBudget;
use std::sync::Arc;

fn queue(sources: bool) -> Arc<Fanin> {
    Fanin::build(
        16,
        Arc::new(DataSignal::new()),
        BlockingRecvWaker::new(),
        sources,
    )
}

/// Send messages `[lane, 0]` to `[lane, count - 1]`.
fn send(producer: &mut Producer, lane: u8, count: u8) {
    for seq in 0..count {
        producer
            .try_send(Message::from_slice(&[lane, seq]))
            .unwrap();
    }
}

type Receive = fn(&Arc<Fanin>, &mut Vec<Message>) -> bool;

/// Every way to receive, with whether it needs a source-aware queue.
const RECEIVES: [(bool, Receive); 4] = [
    (false, |queue, out| {
        queue.try_recv().map(|message| out.push(message)).is_ok()
    }),
    (false, |queue, out| {
        queue
            .recv_into(out, DrainBudget::new(2, 1 << 20), false)
            .is_ok()
    }),
    (false, |queue, out| {
        queue
            .recv_into(out, DrainBudget::new(3, 1 << 20), true)
            .is_ok()
    }),
    (true, |queue, out| {
        queue
            .try_recv_with_receipt(None)
            .map(|(_, message)| out.push(message))
            .is_ok()
    }),
];

#[test]
fn only_empty_lanes_of_dropped_producers_are_retired() {
    for sources in [false, true] {
        let queue = queue(sources);
        let live = queue.register().unwrap();
        for lane in 0..3 {
            send(&mut queue.register().unwrap(), lane, 1);
        }
        for _ in 0..5 {
            drop(queue.register().unwrap());
        }
        assert_eq!(queue.departed_lanes(), 8);

        queue.retire_empty_lanes();
        assert_eq!(queue.departed_lanes(), 3);

        // Each receive empties one lane, without seeing it empty.
        for left in (0..3).rev() {
            queue.try_recv().unwrap();
            queue.retire_empty_lanes();
            assert_eq!(queue.departed_lanes(), left);
        }

        assert!(!live.is_closed());
        assert!(matches!(
            queue.try_recv(),
            Err(omq_proto::Error::WouldBlock)
        ));
        assert!(queue.departed.lock().unwrap().is_empty());
    }
}

#[test]
fn every_receive_keeps_the_order_of_lanes_checked_in_between() {
    for (needs_sources, receive) in RECEIVES {
        for sources in [false, true] {
            if needs_sources && !sources {
                continue;
            }

            let queue = queue(sources);
            let mut live = queue.register_with_capacity(16).unwrap();
            for lane in 0..3 {
                send(&mut queue.register().unwrap(), lane, 4);
            }
            send(&mut live, 3, 4);
            drop(queue.register().unwrap());

            let mut out = Vec::new();
            queue.retire_empty_lanes();
            // A registration must not disturb the lanes either.
            let _other = queue.register().unwrap();
            while receive(&queue, &mut out) {
                queue.retire_empty_lanes();
            }

            assert_eq!(out.len(), 16);
            for lane in 0..4_u8 {
                let seqs: Vec<_> = out
                    .iter()
                    .map(|message| message.part_slice(0).unwrap())
                    .filter(|part| part[0] == lane)
                    .map(|part| part[1])
                    .collect();
                assert_eq!(seqs, [0, 1, 2, 3], "lane {lane}");
            }
            assert_eq!(queue.departed_lanes(), 0);
        }
    }
}

/// A bulk receive that ends at its budget leaves the other messages behind.
/// Their lanes are empty by now, but still unread for the limit and a claim.
#[test]
fn a_full_batch_keeps_the_lanes_of_messages_it_leaves_behind() {
    const LANES: u8 = 8;
    for batching in [false, true] {
        let queue = queue(true);
        for lane in 0..LANES {
            send(&mut queue.register().unwrap(), lane, 1);
        }
        queue.retire_empty_lanes();

        let mut out = Vec::new();
        let one = DrainBudget::new(256, 1);
        assert!(matches!(queue.recv_into(&mut out, one, batching), Ok(1)));
        queue.retire_empty_lanes();
        assert_eq!(queue.departed_lanes(), usize::from(LANES) - 1);

        let _live = queue.register().unwrap();
        while let Ok((_, message)) = queue.try_recv_with_receipt(None) {
            out.push(message);
        }
        let lanes: Vec<_> = out
            .iter()
            .map(|message| message.part_slice(0).unwrap()[0])
            .collect();
        assert_eq!(lanes, (0..LANES).collect::<Vec<_>>(), "batching {batching}");
    }
}

/// The socket parks on the data signal, so it must stay raised for a message
/// that left its lane.
#[test]
fn a_message_taken_from_its_lane_still_wakes_a_receive() {
    let queue = queue(false);
    send(&mut queue.register().unwrap(), 0, 1);
    queue.retire_empty_lanes();

    assert!(!queue.signal.is_idle());
    assert!(queue.try_recv_spinning().is_ok());
    assert!(queue.try_recv().is_err());
    assert!(queue.signal.is_idle());
}

/// Departed lanes leave the list as receives retire them, so it cannot grow
/// with every connection a socket ever had.
#[test]
fn the_list_of_departed_lanes_stays_short_while_the_application_receives() {
    let queue = queue(false);
    for _ in 0..100 {
        send(&mut queue.register().unwrap(), 0, 1);
        while queue.try_recv().is_ok() {}
        assert!(queue.departed.lock().unwrap().len() <= 1);
    }
}

/// Producers drop right after their last message, while the lanes are checked
/// and received from. No message may get lost with its lane.
#[test]
fn a_check_beside_departing_producers_loses_no_message() {
    const LANES: usize = 600;
    for sources in [false, true] {
        let queue = queue(sources);
        let total: usize = (0..LANES).map(|lane| lane % 3).sum();
        let sender = std::thread::spawn({
            let queue = queue.clone();
            move || {
                for lane in 0..LANES {
                    let mut producer = queue.register().unwrap();
                    send(&mut producer, 0, u8::try_from(lane % 3).unwrap());
                }
            }
        });
        let checker = std::thread::spawn({
            let queue = queue.clone();
            move || {
                while !sender.is_finished() {
                    queue.retire_empty_lanes();
                    std::thread::yield_now();
                }
                sender.join().unwrap();
            }
        });

        let mut received = 0;
        while !checker.is_finished() {
            received += usize::from(queue.try_recv().is_ok());
        }
        checker.join().unwrap();
        while queue.try_recv().is_ok() {
            received += 1;
        }

        assert_eq!(received, total);
        assert_eq!(queue.departed_lanes(), 0);
    }
}
