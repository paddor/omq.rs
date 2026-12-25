//! Receives of a DISH with an SHM peer, which delivers to the fan-in queue, and
//! with other peers, whose messages come through the shared pipe.

use super::*;
use crate::socket::fanin::{Fanin, Producer};

const CAPACITY: usize = 1024;

fn receiver() -> (SpscAwareRecv, Producer, Arc<SharedRecvPipe>) {
    let waker = BlockingRecvWaker::new();
    let mut handles = SpscHandles::new(waker.clone(), false);
    let fanin = Fanin::new(CAPACITY, Arc::new(DataSignal::new()), waker.clone());
    let producer = fanin.register().unwrap();
    handles.fanin = Some(fanin);
    handles.pipe_beside_fanin = true;

    let (pipe, consumer, notify, space) = recv_pipe(CAPACITY, waker);
    let ends = RecvPipeEnds {
        consumer,
        notify,
        space,
        notes: pipe.notes(),
    };
    let recv = SpscAwareRecv::new(ends, handles, RecvTuning::default());

    (recv, producer, pipe)
}

#[test]
fn a_closed_socket_hands_out_what_waits_before_it_reports_the_end() {
    let (recv, _producer, pipe) = receiver();
    for number in 0..3 {
        pipe.try_send(Message::single(vec![number])).unwrap();
    }

    recv.handles.fanin.as_ref().unwrap().close();
    pipe.close();

    assert_eq!(recv.try_recv().unwrap(), Message::single(vec![0]));
    let mut rest = Vec::new();
    assert_eq!(recv.try_recv_many_into(10, &mut rest).unwrap(), 2);
    assert!(matches!(recv.try_recv(), Err(Error::Closed)));
    let end = recv.try_recv_many_into(10, &mut rest);
    assert!(matches!(end, Err(Error::Closed)));
}

/// Two receives per call, of one message and of the rest, are what
/// `recv_many` does.
#[test]
fn both_queues_get_an_equal_share_whatever_a_receive_takes() {
    const FANIN: u8 = 0;
    const PIPE: u8 = 1;

    for takes in [&[1][..], &[64], &[1, 63], &[1, 255], &[3, 1, 60], &[256]] {
        let (recv, mut producer, pipe) = receiver();
        for _ in 0..CAPACITY {
            let sent = producer.try_send(Message::single(vec![FANIN]));
            assert!(sent.is_ok());
            pipe.try_send(Message::single(vec![PIPE])).unwrap();
        }

        let mut taken = Vec::new();
        for &take in takes.iter().cycle() {
            if taken.len() + take > CAPACITY {
                break;
            }

            if take == 1 {
                taken.push(recv.try_recv().unwrap());
            } else {
                assert_eq!(recv.try_recv_many_into(take, &mut taken).unwrap(), take);
            }
        }

        let from_pipe = |message: &&Message| message.part_slice(0) == Some(&[PIPE]);
        let from_pipe = taken.iter().filter(from_pipe).count();
        let difference = taken.len().abs_diff(2 * from_pipe);
        assert!(
            difference <= 256,
            "{takes:?}: {from_pipe} of {}",
            taken.len()
        );
    }
}
