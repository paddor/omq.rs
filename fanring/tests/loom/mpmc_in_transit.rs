//! MPMC receivers that go to sleep while another receiver moves work or
//! retires a lane. Every endpoint stays alive until all threads are joined:
//! dropping one wakes the others, which would hide a missed wake.

use crate::support::{model, model_within};
use fanring::mpmc::{self, Receiver, RecvError};
use loom::thread::{self, JoinHandle};

fn receive(mut rx: Receiver<u32>) -> JoinHandle<(Receiver<u32>, Result<u32, RecvError>)> {
    thread::spawn(move || {
        let result = rx.recv();
        (rx, result)
    })
}

/// Two blocking receives take the values `expected`, in any order.
fn assert_each_receives_one(receivers: [Receiver<u32>; 2], expected: [u32; 2]) {
    let [(rx0, first), (rx1, second)] = receivers.map(receive).map(|thread| thread.join().unwrap());
    let mut values = [first.unwrap(), second.unwrap()];
    values.sort_unstable();
    assert_eq!(values, expected);
    drop((rx0, rx1));
}

/// A receiver that claims a ready page takes one lane and queues the others.
#[test]
fn mpmc_lane_queued_during_a_page_claim_reaches_a_parked_receiver() {
    model(|| {
        let (mut tx0, rx0) = mpmc::channel(2);
        let mut tx1 = tx0.try_clone().unwrap();
        let rx1 = rx0.clone();
        tx0.try_send(1).unwrap();
        tx1.try_send(2).unwrap();
        assert_each_receives_one([rx0, rx1], [1, 2]);
        drop((tx0, tx1));
    });
}

/// Claiming one queued lane hides the page's other queued lanes for a moment.
/// The lanes are on the second page, which receivers find only by its bit.
#[test]
fn mpmc_lane_hidden_by_a_queue_claim_reaches_a_parked_receiver() {
    model(|| {
        let (tx, mut rx0) = mpmc::channel(4);
        let idle = tx.try_clone().unwrap();
        let mut tx0 = tx.try_clone().unwrap();
        let mut tx1 = tx.try_clone().unwrap();
        let mut rx1 = rx0.clone();
        let blocked = receive(rx0.clone());
        for value in 0..3 {
            tx0.try_send(value).unwrap();
        }
        tx1.try_send(3).unwrap();
        // The first batch leaves both lanes in the page's queue. These three
        // calls take at most three of the four values.
        let _ = (rx0.try_recv(), rx0.try_recv(), rx1.try_recv());
        let (rx2, result) = blocked.join().unwrap();
        assert!(result.is_ok());
        drop((tx, idle, tx0, tx1, rx0, rx1, rx2));
    });
}

/// A receiver looks for ready lanes before it steals. Losing the lane to
/// another receiver must not hide the work it could have stolen.
#[test]
fn mpmc_losing_a_ready_lane_does_not_hide_stealable_work() {
    model_within(3, 10_000, || {
        let (mut tx0, mut rx0) = mpmc::channel(2);
        let mut tx1 = tx0.try_clone().unwrap();
        let mut rx1 = rx0.clone();
        let blocked = receive(rx0.clone());
        tx0.try_send(0).unwrap();
        tx0.try_send(1).unwrap();
        // Stages the second value in this receiver's queue.
        let _ = rx0.try_recv();
        tx1.try_send(2).unwrap();
        let _ = rx1.try_recv();
        let (rx2, result) = blocked.join().unwrap();
        assert!(result.is_ok());
        drop((tx0, tx1, rx0, rx1, rx2));
    });
}

/// `try_recv` can retire the last lanes and return `Empty`. The receiver
/// that parked meanwhile must still learn that the channel is drained.
#[test]
fn mpmc_try_recv_retiring_the_last_lane_wakes_a_parked_receiver() {
    model(|| {
        let (tx0, mut rx0) = mpmc::channel(2);
        let tx1 = tx0.try_clone().unwrap();
        let rx1 = rx0.clone();
        drop(tx1);
        let sender = thread::spawn(move || drop(tx0));
        let blocked = receive(rx1);
        assert!(rx0.try_recv().is_err());
        sender.join().unwrap();
        let (rx1, result) = blocked.join().unwrap();
        assert_eq!(result, Err(RecvError));
        drop((rx0, rx1));
    });
}

/// One receiver takes the last value while the last sender drops.
#[test]
fn mpmc_taking_the_last_value_during_sender_drop_wakes_a_parked_receiver() {
    model_within(2, 100_000, || {
        let (mut tx, mut rx0) = mpmc::channel(2);
        let mut rx1 = rx0.clone();
        tx.try_send(1).unwrap();
        let taker = thread::spawn(move || {
            let result = rx0.try_recv();
            (rx0, result)
        });
        let sender = thread::spawn(move || drop(tx));
        let result = rx1.recv();
        sender.join().unwrap();
        let (rx0, taken) = taker.join().unwrap();
        if taken.is_ok() {
            assert_eq!(result, Err(RecvError));
        }
        drop((rx0, rx1));
    });
}

/// Sends race the receivers, so each wake can arrive while another receiver
/// holds the lane it announces.
#[test]
fn mpmc_sends_racing_a_page_claim_reach_both_parked_receivers() {
    model(|| {
        let (mut tx0, rx0) = mpmc::channel(2);
        let mut tx1 = tx0.try_clone().unwrap();
        let rx1 = rx0.clone();
        let sender = thread::spawn(move || {
            tx0.try_send(1).unwrap();
            tx0
        });
        let blocked = [rx0, rx1].map(receive);
        tx1.try_send(2).unwrap();
        let tx0 = sender.join().unwrap();
        let [(rx0, first), (rx1, second)] = blocked.map(|thread| thread.join().unwrap());
        assert_eq!(first.unwrap() + second.unwrap(), 3);
        drop((tx0, tx1, rx0, rx1));
    });
}
