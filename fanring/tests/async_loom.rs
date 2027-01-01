#![cfg(all(feature = "async", feature = "loom", loom, target_pointer_width = "64"))]

use loom::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use fanring::mpsc;

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn publication_and_final_drop_racing_registration_cannot_lose_receive() {
    loom::model(|| {
        let (mut tx, mut rx) = mpsc::channel(1);
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let sender = loom::thread::spawn(move || {
            tx.try_send(7).unwrap();
        });
        let result = rx.poll_recv(&mut cx);
        sender.join().unwrap();
        if result.is_pending() {
            assert!(wakes.0.load(Ordering::Relaxed) > 0);
            assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Ok(7)));
        } else {
            assert_eq!(result, Poll::Ready(Ok(7)));
        }
        assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Err(mpsc::RecvError)));
    });
}

#[test]
fn capacity_release_racing_registration_cannot_lose_sender() {
    loom::model(|| {
        let (mut tx, mut rx) = mpsc::channel(1);
        tx.try_send(1).unwrap();
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let receiver = loom::thread::spawn(move || {
            assert_eq!(rx.try_recv(), Ok(1));
            rx.release_consumed();
            rx
        });
        let result = tx.poll_ready(&mut cx);
        let mut rx = receiver.join().unwrap();
        if result.is_pending() {
            assert!(wakes.0.load(Ordering::Relaxed) > 0);
        }
        assert_eq!(tx.poll_ready(&mut cx), Poll::Ready(Ok(())));
        tx.try_send(2).unwrap();
        assert_eq!(rx.try_recv(), Ok(2));
    });
}

#[test]
fn receiver_drop_racing_registration_cannot_leave_sender_asleep() {
    loom::model(|| {
        let (mut tx, rx) = mpsc::channel(1);
        tx.try_send(1).unwrap();
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let receiver = loom::thread::spawn(move || drop(rx));
        let result = tx.poll_ready(&mut cx);
        receiver.join().unwrap();
        if result.is_pending() {
            assert!(wakes.0.load(Ordering::Relaxed) > 0);
        }
        assert!(matches!(tx.poll_ready(&mut cx), Poll::Ready(Err(_))));
    });
}

#[test]
fn poll_ready_publishes_a_full_batch_to_a_parked_receiver() {
    fn check<P: fanring::teardown::Teardown>() {
        loom::model(|| {
            let (mut tx, mut rx) = mpsc::channel_with_policy::<_, P>(2);
            tx.try_send_deferred(0).unwrap();
            tx.try_send_deferred(1).unwrap();
            let wakes = Arc::new(Wakes::default());
            let waker = Waker::from(wakes.clone());
            let mut cx = Context::from_waker(&waker);
            let receiver = loom::thread::spawn(move || {
                assert_eq!(rx.recv(), Ok(0));
                assert_eq!(rx.recv(), Ok(1));
                rx.release_consumed();
                rx
            });
            let result = tx.poll_ready(&mut cx);
            let mut rx = receiver.join().unwrap();
            if result.is_pending() {
                assert!(wakes.0.load(Ordering::Relaxed) > 0);
            }
            assert_eq!(tx.poll_ready(&mut cx), Poll::Ready(Ok(())));
            tx.try_send(2).unwrap();
            assert_eq!(rx.try_recv(), Ok(2));
        });
    }
    check::<fanring::teardown::Deferred>();
    check::<fanring::teardown::Coordinated>();
}

#[test]
fn registration_after_a_ready_receive_cannot_lose_the_next_value() {
    loom::model(|| {
        let (mut tx, mut rx) = mpsc::channel(2);
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(rx.poll_recv(&mut cx).is_pending());
        tx.try_send(1).unwrap();
        assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Ok(1)));
        let before = wakes.0.load(Ordering::Relaxed);
        let sender = loom::thread::spawn(move || {
            tx.try_send(2).unwrap();
            tx
        });
        let result = rx.poll_recv(&mut cx);
        let tx = sender.join().unwrap();
        if result.is_pending() {
            assert!(wakes.0.load(Ordering::Relaxed) > before);
            assert_eq!(rx.poll_recv(&mut cx), Poll::Ready(Ok(2)));
        } else {
            assert_eq!(result, Poll::Ready(Ok(2)));
        }
        drop(tx);
    });
}

#[test]
fn registration_after_a_ready_send_cannot_lose_released_capacity() {
    loom::model(|| {
        let (mut tx, mut rx) = mpsc::channel(1);
        tx.try_send(1).unwrap();
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(tx.poll_ready(&mut cx).is_pending());
        assert_eq!(rx.try_recv(), Ok(1));
        rx.release_consumed();
        assert_eq!(tx.poll_ready(&mut cx), Poll::Ready(Ok(())));
        tx.try_send(2).unwrap();
        let before = wakes.0.load(Ordering::Relaxed);
        let receiver = loom::thread::spawn(move || {
            assert_eq!(rx.try_recv(), Ok(2));
            rx.release_consumed();
            rx
        });
        let result = tx.poll_ready(&mut cx);
        let mut rx = receiver.join().unwrap();
        if result.is_pending() {
            assert!(wakes.0.load(Ordering::Relaxed) > before);
        }
        assert_eq!(tx.poll_ready(&mut cx), Poll::Ready(Ok(())));
        tx.try_send(3).unwrap();
        assert_eq!(rx.try_recv(), Ok(3));
    });
}
