use crate::compat::{AtomicUsize, Ordering, fence};
use crate::wait::MultiWaitCell;

/// Set in `in_flight` while a receiver sleeps on a publication under way.
const WATCHED: usize = 1;
/// One publication in `in_flight`.
const PUBLICATION: usize = 2;

/// Tracks work moving between MPMC-owned queues.
///
/// Publishers increment `generation` before leaving `in_flight`. A receiver
/// can therefore prove that an empty scan was stable, or conservatively report
/// a transient empty result while work is moving.
///
/// Work under way is invisible, and the wake that announced it may already be
/// spent. A receiver that wants to sleep during a publication therefore
/// [watches](Self::watch) it, and the next publication to end wakes all
/// receivers. The flag shares the word with the count, so either the watcher
/// sees that no publication is left, or a publisher sees the watcher.
pub(crate) struct PublicationTracker {
    generation: AtomicUsize,
    /// Count of publications under way in steps of `PUBLICATION`, plus the
    /// `WATCHED` flag.
    in_flight: AtomicUsize,
}

impl PublicationTracker {
    pub(crate) fn new() -> Self {
        Self {
            generation: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
        }
    }

    #[inline]
    pub(crate) fn snapshot(&self) -> usize {
        self.generation.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn begin<'a>(&'a self, receivers: &'a MultiWaitCell) -> Publication<'a> {
        self.in_flight.fetch_add(PUBLICATION, Ordering::AcqRel);
        Publication {
            tracker: self,
            receivers,
        }
    }

    /// Have the next publication that ends wake all receivers. Call this
    /// while registered as a waiter. Returns false when none is under way.
    /// What they moved is visible then, so scan again instead of sleeping.
    pub(crate) fn watch(&self) -> bool {
        // Release hands the caller's registration to the publisher that
        // finds the flag. Acquire shows a caller that finds none under way
        // what the last ones moved.
        let mut state = self.in_flight.load(Ordering::Acquire);
        while state >= PUBLICATION {
            match self.in_flight.compare_exchange_weak(
                state,
                state | WATCHED,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => state = observed,
            }
        }
        false
    }

    #[inline]
    pub(crate) fn changed_since(&self, snapshot: usize) -> bool {
        self.generation.load(Ordering::Acquire) != snapshot
    }

    #[inline]
    pub(crate) fn is_in_flight(&self) -> bool {
        self.in_flight.load(Ordering::Acquire) >= PUBLICATION
    }

    #[inline]
    pub(crate) fn notify_change(&self) {
        self.generation.fetch_add(1, Ordering::Release);
    }
}

pub(crate) struct Publication<'a> {
    tracker: &'a PublicationTracker,
    receivers: &'a MultiWaitCell,
}

impl Publication<'_> {
    #[cold]
    #[inline(never)]
    fn wake_watchers(&self) {
        // Pairs with `watch`: the notification below must find the
        // registration made before the flag.
        fence(Ordering::Acquire);
        // Clear before notifying. A receiver that watches in between is
        // registered already, so this notification covers it as well.
        self.tracker
            .in_flight
            .fetch_and(!WATCHED, Ordering::Relaxed);
        self.receivers.notify_all();
    }
}

impl Drop for Publication<'_> {
    #[inline]
    fn drop(&mut self) {
        self.tracker.notify_change();
        let previous = self
            .tracker
            .in_flight
            .fetch_sub(PUBLICATION, Ordering::Release);
        if previous & WATCHED != 0 {
            self.wake_watchers();
        }
    }
}

#[cfg(all(test, feature = "loom", loom, target_pointer_width = "64"))]
mod loom_tests {
    use super::PublicationTracker;
    use crate::compat::{Arc, AtomicBool, Ordering};
    use crate::wait::{MultiWaitCell, Park};

    #[test]
    fn completed_publication_changes_snapshot() {
        loom::model(|| {
            let tracker = Arc::new(PublicationTracker::new());
            let snapshot = tracker.snapshot();
            let publisher_tracker = tracker.clone();
            let publisher = loom::thread::spawn(move || {
                let receivers = MultiWaitCell::new();
                let _publication = publisher_tracker.begin(&receivers);
            });

            publisher.join().unwrap();
            assert!(tracker.changed_since(snapshot));
            assert!(!tracker.is_in_flight());
        });
    }

    #[test]
    fn active_publication_prevents_stable_empty_scan() {
        loom::model(|| {
            let tracker = Arc::new(PublicationTracker::new());
            let active = Arc::new(AtomicBool::new(false));
            let release = Arc::new(AtomicBool::new(false));
            let publisher_tracker = tracker.clone();
            let publisher_active = active.clone();
            let publisher_release = release.clone();
            let publisher = loom::thread::spawn(move || {
                let receivers = MultiWaitCell::new();
                let _publication = publisher_tracker.begin(&receivers);
                publisher_active.store(true, Ordering::Release);
                while !publisher_release.load(Ordering::Acquire) {
                    loom::thread::yield_now();
                }
            });

            while !active.load(Ordering::Acquire) {
                loom::thread::yield_now();
            }
            let snapshot = tracker.snapshot();
            assert!(tracker.is_in_flight());
            release.store(true, Ordering::Release);
            publisher.join().unwrap();
            assert!(tracker.changed_since(snapshot));
        });
    }

    #[test]
    fn multiple_publishers_leave_visible_generation() {
        loom::model(|| {
            let tracker = Arc::new(PublicationTracker::new());
            let snapshot = tracker.snapshot();
            let first_tracker = tracker.clone();
            let second_tracker = tracker.clone();
            let first = loom::thread::spawn(move || {
                let receivers = MultiWaitCell::new();
                let _publication = first_tracker.begin(&receivers);
                loom::thread::yield_now();
            });
            let second = loom::thread::spawn(move || {
                let receivers = MultiWaitCell::new();
                let _publication = second_tracker.begin(&receivers);
                loom::thread::yield_now();
            });

            first.join().unwrap();
            second.join().unwrap();
            assert!(tracker.changed_since(snapshot));
            assert!(!tracker.is_in_flight());
        });
    }

    /// A receiver sleeps only while a publication is under way, and the end
    /// of that publication wakes it.
    #[test]
    fn watched_publication_wakes_the_receiver_that_sleeps_on_it() {
        loom::model(|| {
            let shared = Arc::new((PublicationTracker::new(), MultiWaitCell::new()));
            let publisher_shared = shared.clone();
            let publisher = loom::thread::spawn(move || {
                let (tracker, receivers) = &*publisher_shared;
                drop(tracker.begin(receivers));
            });

            let (tracker, receivers) = &*shared;
            let registration = receivers.prepare();
            if tracker.watch() {
                registration.wait();
            }
            publisher.join().unwrap();
            assert!(!tracker.watch(), "no publication is left to wait for");
        });
    }

    /// Clearing the flag of one watcher must not lose another one.
    #[test]
    fn overlapping_publications_wake_every_watcher() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let shared = Arc::new((PublicationTracker::new(), MultiWaitCell::new()));
            let watch = |shared: Arc<(PublicationTracker, MultiWaitCell)>| {
                let (tracker, receivers) = &*shared;
                let registration = receivers.prepare();
                if tracker.watch() {
                    registration.wait();
                }
            };
            let outer = shared.0.begin(&shared.1);
            let watchers = [shared.clone(), shared.clone()]
                .map(|shared| loom::thread::spawn(move || watch(shared)));
            drop(shared.0.begin(&shared.1));
            drop(outer);
            for watcher in watchers {
                watcher.join().unwrap();
            }
        });
    }
}
