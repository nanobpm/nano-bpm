//! Background writers, and the pace that ties them to the standby.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use super::*;
use crate::ports;

/// Ties the writers of a test to the standby's progress: during a go-live they
/// make at most [`Pace::PER_ROUND`] writes per round of the standby, so its
/// backlog stays bounded however slow the machine is (#4755).
pub(crate) struct Pace(AtomicU64);

impl Pace {
    const PER_ROUND: u64 = 20;
    const UNLIMITED: u64 = u64::MAX;

    /// Without a limit, until [`Pace::limit`].
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self(AtomicU64::new(Self::UNLIMITED)))
    }

    pub(crate) fn limit(&self) {
        self.0.store(Self::PER_ROUND, Ordering::Relaxed);
    }

    /// The standby finished a round. Unused writes do not add up.
    pub(crate) fn round(&self) {
        self.limit();
    }

    pub(crate) fn lift(&self) {
        self.0.store(Self::UNLIMITED, Ordering::Relaxed);
    }

    /// Whether the caller may write once now; otherwise it asks again later.
    pub(crate) fn admits(&self) -> bool {
        let take = |left: u64| match left {
            Self::UNLIMITED => Some(left),
            left => left.checked_sub(1),
        };
        self.0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, take)
            .is_ok()
    }
}

/// A standby that makes no progress stops the writers.
#[test]
fn writers_wait_for_a_standby_that_falls_behind() {
    let pace = Pace::new();
    let admitted = || (0..1000).filter(|_| pace.admits()).count() as u64;
    assert_eq!(admitted(), 1000, "no go-live yet");
    pace.limit();
    assert_eq!(admitted(), Pace::PER_ROUND);
    assert_eq!(admitted(), 0, "no round since");
    pace.round();
    pace.round();
    assert_eq!(admitted(), Pace::PER_ROUND, "rounds do not add up");
    pace.lift();
    assert_eq!(admitted(), 1000, "the go-live is over");
}

/// A background thread that never outlives its test: it is told to stop and
/// joined when this is dropped, so also when an assertion of the test fails.
pub(crate) struct Background<T> {
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) thread: Option<JoinHandle<T>>,
}

impl<T: Send + 'static> Background<T> {
    /// Runs `work`, which returns soon after the flag it is given is set.
    pub(crate) fn start(work: impl FnOnce(&AtomicBool) -> T + Send + 'static) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        Self {
            stop,
            thread: Some(std::thread::spawn(move || work(&flag))),
        }
    }

    /// Stops the thread and returns its result; its panic fails the test.
    pub(crate) fn finish(mut self) -> T {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap()
    }
}

impl<T> Drop for Background<T> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[test]
fn a_failed_test_leaves_no_background_thread() {
    let ended = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&ended);
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _load = Background::start(move |stop| {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            seen.store(true, Ordering::Relaxed);
        });
        panic!("expected: an assertion of the test fails");
    }));
    assert!(failed.is_err());
    assert!(ended.load(Ordering::Relaxed), "the thread was detached");
}

/// [`Background`] threads that create instances until they are stopped, as
/// fast as their [`Pace`] admits.
pub(crate) struct Writers {
    pub(crate) created: Arc<AtomicU64>,
    threads: Vec<Background<BTreeSet<String>>>,
}

impl Writers {
    pub(crate) fn start(
        n: usize,
        port: u16,
        process: &'static str,
        pause: Duration,
        pace: &Arc<Pace>,
    ) -> Self {
        let created = Arc::new(AtomicU64::new(0));
        let threads = (0..n)
            .map(|_| {
                let (created, pace) = (Arc::clone(&created), Arc::clone(pace));
                Background::start(move |stop| {
                    let mut keys = BTreeSet::new();
                    while !stop.load(Ordering::Relaxed) {
                        // No answer or a 503 is the pause, or the fence.
                        if pace.admits()
                            && let Some(key) = create_of(port, process)
                        {
                            add_new(&mut keys, [key]);
                            created.fetch_add(1, Ordering::Relaxed);
                        }
                        std::thread::sleep(pause);
                    }
                    keys
                })
            })
            .collect();
        Self { created, threads }
    }

    /// Stops them, and returns the keys of every acknowledged create.
    pub(crate) fn stop(self) -> BTreeSet<String> {
        let mut acked = BTreeSet::new();
        // If a writer failed, dropping the others still joins them.
        for thread in self.threads {
            add_new(&mut acked, thread.finish());
        }
        acked
    }
}

/// A test that fails while the writers run does not leave them running.
#[test]
fn writers_end_with_a_failing_test() {
    // A closed port: every create fails at once.
    let [port] = ports::reserve_ports::<1>();
    let writers = Writers::start(3, port, "demo", Duration::from_millis(5), &Pace::new());
    let created = Arc::clone(&writers.created);
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _writers = writers;
        panic!("the test fails");
    }));
    assert!(failed.is_err());
    assert_eq!(Arc::strong_count(&created), 1, "a writer still runs");
}

/// A writer that failed fails the test, and the others are still joined.
#[test]
fn a_failed_writer_does_not_leave_the_others_running() {
    let running = Arc::new(());
    let failing = || Background::start(|_| panic!("a writer fails"));
    let slow = {
        let running = Arc::clone(&running);
        Background::start(move |stop| {
            let _running = running;
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(5));
            }
            // Busy with its last request.
            std::thread::sleep(Duration::from_millis(300));
            BTreeSet::new()
        })
    };
    let writers = Writers {
        created: Arc::default(),
        // Whichever end is joined first, a failed one comes before the slow one.
        threads: vec![failing(), slow, failing()],
    };
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| writers.stop()));
    assert!(failed.is_err());
    assert_eq!(Arc::strong_count(&running), 1, "a writer still runs");
}

/// Two writers that were given one key fail the test: one create is lost.
#[test]
fn a_key_given_to_two_writers_is_not_counted_once() {
    let writer = || Background::start(|_| BTreeSet::from(["1".to_string()]));
    let writers = Writers {
        created: Arc::default(),
        threads: vec![writer(), writer()],
    };
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| writers.stop()));
    let message = *failed.unwrap_err().downcast::<String>().unwrap();
    assert!(message.contains("given out twice"), "{message}");
}
