//! Who waits for, and who holds, the store's shared connections and locks
//! (#4392).
//!
//! Every search used to look alike in the slow-query log whether it was
//! working or queued behind somebody else. This module supplies both halves
//! of the answer:
//!
//! * [`HeldMutex`] is a `Mutex` that names its holder (the source location
//!   that locked it). A hold longer than [`LONG_HOLD`] logs a WARN when it
//!   ends, and a blocked caller learns whom it waited for.
//! * [`WaitRecorder`] adds up, for one request, the time spent in such waits.
//!   It is current on a thread between [`WaitRecorder::enter`] and the drop of
//!   its guard; [`propagate`] carries it onto a blocking worker.
//!
//! A caller that has to wait does so [`off_worker`], so a long hold never stops
//! the async tasks of the thread that waits for it (#4988).
//!
//! `wasm32-unknown-unknown` has no clock (`Instant::now` panics), so nothing
//! is timed there.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::panic::Location;
use std::sync::{
    Arc, LockResult, Mutex, MutexGuard, PoisonError, TryLockError, TryLockResult,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::time::Duration;

use crate::query::QueryStats;

/// Holding a shared read-model connection or lock longer than this logs a WARN
/// naming the holder.
pub const LONG_HOLD: Duration = Duration::from_secs(1);

/// The longest [`HeldMutex::lock_yielding`] waits for other callers before it
/// queues like them, so maintenance is delayed but never starved. Longer in
/// tests, where a loaded machine must not change who goes first.
#[cfg(feature = "native")]
const YIELD_MAX: Duration = Duration::from_secs(if cfg!(test) { 60 } else { 1 });

/// How often a yielding caller looks whether the others are gone.
#[cfg(feature = "native")]
const YIELD_POLL: Duration = Duration::from_micros(200);

/// A start time, or nothing on a target without a clock.
#[derive(Clone, Copy)]
pub(crate) struct Timer(#[cfg(not(target_arch = "wasm32"))] std::time::Instant);

impl Timer {
    pub(crate) fn start() -> Self {
        Self(
            #[cfg(not(target_arch = "wasm32"))]
            std::time::Instant::now(),
        )
    }

    pub(crate) fn elapsed(self) -> Duration {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.0.elapsed()
        }
        #[cfg(target_arch = "wasm32")]
        {
            Duration::ZERO
        }
    }
}

/// `file:line` of a holder, relative to its crate's `src/`, so a log line never
/// carries the build machine's directories.
fn site(at: &Location<'_>) -> String {
    let file = at.file().replace('\\', "/");
    let file = match file.rsplit_once("/src/") {
        Some((_, tail)) => tail,
        None => file.strip_prefix("src/").unwrap_or(&file),
    };
    format!("{file}:{}", at.line())
}

/// What one request waited for, in total, and the query statistics it reported.
#[derive(Debug, Default)]
pub struct WaitRecorder {
    route: String,
    waited_us: AtomicU64,
    /// The longest single wait and what it was for.
    longest: Mutex<Option<(Duration, String)>>,
    stats: Mutex<Option<QueryStats>>,
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<WaitRecorder>>> = const { RefCell::new(None) };
}

thread_local! {
    static UNDER_DEADLINE: Cell<bool> = const { Cell::new(false) };
}

/// Marks the current thread as polling a future that a deadline bounds, until
/// the guard drops.
///
/// A store read blocks the poll it runs in, and a timeout fires only between
/// polls. So a read inside such a future makes the deadline worthless just when
/// it matters: while a projection holds the store (#4791). Such a read belongs
/// on a blocking worker. Debug builds panic when one is made here instead.
pub fn enter_deadline() -> UnderDeadline {
    UnderDeadline {
        outer: UNDER_DEADLINE.with(|d| d.replace(true)),
    }
}

/// Restores the thread's previous mark on drop.
pub struct UnderDeadline {
    outer: bool,
}

impl Drop for UnderDeadline {
    fn drop(&mut self) {
        UNDER_DEADLINE.with(|d| d.set(self.outer));
    }
}

/// Every way to a store connection or lock passes here.
#[track_caller]
pub(crate) fn assert_may_block(what: &str) {
    debug_assert!(
        !UNDER_DEADLINE.with(Cell::get),
        "read-model {what} taken inside a future with a deadline, which cannot fire while \
         this blocks: run the read on a blocking worker \
         (https://github.com/nanobpm/nano-bpm/issues/4791)"
    );
}

/// Restores the thread's previous recorder on drop.
pub struct Entered {
    outer: Option<Arc<WaitRecorder>>,
}

impl Drop for Entered {
    fn drop(&mut self) {
        let outer = self.outer.take();
        CURRENT.with(|c| *c.borrow_mut() = outer);
    }
}

impl WaitRecorder {
    pub fn new(route: &str) -> Arc<Self> {
        Arc::new(Self {
            route: route.to_owned(),
            ..Self::default()
        })
    }

    /// Makes this the recorder of the current thread until the guard drops.
    pub fn enter(self: &Arc<Self>) -> Entered {
        Entered {
            outer: CURRENT.with(|c| c.borrow_mut().replace(Arc::clone(self))),
        }
    }

    pub fn add_wait(&self, what: &str, waited: Duration) {
        let us = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
        self.waited_us.fetch_add(us, Ordering::Relaxed);
        let mut longest = self.longest.lock().unwrap_or_else(|e| e.into_inner());
        if longest.as_ref().is_none_or(|(d, _)| *d < waited) {
            *longest = Some((waited, what.to_owned()));
        }
    }

    /// Total time spent waiting so far.
    pub fn waited(&self) -> Duration {
        Duration::from_micros(self.waited_us.load(Ordering::Relaxed))
    }

    /// What the longest single wait was for.
    pub fn longest_wait(&self) -> Option<String> {
        self.longest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(_, what)| what.clone())
    }

    /// Adds one query's statistics to the request's.
    pub fn add_stats(&self, stats: &QueryStats) {
        let mut slot = self.stats.lock().unwrap_or_else(|e| e.into_inner());
        slot.get_or_insert_with(QueryStats::default).add(stats);
    }

    /// The statistics reported so far, `None` when no query reported any.
    pub fn stats(&self) -> Option<QueryStats> {
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

/// The recorder of the request running on this thread.
pub fn current() -> Option<Arc<WaitRecorder>> {
    CURRENT.with(|c| c.borrow().clone())
}

/// Wraps `f` so it runs under this thread's recorder on whatever thread runs
/// it. The time until it starts (the blocking pool's queue) counts as waiting.
pub fn propagate<T>(f: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let recorder = current();
    let queued = Timer::start();
    move || {
        let _entered = recorder.as_ref().map(|r| {
            r.add_wait("a blocking worker", queued.elapsed());
            r.enter()
        });
        f()
    }
}

/// Awaits `fut` (a permit), counting the time as waiting for `what`.
pub async fn waiting_for<F: Future>(what: &str, fut: F) -> F::Output {
    let started = Timer::start();
    let out = fut.await;
    record_wait(what, started.elapsed());
    out
}

pub(crate) fn record_wait(what: &str, waited: Duration) {
    if let Some(r) = current() {
        r.add_wait(what, waited);
    }
}

/// The WARN for a hold of `what` that lasted `held`, or `None` up to
/// [`LONG_HOLD`].
fn long_hold_warning(
    what: &str,
    holder: &Location<'_>,
    route: Option<&str>,
    held: Duration,
) -> Option<String> {
    (held > LONG_HOLD).then(|| {
        format!(
            "read-model {what} held too long: holder={} route={} held_ms={} threshold_ms={}",
            site(holder),
            route.unwrap_or("<none>"),
            held.as_millis(),
            LONG_HOLD.as_millis(),
        )
    })
}

/// Reports the end of a hold.
pub(crate) fn released(what: &str, holder: &Location<'_>, since: Timer) {
    let held = since.elapsed();
    if held <= LONG_HOLD {
        return;
    }
    let recorder = current();
    let route = recorder.as_ref().map(|r| r.route.as_str());
    if let Some(line) = long_hold_warning(what, holder, route, held) {
        tracing::warn!("{line}");
    }
}

/// Runs `wait`, which blocks this thread, without blocking the async tasks
/// this thread is a worker for: they move to another thread first (#4988). A
/// projection may hold the shared connection for minutes, and on a member with
/// one worker a single async caller waiting for it stopped everything else,
/// the Raft heartbeats included. Anywhere but on a worker of a multi-threaded
/// runtime this only runs `wait`: there are no tasks to move, or (a
/// single-threaded runtime, a `LocalSet`) they cannot move.
///
/// The other thread comes from the runtime's blocking pool. While that pool is
/// full the tasks do wait, so an async caller that expects a long wait should
/// not rely on this but run on the blocking pool itself, as the orphan sweep
/// does.
///
/// Only *other* tasks go on: whatever the waiting task itself polls stands
/// still, a deadline around the read included. See [`enter_deadline`].
#[cfg(feature = "native")]
pub(crate) fn off_worker<T>(wait: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor, worker_index};
    // `block_in_place` panics in a `LocalSet`, which no worker thread polls
    // directly. A single-threaded runtime also reports a worker index.
    let multi =
        Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread);
    if multi && worker_index().is_some() {
        tokio::task::block_in_place(wait)
    } else {
        wait()
    }
}

#[cfg(not(feature = "native"))]
pub(crate) fn off_worker<T>(wait: impl FnOnce() -> T) -> T {
    wait()
}

/// A `Mutex` that knows who holds it; see the module docs. The API is the part
/// of `Mutex` the store uses.
pub struct HeldMutex<T> {
    what: &'static str,
    holder: Mutex<Option<&'static Location<'static>>>,
    inner: Mutex<T>,
    /// Callers of [`Self::lock`] waiting right now, which
    /// [`Self::lock_yielding`] lets go first.
    waiting: AtomicUsize,
    /// Callers that found the lock busy, so a test can wait for one.
    #[cfg(test)]
    blocked: AtomicUsize,
}

impl<T> HeldMutex<T> {
    pub fn new(what: &'static str, value: T) -> Self {
        Self {
            what,
            holder: Mutex::new(None),
            inner: Mutex::new(value),
            waiting: AtomicUsize::new(0),
            #[cfg(test)]
            blocked: AtomicUsize::new(0),
        }
    }

    fn set_holder(&self, at: Option<&'static Location<'static>>) {
        *self.holder.lock().unwrap_or_else(|e| e.into_inner()) = at;
    }

    fn guard<'a>(
        &'a self,
        inner: MutexGuard<'a, T>,
        at: &'static Location<'static>,
    ) -> HeldGuard<'a, T> {
        self.set_holder(Some(at));
        HeldGuard {
            owner: self,
            at,
            since: Timer::start(),
            inner,
        }
    }

    /// `Mutex::lock`, recording the wait and the holder.
    #[track_caller]
    pub fn lock(&self) -> LockResult<HeldGuard<'_, T>> {
        assert_may_block(self.what);
        self.lock_at(Location::caller(), true)
    }

    /// [`Self::lock`] for background maintenance that takes the lock many
    /// times in a row (#4571): callers already waiting in [`Self::lock`] go
    /// first. `Mutex` is not fair, so a loop that releases and re-takes it
    /// usually wins against a caller it has just woken, and the short holds of
    /// a long pass add up to one long wait. Yields for at most [`YIELD_MAX`].
    #[cfg(feature = "native")]
    #[track_caller]
    pub fn lock_yielding(&self) -> LockResult<HeldGuard<'_, T>> {
        assert_may_block(self.what);
        let at = Location::caller();
        let started = Timer::start();
        let others_first =
            || self.waiting.load(Ordering::SeqCst) > 0 && started.elapsed() < YIELD_MAX;
        if others_first() {
            off_worker(|| {
                while others_first() {
                    std::thread::sleep(YIELD_POLL);
                }
            });
        }
        self.lock_at(at, false)
    }

    /// Takes the lock for the caller at `at`; `priority` callers are the ones
    /// [`Self::lock_yielding`] lets go first.
    fn lock_at(
        &self,
        at: &'static Location<'static>,
        priority: bool,
    ) -> LockResult<HeldGuard<'_, T>> {
        match self.inner.try_lock() {
            Ok(g) => return Ok(self.guard(g, at)),
            Err(TryLockError::Poisoned(p)) => {
                return Err(PoisonError::new(self.guard(p.into_inner(), at)));
            }
            Err(TryLockError::WouldBlock) => {}
        }
        let holder = *self.holder.lock().unwrap_or_else(|e| e.into_inner());
        let started = Timer::start();
        if priority {
            self.waiting.fetch_add(1, Ordering::SeqCst);
        }
        #[cfg(test)]
        self.blocked.fetch_add(1, Ordering::SeqCst);
        let locked = off_worker(|| self.inner.lock());
        if priority {
            self.waiting.fetch_sub(1, Ordering::SeqCst);
        }
        if let Some(r) = current() {
            let holder = holder.map_or_else(|| "<released>".to_owned(), site);
            r.add_wait(
                &format!("{} (held by {holder})", self.what),
                started.elapsed(),
            );
        }
        match locked {
            Ok(g) => Ok(self.guard(g, at)),
            Err(p) => Err(PoisonError::new(self.guard(p.into_inner(), at))),
        }
    }

    /// How many callers of [`Self::lock`] wait right now.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn waiting(&self) -> usize {
        self.waiting.load(Ordering::SeqCst)
    }

    /// How many callers have found the lock busy so far.
    #[cfg(test)]
    pub(crate) fn blocked(&self) -> usize {
        self.blocked.load(Ordering::SeqCst)
    }

    /// `Mutex::try_lock`, recording the holder.
    #[track_caller]
    pub fn try_lock(&self) -> TryLockResult<HeldGuard<'_, T>> {
        let at = Location::caller();
        match self.inner.try_lock() {
            Ok(g) => Ok(self.guard(g, at)),
            Err(TryLockError::Poisoned(p)) => Err(TryLockError::Poisoned(PoisonError::new(
                self.guard(p.into_inner(), at),
            ))),
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
        }
    }
}

/// The guard of a [`HeldMutex`].
pub struct HeldGuard<'a, T> {
    owner: &'a HeldMutex<T>,
    at: &'static Location<'static>,
    since: Timer,
    inner: MutexGuard<'a, T>,
}

impl<T> Deref for HeldGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.inner
    }
}

impl<T> DerefMut for HeldGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T> Drop for HeldGuard<'_, T> {
    fn drop(&mut self) {
        self.owner.set_holder(None);
        released(self.owner.what, self.at, self.since);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_hold_names_the_holder_and_a_short_one_is_silent() {
        let at = Location::caller();
        assert_eq!(long_hold_warning("lock", at, None, LONG_HOLD), None);
        let line = long_hold_warning(
            "shared connection",
            at,
            Some("searchElementInstances"),
            Duration::from_millis(28_318),
        )
        .unwrap();
        assert!(
            line.contains(&format!("holder=hold.rs:{}", at.line())),
            "{line}"
        );
        assert!(line.contains("route=searchElementInstances"), "{line}");
        assert!(line.contains("held_ms=28318"), "{line}");
    }

    /// A blocked caller's recorder gets the wait and the holder's location;
    /// an uncontended lock records nothing.
    #[test]
    fn a_blocked_lock_records_the_wait_and_whom_it_waited_for() {
        let lock = HeldMutex::new("test lock", ());
        let free = WaitRecorder::new("free");
        {
            let _e = free.enter();
            drop(lock.lock().unwrap());
        }
        assert_eq!((free.waited(), free.longest_wait()), (Duration::ZERO, None));

        let blocked = WaitRecorder::new("blocked");
        let held = lock.lock().unwrap();
        let holder_line = line!() - 1;
        std::thread::scope(|s| {
            let waiter = s.spawn(|| {
                let _e = blocked.enter();
                drop(lock.lock().unwrap());
            });
            while lock.blocked.load(Ordering::SeqCst) == 0 {
                std::thread::yield_now();
            }
            // The waiter's clock is running: any measurable hold will do.
            std::thread::sleep(Duration::from_millis(5));
            drop(held);
            waiter.join().unwrap();
        });
        assert!(blocked.waited() > Duration::ZERO, "{:?}", blocked.waited());
        assert_eq!(
            blocked.longest_wait().unwrap(),
            format!("test lock (held by hold.rs:{holder_line})")
        );
    }

    /// #4988: an async caller that has to wait for the lock stops no other
    /// task, even on a runtime with a single worker.
    #[cfg(feature = "native")]
    #[test]
    fn an_async_caller_waiting_for_the_lock_stops_no_other_task() {
        type Take = fn(&HeldMutex<()>);
        let ways: [(&str, Take); 2] = [
            ("lock", |l| drop(l.lock())),
            ("lock_yielding", |l| drop(l.lock_yielding())),
        ];
        for (way, take) in ways {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .build()
                .unwrap();
            let lock = Arc::new(HeldMutex::new("test lock", ()));
            let held = lock.lock().unwrap();
            let waiter = rt.spawn({
                let lock = Arc::clone(&lock);
                async move { take(&lock) }
            });
            while lock.blocked() == 0 {
                std::thread::yield_now();
            }
            let (ran, other) = std::sync::mpsc::channel();
            rt.spawn(async move { ran.send(()) });
            let other = other.recv_timeout(Duration::from_secs(10));
            drop(held);
            rt.block_on(waiter).unwrap();
            assert!(other.is_ok(), "{way} stopped the runtime's other tasks");
        }
    }

    /// #4791: a store lock taken inside a future with a deadline is refused,
    /// and allowed again outside it and on any other thread.
    #[test]
    fn a_lock_under_a_deadline_is_refused() {
        let lock = HeldMutex::new("test lock", ());
        let refused = |lock: &HeldMutex<()>| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(lock.lock()))).is_err()
        };
        assert!(!refused(&lock));
        {
            let _outer = enter_deadline();
            drop(enter_deadline());
            assert!(refused(&lock), "the inner guard ended the outer mark");
            std::thread::scope(|s| assert!(!s.spawn(|| refused(&lock)).join().unwrap()));
        }
        assert!(!refused(&lock));
    }

    /// #4988: nor does an async caller of `lock_yielding` while it lets a
    /// waiting `lock` caller go first.
    #[cfg(feature = "native")]
    #[test]
    fn an_async_caller_yielding_the_lock_stops_no_other_task() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let lock = Arc::new(HeldMutex::new("test lock", ()));
        let held = lock.lock().unwrap();
        let first = std::thread::spawn({
            let lock = Arc::clone(&lock);
            move || drop(lock.lock())
        });
        while lock.waiting() == 0 {
            std::thread::yield_now();
        }
        let (started, has_started) = std::sync::mpsc::channel();
        let yielding = rt.spawn({
            let lock = Arc::clone(&lock);
            async move {
                started.send(()).unwrap();
                drop(lock.lock_yielding());
            }
        });
        has_started.recv().unwrap();
        let (ran, other) = std::sync::mpsc::channel();
        rt.spawn(async move { ran.send(()) });
        let other = other.recv_timeout(Duration::from_secs(10));
        // Only `first` has tried the lock, so the other caller still yields.
        let blocked = lock.blocked();
        drop(held);
        first.join().unwrap();
        rt.block_on(yielding).unwrap();
        assert!(other.is_ok(), "yielding stopped the runtime's other tasks");
        assert_eq!(blocked, 1, "lock_yielding did not yield");
    }

    /// A single-threaded runtime has no other thread for its tasks: the wait
    /// is a plain one, not a panic.
    #[cfg(feature = "native")]
    #[test]
    fn a_single_threaded_runtime_just_waits_for_the_lock() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let lock = HeldMutex::new("test lock", ());
        let held = lock.lock().unwrap();
        std::thread::scope(|s| {
            let waiter = s.spawn(|| rt.block_on(async { drop(lock.lock()) }));
            while lock.blocked() == 0 {
                std::thread::yield_now();
            }
            drop(held);
            waiter.join().unwrap();
        });
    }

    /// A `LocalSet` task may not leave its thread, whatever its runtime: the
    /// wait is a plain one, not a panic.
    #[cfg(feature = "native")]
    #[test]
    fn a_local_task_just_waits_for_the_lock() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let (locked, is_locked) = std::sync::mpsc::channel();
        let shared = Arc::new(HeldMutex::new("test lock", ()));
        let holder = std::thread::spawn({
            let shared = Arc::clone(&shared);
            move || {
                let _held = shared.lock().unwrap();
                locked.send(()).unwrap();
                while shared.blocked() == 0 {
                    std::thread::yield_now();
                }
            }
        });
        is_locked.recv().unwrap();
        let local = tokio::task::LocalSet::new();
        let waiter = local.spawn_local(async move { drop(shared.lock()) });
        rt.block_on(local.run_until(waiter)).unwrap();
        holder.join().unwrap();
    }

    #[test]
    fn propagate_carries_the_recorder_and_enter_restores_the_outer_one() {
        let r = WaitRecorder::new("r");
        let job = {
            let _e = r.enter();
            propagate(|| record_wait("x", Duration::from_secs(60)))
        };
        assert!(current().is_none());
        std::thread::spawn(job).join().unwrap();
        assert!(r.waited() >= Duration::from_secs(60));
        assert_eq!(r.longest_wait().as_deref(), Some("x"));
    }
}
