//! Who waits for, and who holds, the store's shared connections and locks
//! (#4392).
//!
//! Every search used to look alike in the slow-query log whether it was
//! working or queued behind somebody else. This module supplies both halves
//! of the answer:
//!
//! * [`HeldMutex`] is a `Mutex` that names its holder (the source location
//!   that locked it). A hold longer than [`LONG_HOLD`] logs a WARN when it
//!   ends, and a blocked caller learns whom it waited for. It is first come,
//!   first served (#4974).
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
use std::collections::VecDeque;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::panic::Location;
use std::sync::{
    Arc, LockResult, Mutex, MutexGuard, PoisonError, TryLockError, TryLockResult,
    atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering},
};
use std::thread::Thread;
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
        // Not `{what}`: Kani drops a capture from a message without arguments (#5279).
        "read-model {} taken inside a future with a deadline, which cannot fire while \
         this blocks: run the read on a blocking worker \
         (https://github.com/nanobpm/nano-bpm/issues/4791)",
        what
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

/// A caller waiting for its turn.
struct Waiter {
    thread: Thread,
    /// Set once the turn is this caller's.
    granted: AtomicBool,
}

/// Whose turn it is: the callers of a [`HeldMutex`], first come, first served.
#[derive(Default)]
struct Turns {
    taken: bool,
    waiters: VecDeque<Arc<Waiter>>,
}

/// The right to lock [`HeldMutex::inner`]. Dropping it passes the turn straight
/// to the longest waiter: it never becomes free in between, so nobody can get
/// ahead, least of all the thread that just released it (#4974).
struct Turn<'a>(&'a Mutex<Turns>);

impl Drop for Turn<'_> {
    /// Like taking the turn, this waits for a busy `turns` only [`off_worker`]:
    /// its holder may have been interrupted (#4988).
    fn drop(&mut self) {
        match self.0.try_lock() {
            Ok(turns) => pass_on(turns),
            Err(TryLockError::Poisoned(p)) => pass_on(p.into_inner()),
            Err(TryLockError::WouldBlock) => {
                off_worker(|| pass_on(self.0.lock().unwrap_or_else(|e| e.into_inner())));
            }
        }
    }
}

/// Gives the turn to the longest waiter, or frees it if nobody waits.
fn pass_on(mut turns: MutexGuard<'_, Turns>) {
    let Some(next) = turns.waiters.pop_front() else {
        turns.taken = false;
        return;
    };
    drop(turns);
    next.granted.store(true, Ordering::Release);
    next.thread.unpark();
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

/// A `Mutex` that knows who holds it and serves its callers in order; see the
/// module docs. The API is the part of `Mutex` the store uses.
pub struct HeldMutex<T> {
    what: &'static str,
    /// Where the lock was taken, null while it is free. An atomic, so neither
    /// setting nor reading it can wait for another caller.
    holder: AtomicPtr<Location<'static>>,
    turns: Mutex<Turns>,
    /// Locked only by the caller whose turn it is, so never contended.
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
            holder: AtomicPtr::new(std::ptr::null_mut()),
            turns: Mutex::default(),
            inner: Mutex::new(value),
            waiting: AtomicUsize::new(0),
            #[cfg(test)]
            blocked: AtomicUsize::new(0),
        }
    }

    fn set_holder(&self, at: Option<&'static Location<'static>>) {
        let at = at.map_or(std::ptr::null_mut(), |at| std::ptr::from_ref(at).cast_mut());
        self.holder.store(at, Ordering::Release);
    }

    fn holder(&self) -> Option<&'static Location<'static>> {
        let at = self.holder.load(Ordering::Acquire);
        // SAFETY: only `new` and `set_holder` write the pointer, and it is null
        // or comes from a `&'static Location`. Nothing writes through it.
        unsafe { at.cast_const().as_ref() }
    }

    /// Locks `inner` for the caller at `at`, whose `turn` it is.
    fn enter<'a>(
        &'a self,
        turn: Turn<'a>,
        at: &'static Location<'static>,
    ) -> LockResult<HeldGuard<'a, T>> {
        let locked = self.inner.lock();
        self.set_holder(Some(at));
        let since = Timer::start();
        let guard = |inner| HeldGuard {
            owner: self,
            at,
            since,
            _counted: CountedHold::start(since),
            inner,
            _turn: turn,
        };
        match locked {
            Ok(g) => Ok(guard(g)),
            Err(p) => Err(PoisonError::new(guard(p.into_inner()))),
        }
    }

    /// The turn, if nobody has it. Never waits: whoever is at `turns` right now
    /// has the turn, is taking it, is passing it on, or has just found it
    /// taken, so the lock counts as busy (#4974).
    fn try_turn(&self) -> Option<Turn<'_>> {
        let mut turns = match self.turns.try_lock() {
            Ok(turns) => turns,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        (!std::mem::replace(&mut turns.taken, true)).then(|| Turn(&self.turns))
    }

    /// Waits for the turn behind everybody who already waits.
    fn wait_turn(&self) -> Turn<'_> {
        let mut turns = self.turns.lock().unwrap_or_else(|e| e.into_inner());
        if !std::mem::replace(&mut turns.taken, true) {
            return Turn(&self.turns);
        }
        let me = Arc::new(Waiter {
            thread: std::thread::current(),
            granted: AtomicBool::new(false),
        });
        turns.waiters.push_back(Arc::clone(&me));
        #[cfg(test)]
        self.blocked.fetch_add(1, Ordering::SeqCst);
        drop(turns);
        while !me.granted.load(Ordering::Acquire) {
            std::thread::park();
        }
        Turn(&self.turns)
    }

    /// `Mutex::lock`, recording the wait and the holder.
    #[track_caller]
    pub fn lock(&self) -> LockResult<HeldGuard<'_, T>> {
        assert_may_block(self.what);
        self.lock_at(Location::caller(), true)
    }

    /// [`Self::lock`] for background maintenance that takes the lock many
    /// times in a row (#4571): callers already waiting in [`Self::lock`] go
    /// first, and so do those that come while it yields. In [`Self::lock`]'s
    /// order alone, each of them could wait for one more hold of the pass.
    /// Yields for at most [`YIELD_MAX`].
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
        if let Some(turn) = self.try_turn() {
            return self.enter(turn, at);
        }
        let holder = self.holder();
        let started = Timer::start();
        if priority {
            self.waiting.fetch_add(1, Ordering::SeqCst);
        }
        let turn = off_worker(|| self.wait_turn());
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
        self.enter(turn, at)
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
        let turn = self.try_turn().ok_or(TryLockError::WouldBlock)?;
        Ok(self.enter(turn, at)?)
    }
}

thread_local! {
    /// Guards this thread has now, since when it has any, and how long it had
    /// some before that.
    static HELD: Cell<(usize, Option<Timer>, Duration)> =
        const { Cell::new((0, None, Duration::ZERO)) };
}

/// How long this thread has held one or more [`HeldMutex`]es in total. Time
/// with two of them counts once. Complete while it holds none.
pub(crate) fn held_by_this_thread() -> Duration {
    HELD.get().2
}

/// Counts a guard from its creation to its drop, see [`held_by_this_thread`].
/// It stays on its thread: so does the `MutexGuard` beside it.
struct CountedHold;

impl CountedHold {
    fn start(since: Timer) -> Self {
        let (guards, outer, total) = HELD.get();
        HELD.set((guards + 1, outer.or(Some(since)), total));
        Self
    }
}

impl Drop for CountedHold {
    fn drop(&mut self) {
        let (guards, since, total) = HELD.get();
        HELD.set(match since {
            Some(since) if guards <= 1 => (0, None, total + since.elapsed()),
            _ => (guards.saturating_sub(1), since, total),
        });
    }
}

/// The guard of a [`HeldMutex`].
pub struct HeldGuard<'a, T> {
    owner: &'a HeldMutex<T>,
    at: &'static Location<'static>,
    since: Timer,
    _counted: CountedHold,
    // Dropped in this order: the turn is passed on once `inner` is free.
    inner: MutexGuard<'a, T>,
    _turn: Turn<'a>,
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

    /// Two locks at a time count once, and a wait does not count.
    #[test]
    fn a_thread_knows_how_long_it_held_any_lock() {
        let (a, b) = (HeldMutex::new("a", ()), HeldMutex::new("b", ()));
        let before = held_by_this_thread();
        let started = std::time::Instant::now();
        let outer = a.lock().unwrap();
        let inner = b.lock().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        // Not in the order they were taken.
        drop(outer);
        assert_eq!(held_by_this_thread(), before, "still holds one");
        drop(inner);
        let (held, most) = (held_by_this_thread() - before, started.elapsed());
        assert!(
            held >= Duration::from_millis(20) && held <= most,
            "{held:?}"
        );
        std::thread::spawn(|| assert_eq!(held_by_this_thread(), Duration::ZERO))
            .join()
            .unwrap();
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

    /// #4791: a debug build refuses a store lock taken inside a future with a
    /// deadline, and allows it again outside it and on any other thread.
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
            assert_eq!(
                refused(&lock),
                cfg!(debug_assertions),
                "the inner guard ended the outer mark"
            );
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

    /// #4974: a thread that releases the lock and takes it again at once must
    /// not get ahead of one that already waits, in either direction: neither
    /// the projection nor the history mover may starve the other.
    #[test]
    fn a_waiter_gets_the_lock_before_the_releasing_thread_takes_it_again() {
        let lock = HeldMutex::new("test lock", Vec::new());
        std::thread::scope(|s| {
            for round in 0..200 {
                let mut held = lock.lock().unwrap();
                held.clear();
                let before = lock.blocked();
                let waiter = s.spawn(|| lock.lock().unwrap().push("waiter"));
                while lock.blocked() == before {
                    std::thread::yield_now();
                }
                drop(held);
                lock.lock().unwrap().push("releaser");
                waiter.join().unwrap();
                assert_eq!(*lock.lock().unwrap(), ["waiter", "releaser"], "{round}");
            }
        });
    }

    /// #4974: waiters are served in the order they came.
    #[test]
    fn waiters_are_served_in_order() {
        let lock = HeldMutex::new("test lock", Vec::new());
        let held = lock.lock().unwrap();
        std::thread::scope(|s| {
            for i in 0..8 {
                let lock = &lock;
                s.spawn(move || lock.lock().unwrap().push(i));
                while lock.blocked() == i {
                    std::thread::yield_now();
                }
            }
            drop(held);
        });
        assert_eq!(*lock.lock().unwrap(), [0, 1, 2, 3, 4, 5, 6, 7]);
    }

    /// #4974: a caller that was interrupted in the middle of taking or passing
    /// on the turn must not make a `try_lock` wait.
    #[test]
    fn try_lock_does_not_wait_for_a_caller_busy_with_the_turns() {
        let lock = Arc::new(HeldMutex::new("test lock", ()));
        let busy = lock.turns.lock().unwrap();
        let (tried, result) = std::sync::mpsc::channel();
        let trying = std::thread::spawn({
            let lock = Arc::clone(&lock);
            move || {
                let blocked = matches!(lock.try_lock(), Err(TryLockError::WouldBlock));
                tried.send(blocked).unwrap();
            }
        });
        let result = result.recv_timeout(Duration::from_secs(10));
        drop(busy);
        trying.join().unwrap();
        assert_eq!(result, Ok(true));
        assert!(lock.try_lock().is_ok(), "free again");
    }

    /// #4974, #4988: nor may it make an async caller wait, in `lock` or when
    /// it releases the lock, before the runtime's other tasks have moved to
    /// another thread. The release still passes the turn on exactly once.
    #[cfg(feature = "native")]
    #[test]
    fn an_async_caller_waiting_for_the_turns_stops_no_other_task() {
        use std::sync::mpsc::channel;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let other_task_runs = || {
            let (ran, other) = channel();
            rt.spawn(async move { ran.send(()) });
            other.recv_timeout(Duration::from_secs(10)).is_ok()
        };
        let lock = Arc::new(HeldMutex::new("test lock", ()));

        let busy = lock.turns.lock().unwrap();
        let (started, has_started) = channel();
        let locking = rt.spawn({
            let lock = Arc::clone(&lock);
            async move {
                started.send(()).unwrap();
                drop(lock.lock());
            }
        });
        has_started.recv().unwrap();
        let ran = other_task_runs();
        drop(busy);
        rt.block_on(locking).unwrap();
        assert!(ran, "taking the lock stopped the runtime's other tasks");

        let (locked, is_locked) = channel();
        let (release, may_release) = channel();
        let (started, has_started) = channel();
        let releasing = rt.spawn({
            let lock = Arc::clone(&lock);
            async move {
                let held = lock.lock().unwrap();
                locked.send(()).unwrap();
                may_release.recv().unwrap();
                started.send(()).unwrap();
                drop(held);
            }
        });
        is_locked.recv().unwrap();
        let (got, has_got) = channel();
        let waiters = [0, 1].map(|i| {
            let before = lock.blocked();
            let (go, may_go) = channel::<()>();
            let waiter = std::thread::spawn({
                let (lock, got) = (Arc::clone(&lock), got.clone());
                move || {
                    let _held = lock.lock().unwrap();
                    got.send(i).unwrap();
                    may_go.recv().unwrap();
                }
            });
            while lock.blocked() == before {
                std::thread::yield_now();
            }
            (go, waiter)
        });
        let busy = lock.turns.lock().unwrap();
        release.send(()).unwrap();
        has_started.recv().unwrap();
        let ran = other_task_runs();
        drop(busy);
        rt.block_on(releasing).unwrap();
        for (i, (go, waiter)) in waiters.into_iter().enumerate() {
            assert_eq!(has_got.recv(), Ok(i), "the longest waiter is next");
            let turns = lock.turns.lock().unwrap();
            assert_eq!((turns.taken, turns.waiters.len()), (true, 1 - i));
            drop(turns);
            go.send(()).unwrap();
            waiter.join().unwrap();
        }
        assert!(lock.try_lock().is_ok(), "free again");
        assert!(ran, "releasing the lock stopped the runtime's other tasks");
    }

    /// The hand-off keeps what callers rely on: a `try_lock` never waits, a
    /// panic poisons the lock, and a waiter still gets it then.
    #[test]
    fn try_lock_and_poisoning_work_across_a_hand_off() {
        let lock = HeldMutex::new("test lock", 0);
        let held = lock.lock().unwrap();
        assert!(matches!(lock.try_lock(), Err(TryLockError::WouldBlock)));
        std::thread::scope(|s| {
            let waiter = s.spawn(|| lock.lock().is_err());
            while lock.blocked() == 0 {
                std::thread::yield_now();
            }
            let panicking = std::panic::AssertUnwindSafe(move || {
                let _held = held;
                panic!("while holding the lock");
            });
            assert!(std::panic::catch_unwind(panicking).is_err());
            assert!(waiter.join().unwrap(), "the waiter sees the poison");
        });
        assert!(matches!(lock.try_lock(), Err(TryLockError::Poisoned(_))));
    }
}
