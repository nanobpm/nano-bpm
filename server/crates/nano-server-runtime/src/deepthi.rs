//! # Deepthi — the single-writer engine actor
//!
//! A single-writer command actor that owns the durable [`Journal`].
//!
//! Named for **Deepthi Akkoorath**, whose work on concurrency and distributed
//! consensus — including a randomized simulation framework for reliably
//! reproducing concurrent-interaction bugs in the core consensus algorithm — is
//! the inspiration for this subsystem. The actor model here descends from Erlang:
//! a single owner, a serial mailbox, and isolation instead of shared-memory
//! locks. Artists sign their work.
//!
//! The engine is a single writer, so every mutation must be serialized. The
//! previous design wrapped the [`Journal`] in a `std::sync::RwLock` shared across
//! all request tasks. That is an anti-pattern under an async runtime: a blocking
//! `std` lock contended by many tasks *parks the tokio worker thread* holding it
//! instead of yielding, so a burst of concurrent commands stalls the whole
//! runtime — measured here as a 240× collapse in per-request latency from only a
//! handful of concurrent producers.
//!
//! Instead, the [`Journal`] lives on one dedicated thread and commands reach it
//! through an `mpsc` channel; callers `await` a one-shot reply. This mirrors
//! Zeebe's per-partition `StreamProcessor` actor: a single owner, a serial
//! command queue, and tokio workers that only ever park on an async `await`
//! (never on a blocking lock). Serde-heavy request decode / response encode is
//! done by the caller *around* [`DeepthiHandle::with`], so the 50 KB variable
//! payloads are converted in parallel across cores rather than serially on the
//! engine thread.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::Instant;

use nano_server_storage::ended_watch::{EndedInstances, EndsHold};
use tokio::sync::{Semaphore, oneshot};

use crate::backpressure::AdaptiveController;
use crate::command_admission::{QueueClaim, await_or_cancel};
use crate::journal::Journal;

/// A unit of work executed on the engine thread against the owned [`Journal`].
type Job = Box<dyn FnOnce(&mut Journal) + Send>;

/// Monotonic milliseconds since the first call anywhere in the process. Used to
/// stamp when the engine thread picked up its current job so a sampler can read
/// the in-progress job's elapsed time (the wedge detector) without a wallclock.
/// Never returns `0` (offset by 1) so a freshly-stamped `job_start_mono_ms` can't
/// collide with the `0 == idle` sentinel on the very first call.
fn mono_ms() -> u64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    EPOCH.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// Liveness/heartbeat telemetry for one partition's engine actor, sampled ~1 Hz
/// by the metrics monitor and published as `nanobpm_actor_*` gauges. The whole
/// point is to disambiguate the sustained-load completion-freeze: a single
/// writer that stops committing is either **dead** (thread exited/panicked —
/// `alive=0`, `jobs` frozen), **wedged** inside one job (`current_job_ms` climbs
/// without bound while `jobs` is frozen and `hi_depth` piles up), or **idle**
/// (everything flat, `job_start_mono_ms==0`, depths 0 — the stall is upstream in
/// Raft commit, not the actor). Every field is a lock-free atomic updated on the
/// engine thread's hot path (one store per job) so sampling never contends it.
pub struct ActorStats {
    /// Global partition id this actor owns (the gauge label).
    pub partition: u64,
    /// Monotonic count of jobs the engine thread has fully executed. Flat under
    /// any freeze; the rate of change is the actor's true throughput.
    pub jobs: AtomicU64,
    /// Depth of the `High` (completion/read) queue.
    pub hi_depth: AtomicUsize,
    /// Depth of the `Low` (creation) queue (mirrors the create-admission gate's
    /// backlog signal).
    pub lo_depth: AtomicUsize,
    /// Queue wait (ms) of the most recently dequeued `High` job: the observed
    /// latency of the completion lane, read by the inbound-command admission
    /// gate (#4020, [`crate::command_admission`]).
    pub hi_last_wait_ms: AtomicU64,
    /// Queue wait (ms) of the most recently dequeued `Low` job.
    pub lo_last_wait_ms: AtomicU64,
    /// [`mono_ms`] at which the currently-running job started, or `0` when the
    /// thread is idle (parked in `pop`). A sampler computes the in-progress job's
    /// elapsed time as `mono_ms() - job_start_mono_ms`; an unbounded climb is the
    /// signature of a wedged single writer.
    pub job_start_mono_ms: AtomicU64,
    /// `true` while the engine thread is running; set `false` the instant its
    /// command loop exits for ANY reason (clean shutdown, or — the case we hunt —
    /// a panic inside a command that silently kills the single writer and hangs
    /// every subsequent `with().await` forever).
    pub alive: AtomicBool,
    /// Cumulative wall-clock nanoseconds this actor has spent *inside* a command
    /// (`job(journal)` — engine apply **plus** the journal write/fsync), summed
    /// over its whole life. The ~1 Hz monitor differences this against wall time
    /// across all a node's actors to derive **actor saturation ρ** = busy/elapsed:
    /// ρ→1 means the single writer is the wall (CPU-bound apply or disk-bound
    /// fsync — both are counted here because the fsync happens *inside* the timed
    /// region), ρ≪1 means throughput is limited upstream (a starved actor parks in
    /// `pop`, accruing no busy time). This is the cold-start-proof "are we the
    /// bottleneck" signal the admission compressor keys off — absolute, needs no
    /// learned baseline, and immune to external/worker strain by construction.
    pub busy_nanos: AtomicU64,
}

impl ActorStats {
    fn new(partition: u64) -> Arc<Self> {
        Arc::new(Self {
            partition,
            jobs: AtomicU64::new(0),
            hi_depth: AtomicUsize::new(0),
            lo_depth: AtomicUsize::new(0),
            hi_last_wait_ms: AtomicU64::new(0),
            lo_last_wait_ms: AtomicU64::new(0),
            job_start_mono_ms: AtomicU64::new(0),
            alive: AtomicBool::new(true),
            busy_nanos: AtomicU64::new(0),
        })
    }

    /// Elapsed milliseconds of the currently-running job, or `0` when the engine
    /// thread is idle (parked in `pop`). An unbounded climb is the signature of a
    /// wedged single writer.
    pub fn current_job_ms(&self) -> u64 {
        let start = self.job_start_mono_ms.load(Ordering::Relaxed);
        if start == 0 {
            0
        } else {
            mono_ms().saturating_sub(start)
        }
    }
}

/// Outcome of [`DeepthiHandle::try_with_admitted`] (#4020).
#[derive(Debug, PartialEq, Eq)]
pub enum Admitted<R> {
    /// The command ran on the engine thread.
    Ran(R),
    /// Rejected by bounded admission or shed past its queue deadline: never
    /// ran, safe to retry.
    Overloaded,
    /// The engine actor is dead and never started the command: it was not
    /// applied.
    Dead,
    /// The engine actor died running the command, which may have been applied
    /// and persisted: an unknown outcome, never safe to retry blindly.
    DiedRunning,
}

/// How many [`DeepthiHandle::try_with_within`] jobs one engine mailbox may hold
/// (#4706 review), and as many each of [`DeepthiHandle::try_with`] and
/// [`DeepthiHandle::try_with_low`] (#4819). A job whose caller gave up stays
/// queued until the engine reaches it, so retries against a stalled actor would
/// otherwise grow the unbounded queue for as long as the stall lasts.
pub const MAX_QUEUED_BOUNDED_JOBS: usize = 1024;

/// How many [`DeepthiHandle::try_liveness_probe`] jobs one engine mailbox may
/// hold (#4819).
const MAX_QUEUED_LIVENESS_PROBES: usize = 4;

/// How many [`DeepthiHandle::try_diagnostic_within`] jobs one engine mailbox
/// may hold (#4995).
const MAX_QUEUED_DIAGNOSTICS: usize = 8;

/// The places in an engine's mailbox for jobs whose caller may give up. A job
/// owns its permit, so it is released when the job leaves the queue, not when
/// its caller gives up.
struct JobAllowances {
    /// [`DeepthiHandle::try_with_within`], which is refused when none is left.
    within: Arc<Semaphore>,
    /// [`DeepthiHandle::try_with`], which waits for one. Apart from `within`,
    /// so waiting callers never get a bounded read refused.
    high: Arc<Semaphore>,
    /// [`DeepthiHandle::try_with_low`], which waits for one. Apart from `high`,
    /// so a starved `Low` lane never holds up completion-side work.
    low: Arc<Semaphore>,
    /// [`DeepthiHandle::try_liveness_probe`] (#4819): never used up by other
    /// callers, whose abandoned jobs would make a busy engine look dead.
    liveness: Arc<Semaphore>,
    /// [`DeepthiHandle::try_diagnostic_within`] (#4995), which waits for one.
    /// Apart from the others, so debug requests that pile up on a busy engine
    /// never get a client's read refused.
    diagnostics: Arc<Semaphore>,
}

impl JobAllowances {
    fn new() -> Self {
        let of = |places| Arc::new(Semaphore::new(places));
        Self {
            within: of(MAX_QUEUED_BOUNDED_JOBS),
            high: of(MAX_QUEUED_BOUNDED_JOBS),
            low: of(MAX_QUEUED_BOUNDED_JOBS),
            liveness: of(MAX_QUEUED_LIVENESS_PROBES),
            diagnostics: of(MAX_QUEUED_DIAGNOSTICS),
        }
    }
}

/// Withdraws a still-queued job when the future awaiting it is dropped.
struct CancelOnDrop<F>(Arc<QueueClaim<F>>);

impl<F> Drop for CancelOnDrop<F> {
    fn drop(&mut self) {
        let _ = self.0.try_cancel();
    }
}

/// Scheduling priority for a queued [`Job`].
///
/// The engine actor is a single writer shared by *creation* and *completion*:
/// `CreateInstance` and `CompleteJob`/`activateJobs`/etc all serialize on one
/// thread per partition. Under a flood of creates that share of the actor is
/// finite, so a high create rate can starve completion — the active-instance
/// backlog (created-but-not-completed) then runs away into congestion collapse.
/// This is acute under async durability, where the fsync latency that used to
/// implicitly rate-limit creation is gone.
///
/// Completion-priority breaks that: completion-side work (`High`) is always
/// dequeued ahead of creation (`Low`), so workers stay fed and the backlog drains
/// before any new instance is admitted. Creation thus self-throttles to the
/// spare actor capacity left after completion — exactly the admission control the
/// fsync brake used to provide, but without the throughput cost.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Priority {
    /// Completion-side and all reads: activate/complete/fail/correlate/queries.
    High,
    /// Instance creation. Yields to any pending completion work.
    Low,
    /// Debug dumps (#4995). They yield to all other work, and count towards
    /// neither its depth nor its latency, so they cannot get it refused. On an
    /// engine that never runs out of work, a dump gives up at its bound.
    Diagnostic,
}

/// The engine actor's priority mailbox: an intake drained in [`Priority`] order
/// by the single engine thread. The mutex is held only for the O(1) push/pop of a
/// boxed closure (never across the engine work itself), so — unlike the old
/// `RwLock<Journal>` — it never parks a tokio worker on a contended lock.
struct Mailbox {
    /// The engine's lifecycle lock (#1473) — see [`EngineLifecycle`].
    lifecycle: Arc<EngineLifecycle>,
    inner: Mutex<MailboxInner>,
    signal: Condvar,
    /// Heartbeat/liveness telemetry for this partition's engine thread. The
    /// mailbox owns it so both the producers (depth updates on push/pop) and the
    /// consumer loop (job count, in-progress-job stamp, alive flag) can reach it.
    stats: Arc<ActorStats>,
    allowances: JobAllowances,
}

struct MailboxInner {
    /// Queued jobs with the [`Instant`] they were enqueued, so the consumer
    /// can publish each lane's observed queue wait (#4020).
    hi: VecDeque<(Instant, Job)>,
    lo: VecDeque<(Instant, Job)>,
    diagnostics: VecDeque<Job>,
    /// Live [`DeepthiHandle`] count. When it hits zero with all queues drained,
    /// the consumer loop exits (mirrors an mpsc channel disconnect).
    producers: usize,
    /// Set (under this mutex) by [`Mailbox::fail_pending`] when the engine
    /// thread dies. Once closed, [`Mailbox::push`] rejects every submission by
    /// dropping the job — releasing its reply sender — so a request that passed
    /// an `is_alive` check just before the death can never land in an
    /// already-drained queue with no consumer (#1473 review).
    closed: bool,
}

impl Mailbox {
    fn new(partition: u64) -> Arc<Self> {
        Arc::new(Self {
            lifecycle: Arc::new(EngineLifecycle::default()),
            inner: Mutex::new(MailboxInner {
                hi: VecDeque::new(),
                lo: VecDeque::new(),
                diagnostics: VecDeque::new(),
                producers: 1,
                closed: false,
            }),
            signal: Condvar::new(),
            stats: ActorStats::new(partition),
            allowances: JobAllowances::new(),
        })
    }

    /// Enqueues `job`, or — when the mailbox is closed (the engine thread is
    /// dead) — drops it, so its reply sender is released and the awaiting
    /// caller terminates instead of hanging. Closure and enqueue are decided
    /// under the same mutex as the drain, so no ordering can strand a job.
    fn push(&self, priority: Priority, job: Job) {
        let _ = self.push_gated(priority, job, None);
    }

    /// [`push`](Self::push), but when `admission` is set the #4020 admission
    /// check runs under the SAME mutex as the enqueue, so concurrent producers
    /// cannot all observe a depth below the cap and then all append. Returns
    /// `false` (job dropped unqueued) when admission refuses it.
    fn push_gated(
        &self,
        priority: Priority,
        job: Job,
        admission: Option<crate::command_admission::CommandAdmission>,
    ) -> bool {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let client_lane = match priority {
            Priority::High => Some((g.hi.len(), &self.stats.hi_last_wait_ms)),
            Priority::Low => Some((g.lo.len(), &self.stats.lo_last_wait_ms)),
            // Never a client command; its places bound it.
            Priority::Diagnostic => None,
        };
        if let (Some(policy), Some((depth, last_wait))) = (admission, client_lane)
            && !crate::command_admission::admit_on_enqueue(
                depth,
                last_wait.load(Ordering::Relaxed),
                policy,
            )
        {
            drop(g);
            drop(job);
            return false;
        }
        if g.closed {
            drop(g);
            drop(job);
            return true;
        }
        match priority {
            Priority::High => {
                g.hi.push_back((Instant::now(), job));
                self.stats.hi_depth.store(g.hi.len(), Ordering::Relaxed);
            }
            Priority::Low => {
                g.lo.push_back((Instant::now(), job));
                self.stats.lo_depth.store(g.lo.len(), Ordering::Relaxed);
            }
            Priority::Diagnostic => g.diagnostics.push_back(job),
        }
        drop(g);
        self.signal.notify_one();
        true
    }

    /// Blocks until a job is available, returning it in [`Priority`] order.
    /// Returns the job together with the [`Priority`] queue it came from (so the
    /// latency instrumentation can attribute the sample to its command class —
    /// creates vs completions). Returns `None` once every producer handle is gone
    /// and all queues are empty (clean shutdown).
    fn pop(&self) -> Option<(Job, Priority)> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some((queued, job)) = g.hi.pop_front() {
                self.stats.hi_depth.store(g.hi.len(), Ordering::Relaxed);
                self.stats
                    .hi_last_wait_ms
                    .store(queued.elapsed().as_millis() as u64, Ordering::Relaxed);
                return Some((job, Priority::High));
            }
            if let Some((queued, job)) = g.lo.pop_front() {
                self.stats.lo_depth.store(g.lo.len(), Ordering::Relaxed);
                self.stats
                    .lo_last_wait_ms
                    .store(queued.elapsed().as_millis() as u64, Ordering::Relaxed);
                return Some((job, Priority::Low));
            }
            if let Some(job) = g.diagnostics.pop_front() {
                return Some((job, Priority::Diagnostic));
            }
            if g.producers == 0 {
                return None;
            }
            g = self.signal.wait(g).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Drops every queued job, releasing each one's resources — a `with` job's
    /// reply sender, so its awaiting caller terminates (its `reply_rx` resolves
    /// to `Err`) instead of hanging, and with it any engine-lifecycle guard that
    /// caller holds. Called when the engine thread dies: no consumer will ever
    /// drain these, so a queued apply / snapshot-capture would otherwise park
    /// its caller (and its shared lifecycle guard) forever, deadlocking a
    /// rebuild's `retire()` against the dead actor (#1473 review).
    fn fail_pending(&self) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.closed = true;
        // Move the queued jobs OUT under the lock, then drop them only after
        // releasing it: a queued closure may own a `DeepthiHandle` clone whose
        // `Drop` re-acquires this same (non-reentrant) mutex — dropping it while
        // held would self-deadlock the death handler (#1473 review).
        let hi = std::mem::take(&mut g.hi);
        let lo = std::mem::take(&mut g.lo);
        let diagnostics = std::mem::take(&mut g.diagnostics);
        self.stats.hi_depth.store(0, Ordering::Relaxed);
        self.stats.lo_depth.store(0, Ordering::Relaxed);
        drop(g);
        drop(hi);
        drop(lo);
        drop(diagnostics);
    }
}

/// The single per-engine LIFECYCLE LOCK (#1473).
///
/// An engine actor outlives the Raft member that drives it: a partition rebuild
/// retires the predecessor member and hands the same engine (or a journal
/// swapped into it from durable state) to the successor. Every operation that
/// must never interleave with that hand-over takes this one lock, instead of
/// each operation carrying its own bespoke fence/counter/gate:
///
/// - **Shared** ([`DeepthiHandle::lifecycle_enter`] for a Raft member bound to
///   an epoch, [`DeepthiHandle::lifecycle_shared`] for epoch-agnostic work):
///   Raft `apply`, snapshot capture / build+publish / install, and deployment
///   fan-out into the engine. A member-bound entry is refused (`None`) once the
///   epoch it was constructed in has been retired, so a late predecessor
///   operation can never touch the engine or the snapshot dir again.
/// - **Exclusive** ([`DeepthiHandle::lifecycle_exclusive`]): retiring the
///   member (fence + drain) and the rebuild's engine resolution — the health
///   probe, the durable reconstruction, and the journal swap. Acquiring it
///   retires the current epoch (every member bound to it is fenced) and waits
///   until no shared holder is in flight; tokio's `RwLock` is write-preferring,
///   so new shared entries queue behind it and then observe the new epoch.
///
/// **Lock order** (deadlock freedom): engine lifecycle lock → the journal's
/// segmented checkpoint permit. A snapshot build takes the build semaphore
/// BEFORE the lifecycle lock and never waits on the semaphore while holding it.
/// No holder of the lifecycle lock ever waits on another engine's lifecycle
/// lock, and the exclusive holder never waits on a Raft
/// apply (the member's core is shut down first). Callers bound the exclusive
/// acquisition with a timeout so a wedged shared holder fails the rebuild
/// closed (the supervisor retries) rather than hanging it.
#[derive(Default)]
pub struct EngineLifecycle {
    lock: Arc<tokio::sync::RwLock<()>>,
    epoch: AtomicU64,
    /// Set (never cleared) when the actor's initialization failed (#2275
    /// review): every [`DeepthiHandle::lifecycle_enter`] is refused from then
    /// on, whatever epoch the member bound — including one that read the epoch
    /// AFTER the failure, which an epoch bump alone cannot reject.
    poisoned: std::sync::atomic::AtomicBool,
    /// Serializes snapshot PUBLICATION with snapshot reaping across the local
    /// build path and the follower install path (#1488 review): both paths
    /// publish (the durable `current-snapshot.json` pointer + the
    /// current-snapshot cache) and then reap every other `snap-*` artifact,
    /// and each path's in-flight guard drops when it returns — so without
    /// this lock a paused publisher's sweep could delete the file a
    /// just-finished publisher made the durable recovery point, leaving
    /// recovery without that snapshot after the covered log is purged.
    /// Acquired AFTER the shared lifecycle read guard (lock order:
    /// lifecycle → snapshot publish).
    snapshot_publish: Arc<tokio::sync::Mutex<()>>,
}

/// A shared hold on an engine's lifecycle lock ([`EngineLifecycle`]).
pub type LifecycleShared = tokio::sync::OwnedRwLockReadGuard<()>;
/// An exclusive hold on an engine's lifecycle lock ([`EngineLifecycle`]).
pub type LifecycleExclusive = tokio::sync::OwnedRwLockWriteGuard<()>;
/// A hold on an engine's snapshot publication lock ([`EngineLifecycle`]).
pub type SnapshotPublishGuard = tokio::sync::OwnedMutexGuard<()>;

/// A cloneable handle to the engine actor. All engine mutation and engine-state
/// reads go through here; the [`Journal`] lives on a single dedicated thread, so
/// no async task ever blocks a tokio worker on a contended lock.
pub struct DeepthiHandle {
    mb: Arc<Mailbox>,
    /// The journal's recent instance ends, reachable without an engine turn.
    ended: Arc<EndedInstances>,
}

impl Clone for DeepthiHandle {
    fn clone(&self) -> Self {
        self.mb
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .producers += 1;
        Self {
            mb: Arc::clone(&self.mb),
            ended: Arc::clone(&self.ended),
        }
    }
}

impl Drop for DeepthiHandle {
    fn drop(&mut self) {
        let mut g = self.mb.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.producers -= 1;
        if g.producers == 0 {
            drop(g);
            // Wake the consumer so it observes shutdown and drops the Journal
            // (flushing its writer).
            self.mb.signal.notify_all();
        }
    }
}

/// Reaches an engine actor without keeping it running (#5177).
///
/// The engine's journal owns the sending side of its exporter's queue, so an
/// exporter with a [`DeepthiHandle`] waits for an engine that waits for the
/// exporter: neither thread ever ends. Whatever an engine feeds must hold this
/// instead. It can only submit jobs nobody waits for: once the last handle is
/// gone the engine ends, and later jobs are dropped with it.
#[derive(Clone)]
pub struct WeakDeepthiHandle {
    mb: Arc<Mailbox>,
}

impl WeakDeepthiHandle {
    /// [`DeepthiHandle::spawn_job`], or nothing when the engine has ended.
    pub fn spawn_job<F>(&self, f: F)
    where
        F: FnOnce(&mut Journal) + Send + 'static,
    {
        self.mb.push(Priority::High, Box::new(f));
    }
}

/// Fires when the engine thread's command loop unwinds — whether by clean
/// shutdown or (the case we hunt) a **panic inside a command**. Closes and
/// drains the mailbox, then clears the [`ActorStats::alive`] flag and logs
/// loudly so a silently-dead single writer can never again masquerade as a
/// mysterious completion-freeze. A clean shutdown is logged at debug level only.
/// The panic's payload/location is captured
/// separately by the process-wide panic hook installed in `main`.
///
/// It also DRAINS every still-queued request ([`Mailbox::fail_pending`]): a
/// `with` job queued behind the dead consumer would otherwise never run, so its
/// caller's `reply_rx` would never resolve — parking the caller (and any
/// engine-lifecycle guard it holds) forever and deadlocking a rebuild's
/// `retire()` against the dead actor (#1473 review). Dropping the queued jobs
/// releases their reply senders, so each pending caller terminates (its
/// `reply_rx` resolves to `Err`) and releases its guard.
///
/// ORDER MATTERS: the mailbox is closed and drained BEFORE `alive` flips to
/// `false`, so a caller that observes `is_alive() == false` is guaranteed the
/// mailbox already rejects new submissions — no window in which a request
/// lands in a not-yet-closed queue whose drain already ran (#1473 review).
struct AliveGuard {
    stats: Arc<ActorStats>,
    mb: Arc<Mailbox>,
}

impl Drop for AliveGuard {
    fn drop(&mut self) {
        // Terminate every pending request BEFORE publishing death or logging,
        // so a waiting caller's guard is released even if the log sink blocks,
        // and so `is_alive() == false` implies the mailbox is already closed.
        self.mb.fail_pending();
        self.stats.alive.store(false, Ordering::Relaxed);
        let panicking = thread::panicking();
        let jobs = self.stats.jobs.load(Ordering::Relaxed);
        if !panicking {
            // The loop returns only once no handle is left: nobody can reach
            // this engine, so nothing is down (#5177).
            tracing::debug!(
                partition = self.stats.partition,
                jobs,
                "engine actor thread ended: its last handle was dropped"
            );
            return;
        }
        tracing::error!(
            partition = self.stats.partition,
            jobs,
            panicking,
            "engine actor thread exited: the single writer for this partition is \
             DOWN — every subsequent create/complete on it will hang forever \
             (completion-freeze). See the panic hook for the cause."
        );
    }
}

impl DeepthiHandle {
    /// Spawns the engine thread that owns `journal` (owner of `partition`) and
    /// returns a handle to it. The thread runs until every [`DeepthiHandle`] clone
    /// is dropped (the channel closes), then drops the [`Journal`] — flushing its
    /// writer thread. The thread is detached: durability never depends on a clean
    /// shutdown because callers `await` each command's
    /// [`Commit`](crate::journal::Commit) before acknowledging, so an acknowledged
    /// write is already fsynced even on a hard kill.
    ///
    /// When `controller` is `Some`, the loop times every command and feeds the
    /// latency to the adaptive backpressure limiter (which sizes the in-flight
    /// watermark from observed per-command latency).
    pub fn spawn(
        mut journal: Journal,
        partition: u64,
        controller: Option<AdaptiveController>,
    ) -> Self {
        let mb = Mailbox::new(partition);
        let consumer = Arc::clone(&mb);
        let ended = Arc::clone(journal.ended_instances());
        let profile = std::env::var_os("NANOBPM_ACTOR_PROFILE").is_some();
        // Startup-only (partition boot / lazy replica engine): a thread-spawn
        // failure is OS resource exhaustion at boot, which is unrecoverable —
        // the partition can never serve writes — so we fail fast rather than
        // surface a half-initialized node.
        #[allow(
            clippy::expect_used,
            reason = "startup-only: OS thread-spawn failure at partition boot is unrecoverable resource exhaustion"
        )]
        thread::Builder::new()
            .name("nanobpmn-engine".into())
            .spawn(move || {
                // Closes + drains pending requests, then clears `alive` and
                // logs on exit/panic-unwind (drop-guard, so it fires even when
                // a command panics through the loop).
                let _alive = AliveGuard {
                    stats: Arc::clone(&consumer.stats),
                    mb: Arc::clone(&consumer),
                };
                if profile || controller.is_some() {
                    Self::run_instrumented(&consumer, &mut journal, profile, controller);
                } else {
                    let stats = &consumer.stats;
                    while let Some((job, _)) = consumer.pop() {
                        stats.job_start_mono_ms.store(mono_ms(), Ordering::Relaxed);
                        let before_job = Instant::now();
                        job(&mut journal);
                        stats
                            .busy_nanos
                            .fetch_add(before_job.elapsed().as_nanos() as u64, Ordering::Relaxed);
                        stats.job_start_mono_ms.store(0, Ordering::Relaxed);
                        stats.jobs.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
            .expect("spawn engine thread");
        Self { mb, ended }
    }

    /// A handle that does not keep the engine running.
    pub fn downgrade(&self) -> WeakDeepthiHandle {
        WeakDeepthiHandle {
            mb: Arc::clone(&self.mb),
        }
    }

    /// Keeps every instance end this engine records from now on until the hold
    /// is dropped (#4716). Takes no engine turn.
    pub fn hold_instance_ends(&self) -> EndsHold {
        EndedInstances::hold(&self.ended)
    }

    /// Command loop with per-command timing. Drives two optional consumers of the
    /// latency signal: the adaptive backpressure `controller` (per command) and,
    /// when `profile` is set, utilization logging (per 5 s window). Timing each
    /// `recv` (idle, queue empty = actor starved) and each job (busy) lets us tell
    /// whether the single writer is the bottleneck (busy≈100%) or whether
    /// throughput is limited upstream of it (busy≪100% = latency/client bound).
    fn run_instrumented(
        mb: &Mailbox,
        journal: &mut Journal,
        profile: bool,
        mut controller: Option<AdaptiveController>,
    ) {
        use std::time::Duration;
        const WINDOW: Duration = Duration::from_secs(5);

        let mut busy = Duration::ZERO;
        let mut idle = Duration::ZERO;
        let mut jobs: u64 = 0;
        let mut window_start = Instant::now();

        loop {
            let before_recv = Instant::now();
            let Some((job, prio)) = mb.pop() else {
                break;
            };
            idle += before_recv.elapsed();

            mb.stats
                .job_start_mono_ms
                .store(mono_ms(), Ordering::Relaxed);
            let before_job = Instant::now();
            job(journal);
            let job_time = before_job.elapsed();
            mb.stats.job_start_mono_ms.store(0, Ordering::Relaxed);
            mb.stats.jobs.fetch_add(1, Ordering::Relaxed);
            // Publish busy time for node-level actor-saturation ρ (always — this is
            // the admission compressor's control signal, not profiling output).
            mb.stats
                .busy_nanos
                .fetch_add(job_time.as_nanos() as u64, Ordering::Relaxed);

            // Feed the adaptive limiter every command, tagged with its class.
            // Both classes report pure apply time (`job_time`): creates (`Low`)
            // drive the create-processing concurrency limiter, completion-side
            // (`High`) drives the worker governor. The admission-backlog cap is
            // driven separately by the monitor-stepped backlog governor off e2e
            // job sojourn, not from here. A diagnostic is of neither class.
            if let Some(c) = controller.as_mut()
                && prio != Priority::Diagnostic
            {
                let is_create = prio == Priority::Low;
                c.record(job_time, is_create);
            }

            if !profile {
                continue;
            }
            busy += job_time;
            jobs += 1;

            let elapsed = window_start.elapsed();
            if elapsed >= WINDOW {
                let total = busy + idle;
                let busy_pct = if total.is_zero() {
                    0.0
                } else {
                    busy.as_secs_f64() / total.as_secs_f64() * 100.0
                };
                let jps = jobs as f64 / elapsed.as_secs_f64();
                let avg_us = if jobs > 0 {
                    busy.as_micros() as f64 / jobs as f64
                } else {
                    0.0
                };
                tracing::info!(
                    "actor: {jps:.0} jobs/s, busy {busy_pct:.1}%, avg {avg_us:.1}us/job ({jobs} jobs/window)"
                );
                busy = Duration::ZERO;
                idle = Duration::ZERO;
                jobs = 0;
                window_start = Instant::now();
            }
        }
    }

    /// Runs `f` on the engine thread at [`Priority::High`] and awaits its result.
    /// This is the default for every completion-side and read command; only
    /// instance creation uses [`with_low`](DeepthiHandle::with_low). The closure
    /// receives exclusive `&mut Journal`. Keep `f` cheap: do serde-heavy request
    /// decode and response encode on the caller side (before/after the call) so
    /// they run in parallel off the single engine thread.
    pub async fn with<R, F>(&self, f: F) -> R
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.with_priority(Priority::High, f).await
    }

    /// Fallible [`with`](DeepthiHandle::with): returns `None` instead of
    /// panicking when the engine actor is dead and can never answer — either
    /// already dead when the job is queued, or unwound while the job sat in the
    /// mailbox (its [`AliveGuard`] drains the queue, dropping the job's reply
    /// sender, so the receiver resolves to `Err`).
    ///
    /// Use this on every path that must SURVIVE the actor's death — the raft
    /// rebuild supervisor's health probe, recovery-metadata read, and journal
    /// swap (#1473): a `with` there would panic on the dead-actor `expect`,
    /// unwinding the supervisor task and halting recovery for EVERY partition,
    /// where `None` just fails this partition's pass (the supervisor retries).
    ///
    /// The caller may give up at any time (#4819): dropping this future, e.g.
    /// under a `tokio::time::timeout`, withdraws `f` unless it already started,
    /// so nothing runs after its caller was told it had no answer. A withdrawn
    /// job keeps its place in the queue until the actor reaches it, and at most
    /// [`MAX_QUEUED_BOUNDED_JOBS`] are queued: past that the caller waits for a
    /// place, outside the queue. `None` therefore always means a dead actor,
    /// never a busy one.
    pub async fn try_with<R, F>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.try_with_place(&self.mb.allowances.high, Priority::High, f)
            .await
    }

    /// [`try_with`](Self::try_with) for the probe that decides whether this
    /// engine is still usable (#4819). It has places of its own in the queue,
    /// so callers that gave up on a busy engine cannot keep the probe out and
    /// make the engine look dead.
    pub async fn try_liveness_probe<R, F>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.try_with_place(&self.mb.allowances.liveness, Priority::High, f)
            .await
    }

    /// Runs `f` once one of `places` is free. See [`try_with`](Self::try_with).
    async fn try_with_place<R, F>(
        &self,
        places: &Arc<Semaphore>,
        priority: Priority,
        f: F,
    ) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        // A free place is taken without a turn of the runtime's task budget. It
        // never overtakes a waiter: a released place goes to the first one.
        let permit = match Arc::clone(places).try_acquire_owned() {
            Ok(permit) => permit,
            // A dying actor drops its queue, and with it the places held.
            Err(_) => Arc::clone(places).acquire_owned().await.ok()?,
        };
        let claim = Arc::new(QueueClaim::new(f));
        let job_claim = Arc::clone(&claim);
        let _cancel = CancelOnDrop(claim);
        self.try_with_priority(priority, move |journal| {
            let _permit = permit;
            job_claim.try_start().map(|f| f(journal))
        })
        .await
        .flatten()
    }

    /// #3723 review: bounded [`try_with`](DeepthiHandle::try_with). Returns
    /// `None` when the actor is dead OR has not STARTED the job within
    /// `bound`. The queued job is cancelled before it can run when the bound
    /// elapses OR when this future is dropped (caller aborted), so a queued
    /// closure never executes after the caller gave up. If the job already
    /// began when the bound elapses, it is waited for (it is running, not
    /// stalled in the queue). While queued the job holds only a WEAK handle to
    /// `lease`, so a cancelled job stuck behind a stalled actor never pins the
    /// lifecycle lock (recovery can still take it exclusively). The job
    /// upgrades it to a strong handle before the PENDING→RUNNING transition and
    /// holds it until the closure returns, so running work keeps its lifecycle
    /// fence even if the caller is aborted and drops its own handle.
    ///
    /// Also `None`, without queueing, while [`MAX_QUEUED_BOUNDED_JOBS`] such
    /// jobs are still queued, cancelled ones included (#4706 review).
    pub async fn try_with_within<R, F, L>(
        &self,
        bound: std::time::Duration,
        lease: &Arc<L>,
        f: F,
    ) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
        L: Send + Sync + 'static,
    {
        let permit = Arc::clone(&self.mb.allowances.within)
            .try_acquire_owned()
            .ok()?;
        let claim = Arc::new(QueueClaim::new(f));
        let job_claim = Arc::clone(&claim);
        let job_lease = Arc::downgrade(lease);
        let cancel = CancelOnDrop(claim);
        let fut = Box::pin(self.try_with_priority(Priority::High, move |journal| {
            let _permit = permit;
            // Upgrade BEFORE claiming the job: if the caller is gone the lease
            // may be gone too, and the job must not run unfenced.
            let job_lease = job_lease.upgrade()?;
            let r = job_claim.try_start().map(|f| f(journal));
            drop(job_lease);
            r
        }));
        await_or_cancel(Some(Instant::now() + bound), &cancel.0, fut)
            .await
            .flatten()
            .flatten()
    }

    /// [`try_with_within`](Self::try_with_within) for a read-only probe whose
    /// caller must have an answer within `bound` (#4706 review): `None` also
    /// when the actor started `f` but did not finish it in time. An abandoned
    /// probe holds its place in the queue cap until the actor is through with
    /// it. Only for an `f` without effects, which may still run to its end.
    pub async fn try_probe_within<R, F>(&self, bound: std::time::Duration, f: F) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        tokio::time::timeout(bound, self.try_with_within(bound, &Arc::new(()), f))
            .await
            .ok()
            .flatten()
    }

    /// A read-only `f` for a debug route (#4995): `None` when the actor is dead
    /// or has not finished `f` within `bound`, the wait for a place included.
    /// It has a few places in a lane of its own, behind all other work
    /// ([`Priority::Diagnostic`]), so debug requests cannot keep other jobs out.
    /// Only for an `f` without effects: one that started runs to its end, one
    /// still queued at the bound is withdrawn.
    pub async fn try_diagnostic_within<R, F>(&self, bound: std::time::Duration, f: F) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        let places = &self.mb.allowances.diagnostics;
        tokio::time::timeout(bound, self.try_with_place(places, Priority::Diagnostic, f))
            .await
            .ok()
            .flatten()
    }

    /// Fallible [`with_low`](DeepthiHandle::with_low): like
    /// [`try_with`](DeepthiHandle::try_with) but at [`Priority::Low`], for
    /// off-hot-path reads that must answer an error rather than panic when the
    /// actor is dead (#3357 review: the usage-metrics ledger read).
    pub async fn try_with_low<R, F>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.try_with_place(&self.mb.allowances.low, Priority::Low, f)
            .await
    }

    /// Fallible [`with_priority`](DeepthiHandle::with_priority): `None` when
    /// the actor is dead (already, or unwinding with the job still queued).
    /// Private: an abandoned job stays queued, so every caller must bound how
    /// many it queues (#4819).
    async fn try_with_priority<R, F>(&self, priority: Priority, f: F) -> Option<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.try_with_priority_gated(priority, None, f)
            .await
            .ok()
            .flatten()
    }

    /// [`try_with_priority`](Self::try_with_priority) with an optional
    /// admission check performed atomically with the enqueue (#4020).
    /// `Err(())` = refused by admission (never queued, never ran).
    async fn try_with_priority_gated<R, F>(
        &self,
        priority: Priority,
        admission: Option<crate::command_admission::CommandAdmission>,
        f: F,
    ) -> Result<Option<R>, ()>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        if !self.is_alive() {
            return Ok(None);
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        // #2700: the job runs on the engine thread, not this task, so carry
        // the request's caller across for the journal apply to record.
        let caller = nano_server_storage::caller_scope::current_shared();
        let job: Job = Box::new(move |journal| {
            let reply = nano_server_storage::caller_scope::run_as(caller, || f(journal));
            // A dropped receiver (caller cancelled) is fine; the command still ran.
            // The undeliverable reply may own pending commit receipts; nobody is
            // left to wait on them, so drop it as detached rather than tripping
            // the #1855 drop bomb on (and killing) the engine thread.
            if let Err(undelivered) = reply_tx.send(reply) {
                crate::journal::Commit::detaching(move || drop(undelivered));
            }
        });
        if !self.mb.push_gated(priority, job, admission) {
            return Err(());
        }
        // `Err` means the sender was dropped without answering: the actor is
        // dead and its `AliveGuard` drained the queue (the panic hook already
        // captured the cause).
        Ok(DetachingReply(reply_rx).recv().await.ok())
    }

    /// Like [`with`](DeepthiHandle::with) but at [`Priority::Low`] — the engine
    /// services it only when no completion-side work is queued. Used by the
    /// instance-create path so a flood of creates cannot starve completion and
    /// run the active-instance backlog away into congestion collapse.
    pub async fn with_low<R, F>(&self, f: F) -> R
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.with_priority(Priority::Low, f).await
    }

    /// Runs `f` on the engine thread at the given [`Priority`] and awaits its
    /// result.
    pub async fn with_priority<R, F>(&self, priority: Priority, f: F) -> R
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        // #2700: the job runs on the engine thread, not this task, so carry
        // the request's caller across for the journal apply to record.
        let caller = nano_server_storage::caller_scope::current_shared();
        let job: Job = Box::new(move |journal| {
            let reply = nano_server_storage::caller_scope::run_as(caller, || f(journal));
            // A dropped receiver (caller cancelled) is fine; the command still ran.
            // The undeliverable reply may own pending commit receipts; nobody is
            // left to wait on them, so drop it as detached rather than tripping
            // the #1855 drop bomb on (and killing) the engine thread.
            if let Err(undelivered) = reply_tx.send(reply) {
                crate::journal::Commit::detaching(move || drop(undelivered));
            }
        });
        self.mb.push(priority, job);
        // A `None` here means the engine thread unwound mid-command (its
        // `AliveGuard` already cleared `ActorStats::alive` and logged the panic,
        // and the process-wide panic hook captured the cause). The single writer
        // is dead, so no reply can ever arrive — there is no typed error to
        // propagate through the `R`-returning API, and failing fast keeps a
        // wedged partition from hanging every caller forever.
        #[allow(
            clippy::expect_used,
            reason = "a dead engine thread can never answer; AliveGuard + the panic hook already surfaced the fatal unwind"
        )]
        DetachingReply(reply_rx)
            .recv()
            .await
            .expect("engine thread answered")
    }

    /// The bounded-admission run of a client command (#4020): like
    /// [`try_with`](Self::try_with), but under the [`crate::command_admission`]
    /// policy. The command is rejected at once, without queueing, when the
    /// `High` lane is already slower than the wait budget (or at the depth
    /// cap); and it is withdrawn unexecuted when its queue deadline passes
    /// before the engine reached it, answered by a timer at the deadline even
    /// while the actor is stalled (#4043). Either rejection is
    /// [`Admitted::Overloaded`]: the command never ran, so a retry is safe. A
    /// command that already started is waited for, never reported unapplied.
    /// The deadline is stamped at enqueue by
    /// [`crate::command_admission::enqueue_deadline`]: engine-generated work
    /// (outside a client `ingress`) is never shed.
    pub async fn try_with_admitted<R, F>(&self, f: F) -> Admitted<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        self.try_with_admitted_priority(Priority::High, f).await
    }

    /// [`try_with_admitted`](Self::try_with_admitted) on an explicit lane:
    /// creates are admitted against the `Low` lane they queue on (#4043).
    pub async fn try_with_admitted_priority<R, F>(&self, priority: Priority, f: F) -> Admitted<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        let policy = crate::command_admission::CommandAdmission::get();
        let deadline = crate::command_admission::enqueue_deadline_under(policy, Instant::now());
        self.try_with_admitted_by(priority, policy, deadline, f)
            .await
    }

    /// [`try_with_admitted_priority`](Self::try_with_admitted_priority) under
    /// an explicit `policy` and an already running `deadline`, so a command
    /// that passes several queues spends ONE wait budget across them (#4043).
    pub async fn try_with_admitted_by<R, F>(
        &self,
        priority: Priority,
        policy: crate::command_admission::CommandAdmission,
        deadline: Option<Instant>,
        f: F,
    ) -> Admitted<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        // Admission is gated on the client-work marker, NOT on a deadline
        // existing: a zero wait budget disables shedding but must keep the
        // independently configured hard depth cap (#4020 review).
        let client = nano_server_storage::caller_scope::is_client_command();
        let claim = Arc::new(QueueClaim::new(f));
        let job_claim = Arc::clone(&claim);
        let reply = Box::pin(self.try_with_priority_gated(
            priority,
            client.then_some(policy),
            move |journal| {
                job_claim
                    .try_start_before(deadline, Instant::now())
                    .map(|f| f(journal))
            },
        ));
        match await_or_cancel(deadline, &claim, reply).await {
            Some(Ok(Some(Some(r)))) => Admitted::Ran(r),
            // No answer can come any more: a command still unclaimed never ran.
            Some(Ok(None)) if claim.try_cancel() => Admitted::Dead,
            Some(Ok(None)) => Admitted::DiedRunning,
            // Refused at the enqueue, shed on dequeue, or withdrawn by the timer.
            Some(Err(()) | Ok(Some(None))) | None => Admitted::Overloaded,
        }
    }

    /// [`try_with_admitted`](Self::try_with_admitted) under an explicit
    /// admission `policy`.
    #[cfg(test)]
    async fn try_with_admitted_under<R, F>(
        &self,
        policy: crate::command_admission::CommandAdmission,
        f: F,
    ) -> Admitted<R>
    where
        F: FnOnce(&mut Journal) -> R + Send + 'static,
        R: Send + 'static,
    {
        let deadline = crate::command_admission::enqueue_deadline_under(policy, Instant::now());
        self.try_with_admitted_by(Priority::High, policy, deadline, f)
            .await
    }

    /// Enqueues `f` to run on the engine thread (at [`Priority::High`]) without
    /// awaiting a result. Used by background maintenance (e.g. the read-model
    /// exporter's hot-state eviction) that has no reply to deliver and must not
    /// block; eviction drains the backlog, so it belongs on the completion tier.
    pub fn spawn_job<F>(&self, f: F)
    where
        F: FnOnce(&mut Journal) + Send + 'static,
    {
        self.mb.push(Priority::High, Box::new(f));
    }

    /// Current depth of this partition's `Low` (creation) queue: creates that have
    /// been submitted but not yet applied because the engine is busy with
    /// completion-side work. The create-admission gate reads this to bound how
    /// long a create can wait (hence create-side latency) under overload. A relaxed
    /// load — an approximate bound is sufficient.
    pub fn pending_low(&self) -> usize {
        self.mb.stats.lo_depth.load(Ordering::Relaxed)
    }

    /// This partition's engine-actor heartbeat/liveness telemetry. Sampled ~1 Hz
    /// by the metrics monitor to publish the `nanobpm_actor_*` gauges that
    /// distinguish a dead / wedged / idle single writer under sustained load.
    pub fn stats(&self) -> &Arc<ActorStats> {
        &self.mb.stats
    }

    /// Whether this handle's engine actor thread is still running (#1473).
    /// `false` the instant the actor's command loop exits for ANY reason (clean
    /// shutdown or a panic inside a command — the `AliveGuard` clears it, and
    /// only AFTER it closed and drained the mailbox, so observing `false`
    /// guarantees a new submission is rejected rather than stranded). A caller
    /// about to reuse a handle for a long-lived rebuild MUST check this first:
    /// [`with`](Self::with) on a dead actor is rejected by the closed mailbox
    /// (its reply sender drops, so the await panics on the dead-actor
    /// `expect`) — use [`try_with`](Self::try_with) on any path that must
    /// survive the actor's death.
    pub fn is_alive(&self) -> bool {
        self.mb.stats.alive.load(Ordering::Relaxed)
    }

    /// The engine's current lifecycle epoch ([`EngineLifecycle`]). A Raft
    /// member records it at construction and passes it to
    /// [`lifecycle_enter`](Self::lifecycle_enter) for every operation.
    pub fn lifecycle_epoch(&self) -> u64 {
        self.mb.lifecycle.epoch.load(Ordering::SeqCst)
    }

    /// Enters the lifecycle lock SHARED on behalf of a member bound to `epoch`.
    /// `None` when that epoch has been retired — the caller must not touch the
    /// engine or its snapshot dir. The epoch only changes under the exclusive
    /// lock, so it cannot change while the returned guard is held.
    pub async fn lifecycle_enter(&self, epoch: u64) -> Option<LifecycleShared> {
        let guard = Arc::clone(&self.mb.lifecycle.lock).read_owned().await;
        (!self.is_poisoned() && self.lifecycle_epoch() == epoch).then_some(guard)
    }

    /// Enters the lifecycle lock SHARED for epoch-agnostic engine work
    /// (deployment fan-out): excluded only from a concurrent rebuild's engine
    /// resolution, so the work lands either before the durable read or in the
    /// swapped-in engine — never in between.
    pub async fn lifecycle_shared(&self) -> LifecycleShared {
        Arc::clone(&self.mb.lifecycle.lock).read_owned().await
    }

    /// Enters the lifecycle lock EXCLUSIVE and retires the current epoch. Wrap
    /// in a timeout: it waits for every shared holder to leave.
    pub async fn lifecycle_exclusive(&self) -> LifecycleExclusive {
        let guard = Arc::clone(&self.mb.lifecycle.lock).write_owned().await;
        self.mb.lifecycle.epoch.fetch_add(1, Ordering::SeqCst);
        guard
    }

    /// Permanently poisons this engine's lifecycle while `held` — THIS
    /// engine's exclusive lifecycle guard — is still held (#2275 review): no
    /// member, whether bound before or after this call, is ever admitted by
    /// [`lifecycle_enter`](Self::lifecycle_enter) again. Used when the actor's
    /// initialization failed, so a consumer that resolved the handle while it
    /// was gated can never apply against the un-initialized actor. Also
    /// retires the current epoch. Returns `false`, changing nothing, when
    /// `held` guards a different engine's lifecycle.
    pub fn poison_held(&self, held: &LifecycleExclusive) -> bool {
        if !Arc::ptr_eq(
            tokio::sync::OwnedRwLockWriteGuard::rwlock(held),
            &self.mb.lifecycle.lock,
        ) {
            return false;
        }
        self.mb.lifecycle.poisoned.store(true, Ordering::SeqCst);
        self.mb.lifecycle.epoch.fetch_add(1, Ordering::SeqCst);
        true
    }

    /// Whether [`poison_held`](Self::poison_held) poisoned this lifecycle.
    pub fn is_poisoned(&self) -> bool {
        self.mb.lifecycle.poisoned.load(Ordering::SeqCst)
    }

    /// Acquires the engine's snapshot publication lock (#1488 review). A
    /// snapshot build/install holds it across its publish (durable pointer +
    /// current-snapshot cache) AND its superseded-artifact reap, so a reap
    /// can never delete the file a concurrent publish just made the durable
    /// recovery point. Lock order: lifecycle (shared) → snapshot publish.
    pub async fn snapshot_publish_lock(&self) -> SnapshotPublishGuard {
        Arc::clone(&self.mb.lifecycle.snapshot_publish)
            .lock_owned()
            .await
    }

    /// Whether `self` and `other` drive the same engine lifecycle.
    pub fn same_lifecycle(&self, other: &DeepthiHandle) -> bool {
        Arc::ptr_eq(&self.mb.lifecycle, &other.mb.lifecycle)
    }
}

/// Reply receiver that, if dropped before its value is taken (the awaiting
/// caller was cancelled *after* the engine already sent the reply), discards
/// the queued value inside [`Commit::detaching`](crate::journal::Commit::detaching)
/// so a commit-bearing reply cannot trip the #1855 drop bomb on the caller's
/// thread. The send-side counterpart is the `Err(undelivered)` arm in the job.
struct DetachingReply<R>(oneshot::Receiver<R>);

impl<R> DetachingReply<R> {
    async fn recv(mut self) -> Result<R, oneshot::error::RecvError> {
        (&mut self.0).await
    }
}

impl<R> Drop for DetachingReply<R> {
    fn drop(&mut self) {
        // Close first so a racing send fails (and the job detaches it) rather
        // than landing after we look; then drain anything already queued.
        self.0.close();
        if let Ok(queued) = self.0.try_recv() {
            crate::journal::Commit::detaching(move || drop(queued));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// #5177: a weak handle reaches a running engine, and does not keep it
    /// running.
    #[test]
    fn a_weak_handle_does_not_keep_the_engine_running() {
        let handle = DeepthiHandle::spawn(Journal::in_memory(), 0, None);
        let weak = handle.downgrade();
        let (ran, seen) = std::sync::mpsc::channel();
        let again = ran.clone();
        weak.spawn_job(move |_| ran.send(()).unwrap());
        seen.recv_timeout(Duration::from_secs(30)).unwrap();
        let stats = Arc::clone(handle.stats());
        drop(handle);
        let deadline = Instant::now() + Duration::from_secs(30);
        while stats.alive.load(Ordering::Relaxed) {
            assert!(Instant::now() < deadline, "the engine thread still runs");
            thread::sleep(Duration::from_millis(1));
        }
        // Dropped, not queued for ever: its sender goes with it.
        weak.spawn_job(move |_| again.send(()).unwrap());
        assert!(seen.recv().is_err());
    }
    use crate::journal::Journal;

    /// #4020: drives client commands into a saturated actor (each command
    /// takes `SERVICE`) far faster than it drains, and returns every
    /// command's answer latency plus how many ran. `admitted` selects the
    /// bounded-admission path; otherwise the plain unbounded `try_with`.
    async fn saturated_drain(admitted: bool) -> (Vec<Duration>, usize) {
        const SERVICE: Duration = Duration::from_millis(10);
        const COMMANDS: usize = 120;
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
        let mut waiters = Vec::new();
        for _ in 0..COMMANDS {
            let h = h.clone();
            waiters.push(tokio::spawn(nano_server_storage::caller_scope::ingress(
                None,
                async move {
                    let sent = Instant::now();
                    let ran = if admitted {
                        matches!(
                            h.try_with_admitted_under(
                                crate::command_admission::CommandAdmission {
                                    max_wait_ms: 100,
                                    max_depth: 0,
                                },
                                |_| std::thread::sleep(SERVICE),
                            )
                            .await,
                            Admitted::Ran(())
                        )
                    } else {
                        h.try_with(|_| std::thread::sleep(SERVICE)).await.is_some()
                    };
                    (sent.elapsed(), ran)
                },
            )));
        }
        let mut latencies = Vec::new();
        let mut ran = 0;
        for w in waiters {
            let (latency, r) = w.await.expect("waiter");
            latencies.push(latency);
            ran += usize::from(r);
        }
        latencies.sort();
        (latencies, ran)
    }

    fn p99(latencies: &[Duration]) -> Duration {
        latencies[(latencies.len() * 99 / 100).min(latencies.len() - 1)]
    }

    /// #4020 red/green: under a drain the engine cannot keep up with, the
    /// unbounded queue answers its tail long past any client deadline (every
    /// command eventually runs, late: "outcome unknown" at the worker). The
    /// bounded-admission path answers every command within the wait budget
    /// plus one service time, and the excess gets a retryable rejection
    /// instead of a late success.
    #[test]
    fn bounded_admission_bounds_the_queue_wait_of_a_saturated_drain() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("rt");
        let (unbounded, ran) = rt.block_on(saturated_drain(false));
        assert_eq!(ran, 120, "the unbounded queue runs everything");
        assert!(
            p99(&unbounded) > Duration::from_millis(600),
            "the defect: an unbounded queue answers its tail late ({:?})",
            p99(&unbounded)
        );
        let (bounded, ran) = rt.block_on(saturated_drain(true));
        assert!(
            p99(&bounded) < Duration::from_millis(400),
            "queue wait is bounded under saturation (p99 {:?})",
            p99(&bounded)
        );
        assert!(ran > 0, "admitted work still runs");
        assert!(ran < 120, "the excess is rejected, not run late");
    }

    /// #4020 review: with the wait budget OFF (`0`) the hard depth cap still
    /// applies to client work, and the cap is enforced atomically with the
    /// enqueue: concurrent client submits against a blocked actor with cap 1
    /// queue exactly one, the rest are refused unqueued.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn depth_cap_holds_with_zero_wait_budget_under_concurrency() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_| {
            let _ = gate_rx.recv();
        });
        let stats = Arc::clone(h.stats());
        wait_until(|| stats.hi_depth.load(Ordering::Relaxed) == 0);
        let policy = crate::command_admission::CommandAdmission {
            max_wait_ms: 0,
            max_depth: 1,
        };
        let mut waiters = Vec::new();
        for _ in 0..16 {
            let h = h.clone();
            waiters.push(tokio::spawn(nano_server_storage::caller_scope::ingress(
                None,
                async move { h.try_with_admitted_under(policy, |_| ()).await },
            )));
        }
        // Deterministic sync, no sleep: the actor is gated, so exactly one
        // submit can be admitted and stay pending; every other submit must
        // have RETURNED (refused) before we check the depth. Waiting for all
        // 15 to finish means no producer can still be racing the cap.
        wait_until(|| waiters.iter().filter(|w| w.is_finished()).count() == 15);
        assert_eq!(stats.hi_depth.load(Ordering::Relaxed), 1, "cap exceeded");
        gate_tx.send(()).expect("release");
        let mut ran = 0;
        for w in waiters {
            match w.await.expect("waiter") {
                Admitted::Ran(()) => ran += 1,
                Admitted::Overloaded => {}
                Admitted::Dead | Admitted::DiedRunning => panic!("actor died"),
            }
        }
        assert_eq!(ran, 1, "exactly the one admitted command ran");
    }

    /// #4043 red/green: a client command queued behind a STALLED actor is
    /// answered `Overloaded` at its deadline, on either lane, without waiting
    /// for the actor to reach it, and never runs afterwards.
    #[tokio::test]
    async fn a_stalled_actor_never_delays_the_overload_answer() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_| {
            let _ = gate_rx.recv();
        });
        let ran = Arc::new(AtomicBool::new(false));
        for priority in [Priority::High, Priority::Low] {
            let ran = Arc::clone(&ran);
            let payload = Arc::new(());
            let queued_payload = Arc::clone(&payload);
            let answer = tokio::time::timeout(
                Duration::from_secs(5),
                h.try_with_admitted_by(
                    priority,
                    crate::command_admission::CommandAdmission {
                        max_wait_ms: 30,
                        max_depth: 0,
                    },
                    Some(Instant::now() + Duration::from_millis(30)),
                    move |_| {
                        let _payload = queued_payload;
                        ran.store(true, Ordering::SeqCst);
                    },
                ),
            )
            .await
            .expect("answered at the deadline while the actor is still stalled");
            assert_eq!(answer, Admitted::Overloaded);
            assert_eq!(
                Arc::strong_count(&payload),
                1,
                "the withdrawn command's payload is freed before the answer"
            );
        }
        gate_tx.send(()).expect("release");
        h.with_low(|_| ()).await;
        assert!(!ran.load(Ordering::SeqCst), "withdrawn work never runs");
    }

    /// #4043: a dead actor's answer says whether the command had started. One
    /// it died running may have been persisted; one still queued never ran.
    #[tokio::test]
    async fn a_dead_actor_tells_started_work_from_queued_work() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_| {
            let _ = gate_rx.recv();
        });
        let running = h.try_with_admitted(|_| -> () { panic!("boom") });
        let queued = h.try_with_admitted(|_| ());
        let release = async { gate_tx.send(()).expect("release") };
        let (running, queued, ()) = tokio::join!(running, queued, release);
        assert_eq!(running, Admitted::DiedRunning);
        assert_eq!(queued, Admitted::Dead);
    }

    /// #4043: work already running at its deadline is waited for, never
    /// reported as unapplied.
    #[tokio::test]
    async fn work_running_at_its_deadline_reports_its_outcome() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
        let deadline = Instant::now() + Duration::from_millis(500);
        let answer = h
            .try_with_admitted_by(
                Priority::High,
                crate::command_admission::CommandAdmission {
                    max_wait_ms: 500,
                    max_depth: 0,
                },
                Some(deadline),
                move |_| {
                    while Instant::now() < deadline + Duration::from_millis(50) {
                        thread::sleep(Duration::from_millis(5));
                    }
                    7
                },
            )
            .await;
        assert_eq!(answer, Admitted::Ran(7));
    }

    /// #2275 review: a poisoned lifecycle refuses members bound BEFORE and
    /// AFTER the poisoning; a foreign guard poisons nothing.
    #[test]
    fn poisoned_lifecycle_refuses_early_and_late_binders() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        rt.block_on(poisoned_lifecycle_refuses_early_and_late_binders_body());
    }

    async fn poisoned_lifecycle_refuses_early_and_late_binders_body() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
        let other = DeepthiHandle::spawn(Journal::in_memory_partition(2), 2, None);
        let foreign = other.lifecycle_exclusive().await;
        assert!(!h.poison_held(&foreign));
        drop(foreign);
        assert!(!h.is_poisoned());
        let guard = h.lifecycle_exclusive().await;
        let early = h.lifecycle_epoch();
        assert!(h.poison_held(&guard));
        drop(guard);
        assert!(h.lifecycle_enter(early).await.is_none());
        let late = h.lifecycle_epoch();
        assert!(h.lifecycle_enter(late).await.is_none());
        assert!(
            other
                .lifecycle_enter(other.lifecycle_epoch())
                .await
                .is_some()
        );
    }

    fn wait_until(mut cond: impl FnMut() -> bool) {
        for _ in 0..300 {
            if cond() {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("condition not met within 3s");
    }

    /// #3723 review: a job still queued behind a stalled actor when the bound
    /// elapses is cancelled and never runs after the caller gave up.
    #[tokio::test]
    async fn try_with_within_cancels_a_job_the_stalled_actor_never_started() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = gate_rx.recv();
        });
        let ran = Arc::new(AtomicBool::new(false));
        let ran2 = Arc::clone(&ran);
        let r = h
            .try_with_within(Duration::from_millis(50), &Arc::new(()), move |_j| {
                ran2.store(true, Ordering::SeqCst);
            })
            .await;
        assert!(r.is_none(), "timed out");
        gate_tx.send(()).expect("release gate");
        h.spawn_job(|_journal| {});
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 3);
        assert!(
            !ran.load(Ordering::SeqCst),
            "cancelled job must not run late"
        );
        assert_eq!(
            h.try_with_within(Duration::from_secs(5), &Arc::new(()), |_j| 7)
                .await,
            Some(7)
        );
    }

    /// #4706 review: jobs whose callers gave up still count towards the cap
    /// until a stalled actor drains them, so retries never grow the queue.
    #[tokio::test]
    async fn try_with_within_bounds_the_queue_of_a_stalled_actor() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (in_tx, in_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = in_tx.send(());
            let _ = gate_rx.recv();
        });
        in_rx.recv().expect("the actor is stalled in a job");
        for _ in 0..MAX_QUEUED_BOUNDED_JOBS + 10 {
            assert!(
                h.try_with_within(Duration::ZERO, &Arc::new(()), |_j| ())
                    .await
                    .is_none()
            );
        }
        assert_eq!(
            stats.hi_depth.load(Ordering::Relaxed),
            MAX_QUEUED_BOUNDED_JOBS
        );
        gate_tx.send(()).expect("release gate");
        wait_until(|| stats.hi_depth.load(Ordering::Relaxed) == 0);
        h.with(|_j| ()).await;
        assert_eq!(
            h.try_with_within(Duration::from_secs(5), &Arc::new(()), |_j| 7)
                .await,
            Some(7),
            "a drained queue admits again"
        );
    }

    /// #4706 review: a probe the actor started but does not finish is given up
    /// at the bound, and holds its place in the cap until the actor is through
    /// with it. Red before the fix: the caller waited for the running probe.
    ///
    /// The clock is paused until the actor has signalled from inside the probe,
    /// so the bound cannot elapse while the probe is still queued.
    #[tokio::test(start_paused = true)]
    async fn try_probe_within_gives_up_on_a_probe_that_stalls_while_running() {
        use futures_util::FutureExt;
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (in_tx, in_rx) = std::sync::mpsc::channel::<()>();
        let bound = Duration::from_millis(500);
        let mut probe = std::pin::pin!(h.try_probe_within(bound, move |_j| {
            let _ = in_tx.send(());
            let _ = gate_rx.recv();
        }));
        assert_eq!(probe.as_mut().now_or_never(), None, "the probe is queued");
        // Blocks the runtime's only thread, so the paused clock stands still.
        in_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("the actor started the probe");
        // Resumed, not advanced: the bounded lookup takes its deadline from the
        // std clock, which an advanced clock would leave behind.
        tokio::time::resume();
        let answer = tokio::time::timeout(bound * 3, probe).await;
        let free = h.mb.allowances.within.available_permits();
        gate_tx.send(()).expect("release the probe");
        assert_eq!(answer, Ok(None), "given up at the bound");
        assert_eq!(free, MAX_QUEUED_BOUNDED_JOBS - 1, "it still holds its slot");
        wait_until(|| h.mb.allowances.within.available_permits() == MAX_QUEUED_BOUNDED_JOBS);
        assert_eq!(
            h.try_probe_within(Duration::from_secs(5), |_j| 7).await,
            Some(7)
        );
    }

    /// #4995 review: debug requests given up on a stalled actor take none of the
    /// places of the client reads, and only a few in the queue. None of them
    /// runs late, and their places come back.
    #[tokio::test]
    async fn abandoned_diagnostics_do_not_keep_a_bounded_read_out() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (in_tx, in_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = in_tx.send(());
            let _ = gate_rx.recv();
        });
        in_rx.recv().expect("the actor is stalled in a job");
        let ran = Arc::new(AtomicBool::new(false));
        for _ in 0..MAX_QUEUED_BOUNDED_JOBS + 10 {
            let ran = Arc::clone(&ran);
            let given_up = h.try_diagnostic_within(Duration::ZERO, move |_j| {
                ran.store(true, Ordering::SeqCst);
            });
            assert_eq!(given_up.await, None);
        }
        let queued = h.mb.inner.lock().expect("mailbox").diagnostics.len();
        assert_eq!(stats.hi_depth.load(Ordering::Relaxed), 0);
        let lease = Arc::new(());
        let mut read = std::pin::pin!(h.try_with_within(Duration::from_secs(30), &lease, |_j| 7));
        let refused = futures_util::FutureExt::now_or_never(read.as_mut());
        gate_tx.send(()).expect("release gate");
        assert_eq!(refused, None, "the read is queued, not refused");
        assert_eq!(read.await, Some(7));
        assert_eq!(queued, MAX_QUEUED_DIAGNOSTICS);
        assert!(!ran.load(Ordering::SeqCst), "a withdrawn one must not run");
        assert_eq!(
            h.try_diagnostic_within(Duration::from_secs(30), |_j| 7)
                .await,
            Some(7),
            "a drained queue admits again"
        );
    }

    /// #4995 review: queued debug requests are not client work. They use up
    /// nothing of its depth cap, and run after it in both lanes, though they
    /// were queued first.
    #[tokio::test]
    async fn queued_diagnostics_neither_refuse_nor_delay_a_client_command() {
        use nano_server_storage::caller_scope;
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (in_tx, in_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = in_tx.send(());
            let _ = gate_rx.recv();
        });
        in_rx.recv().expect("the actor is stalled in a job");
        let order = Arc::new(Mutex::new(Vec::new()));
        let note = |what: &'static str| {
            let order = Arc::clone(&order);
            move |_: &mut Journal| order.lock().expect("order").push(what)
        };
        let bound = Duration::from_secs(30);
        let mut dumps: Vec<_> = (0..MAX_QUEUED_DIAGNOSTICS)
            .map(|_| Box::pin(h.try_diagnostic_within(bound, note("dump"))))
            .collect();
        for dump in &mut dumps {
            assert_eq!(futures_util::FutureExt::now_or_never(dump.as_mut()), None);
        }
        let policy = crate::command_admission::CommandAdmission {
            max_wait_ms: 0,
            max_depth: 1,
        };
        let create = h.try_with_admitted_by(Priority::Low, policy, None, note("create"));
        // The cap applies to what a client sent.
        let mut create = std::pin::pin!(caller_scope::ingress(None, create));
        let cancel = h.try_with_admitted_by(Priority::High, policy, None, note("cancel"));
        let mut cancel = std::pin::pin!(caller_scope::ingress(None, cancel));
        let refused = [
            futures_util::FutureExt::now_or_never(create.as_mut()),
            futures_util::FutureExt::now_or_never(cancel.as_mut()),
        ];
        gate_tx.send(()).expect("release gate");
        assert_eq!(refused, [None, None], "both are queued, not refused");
        assert_eq!(create.await, Admitted::Ran(()));
        assert_eq!(cancel.await, Admitted::Ran(()));
        for dump in dumps {
            assert_eq!(dump.await, Some(()));
        }
        let order = order.lock().expect("order");
        assert_eq!(order[..2], ["cancel", "create"]);
        assert_eq!(order.len(), 2 + MAX_QUEUED_DIAGNOSTICS);
    }

    /// #3723 review: aborting the caller while its job is queued behind a
    /// stalled actor cancels the job, and a running job holds the lease.
    #[tokio::test]
    async fn try_with_within_aborted_caller_cancels_queued_job_and_running_job_holds_lease() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = gate_rx.recv();
        });
        let ran = Arc::new(AtomicBool::new(false));
        let ran2 = Arc::clone(&ran);
        let h2 = h.clone();
        let queued_lease = Arc::new(());
        let queued_weak = Arc::downgrade(&queued_lease);
        let task = tokio::spawn(async move {
            h2.try_with_within(Duration::from_secs(60), &queued_lease, move |_j| {
                ran2.store(true, Ordering::SeqCst);
            })
            .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        task.abort();
        let _ = task.await;
        // The cancelled job is still queued behind the stalled actor, yet it
        // must not pin the lease (recovery needs the exclusive lifecycle lock).
        assert!(
            queued_weak.upgrade().is_none(),
            "a cancelled queued job must not hold the lease"
        );
        gate_tx.send(()).expect("release gate");
        h.spawn_job(|_journal| {});
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 3);
        assert!(
            !ran.load(Ordering::SeqCst),
            "aborted caller's job must not run"
        );

        // Running job: the lease outlives the caller's own handle.
        let lease = Arc::new(());
        let weak = Arc::downgrade(&lease);
        let (in_tx, in_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let h3 = h.clone();
        let task = tokio::spawn(async move {
            h3.try_with_within(Duration::from_secs(60), &lease, move |_j| {
                let _ = in_tx.send(());
                let _ = go_rx.recv();
            })
            .await
        });
        tokio::task::spawn_blocking(move || in_rx.recv())
            .await
            .expect("join")
            .expect("job started");
        task.abort();
        let _ = task.await;
        assert!(weak.upgrade().is_some(), "running job must hold the lease");
        go_tx.send(()).expect("release job");
        wait_until(|| weak.upgrade().is_none());
    }

    /// Stalls `h`'s actor in a job until the returned sender is used or dropped.
    fn stall(h: &DeepthiHandle) -> std::sync::mpsc::Sender<()> {
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let (in_tx, in_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = in_tx.send(());
            let _ = gate_rx.recv();
        });
        in_rx.recv().expect("the actor is stalled in a job");
        gate_tx
    }

    /// #4781: races the deadline timers of many queued commands, on both lanes,
    /// against an actor whose stall ends among those deadlines. Whichever wins
    /// a command, its answer is the truth: `Overloaded` never ran, `Ran` carries
    /// the command's own result, and the queue drains to zero.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_deadlines_against_the_actor_never_misreports_a_command() {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};

        const COMMANDS: usize = 400;
        const SPREAD: Duration = Duration::from_millis(40);
        // The deadlines are explicit; the policy itself never refuses here.
        let policy = crate::command_admission::CommandAdmission {
            max_wait_ms: 60_000,
            max_depth: 0,
        };
        for seed in 0..25_u64 {
            let random = |n: usize, below: u64| {
                BuildHasherDefault::<DefaultHasher>::default().hash_one((seed, n)) % below
            };
            let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            let release = stall(&h);
            let log = Arc::new(Mutex::new(Vec::new()));
            let (answer, mut answers) = tokio::sync::mpsc::unbounded_channel();
            let first_deadline = Instant::now() + Duration::from_millis(30);
            for n in 0..COMMANDS {
                // Every tenth command outlives the race, so some always run.
                let deadline = if n % 10 == 0 {
                    first_deadline + Duration::from_secs(120)
                } else {
                    first_deadline + Duration::from_micros(random(n, SPREAD.as_micros() as u64))
                };
                let priority = if random(n + COMMANDS, 2) == 0 {
                    Priority::High
                } else {
                    Priority::Low
                };
                let (h, log, answer) = (h.clone(), Arc::clone(&log), answer.clone());
                tokio::spawn(nano_server_storage::caller_scope::ingress(
                    None,
                    async move {
                        let command = move |_: &mut Journal| {
                            // Makes the drain last about as long as the spread.
                            // The slow ones are caught running by deadlines.
                            let slow = n % 16 == 1;
                            thread::sleep(Duration::from_micros(if slow { 3_000 } else { 20 }));
                            let mut log = log.lock().unwrap();
                            log.push(n);
                            log.len() - 1
                        };
                        let admitted = h
                            .try_with_admitted_by(priority, policy, Some(deadline), command)
                            .await;
                        let _ = answer.send((n, admitted));
                    },
                ));
            }
            drop(answer);

            // The release follows the deadlines, not a clock, so that a slow
            // machine still releases the stall among them.
            let expire_first = 1 + random(2 * COMMANDS, COMMANDS as u64 / 2) as usize;
            let mut release = Some(release);
            let (mut ran, mut shed) = (Vec::new(), Vec::new());
            while ran.len() + shed.len() < COMMANDS {
                let (n, admitted) = tokio::time::timeout(Duration::from_secs(60), answers.recv())
                    .await
                    .expect("every command is answered")
                    .expect("every waiter answers");
                match admitted {
                    Admitted::Ran(position) => ran.push((position, n)),
                    Admitted::Overloaded => shed.push(n),
                    Admitted::Dead | Admitted::DiedRunning => panic!("seed {seed}: actor died"),
                }
                if shed.len() == expire_first && release.is_some() {
                    assert!(ran.is_empty(), "seed {seed}: ran during the stall");
                    drop(release.take());
                }
            }

            // Behind every entry of both lanes, so nothing can still run.
            h.with_low(|_| ()).await;
            assert_eq!(h.stats().hi_depth.load(Ordering::Relaxed), 0);
            assert_eq!(h.stats().lo_depth.load(Ordering::Relaxed), 0);
            // Each command that ran is where its own answer says, and the log
            // holds nothing else: no shed command, and none that ran twice.
            ran.sort_unstable();
            let logged: Vec<_> = log.lock().unwrap().iter().copied().enumerate().collect();
            assert_eq!(ran, logged, "seed {seed}: shed commands {shed:?}");
            assert!(ran.len() >= COMMANDS / 10, "seed {seed}");
        }
    }

    /// #4819: callers of the plain fallible requests that gave up on a stalled
    /// actor never grow its queue past the cap, on either lane, and nothing
    /// they asked for runs once the actor goes on. Red before the fix: every
    /// abandoned job stayed queued, and then ran.
    #[tokio::test]
    async fn abandoned_try_with_jobs_are_bounded_and_never_run() {
        use futures_util::FutureExt;
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        let gate = stall(&h);
        let ran = Arc::new(AtomicUsize::new(0));
        for _ in 0..MAX_QUEUED_BOUNDED_JOBS + 10 {
            let (high, low) = (Arc::clone(&ran), Arc::clone(&ran));
            let given_up = h
                .try_with(move |_j| high.fetch_add(1, Ordering::SeqCst))
                .now_or_never();
            assert_eq!(given_up, None, "the actor is stalled");
            let given_up = h
                .try_with_low(move |_j| low.fetch_add(1, Ordering::SeqCst))
                .now_or_never();
            assert_eq!(given_up, None, "the actor is stalled");
        }
        let held = (
            stats.hi_depth.load(Ordering::Relaxed),
            stats.lo_depth.load(Ordering::Relaxed),
        );
        // A caller that does not give up waits for its turn: a full queue is
        // not a dead actor.
        let patient = h.try_with(|_j| 7);
        let (answer, ()) = tokio::join!(patient, async {
            gate.send(()).expect("release the actor");
        });
        assert_eq!(answer, Some(7), "answered once the actor goes on");
        assert_eq!(h.try_with_low(|_j| 8).await, Some(8));
        assert_eq!(held, (MAX_QUEUED_BOUNDED_JOBS, MAX_QUEUED_BOUNDED_JOBS));
        assert_eq!(ran.load(Ordering::SeqCst), 0, "a withdrawn job never runs");
    }

    /// #4819: a caller waiting for a place in a full queue is answered `None`
    /// when the actor dies, like one whose job is queued.
    #[tokio::test]
    async fn a_caller_waiting_for_a_full_queue_learns_that_the_actor_died() {
        use futures_util::FutureExt;
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = gate_rx.recv();
            panic!("boom: the actor dies");
        });
        for _ in 0..MAX_QUEUED_BOUNDED_JOBS {
            let _ = h.try_with(|_j| ()).now_or_never();
        }
        let mut waiting = Box::pin(h.try_with(|_j| ()));
        assert_eq!(waiting.as_mut().now_or_never(), None);
        gate_tx.send(()).expect("release the actor");
        let answer = tokio::time::timeout(Duration::from_secs(30), waiting).await;
        assert_eq!(answer, Ok(None));
    }

    /// #1855: a caller cancelled before its reply is delivered must not let the
    /// undeliverable reply's pending `Commit` trip the drop bomb on (and kill)
    /// the engine thread.
    #[test]
    fn cancelled_request_with_pending_commit_keeps_actor_alive() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = gate_rx.recv();
        });
        let (_ack_tx, ack_rx) = oneshot::channel::<()>();
        use std::future::Future;
        let mut fut = Box::pin(h.with_priority(Priority::High, move |_journal| {
            crate::journal::Commit::from_ack(ack_rx)
        }));
        // Poll once so the job is enqueued, then cancel the caller.
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        drop(fut);
        gate_tx.send(()).expect("release gate");
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 2);
        h.spawn_job(|_journal| {});
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 3);
        assert!(stats.alive.load(Ordering::Relaxed), "actor survived");
    }

    /// #1855 (cancel-after-send): the engine already delivered a
    /// commit-bearing reply, then the caller is cancelled before polling again.
    /// Dropping the caller's future must discard the queued reply as detached
    /// instead of tripping the drop bomb on the caller's thread. Covers both
    /// reply paths (`with_priority` and `try_with`).
    #[test]
    fn cancelled_after_send_drops_queued_commit_reply_silently() {
        use std::future::Future;
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);

        // Each closure blocks on a gate until the caller's first poll has
        // returned Pending, so the reply is deterministically sent AFTER that
        // poll (no race where the engine replies before the first poll).
        let (go_a, gate_a) = std::sync::mpsc::channel::<()>();
        let (_ack_a, rx_a) = oneshot::channel::<()>();
        let mut fut = Box::pin(h.with_priority(Priority::High, move |_journal| {
            let _ = gate_a.recv();
            crate::journal::Commit::from_ack(rx_a)
        }));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        go_a.send(()).expect("release closure a");
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 1);
        drop(fut); // reply is queued, never received

        let (go_b, gate_b) = std::sync::mpsc::channel::<()>();
        let (_ack_b, rx_b) = oneshot::channel::<()>();
        let mut fut = Box::pin(h.try_with(move |_journal| {
            let _ = gate_b.recv();
            crate::journal::Commit::from_ack(rx_b)
        }));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        go_b.send(()).expect("release closure b");
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 2);
        drop(fut);

        assert!(stats.alive.load(Ordering::Relaxed), "actor survived");
    }

    #[test]
    fn heartbeat_counts_jobs_and_reports_alive_and_partition() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(3), 3, None);
        let stats = Arc::clone(h.stats());
        assert_eq!(stats.partition, 3);
        assert!(stats.alive.load(Ordering::Relaxed));

        for _ in 0..5 {
            h.spawn_job(|_journal| {});
        }
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 5);
        // An idle (parked) actor reports no in-progress job.
        assert_eq!(stats.current_job_ms(), 0);
        assert!(stats.alive.load(Ordering::Relaxed));
    }

    #[test]
    fn current_job_ms_climbs_while_a_job_runs() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        // A job that sleeps mimics a wedged single writer.
        h.spawn_job(|_journal| thread::sleep(Duration::from_millis(150)));
        wait_until(|| stats.current_job_ms() >= 50);
        assert!(
            stats.current_job_ms() >= 50,
            "in-progress job time is visible"
        );
        // Once it finishes the actor is idle again.
        wait_until(|| stats.jobs.load(Ordering::Relaxed) >= 1);
        wait_until(|| stats.current_job_ms() == 0);
    }

    #[test]
    fn panicking_job_flips_alive_without_poisoning_the_mailbox() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        // A command that panics kills the single writer thread.
        h.spawn_job(|_journal| panic!("boom"));
        wait_until(|| !stats.alive.load(Ordering::Relaxed));
        assert!(!stats.alive.load(Ordering::Relaxed));
        // The panic happened with the mailbox lock released, so producers can
        // still submit (mutex is NOT poisoned) — submission must not panic even
        // though the consumer is gone. The closed mailbox rejects the job rather
        // than stranding it in a queue nobody drains (#1473 review).
        h.spawn_job(|_journal| {});
        assert_eq!(h.stats().hi_depth.load(Ordering::Relaxed), 0);
    }

    /// A poisoned mailbox mutex (a panic while the guard is held) must not
    /// wedge the actor: push/pop recover the guard and keep the queue
    /// serviceable.
    #[test]
    fn mailbox_survives_poisoned_lock() {
        let mb = Mailbox::new(0);
        {
            let inner: &Mutex<MailboxInner> = &mb.inner;
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _g = inner.lock();
                panic!("poison mailbox");
            }));
        }
        // Producers and the consumer both recover the poisoned guard.
        mb.push(Priority::High, Box::new(|_journal| {}));
        let (job, prio) = mb.pop().expect("job enqueued before poison is served");
        assert_eq!(prio, Priority::High);
        drop(job);
    }

    /// #1473 (review): when the engine actor dies with a `with` request still
    /// QUEUED, the pending request is terminated — its reply sender is dropped,
    /// so the awaiting caller's `reply_rx` resolves (to `Err`, surfacing as a
    /// panic at the `expect`) instead of hanging forever, and any
    /// engine-lifecycle guard the caller holds is released with it. This is
    /// what lets a rebuild's `retire()` drain past a dead actor instead of
    /// timing out on a guard that can never leave.
    #[test]
    fn actor_death_terminates_a_queued_request_and_releases_its_guard() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());

        // A job that parks the actor until released, then PANICS — dying while
        // the `with` below is still queued behind it. The park guarantees the
        // `with` is enqueued (not yet served) at the moment of the unwind.
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (block_tx, block_rx) = std::sync::mpsc::channel::<()>();
        h.spawn_job(move |_journal| {
            let _ = started_tx.send(()); // the actor is now INSIDE this job
            let _ = block_rx.recv(); // park until the test releases us
            panic!("boom"); // die with the `with` still queued behind us
        });
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the blocking job is running");

        // The queued request: its caller holds a lifecycle guard across the
        // await — the exact shape the rebuild's retire() must be able to drain.
        let guard_holder = h.clone();
        let caller = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("rt");
            // The `with` await panics once the actor is dead (its pending job's
            // reply sender is dropped, closing the oneshot). Catch that panic so
            // the thread returns normally; the caller's guard drops with the
            // frame either way — it is NOT held forever.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                rt.block_on(async move {
                    let _guard = guard_holder.lifecycle_shared().await;
                    // Queues behind the parked job; terminated by the actor's
                    // death rather than hanging on a reply that can never arrive.
                    guard_holder.with(|_j| ()).await;
                });
            }));
        });
        // Wait until the `with` request is actually QUEUED behind the parked job
        // (the parked job was already popped, so depth 1 == the `with`).
        wait_until(|| h.stats().hi_depth.load(Ordering::Relaxed) >= 1);

        // Release the parked job: it panics, unwinding the actor with the
        // caller's `with` still queued behind it.
        let _ = block_tx.send(());
        wait_until(|| !stats.alive.load(Ordering::Relaxed));
        assert!(!stats.alive.load(Ordering::Relaxed));

        // The queued request's caller terminated (its guard released) rather
        // than hanging on a reply that can never arrive.
        caller
            .join()
            .expect("a queued request is terminated when the actor dies");
    }

    /// #1473 (review): `try_with` is the FALLIBLE request the rebuild
    /// supervisor's probe / metadata read / swap use. It must return `None` —
    /// never panic, never hang — both when the actor is already dead and when
    /// it dies with the request still queued, so the supervisor task survives
    /// and keeps recovering the other partitions.
    #[test]
    fn try_with_returns_none_on_a_dead_actor_without_panicking() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());

        // Already-dead actor: `None` immediately, nothing queued.
        h.spawn_job(|_journal| panic!("boom"));
        wait_until(|| !stats.alive.load(Ordering::Relaxed));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        let dead = h.clone();
        let answered = rt.block_on(async move { dead.try_with(|_j| 1u32).await });
        assert_eq!(answered, None, "a dead actor never answers");
        assert_eq!(
            h.stats().hi_depth.load(Ordering::Relaxed),
            0,
            "an already-dead actor's request is never queued"
        );

        // Live actor that dies with the `try_with` still queued behind a parked
        // job: the drain drops the reply sender, so the await resolves to None.
        let h2 = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats2 = Arc::clone(h2.stats());
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (block_tx, block_rx) = std::sync::mpsc::channel::<()>();
        h2.spawn_job(move |_journal| {
            let _ = started_tx.send(());
            let _ = block_rx.recv();
            panic!("boom");
        });
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the blocking job is running");
        let caller_handle = h2.clone();
        let caller = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("rt");
            rt.block_on(async move { caller_handle.try_with(|_j| 2u32).await })
        });
        wait_until(|| h2.stats().hi_depth.load(Ordering::Relaxed) >= 1);
        let _ = block_tx.send(());
        wait_until(|| !stats2.alive.load(Ordering::Relaxed));
        let answered = caller
            .join()
            .expect("try_with never panics on a dead actor");
        assert_eq!(answered, None, "a queued try_with resolves to None");
    }

    /// #1473 (review): the check-before-death / enqueue-after-drain ordering.
    /// A request that passed `is_alive` just before the actor died is pushed
    /// AFTER `fail_pending` drained the queue. The closed mailbox must reject
    /// it (dropping its reply sender) rather than strand it with no consumer.
    #[test]
    fn push_after_the_drain_is_rejected_not_stranded() {
        let h = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let stats = Arc::clone(h.stats());
        h.spawn_job(|_journal| panic!("boom"));
        wait_until(|| !stats.alive.load(Ordering::Relaxed));

        // Simulate the late enqueue directly (bypassing the is_alive fast path).
        let (reply_tx, mut reply_rx) = oneshot::channel::<u32>();
        h.mb.push(
            Priority::High,
            Box::new(move |_journal| {
                let _ = reply_tx.send(3);
            }),
        );
        assert_eq!(
            h.stats().hi_depth.load(Ordering::Relaxed),
            0,
            "a closed mailbox never queues"
        );
        assert!(
            matches!(
                reply_rx.try_recv(),
                Err(oneshot::error::TryRecvError::Closed)
            ),
            "the rejected job's reply sender is released, so the caller terminates"
        );
    }
}
