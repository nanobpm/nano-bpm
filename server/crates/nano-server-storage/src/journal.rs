//! An append-only event journal that makes the embedded engine durable.
//!
//! The engine itself is in-memory and event-sourced ([`Engine::apply_command_at`]
//! returns the complete, ordered list of events a command produced). This
//! [`Journal`] wraps the engine and persists those events to a newline-delimited
//! JSON log. Writes are handed to a dedicated background thread that
//! **group-commits** — batching every concurrently in-flight command into a
//! single `write` + `fsync` — and a command is acknowledged only once its events
//! are fsynced, so anything the server returns `200` for survives a crash. On
//! startup the log is replayed through [`Engine::replay`] to reconstruct state
//! and the key generator.
//!
//! **Activation locks are deliberately not journaled.** Job activation
//! (`activateJobs`) and lock expiry are *volatile lease state*: a crash forfeits
//! every lock, returning uncompleted jobs to the activatable pool. Recording
//! only durable business facts keeps the log small and gives a clean recovery
//! semantic — after a restart, workers simply re-activate.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use nanobpmn_engine_core::{
    ActivatedJob, Command, Engine, EngineError, Event, Incident, IncidentState, InstallReceipt,
    InstanceSnapshot, JobState, Key, MessageSubscriptionState, OrphanKind, ProcessInstance,
    ProcessInstanceState, State, TimerState, UserTaskState, Value, encode_record_json,
};
use tokio::sync::oneshot;

use crate::coldspill::{ActivationRank, ColdIndex};
use crate::projection_ledger::ProjectionLedger;
use crate::seglog::{ActiveSegment, SegShared};
use crate::varspill::VarSpillStore;
use crate::varstore::VarStore;

/// A variable-upsert delta: each changed instance's current variable map as a
/// cheap `Arc` clone (the deep read happens off the engine thread when the host
/// serializes it into the durable var store).
type VarUpsertDelta = Vec<(Key, Arc<BTreeMap<String, Value>>)>;

/// The result of a lean-snapshot checkpoint (see
/// [`Journal::snapshot_and_rotate_lean`]): the control-only snapshot, the event
/// count it covers, the changed instances' current variable maps to upsert into
/// the durable var store (cheap `Arc` clones — the deep read happens off the
/// engine thread), and the terminal instances' keys to delete from it.
type LeanCheckpoint = (
    nanobpmn_engine_core::EngineSnapshot,
    u64,
    VarUpsertDelta,
    Vec<Key>,
);

/// A durable-write request handed to the background journal writer: the
/// newline-terminated, serialized bytes for one command's events, the number of
/// events they encode (so the segmented writer can track absolute positions),
/// plus a one-shot sender signalled once those bytes are fsynced to disk.
/// Shared cell holding the read-model exporter senders for a segmented shared
/// writer, keyed by global partition id. The writer thread and every
/// shared-backed [`Journal`] hold an `Arc` clone; a shared-backed
/// [`Journal::set_exporter`] registers its partition's sender, and the writer
/// forwards each committed command's events through the matching partition's
/// sender in fsync (log) order (see [`forward_shared_export`]). Sharding the map
/// by partition lets each owned partition drive its own read-store shard +
/// exporter thread, so projection scales with cores. Empty for the non-shared
/// journals (which forward from `persist()` and leave this untouched).
///
/// The value pairs each partition's sender with its exporter-queue byte gauge
/// (`Arc<AtomicU64>`): the writer increments it by each forwarded command's
/// serialized size before the send, and the exporter thread decrements it after
/// the batch is projected. The create-admission path reads the same gauge to
/// steer creates away from — and, once every local shard is saturated, shed —
/// so the resident exporter backlog stays bounded under a large-variable flood
/// (see `ExporterBackpressure`).
type ExporterCell = Arc<Mutex<BTreeMap<u64, (Sender<ExportBatch>, Arc<AtomicU64>)>>>;

/// How many projection fences one journal may have queued towards its
/// exporter (#4706 review). An exporter that retries a failing export stops
/// draining its unbounded channel, and a waiter that gave up leaves its marker
/// behind, so repeated reads would otherwise grow the queue without any write.
pub const MAX_OUTSTANDING_PROJECTION_FENCES: usize = 1024;

/// A read-model export item handed to an exporter thread: a command's events
/// plus `bytes`, an estimate of their resident cost (the serialized journal
/// bytes for those events) used to account the exporter queue's size for
/// backpressure. `bytes` is `0` on the non-shared (in-memory / legacy
/// single-file) path, which does not participate in exporter-queue accounting.
pub struct ExportBatch {
    pub events: Arc<Vec<Event>>,
    pub bytes: u32,
    /// A read-model **projection fence** (#2395): `Some` only on the empty
    /// marker batch [`Journal::projection_fence`] enqueues. The exporter signals
    /// it once every batch queued ahead of it on this partition's channel is
    /// projected, so the waiter knows the read model reflects every event this
    /// partition committed before the fence. `None` on every event batch.
    pub fence: Option<oneshot::Sender<()>>,
    /// The fence's share of [`MAX_OUTSTANDING_PROJECTION_FENCES`], released
    /// when the marker is dropped, wherever that happens (#4706 review).
    /// `None` on every other batch.
    pub fence_permit: Option<Arc<()>>,
    /// `true` only on the empty marker batch a runtime snapshot adoption
    /// enqueues (#2291 review): the adopted engine state holds instances that
    /// were never projected into this shard, so the shard can no longer prove
    /// an instance absent. The exporter permanently disables the shard's
    /// archived-correlation GC before projecting anything queued after it.
    pub disable_correlation_gc: bool,
    /// #2589: the adopted engine state, set only on the runtime snapshot
    /// adoption marker. The exporter reseeds the shard's read model from it
    /// (in channel order: after every batch queued ahead, before every batch
    /// queued after), so snapshot-only state — deployments, instances, the
    /// staged deployment-install buffer — reaches the read model without a
    /// restart. The cursor is kept at its pre-reseed position.
    pub adopted_state: Option<Arc<nanobpmn_engine_core::State>>,
    /// #2589: the durable "reconcile pending" marker of this adoption
    /// ([`crate::seglog::mark_reseed_pending`]), removed by the exporter once
    /// its reconcile committed. `None` for an in-memory journal (nothing to
    /// recover across a restart) and on every other batch.
    pub reseed_pending: Option<std::path::PathBuf>,
    /// #3624: the partition's cumulative journal event count at the END of
    /// this batch (its events occupy `[position - events.len(), position)` of
    /// the partition's demultiplexed log). Stamped only on a segmented
    /// journal — by the shared multi-partition writer, and by `persist()` on
    /// a single-partition one — whose log a hard-paused exporter can re-read
    /// ([`crate::seglog::read_partition_chunk`]) instead of holding the batch
    /// in memory. `None` on every other path and on markers.
    pub position: Option<u64>,
    /// #4571: when the committed events were queued for projection, the start
    /// of the projection latency the exporter reports per partition
    /// ([`crate::metrics::record_projection_latency`]). `None` on markers and
    /// on a batch re-read from the journal after a hard pause.
    pub queued_at: Option<std::time::Instant>,
}

impl ExportBatch {
    /// An event batch (no fence).
    pub fn events(events: Arc<Vec<Event>>, bytes: u32) -> Self {
        Self {
            events,
            bytes,
            fence: None,
            fence_permit: None,
            disable_correlation_gc: false,
            adopted_state: None,
            reseed_pending: None,
            position: None,
            queued_at: Some(std::time::Instant::now()),
        }
    }

    /// The empty marker batch of a projection fence (#2395).
    fn fence(fence: oneshot::Sender<()>, permit: Arc<()>) -> Self {
        Self {
            events: Arc::new(Vec::new()),
            bytes: 0,
            fence: Some(fence),
            fence_permit: Some(permit),
            disable_correlation_gc: false,
            adopted_state: None,
            reseed_pending: None,
            position: None,
            queued_at: None,
        }
    }

    /// The empty marker batch a runtime snapshot adoption enqueues: it reseeds
    /// the shard's read model from the adopted `state` (#2589) and disables the
    /// shard's archived-correlation GC (#2291 review).
    pub fn snapshot_adopted(
        state: Arc<nanobpmn_engine_core::State>,
        reseed_pending: Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            events: Arc::new(Vec::new()),
            bytes: 0,
            fence: None,
            fence_permit: None,
            disable_correlation_gc: true,
            adopted_state: Some(state),
            reseed_pending,
            position: None,
            queued_at: None,
        }
    }
}

/// Whether an instance in `state` is live (non-terminal): the one definition
/// behind [`Journal::collect_live_instance_keys`] and the remote sink's
/// in-flight index (#4499), so the gauge and the sweep never disagree.
pub(crate) fn live_instance_state(state: nanobpmn_engine_core::ProcessInstanceState) -> bool {
    use nanobpmn_engine_core::ProcessInstanceState as S;
    match state {
        S::Active | S::Suspended | S::Terminating => true,
        S::Completed | S::Terminated => false,
    }
}

struct WriteRequest {
    bytes: Vec<u8>,
    events: usize,
    /// Global partition id that produced these events (0 on the single-partition
    /// path). Lets the shared multi-partition writer attribute each write to a
    /// partition's cumulative count for per-partition seal boundaries.
    partition: u64,
    /// The command's events, shared by `Arc`. `Some` only for a journal backed by
    /// the shared multi-partition writer with a wired exporter cell: the writer
    /// forwards them to the read-model exporter in fsync (log) order, so
    /// `exported_position` stays a true global prefix. `None` everywhere else
    /// (those paths forward from `persist()` directly).
    events_arc: Option<Arc<Vec<Event>>>,
    /// An ordered exporter marker — a projection fence (#2395) or a snapshot
    /// adoption reconcile (#2589) — the shared writer forwards to this
    /// partition's exporter AFTER every write ahead of it in the queue has been
    /// forwarded (see [`Journal::enqueue_export_marker`]). `None` on every
    /// real write.
    marker: Option<ExportBatch>,
    /// Ack only after an fsync covering this request and everything ahead of
    /// it, also in `async` durability mode.
    sync: bool,
    ack: oneshot::Sender<()>,
}

/// A message to the background journal writer: either a durable write, or a
/// control request to **seal** (rotate) the active segment at the current
/// boundary and report it. Routing both through one ordered channel guarantees
/// a rotate is processed exactly between the writes before and after it, so a
/// snapshot taken on the engine actor covers precisely the sealed segment(s).
enum WriterMsg {
    Write(WriteRequest),
    /// Seal the active segment now; reply with the sealed boundary.
    Rotate(oneshot::Sender<crate::seglog::SealInfo>),
}

/// A handle to the durability of a single write. Awaiting [`Commit::wait`]
/// resolves once the command's events have been group-committed (written and
/// fsynced) by the background writer thread. A `Ready` commit is already durable
/// (an in-memory journal, or a command that produced no events).
#[must_use = "await the commit to guarantee the write is durable before responding"]
pub struct Commit(CommitInner);

enum CommitInner {
    /// Already fsync-durable: an in-memory journal, a command that produced no
    /// events, or a write whose durability is carried by an enclosing barrier
    /// (a Raft entry's events are buffered, not written — see
    /// [`Journal::apply_command_at`], #1405).
    Ready,
    /// Resolves when the writer acks the write. The ack fires once the write is
    /// **fsynced** in `sync` durability mode, but at the earlier **page-cache**
    /// point in `async` mode (`writer_loop_async`), so an ack is not, by
    /// itself, an fsync guarantee.
    Pending(oneshot::Receiver<()>),
    /// The write never reached the writer (enqueue failed / writer thread
    /// gone). Never durable: [`Commit::wait_durable`] reports `false`, while
    /// [`Commit::wait`] still resolves (never hangs), matching the historical
    /// "writer gone ⇒ treat as settled" contract.
    Failed,
}

impl Commit {
    pub fn ready() -> Self {
        Commit(CommitInner::Ready)
    }

    /// A write that could not be enqueued (the writer thread is gone). Distinct
    /// from [`ready`](Self::ready): it resolves immediately but is NOT durable,
    /// and [`wait_durable`](Self::wait_durable) says so (#1582).
    pub fn failed() -> Self {
        Commit(CommitInner::Failed)
    }

    /// Waits until the write backing this commit has been fsynced. If the writer
    /// thread is gone (shutdown / enqueue failed), it resolves immediately rather
    /// than hanging.
    pub async fn wait(self) {
        if let CommitInner::Pending(rx) = self.into_inner() {
            let start = std::time::Instant::now();
            let _ = rx.await;
            crate::metrics::record_commit_wait(start.elapsed());
        }
    }

    /// A commit that becomes durable when `ack` fires; if its sender is dropped
    /// unacked, the write is treated as never durable (as when the writer thread
    /// dies). Lets hosts and tests model a not-yet-fsynced write.
    pub fn from_ack(ack: oneshot::Receiver<()>) -> Self {
        Commit(CommitInner::Pending(ack))
    }

    /// Waits until the write backing this commit has been fsynced and reports
    /// whether it actually **became durable**: `true` once the writer acked the
    /// write's durability point (or for a `Ready` commit), `false` when the
    /// writer went away without acknowledging it (shutdown / writer failure) or
    /// the write never reached the writer at all (`Failed`). Unlike
    /// [`wait`](Self::wait), which resolves either way, this lets a caller gate
    /// a side effect that must never outrun the source write — e.g. forwarding
    /// a keyed cross-partition event a peer will durably dedup on (#1582).
    ///
    /// Note the durability point the ack marks depends on the configured mode:
    /// **fsync** under `NANOBPMN_DURABILITY=sync` (the default), the **page
    /// cache** under `async` (whose bounded unfsynced tail is the documented
    /// power-loss trade-off of that mode). Callers needing the stricter
    /// guarantee must run the journal in `sync` mode.
    pub async fn wait_durable(self) -> bool {
        match self.into_inner() {
            CommitInner::Ready => true,
            CommitInner::Failed => false,
            CommitInner::Pending(rx) => {
                let start = std::time::Instant::now();
                let durable = rx.await.is_ok();
                crate::metrics::record_commit_wait(start.elapsed());
                durable
            }
        }
    }

    /// Splits this durability handle into two independent handles that both
    /// resolve when (and with the same outcome as) the original write: a durable
    /// ack is relayed to both, a writer that vanished without acking leaves both
    /// un-acked (so [`wait_durable`](Self::wait_durable) reports `false` on
    /// each), and a `Failed` commit stays `Failed` on both. A pending commit is
    /// relayed by a detached task, so this must be called within a Tokio
    /// runtime.
    pub fn tee(self) -> (Commit, Commit) {
        match self.into_inner() {
            CommitInner::Ready => (Commit::ready(), Commit::ready()),
            CommitInner::Failed => (Commit::failed(), Commit::failed()),
            CommitInner::Pending(rx) => {
                let (tx_a, rx_a) = oneshot::channel();
                let (tx_b, rx_b) = oneshot::channel();
                tokio::spawn(async move {
                    if rx.await.is_ok() {
                        let _ = tx_a.send(());
                        let _ = tx_b.send(());
                    }
                });
                (
                    Commit(CommitInner::Pending(rx_a)),
                    Commit(CommitInner::Pending(rx_b)),
                )
            }
        }
    }

    /// Keeps `keep` alive until this write settles (durable or writer gone), and
    /// returns a handle that resolves with the same outcome. A `Ready`/`Failed`
    /// commit drops `keep` immediately; a pending one relays through a detached
    /// task (so this must be called within a Tokio runtime). Lets a host track
    /// work as in flight through a durability wait it hands to someone else.
    pub fn hold_until_settled<K: Send + 'static>(self, keep: K) -> Commit {
        match self.into_inner() {
            CommitInner::Ready => Commit::ready(),
            CommitInner::Failed => Commit::failed(),
            CommitInner::Pending(rx) => {
                let (tx, out) = oneshot::channel();
                tokio::spawn(async move {
                    let durable = rx.await.is_ok();
                    drop(keep);
                    if durable {
                        let _ = tx.send(());
                    }
                });
                Commit(CommitInner::Pending(out))
            }
        }
    }

    /// Blocks the current thread until the write backing this commit has been
    /// fsynced. For synchronous callers (tests, startup seeding) that cannot
    /// `.await`; must NOT be called from within an async runtime. Resolves
    /// immediately if the writer thread is gone (shutdown) rather than hanging.
    pub fn blocking_wait(self) {
        if let CommitInner::Pending(rx) = self.into_inner() {
            let start = std::time::Instant::now();
            let _ = rx.blocking_recv();
            crate::metrics::record_commit_wait(start.elapsed());
        }
    }

    /// Deliberately abandons this durability handle without waiting (#1855).
    ///
    /// Dropping a still-`Pending` commit is a **drop bomb** in debug/test
    /// builds (see the `Drop` impl): a discarded commit followed by a disk
    /// observation is the #1477 race. Sites that truly do not need the write's
    /// durability (fire-and-forget paths whose correctness is carried by a later
    /// barrier, shutdown) must say so explicitly with `detach`, which makes the
    /// intent auditable (`grep '\.detach()'`).
    pub fn detach(self) {
        drop(self.into_inner());
    }

    /// Runs `f` with the drop bomb disarmed on this thread (#1855): every
    /// `Pending` commit dropped inside `f` is treated as [`detach`](Self::detach)ed.
    ///
    /// For generic plumbing that must discard a value which *may* own commit
    /// receipts it cannot name — e.g. an engine-actor reply whose caller was
    /// cancelled before delivery. The command already ran and its write is
    /// in flight; nobody is left to observe its durability, so abandoning the
    /// receipt is exactly as safe as an explicit `detach`. Nests correctly.
    pub fn detaching<T>(f: impl FnOnce() -> T) -> T {
        struct Restore(bool);
        impl Drop for Restore {
            fn drop(&mut self) {
                DETACH_SCOPE.with(|c| c.set(self.0));
            }
        }
        let _restore = Restore(DETACH_SCOPE.with(|c| c.replace(true)));
        f()
    }

    /// Moves the inner state out, disarming the drop bomb.
    fn into_inner(mut self) -> CommitInner {
        std::mem::replace(&mut self.0, CommitInner::Ready)
    }
}

/// The outcome of a **bounded** durability wait
/// ([`Commit::wait_durable_within`], #3270).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurableWait {
    /// The writer acknowledged the write's durability point (or it was
    /// already durable).
    Durable,
    /// The writer went away without acknowledging it, or it never reached the
    /// writer: never durable.
    NotDurable,
    /// No answer within the limit. The write may still become durable later;
    /// the caller must answer with a retryable error, never a success, and
    /// never wait unboundedly (a stranded ack waiter is the #3270 class).
    TimedOut,
}

impl Commit {
    /// [`wait_durable`](Self::wait_durable) bounded by `limit` (#3270): an ack
    /// waiter is never stranded behind a writer that stopped answering. The
    /// write itself is unaffected by a timeout — it stays queued and still
    /// becomes durable if the writer resumes — so a retried command is
    /// answered by the idempotent settlement replay (#1181).
    pub async fn wait_durable_within(self, limit: Duration) -> DurableWait {
        match tokio::time::timeout(limit, self.wait_durable()).await {
            Ok(true) => DurableWait::Durable,
            Ok(false) => DurableWait::NotDurable,
            Err(_) => DurableWait::TimedOut,
        }
    }
}

/// What the durable journal writer is doing right now (#3270): the stage it is
/// in and for how long. A bounded ack wait that times out logs it, so a writer
/// wedged in a syscall (write, fsync, segment seal) is visible in the log and
/// distinguishable from an idle writer that simply received nothing.
///
/// Tracked per writer thread: a multi-partition journal runs one writer per
/// partition, and a healthy writer keeps transitioning, so a single global slot
/// would report the healthy writer's stage instead of the wedged one. The
/// report ([`writer_stage`]) names the writer stuck longest in a non-idle stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterStage {
    /// Waiting for the next request (no write in progress).
    Idle,
    /// Appending a group-commit batch.
    Write,
    /// Forcing a durability barrier (`fsync`).
    Fsync,
    /// Acknowledging the batch's writers and forwarding to the exporter.
    Ack,
    /// Sealing (rotating) the active segment.
    Seal,
}

impl WriterStage {
    fn code(self) -> u8 {
        match self {
            WriterStage::Idle => 0,
            WriterStage::Write => 1,
            WriterStage::Fsync => 2,
            WriterStage::Ack => 3,
            WriterStage::Seal => 4,
        }
    }

    fn from_code(code: u8) -> Self {
        match code {
            1 => WriterStage::Write,
            2 => WriterStage::Fsync,
            3 => WriterStage::Ack,
            4 => WriterStage::Seal,
            _ => WriterStage::Idle,
        }
    }
}

static WRITER_EPOCH: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
/// One writer thread's stage slot: `(stage code, since-ms on WRITER_EPOCH)`.
#[derive(Default)]
struct StageSlot {
    stage: std::sync::atomic::AtomicU8,
    since_ms: AtomicU64,
}

/// Every live writer's slot (weak, so an exited writer drops out).
static WRITER_SLOTS: std::sync::LazyLock<Mutex<Vec<std::sync::Weak<StageSlot>>>> =
    std::sync::LazyLock::new(|| Mutex::new(Vec::new()));

thread_local! {
    static WRITER_SLOT: Arc<StageSlot> = {
        let slot = Arc::new(StageSlot::default());
        let mut slots = WRITER_SLOTS.lock().unwrap_or_else(|e| e.into_inner());
        slots.retain(|w| w.strong_count() > 0);
        slots.push(Arc::downgrade(&slot));
        slot
    };
}

fn writer_now_ms() -> u64 {
    u64::try_from(WRITER_EPOCH.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn enter_writer_stage(stage: WriterStage) {
    let now = writer_now_ms();
    WRITER_SLOT.with(|slot| {
        slot.since_ms.store(now, Ordering::Relaxed);
        slot.stage.store(stage.code(), Ordering::Relaxed);
    });
}

/// Pure pick over `(stage, since_ms)` snapshots: the non-idle stage held the
/// longest, else `Idle` (with the longest idle time; zero with no writers).
fn most_stuck_stage(slots: &[(WriterStage, u64)], now_ms: u64) -> (WriterStage, Duration) {
    let mut best: Option<(WriterStage, u64)> = None;
    for &(stage, since) in slots {
        let age = now_ms.saturating_sub(since);
        let better = match best {
            None => true,
            Some((b, b_age)) => {
                let busy = stage != WriterStage::Idle;
                let b_busy = b != WriterStage::Idle;
                (busy && !b_busy) || (busy == b_busy && age > b_age)
            }
        };
        if better {
            best = Some((stage, age));
        }
    }
    let (stage, age) = best.unwrap_or((WriterStage::Idle, 0));
    (stage, Duration::from_millis(age))
}

/// The stage of the writer stuck longest in a non-idle stage, and for how long
/// (#3270); `Idle` when every writer is idle.
pub fn writer_stage() -> (WriterStage, Duration) {
    most_stuck_stage(&writer_stage_snapshots(), writer_now_ms())
}

fn writer_stage_snapshots() -> Vec<(WriterStage, u64)> {
    {
        let slots = WRITER_SLOTS.lock().unwrap_or_else(|e| e.into_inner());
        slots
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .map(|s| {
                (
                    WriterStage::from_code(s.stage.load(Ordering::Relaxed)),
                    s.since_ms.load(Ordering::Relaxed),
                )
            })
            .collect()
    }
}

thread_local! {
    // Set inside `Commit::detaching`: pending commits dropped there are detached.
    static DETACH_SCOPE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Drop bomb (#1855): in debug/test builds, dropping a `Pending` commit without
/// [`Commit::wait`] / [`Commit::wait_durable`] / [`Commit::blocking_wait`] /
/// [`Commit::tee`] / [`Commit::detach`] panics, so an unwaited write followed by
/// a disk read fails deterministically in every crate instead of racing the
/// background writer. Release builds drop silently (no behaviour change).
/// Skipped while already unwinding, so it never turns a panic into an abort.
impl Drop for Commit {
    fn drop(&mut self) {
        if cfg!(debug_assertions)
            && matches!(self.0, CommitInner::Pending(_))
            && !DETACH_SCOPE.with(|c| c.get())
            && !std::thread::panicking()
        {
            panic!(
                "a pending storage Commit was dropped without being waited \
                 (wait / wait_durable / blocking_wait) or explicitly detached \
                 (Commit::detach) — #1477/#1855"
            );
        }
    }
}

/// How a snapshot fold treats an off-heap row that is **definitively absent**
/// from a wired, readable store (#1383). Unreadable stores always fail closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrphanPolicy {
    /// Fail the capture (Raft: the snapshot is replicated and purges the log).
    Strict,
    /// Quarantine the orphan and proceed (local journal rotation only).
    Quarantine,
}

/// The engine-actor → Raft-leader propose channel (#1447): how a journal
/// running under replicated (Raft) apply hands a detected off-heap orphan to
/// the replication layer so the LEADER proposes it as a STAMPED
/// [`Command::QuarantineOffheapOrphan`] (see [`OrphanIncidentStamp`]) — every
/// replica then applies the identical incident (no replica-local repair, #1574),
/// instead of minting a replica-local incident (which diverges
/// replicas whose spill state differs, the #1384 review finding).
///
/// The hook is invoked on the single-writer engine actor thread, so it must be
/// cheap and non-blocking: enqueue onto a channel the replication layer drains
/// asynchronously. A report stays in the journal's backlog until the stamped
/// command APPLIES (or the leader resolves that nothing is to be proposed); a
/// refused enqueue or a failed proposal ([`Journal::orphan_proposal_failed`])
/// is retried by the next [`Journal::drain_orphan_backlog`].
///
/// [`OrphanIncidentStamp`]: nanobpmn_engine_core::OrphanIncidentStamp
pub trait OrphanSink: Send + Sync {
    /// Queues `instance_key` (lost from tier `kind`) for a leader-proposed
    /// quarantine. Returns `false` when the queue cannot accept it right now
    /// (channel closed / shutting down) — the key stays in the backlog.
    fn enqueue_orphan(&self, instance_key: Key, kind: OrphanKind) -> bool;
}

/// Definitive off-heap absences discovered OFF the engine's `&mut` path — a
/// strict (`&self`) snapshot fold, or the off-thread Raft snapshot writer
/// ([`crate::snapstream::SpillStores::absences`]) — awaiting hand-off to the
/// orphan backlog (#1447). Shared by `Arc`; absorbed on the engine actor by
/// [`Journal::drain_orphan_backlog`] and after every strict capture.
#[derive(Clone, Default)]
pub struct OrphanInbox(Arc<Mutex<BTreeMap<Key, OrphanKind>>>);

impl OrphanInbox {
    /// Records a definitively-absent row for `key` (idempotent).
    pub fn record(&self, key: Key, kind: OrphanKind) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, kind);
    }

    fn take(&self) -> BTreeMap<Key, OrphanKind> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }

    fn forget(&self, key: Key) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&key);
    }

    /// Whether `key` currently has a recorded absence (test/diagnostic read).
    pub fn contains(&self, key: Key) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&key)
    }
}

/// The leader-propose reporting state for off-heap orphans under replicated
/// apply (#1447), grouped so every journal constructor seeds it identically.
#[derive(Default)]
struct OrphanReporting {
    /// Wired by the replication layer when this journal drives a Raft state
    /// machine; `None` parks every report in the backlog.
    sink: Option<Arc<dyn OrphanSink>>,
    /// Whether this replica currently leads its Raft partition (only the
    /// leader proposes). Written by the replication layer's leadership watcher.
    leader: bool,
    /// Every reported orphan whose stamped quarantine has NOT yet applied here,
    /// in key order (deterministic drain, deduped detections). Entries leave
    /// only when the stamped command applies or the leader resolves there is
    /// nothing to propose — never on a mere enqueue (a lost proposal must
    /// not lose the report).
    backlog: BTreeMap<Key, OrphanKind>,
    /// Backlog keys currently handed to the sink and awaiting their proposal's
    /// outcome — not re-enqueued until it fails ([`Journal::orphan_proposal_failed`])
    /// or leadership changes.
    in_flight: BTreeSet<Key>,
    /// Off-`&mut` discoveries awaiting absorption into `backlog`.
    inbox: OrphanInbox,
    /// Definition facets (pinned definition key, legacy process id) of every
    /// COLD orphan whose routing entry was dropped while its replicated
    /// quarantine is still pending (#2380). The instance is still live on a
    /// replica holding it resident, so `DeleteResource` of its definition must
    /// fail closed until the report settles. Cleared in lockstep with
    /// `backlog`.
    cold_losses: BTreeMap<Key, (Key, Option<String>)>,
}

/// Blocking-key tracking for the snapshot fold (#1385). A fail-closed fold
/// aborts at the first unreadable payload; that key is recorded as the current
/// blocker and its ERROR is logged once per outage (until a fold succeeds)
/// instead of on every snapshot tick, which is what buried #1383 for 23 days.
#[derive(Default)]
struct SnapshotBlockers {
    /// Blockers of the most recent fold attempt (empty after a success).
    current: Mutex<Vec<Key>>,
    /// Keys already logged during the ongoing outage.
    logged: Mutex<BTreeSet<Key>>,
    /// Repeat blocker log lines suppressed so far.
    suppressed: AtomicU64,
}

/// Off-actor off-heap validation state behind
/// [`Journal::streaming_snapshot_and_rotate`] (#3579). The capture does not peek
/// rows on the engine actor; the off-actor streaming writer reads every row and
/// records any key it cannot resolve in `signal`, which the next capture
/// re-peeks (see [`crate::offheap_validation`]).
#[derive(Default)]
struct OffheapValidated {
    signal: crate::offheap_validation::RevalidateSignal,
    /// Store reads made on the engine actor by capture validation
    /// (cost-ratchet observability).
    reads: u64,
}

/// The engine plus its durable event log.
pub struct Journal {
    engine: Engine,
    /// Global partition id this journal's engine owns (0 for single-partition).
    /// Tags each durable write so the shared multi-partition writer can track
    /// per-partition cumulative counts, and selects this partition's covered
    /// count out of a seal boundary.
    partition_id: u64,
    /// `None` for an in-memory (non-persistent) journal; otherwise the channel to
    /// the background writer thread that owns the log file.
    writer: Option<Sender<WriterMsg>>,
    /// Joined on drop so any not-yet-acked writes are flushed before the journal
    /// goes away (matters for synchronous callers that never await the commit).
    writer_thread: Option<JoinHandle<()>>,
    /// Whether this journal was BUILT to persist (a writer-backed open). Set at
    /// construction and never changed: an in-memory journal is `false` (its
    /// writes are trivially durable), a file/shared-backed journal `true` —
    /// even after its writer dies, so a write that then fails to enqueue
    /// reports [`Commit::failed`] (never durable) instead of being mistaken for
    /// an in-memory journal's trivially-ready commit (#1582).
    durable: bool,
    /// Shared seal/boundary state when this journal is backed by a *segmented*
    /// log (the single-partition bounded-disk path). `None` for in-memory and the
    /// legacy single-file paths. Lets the snapshot/compaction task read segment
    /// boundaries and drives [`Journal::snapshot_and_rotate`].
    seg: Option<Arc<SegShared>>,
    /// Channel to the read-model exporter thread, if one is wired. Every command's
    /// journaled events are forwarded here (in command order: the actor applies
    /// commands serially) to be projected into the read store. The events are
    /// shared with the command's caller via `Arc`, so forwarding them costs only a
    /// refcount bump — the 50 KB variable payloads are never deep-copied on the
    /// single command thread.
    exporter: Option<Sender<ExportBatch>>,
    /// For a journal backed by the shared multi-partition writer: the writer's
    /// exporter cell. `set_exporter` stores the exporter here instead of in
    /// `self.exporter`, so the SHARED WRITER forwards events to the read model in
    /// log order (making `exported_position` a true global prefix) and
    /// `persist()` does not double-project. `None` for every other path (which
    /// forward from `persist()`).
    shared_exporter: Option<ExporterCell>,
    /// #3624: the journal end position of the last batch forwarded from
    /// `persist()`, for a single-partition segmented journal: the stamp
    /// ([`ExportBatch::position`]) a hard-paused exporter re-reads its held
    /// suffix by. Seeded from the log's event count when the exporter is
    /// wired; `None` on every other path, and dropped for good once a
    /// snapshot adoption re-bases the log.
    export_position: Option<u64>,
    /// `true` when the journal started with no prior log, so the host knows it
    /// should seed any initial deployments.
    fresh: bool,
    /// Optional disk-backed variable spill. Sheds the variables of the oldest
    /// *active* backlog instances to disk (rehydrated on job activation), bounding
    /// the RAM held by a large active backlog. `None` keeps every payload resident
    /// (the original behaviour). The [`VarSpillTrigger`] decides *when* to shed —
    /// a fixed instance-count budget, or adaptively under real RAM pressure.
    spill: Option<VarSpill>,
    /// Optional cold spill: evicts whole *dormant* instances (control state and
    /// all) to the same disk-backed store, keeping only a slim resident routing
    /// index ([`ColdIndex`]) so an event can rehydrate the owning instance on
    /// demand. Triggered by hot-RAM pressure (resident bytes crossing
    /// `high_water`), it sheds the oldest dormant instances until back under
    /// `low_water`. `None` keeps every instance resident. This is the long-lived,
    /// low-throughput counterpart to variable spill: where variable spill bounds a
    /// large *active* backlog, cold spill bounds a large *parked* one.
    cold: Option<ColdSpill>,
    /// #2578 review: while preparing residency for a `ContinueFanout` signal
    /// chunk, the chunk's remaining recipient window `(cursor, watermark]` of
    /// subscription keys. Subscribers outside it (delivered already, or created
    /// after the broadcast) cannot receive this signal, so an unreadable row
    /// among them must not reject the chunk and halt Raft apply.
    fanout_signal_window: Option<(Key, Key)>,
    /// The authoritative durable variable store, when lean-snapshot mode is on.
    /// Under lean mode the periodic snapshot carries only control state; every
    /// live instance's current variables live here instead. Variable spill
    /// write-through, job-activation rehydration, terminal forget, and the
    /// periodic checkpoint all target this store. `None` keeps the classic
    /// full-variable snapshot (and the destructive [`VarSpillStore`] spill cache).
    varstore: Option<Arc<VarStore>>,
    /// Countdown that amortises the O(N) spillable scan in [`maybe_spill`]. While
    /// the resident set stays over the spill budget, the precise scan/shed runs
    /// only once every [`SPILL_CHECK_INTERVAL`] commands instead of on every
    /// apply; between runs the hot path is O(1). Reset to zero whenever the
    /// resident set drops back within budget so the next overflow is caught
    /// immediately.
    spill_check_skip: u32,
    /// How many precise O(N) spillable scans [`maybe_spill`] has run. Read only by
    /// the scan-count ratchet (#2840): the per-create share of these scans is the
    /// cost that grew with backlog depth.
    spill_scans: u64,
    /// Spill-candidate additions the current skip window may absorb before it
    /// ends early: the candidate headroom left under the cap at the last scan
    /// (floored at [`SPILL_CHECK_INTERVAL`]).
    spill_allowance: usize,
    /// Monotonic upper bound on spill candidates added since the last backstop
    /// scan (#2866 review). Charged by instance growth (positive deltas only, so
    /// evicting terminal shells never masks additions), by rehydrated payloads,
    /// and by the distinct instances each command's events touch (released
    /// async waiters become candidates without growing the instance count).
    spill_charge: usize,
    /// Resident-instance count at the last charge; growth is measured from it.
    spill_last_resident: usize,
    /// An unfinished chunked backstop shed (#2879): set when one scan's shed was
    /// capped at [`SPILL_SHED_CHUNK`] short of the plan's target, so the next
    /// command continues it without another O(N) count scan.
    spill_shed_resume: Option<SpillShedResume>,
    /// Candidates the last backstop check shed synchronously. Read only by the
    /// chunk ratchet (#2879).
    spill_last_shed: usize,
    /// Backstop checks that ran a shed chunk, fresh scans and resumed chunks
    /// alike. Read only by the latency harness (#2879 review).
    spill_shed_checks: u64,
    /// Pre-cutover legacy lenient-completion host flag (#1661), re-applied to
    /// every rebuilt engine (it is not in the snapshot body).
    legacy_lenient_completion: bool,
    /// Inline enforcement-policy downgrade fence host flag (#3597), re-applied
    /// to every rebuilt engine (it is not in the snapshot body).
    enforcement_policy_fence_inline: bool,
    /// Divergence-recovery mode (#1608 review, #1701): set by the Raft layer
    /// while this journal belongs to a recovery-only receiver — a member
    /// booted over a crash-durable divergence marker whose local journal is
    /// KNOWN-DIVERGED. While set, snapshot adoption
    /// ([`restore_engine_from_snapshot`](Self::restore_engine_from_snapshot))
    /// skips the receiver-local loss-episode backfill: folding the diverged
    /// journal's retained prefix into the authoritative leader snapshot would
    /// import supersedes or settlements the leader never committed, letting
    /// discarded local state trigger a false loss report or suppress a valid
    /// one — and then checkpoint the altered maps as the recovery base.
    divergence_recovery: bool,
    /// Keys of instances already quarantined as **off-heap orphans** (#1383): a
    /// spilled instance whose variable row, or a cold instance whose snapshot
    /// row, is *definitively absent* from a readable store. Its payload is
    /// irrecoverably lost, so the snapshot fold proceeds without it instead of
    /// failing closed forever (which blocked every snapshot — and so all
    /// compaction — for 23 days on the engine host). Held only to log each orphan once
    /// rather than on every snapshot tick.
    quarantined: Mutex<BTreeSet<Key>>,
    /// Count of off-heap rehydration reads that failed as **unreadable**
    /// (SQLite/IO error or an undecodable row, #1388). The row and routing entry
    /// are kept for a retry; this makes each such failure observable.
    offheap_read_failures: AtomicU64,
    /// When the stranded-completion safety net (#2087) last scanned this
    /// partition (engine millis); `None` until the first scan, so the first
    /// tick after startup always scans.
    stranded_sweep_at: Option<u64>,
    /// Resume point of the budgeted cold stranded-child page-in (#2145): the
    /// last cold entry examined by the previous sweep, `None` to start over.
    stranded_cold_cursor: Option<Key>,
    /// Instances whose off-heap payload aborted the latest snapshot fold, and
    /// log-dedupe state for them (#1385). Surfaced on `/health` so an operator
    /// can name what blocks compaction instead of grepping a per-tick ERROR.
    snapshot_blockers: SnapshotBlockers,
    /// `true` when this journal's commands are applied as replicated (Raft)
    /// state-machine application (#1384). There, a quarantine discovered while
    /// applying a command must stay deterministic across replicas, so the
    /// incident is never raised inline (which would mint a replica-local key +
    /// wall-clock timestamp); it is reported to the Raft LEADER, which proposes a
    /// stamped, replica-independent quarantine (#1447).
    replicated_apply: bool,
    /// The disk-pressure rail (#1781) a NON-replicated journal consults to
    /// shed engine-internal starts (#2277): with no Raft log, this journal's
    /// own apply is the proposal, so it stamps the decision itself. A
    /// replicated journal never reads it — the leader's entry envelope
    /// carries the decision ([`set_start_admission_shed`](Self::set_start_admission_shed)).
    disk_pressure: &'static crate::disk_pressure::DiskPressure,
    /// Leader-propose reporting of orphans found under replicated apply (#1447).
    orphans: OrphanReporting,
    /// Recent instance ends of a replicated partition no exporter projects
    /// here (#4716): the source of an awaited completion on such a member.
    ended: Arc<crate::ended_watch::EndedInstances>,
    /// Off-heap rows a streaming capture already proved present (#3579), so the
    /// next capture peeks only new rows instead of the whole backlog.
    offheap_validated: OffheapValidated,
    /// This partition's read-model shard, where a rejected caller-attributed
    /// command records its `FAIL` audit entry (#2705): a rejection journals
    /// no record, so the exported projection never sees it. `None` until
    /// [`set_audit_store`](Self::set_audit_store) wires it.
    audit_store: Option<Arc<nanobpmn_read_model::ReadStore>>,
    /// The Raft entry currently being applied (#1405): `Some(buffer)` between
    /// [`begin_raft_entry`](Self::begin_raft_entry) and
    /// [`commit_raft_entry`](Self::commit_raft_entry) /
    /// [`abort_raft_entry`](Self::abort_raft_entry). While armed, each applied
    /// command's events are BUFFERED here instead of written, so the whole
    /// entry — plus its [`Event::RaftEntryApplied`] record — is journaled as
    /// ONE atomic frame. `None` outside Raft apply (the direct REST /
    /// single-node path journals per command as before). The second vector is
    /// the per-event `operationReference` (#1556), index-aligned with the
    /// events, so the frame journals each [`Record`](nanobpmn_engine_core::Record)
    /// envelope exactly.
    raft_entry: Option<(Vec<Event>, Vec<Option<i64>>)>,
    /// Set by [`abort_raft_entry`](Self::abort_raft_entry) (#1405): the live
    /// engine may hold a refused entry's partial, NON-durable effects, so this
    /// journal is FENCED until the process rebuilds it from disk — no further
    /// mutation, journal write, spill, or snapshot/checkpoint capture. Without
    /// the fence a later checkpoint (once the cold-read failure clears) could
    /// persist that partial prefix under the previous applied index, and a
    /// restart would re-execute the entry on top of it.
    fenced: bool,
    /// A planned handover drains this journal (#4333): writes are refused like
    /// a fenced journal's, but the live state equals the log, so barriers still
    /// settle and an aborted handover lifts the hold.
    held: bool,
    /// One clone per projection fence still queued towards the exporter
    /// ([`MAX_OUTSTANDING_PROJECTION_FENCES`]).
    fence_permits: Arc<()>,
    /// Whether a handover record in this directory already knows that this
    /// node hands out jobs under soft locks (#4333).
    activation_noted: bool,
    /// Ended instances awaiting projection (#4517). `None` until the first Raft
    /// entry or retirement round after the engine was (re)placed, which seeds
    /// it from the ended instances the engine then holds.
    projection_ledger: Option<ProjectionLedger>,
    /// #2847: job-lock expiries this journal counted into
    /// `nanobpm_job_lock_expirations_total` — a per-journal tally so tests can
    /// assert exact increments per expiry path, independent of the
    /// process-global counter other tests also feed.
    job_lock_expirations: u64,
    /// Test-only instrumentation: how many times the cold-descendant traversal
    /// scanned the resident instance set per visited descendant (the O(N × D)
    /// shape Copilot flagged on #1418). The indexed traversal never scans, so a
    /// regression test pins this at zero.
    #[cfg(test)]
    resident_child_scans: usize,
}

/// Extra cold reads an activation poll may spend past `max_jobs` to skip
/// unreadable rows (#1388).
const ACTIVATION_EXTRA_READS: usize = 8;

/// Scales the read budget of one activation poll, which it spends on cold
/// instances that yield no activatable job (#933, #1388). Caps a single poll's
/// cold restores at
/// `ACTIVATION_MAX_PASSES * (max_jobs + ACTIVATION_EXTRA_READS)`, so a large
/// ineligible cold backlog cannot be restored wholesale by one empty poll.
/// Restored rows become resident (leave the cold index), so the next poll
/// continues past them — ready work beyond the cap is reached by later polls.
const ACTIVATION_MAX_PASSES: usize = 4;

/// Outcome of [`Journal::rehydrate_cold`] (#1388). `Unreadable` is the
/// transient case a command must fail closed on rather than run against state
/// missing the instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
enum ColdRehydration {
    /// Cold spill unset, or `key` is not cold — nothing to do.
    NotCold,
    /// The instance is resident again.
    Restored,
    /// The store is readable but has no row: lost, quarantined.
    Absent,
    /// The row could not be read; the instance stays cold and routable.
    Unreadable,
}

/// Cold-spill state held by a [`Journal`]: the shared disk store, the resident
/// routing index, and the resident-byte watermarks that gate the sweep.
struct ColdSpill {
    store: Arc<VarSpillStore>,
    index: ColdIndex,
    high_water: u64,
    low_water: u64,
    /// Hysteresis latch: set once resident crosses `high_water` and cleared only
    /// when it falls back under `low_water`. While latched the budgeted sweep
    /// keeps shedding across ticks toward `low_water` (the OOM guard's reclaim
    /// target) rather than stopping the moment resident dips under `high_water`,
    /// which would flap the sweep on and off right at the mark.
    shedding: bool,
}

/// Variable-spill state held by a [`Journal`]: the shared disk store and the
/// policy that decides *when* the oldest active-backlog variables are shed.
struct VarSpill {
    store: Arc<VarSpillStore>,
    trigger: VarSpillTrigger,
}

/// When variable spill sheds an active instance's variables to disk.
enum VarSpillTrigger {
    /// Fixed instance-count budget, evaluated on every command. Simple and
    /// deterministic, but a *count* is a poor proxy for *bytes* (512 tiny-var
    /// instances is trivial RAM; 512 large-var instances is not), so it must be
    /// tuned conservatively and can throttle throughput needlessly.
    Budget(usize),
    /// Adaptive: shed strictly on **measured memory** so a healthy large working
    /// set keeps full throughput while genuine memory pressure is bounded to the
    /// reclaim target. Instance count is not a signal (a poor proxy for bytes).
    ///
    /// - Below `high_water` with free RAM: never spill — full throughput, however
    ///   large the (stable) working set.
    /// - Resident `>= high_water`: shed toward `low_water` — the OOM guard.
    /// - Live system-available memory below `reserve`: shed toward `floor` (free
    ///   RAM is contended by another tenant, so reclaim harder).
    ///
    /// `floor` is the aggressive reclaim target under a `reserve` breach;
    /// `low_water` the gentle one under a plain high-water breach (hysteresis).
    /// `hard_cap` is the per-command instance-count backstop for a create-flood
    /// *between* the 500 ms sweeps (`0` disables it, relying solely on the
    /// sweep). `reserve == 0` disables the live-available-memory guard.
    Adaptive {
        floor: u64,
        high_water: u64,
        low_water: u64,
        reserve: u64,
        hard_cap: usize,
    },
}

impl VarSpillTrigger {
    /// The resident spill-candidate count above which the *per-command* path
    /// sheds. `Budget` sheds at its budget; `Adaptive` sheds only at its emergency
    /// `hard_cap` (its normal trigger is the RSS sweep). `None` means the
    /// per-command path never sheds.
    fn per_command_cap(&self) -> Option<usize> {
        match self {
            VarSpillTrigger::Budget(budget) => Some(*budget),
            VarSpillTrigger::Adaptive { hard_cap, .. } => (*hard_cap != 0).then_some(*hard_cap),
        }
    }
}

/// Upper bound on how many writes one group-commit batch will accumulate before
/// forcing the fsync, regardless of the linger window. Bounds worst-case commit
/// latency and the staging buffer when offered load is very high.
const MAX_GROUP_BATCH: usize = 8192;

/// How many commands the journal skips between precise spillable scans while the
/// resident set stays over the spill budget. Variable spill is a soft memory
/// bound (payloads stay durable in the journal), so amortising the O(N) scan
/// across this many applies keeps the hot path O(1) under a deep backlog while
/// bounding memory overshoot to at most this many commands' worth of newly
/// spillable variables.
const SPILL_CHECK_INTERVAL: u32 = 256;

/// Upper bound on spill candidates one command's events can add: the number of
/// distinct instances they name, plus one per event naming no instance (#2866).
fn spill_touched_instances(events: &[Event]) -> usize {
    let mut keys: Vec<Key> = Vec::with_capacity(events.len());
    let mut unkeyed = 0usize;
    for event in events {
        match event.instance_key() {
            Some(key) => keys.push(key),
            None => unkeyed = unkeyed.saturating_add(1),
        }
    }
    keys.sort_unstable();
    keys.dedup();
    keys.len().saturating_add(unkeyed)
}

/// Plans one per-command backstop scan (#2840): given the spill cap and the
/// measured spill-candidate count, returns `(target, skip)` — the count to shed
/// down to, and how many commands to skip before the next precise scan.
///
/// Over the cap it sheds to a low-water mark `cap - cap/8`, not to `cap`. Without
/// that hysteresis a create flood above the cap re-ran the O(N) scan every
/// [`SPILL_CHECK_INTERVAL`] commands to shed just that many instances, so each
/// create paid O(N / 256) instance visits: create throughput collapsed once the
/// backlog passed the default 262,144 hard cap. The skip is then the headroom
/// left under the cap, clamped to `cap/8`, at least
/// [`SPILL_CHECK_INTERVAL`], so a scan runs once per ~cap/8 commands and the
/// per-create share stays bounded by `N / (cap/8)`.
///
/// The low-water shed also applies **between** low-water and the cap (#3188).
/// Otherwise a scan finding the count just under the cap (a create flood that
/// stopped mid-window) left only that sliver of headroom as the skip, and a FIFO
/// drain — which rehydrates one candidate per activation and settles it, so the
/// count stays flat — re-ran the O(N) scan every few hundred completions for
/// the whole drain: drain throughput collapsed at backlogs whose flood happened
/// to stop near the cap. Shedding to low-water leaves the full `cap/8` window
/// after every scan, whatever the backlog size.
fn spill_backstop_plan(cap: usize, resident: usize) -> (usize, u32) {
    let low = cap.saturating_sub(cap / 8);
    let target = if resident > low { low } else { cap };
    let after = resident.min(target);
    let headroom = cap.saturating_sub(after);
    // Clamp to cap/8 as well (#2866 review): the skip is a window, so a far-under
    // scan (many guarded instances, few candidates) must not open a ~cap-sized
    // blind window that a mass async-token release could overshoot.
    let skip = u32::try_from(headroom.min(cap / 8))
        .unwrap_or(u32::MAX)
        .max(SPILL_CHECK_INTERVAL);
    (target, skip)
}

/// Most spill candidates one per-command backstop scan sheds synchronously
/// (#2879). The low-water plan sheds `cap/8` (~32k at the default cap) at once;
/// measured at a 750k backlog that one batch stalled the actor for 90-250 ms.
/// Capping each scan at this chunk and re-checking on the very next command
/// spreads the same shed over consecutive commands, so no single command stalls
/// for the whole batch, while the memory bound holds: each continuation sheds
/// far more candidates than one command can add.
const SPILL_SHED_CHUNK: usize = 4096;

/// Where an unfinished chunked backstop shed continues (#2879).
#[derive(Debug, Clone, Copy)]
struct SpillShedResume {
    /// First key the next chunk may shed: keys below it were already walked.
    from: Key,
    /// Candidates left resident after the last chunk (an upper bound once the
    /// window's `spill_charge` is added).
    remaining: usize,
    /// The plan's low-water target.
    target: usize,
    /// The plan's skip, armed once the target is reached.
    skip: u32,
}

/// Bounds one scan's shed to [`SPILL_SHED_CHUNK`] (#2879): given the measured
/// candidate count and the planned `target`, returns the chunk's target (never
/// below `target`) and whether the plan's target is still unreached after it,
/// so the caller re-checks on the next command instead of arming the skip.
///
/// `added` is the candidates charged since a resumed chunk's last check. A
/// Raft entry checks once for its whole batch, so one check can follow more
/// than [`SPILL_SHED_CHUNK`] additions; the chunk always sheds those additions
/// on top of the fixed chunk, so every check makes net progress towards the
/// target and the resident set cannot ratchet upwards (#2879 review).
fn spill_backstop_chunk(resident: usize, target: usize, added: usize) -> (usize, bool) {
    let chunk_target = resident
        .saturating_sub(SPILL_SHED_CHUNK.saturating_add(added))
        .max(target);
    (chunk_target, chunk_target > target)
}

/// The skip to arm after a backstop scan: the planned `skip` only when the shed
/// actually reached `target`. A shed that came up short (spill writes failed and
/// the payloads were restored) keeps the short [`SPILL_CHECK_INTERVAL`] retry,
/// so a recovering store is retried promptly (#2866 review).
fn spill_backstop_skip_after(target: usize, resident: usize, skip: u32, shed: usize) -> u32 {
    if shed < resident.saturating_sub(target) {
        SPILL_CHECK_INTERVAL
    } else {
        skip
    }
}

/// How many instances' variables the adaptive RAM-pressure sweep sheds per batch
/// before re-measuring resident bytes. Keeps the shed responsive to the
/// watermark (stop as soon as we drop under `low_water`) without re-reading RSS —
/// an epoch-advance + stat — after every single instance.
const VAR_SPILL_SWEEP_BATCH: usize = 512;

/// Futile-shed guard for the memory-driven spill sweep: variable spill only runs
/// when the resident variable payloads it *could* shed are at least
/// `overshoot / VAR_SPILL_MIN_RELIEF_DIVISOR` bytes — i.e. spilling can relieve
/// at least ~1/8 of the amount by which resident memory overshoots the reclaim
/// target. Below that, variables are not the memory driver (control state is, or
/// the payloads are tiny), so shedding them would only thrash the backlog for
/// negligible relief; the residual is cold spill / admission backpressure's job.
/// This replaces the old per-batch RSS-delta bail, which mis-fired under
/// concurrent inbound allocation (new allocations masked the shed). Purely a
/// *byte* comparison — instance count never enters the decision.
const VAR_SPILL_MIN_RELIEF_DIVISOR: u64 = 8;

/// Per-tick wall-clock budget for the adaptive RAM-pressure spill sweeps
/// ([`Journal::maybe_var_spill_pressure`] / [`Journal::maybe_cold_spill`]). Both
/// run on the single-writer engine actor via the periodic tick. The previous
/// design looped — shedding a batch, then `shrink()` (ten `shrink_to_fit` map
/// reallocs) + jemalloc `purge()` + a resident re-read after *every* batch —
/// until resident memory fell under the reclaim target. Under a large active
/// backlog that held the writer for >100 ms per tick (measured 123 ms/call,
/// 2.4 MB alloc/call), starving instance creation and job completion: the
/// congestion-collapse hot path. Bounding each sweep to this budget caps the
/// hold; successive ticks resume shedding where the last left off, so relief is
/// spread across ticks instead of one multi-hundred-ms stall. Bounded intake
/// (admission control) keeps the backlog from outrunning the per-tick shed.
/// How often the stranded-completion safety net (#2087) rescans a partition
/// after its first (startup) scan. The scan walks every resident instance, so
/// it runs on this coarse cadence rather than every tick.
pub const STRANDED_SWEEP_INTERVAL_MS: u64 = 60_000;

/// Whether a job in `state` can still be settled (completed, failed or
/// errored) by a worker command. Settling a terminal job is rejected by the
/// engine without cascading, so its retry needs no tree preparation (#2135).
fn job_can_settle(state: &JobState) -> bool {
    matches!(state, JobState::Created | JobState::Activated)
}

/// Whether `command` settles a job, user task or incident — the commands
/// whose tree preparation is gated on the target still being settleable
/// (#2135).
fn settlement_command(command: &Command) -> bool {
    matches!(
        command,
        Command::CompleteJob { .. }
            | Command::FailJob { .. }
            | Command::ThrowJobError { .. }
            | Command::CompleteUserTask { .. }
            | Command::ResolveIncident { .. }
    )
}

/// Whether `command`, applied to the cold instance in `snapshot`, can cascade
/// (complete the instance and release ancestors). Mirrors
/// `Journal::resident_command_instance`'s eligibility filter on the snapshot,
/// so a cold owner is gated exactly like a resident one (#2135 review). A
/// target missing from the snapshot is treated as cascading (fail closed).
fn snapshot_can_cascade(command: &Command, snapshot: &InstanceSnapshot) -> bool {
    if matches!(
        snapshot.instance.state,
        ProcessInstanceState::Completed | ProcessInstanceState::Terminated
    ) {
        return false;
    }
    match command {
        Command::CompleteJob { job_key, .. }
        | Command::FailJob { job_key, .. }
        | Command::ThrowJobError { job_key, .. } => snapshot
            .jobs
            .iter()
            .find(|j| j.key == *job_key)
            .is_none_or(|j| job_can_settle(&j.state)),
        Command::CompleteUserTask { user_task_key, .. } => snapshot
            .user_tasks
            .iter()
            .find(|t| t.key == *user_task_key)
            .is_none_or(|t| t.state == UserTaskState::Created),
        Command::ResolveIncident { incident_key, .. } => snapshot
            .incidents
            .iter()
            .find(|i| i.key == *incident_key)
            .is_none_or(|i| i.state == IncidentState::Active),
        // #1954 review: a resource deletion never advances the witness
        // instance, so it takes no completion cascade. Its ancestor chain need
        // not be readable: the live-instance gate must reject it with
        // `ResourceHasLiveInstances` on every replica, not fail one replica
        // with `InstanceUnavailable` (a committed entry failing to apply).
        Command::DeleteResource { .. }
        | Command::BeginResourceDeletion { .. }
        | Command::ReleaseResourceDeletionFenceThrough { .. }
        | Command::AckResourceDeletionRelease { .. }
        | Command::FinalizeResourceDeletion { .. }
        | Command::CompleteDeferredHistoryCleanup { .. }
        | Command::FenceResourceDeletion { .. } => false,
        _ => true,
    }
}

/// Whether the RESIDENT instance `key` is live (not completed / terminated).
/// A terminal instance takes no completion cascade, so commands addressed to
/// it need no tree preparation (#2135).
fn instance_is_live(state: &State, key: Key) -> bool {
    state
        .instances
        .get(&key)
        .is_some_and(|i| live_instance_state(i.state))
}

/// Most cold index entries one stranded sweep examines (#2145), so a large
/// cold backlog drains over successive sweeps instead of blocking the
/// single-writer tick and defeating memory-pressure spilling.
pub const STRANDED_COLD_PAGE_BUDGET: usize = 64;

const SPILL_TICK_BUDGET: std::time::Duration = std::time::Duration::from_millis(8);

/// Forwards a shared-writer-backed command's events to the read-model exporter
/// shard for `partition` (if wired) in fsync/log order. A no-op when `events_arc`
/// is `None` (the non-shared paths forward from `persist()` instead). An
/// `events_arc` present with no wired exporter sender for the partition is an
/// ordering bug: every owned partition's exporter must be wired before any shared
/// write is served; we debug-assert and skip (boot catch-up covers everything
/// written before the wire, so this can only be a real bug).
fn forward_shared_export(
    exporter: &Option<ExporterCell>,
    partition: u64,
    events_arc: Option<Arc<Vec<Event>>>,
    bytes: u32,
    position: Option<u64>,
) {
    let Some(events) = events_arc else { return };
    if events.is_empty() {
        return;
    }
    let Some(cell) = exporter else {
        debug_assert!(false, "shared write with no exporter cell wired");
        return;
    };
    if let Some((tx, queued)) = cell
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&partition)
    {
        // Account the queued bytes BEFORE the send so the create-admission gauge
        // never lags behind a queue the exporter has not yet drained; the
        // exporter subtracts the same amount once the batch is projected.
        queued.fetch_add(bytes as u64, Ordering::Relaxed);
        let mut batch = ExportBatch::events(events, bytes);
        batch.position = position;
        let _ = tx.send(batch);
    } else {
        debug_assert!(false, "shared write before exporter was set for partition");
    }
}

/// Each partition's cumulative journal event count at the START of a group
/// commit whose per-partition event counts are `deltas`, read after the
/// writer advanced the totals by them (#3624). Empty on the single-partition
/// path, which tracks no per-partition counts.
fn batch_start_positions(shared: &crate::seglog::SegShared, deltas: &[u64]) -> Vec<u64> {
    shared
        .per_partition_total
        .iter()
        .zip(deltas)
        .map(|(total, delta)| total.load(Ordering::Acquire).saturating_sub(*delta))
        .collect()
}

/// Advances `partition`'s running count by one write's `events` and returns
/// the write's end position (#3624), `None` when the partition is untracked.
fn next_position(positions: &mut [u64], partition: u64, events: usize) -> Option<u64> {
    let slot = positions.get_mut(usize::try_from(partition).ok()?)?;
    *slot = slot.saturating_add(events as u64);
    Some(*slot)
}

/// Forwards an ordered exporter marker (a projection fence #2395, a snapshot
/// adoption reconcile #2589) to `partition`'s exporter, behind every event
/// batch the writer already forwarded for it. With no exporter wired for the
/// partition the marker is dropped: a fence's waiter observes a closed channel
/// (fail closed, never a false "projected"), and an adoption's durable
/// reconcile marker stays on disk for the next boot.
fn forward_shared_marker(
    exporter: &Option<ExporterCell>,
    partition: u64,
    marker: Option<ExportBatch>,
) {
    let (Some(marker), Some(cell)) = (marker, exporter) else {
        return;
    };
    if let Some((tx, _)) = cell
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&partition)
    {
        let _ = tx.send(marker);
    }
}

/// The background journal writer: blocks for the next request, drains every
/// other request already queued, then **group-commits** the whole batch in a
/// single `write` + `fsync` before signalling each command's commit. Batching
/// amortizes one fsync across all concurrently in-flight writes.
///
/// `linger` is an optional group-commit delay (à la Postgres `commit_delay` /
/// MySQL binlog group commit). When non-zero, after draining the instantly
/// available writes the writer waits up to `linger` for *more* writes to arrive
/// before committing. This breaks the closed-loop pathology where each client
/// blocks on its own `fsync` ack, so only one write is ever queued at a time and
/// the batch never grows past 1 — leaving throughput pinned at one commit per
/// fsync latency. A small linger lets many in-flight clients coalesce into one
/// fsync, trading a bounded latency increase for a large throughput gain on
/// fsync-latency-bound workloads. Zero (the default) preserves the original
/// drain-only behaviour exactly.
///
/// A write or fsync failure is unrecoverable — the in-memory engine has already
/// advanced past the durable log — so the process is aborted rather than risk
/// acknowledging or serving non-durable state (mirrors the previous
/// panic-on-I/O-error contract).
fn writer_loop(
    mut seg: ActiveSegment,
    rx: Receiver<WriterMsg>,
    linger: Duration,
    exporter: Option<ExporterCell>,
) {
    loop {
        let idle_start = Instant::now();
        enter_writer_stage(WriterStage::Idle);
        let Ok(first) = rx.recv() else { break };
        // A base copy may hold the writer between two cycles (#4343).
        let shared = Arc::clone(seg.shared());
        let _cycle = shared.write_gate.enter(|| {});
        enter_writer_stage(WriterStage::Write);
        let idle = idle_start.elapsed();
        let busy_start = Instant::now();

        let mut batch: Vec<WriteRequest> = Vec::new();
        let mut pending_rotate: Option<oneshot::Sender<crate::seglog::SealInfo>> = None;
        match first {
            WriterMsg::Write(w) => batch.push(w),
            WriterMsg::Rotate(reply) => pending_rotate = Some(reply),
        }

        // Drain queued writes into this batch, stopping at a rotate (handled
        // after the batch is durable) or the group-commit cap.
        if pending_rotate.is_none() {
            while batch.len() < MAX_GROUP_BATCH {
                match rx.try_recv() {
                    Ok(WriterMsg::Write(w)) => batch.push(w),
                    Ok(WriterMsg::Rotate(reply)) => {
                        pending_rotate = Some(reply);
                        break;
                    }
                    Err(_) => break,
                }
            }
        }

        // Optional group-commit linger: hold the fsync briefly so more
        // concurrently in-flight writes can join this batch. Bounded by both the
        // window and a hard batch cap so a steady flood can't defer a commit
        // indefinitely. A rotate ends the linger (the boundary must be exact).
        if pending_rotate.is_none() && !linger.is_zero() && batch.len() < MAX_GROUP_BATCH {
            let deadline = Instant::now() + linger;
            while batch.len() < MAX_GROUP_BATCH {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                match rx.recv_timeout(remaining) {
                    Ok(WriterMsg::Write(w)) => batch.push(w),
                    Ok(WriterMsg::Rotate(reply)) => {
                        pending_rotate = Some(reply);
                        break;
                    }
                    Err(RecvTimeoutError::Timeout) => break,
                    // All senders gone: flush what we have; the outer `recv`
                    // will then observe the disconnect and exit.
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }
        }

        if !batch.is_empty() {
            let mut buf = Vec::new();
            let mut events: u64 = 0;
            let num_partitions = seg.shared().partitions();
            let mut deltas = vec![0u64; num_partitions];
            for req in &batch {
                buf.extend_from_slice(&req.bytes);
                events += req.events as u64;
                if num_partitions > 0 && (req.partition as usize) < num_partitions {
                    deltas[req.partition as usize] += req.events as u64;
                }
            }

            let fsync_start = Instant::now();
            enter_writer_stage(WriterStage::Write);
            if let Err(e) = seg.write_all(&buf, events).and_then(|()| {
                enter_writer_stage(WriterStage::Fsync);
                seg.fsync()
            }) {
                tracing::error!(
                    "journal write failed: {e}; aborting to avoid serving non-durable state"
                );
                std::process::abort();
            }
            // Advance per-partition cumulative counts BEFORE any seal, so the
            // sealed boundary's per-partition end matches the bytes just written
            // (no-op on the legacy/single-partition path).
            if num_partitions > 0 {
                seg.shared().add_partition_events(&deltas);
            }
            crate::metrics::record_commit(batch.len(), fsync_start.elapsed(), buf.len());
            crate::metrics::inflight_sub(batch.len());
            crate::metrics::journal_inflight_sub(buf.len());

            enter_writer_stage(WriterStage::Ack);
            let mut positions = batch_start_positions(seg.shared(), &deltas);
            for req in batch {
                let position = next_position(&mut positions, req.partition, req.events);
                // The receiver is gone for fire-and-forget writes (the background
                // tick and startup seeding never await their commit); that's fine.
                let _ = req.ack.send(());
                // Forward to the read-model exporter shard for this write's
                // partition in log (fsync) order. `None` events_arc means this
                // journal forwards via `persist()` instead (single-partition /
                // in-memory / legacy). The serialized size (`req.bytes.len()`) is
                // the exporter-queue byte estimate for backpressure accounting.
                let export_bytes = req.bytes.len().min(u32::MAX as usize) as u32;
                forward_shared_export(
                    &exporter,
                    req.partition,
                    req.events_arc,
                    export_bytes,
                    position,
                );
                forward_shared_marker(&exporter, req.partition, req.marker);
            }

            // Size-based segment seal (no-op in the legacy single-file path,
            // whose threshold is infinite).
            enter_writer_stage(WriterStage::Seal);
            if let Err(e) = seg.maybe_seal() {
                tracing::error!("journal segment seal failed: {e}; aborting");
                std::process::abort();
            }
        }

        // A rotate seals the active segment at the exact boundary AFTER the
        // preceding writes are durable, then reports it to the snapshot caller.
        if let Some(reply) = pending_rotate {
            enter_writer_stage(WriterStage::Seal);
            match seg.seal() {
                Ok(info) => {
                    let _ = reply.send(info);
                }
                Err(e) => {
                    tracing::error!("journal rotate failed: {e}; aborting");
                    std::process::abort();
                }
            }
        }
        crate::metrics::record_writer_cycle(idle, busy_start.elapsed());
    }
}

/// A snapshot capture that holds the engine actor at least this long is logged
/// at WARN with its per-phase breakdown (#3270): no command is served while it
/// runs, so a long capture looks like a stalled engine from the outside.
const SLOW_CAPTURE_WARN: Duration = Duration::from_secs(5);

/// Rows between progress lines while a capture validates off-heap rows.
const VALIDATE_PROGRESS_EVERY: usize = 50_000;

/// Logs the off-heap validation progress of a snapshot capture every
/// [`VALIDATE_PROGRESS_EVERY`] rows (#3270), at WARN once the capture has held
/// the engine actor past [`SLOW_CAPTURE_WARN`], so a capture that is still
/// running names itself in the log instead of leaving it silent.
fn log_validate_progress(tier: &str, done: usize, total: usize, started: Instant) {
    if done == 0 || !done.is_multiple_of(VALIDATE_PROGRESS_EVERY) {
        return;
    }
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if started.elapsed() >= SLOW_CAPTURE_WARN {
        tracing::warn!(
            tier,
            done,
            total,
            elapsed_ms,
            "snapshot capture still validating off-heap rows on the engine actor"
        );
    } else {
        tracing::debug!(
            tier,
            done,
            total,
            elapsed_ms,
            "snapshot capture validating off-heap rows"
        );
    }
}

/// The **async-durability** writer loop. Like [`writer_loop`] it group-commits a
/// batch with a single `write_all`, but it **acknowledges callers immediately
/// after the write reaches the OS page cache** and defers `fsync` to an
/// amortized cadence (every [`AsyncFlush::interval`] or
/// [`AsyncFlush::max_bytes`], whichever first). This removes the fsync media
/// barrier from every commit's critical path and lets fsyncs coalesce across
/// many batches, trading a bounded power-loss window for throughput. A process
/// crash loses nothing — the appended bytes survive in the page cache / file and
/// are replayed on restart; only an OS crash / power loss can lose the unfsynced
/// tail. When the producer goes quiet the loop wakes on a bounded
/// `recv_timeout` to flush that tail, so the window is always bounded by
/// `interval`. Write/fsync errors abort, identical to the sync path.
fn writer_loop_async(
    mut seg: ActiveSegment,
    rx: Receiver<WriterMsg>,
    linger: Duration,
    flush: AsyncFlush,
    exporter: Option<ExporterCell>,
) {
    let mut last_fsync = Instant::now();
    let mut unsynced_bytes: usize = 0;
    let mut unsynced_writes: usize = 0;

    // Force a durability barrier for everything written since the last fsync.
    fn do_fsync(
        seg: &mut ActiveSegment,
        bytes: &mut usize,
        writes: &mut usize,
        last: &mut Instant,
    ) {
        if *bytes == 0 {
            return;
        }
        let fsync_start = Instant::now();
        enter_writer_stage(WriterStage::Fsync);
        if let Err(e) = seg.fsync() {
            tracing::error!(
                "journal fsync failed: {e}; aborting to avoid serving non-durable state"
            );
            std::process::abort();
        }
        crate::metrics::record_fsync(*writes, fsync_start.elapsed());
        *bytes = 0;
        *writes = 0;
        *last = Instant::now();
    }

    loop {
        // Wait for the next message. While an unfsynced tail is outstanding,
        // bound the wait so a quiet producer can't leave it unflushed past the
        // configured interval.
        let idle_start = Instant::now();
        enter_writer_stage(WriterStage::Idle);
        let first = if unsynced_bytes > 0 {
            let budget = flush
                .interval
                .checked_sub(last_fsync.elapsed())
                .unwrap_or_default();
            match rx.recv_timeout(budget) {
                Ok(msg) => msg,
                Err(RecvTimeoutError::Timeout) => {
                    do_fsync(
                        &mut seg,
                        &mut unsynced_bytes,
                        &mut unsynced_writes,
                        &mut last_fsync,
                    );
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        } else {
            match rx.recv() {
                Ok(msg) => msg,
                Err(_) => break,
            }
        };
        // A base copy may hold the writer between two cycles (#4343).
        let shared = Arc::clone(seg.shared());
        let _cycle = shared.write_gate.enter(|| {
            do_fsync(
                &mut seg,
                &mut unsynced_bytes,
                &mut unsynced_writes,
                &mut last_fsync,
            );
        });
        let idle = idle_start.elapsed();
        let busy_start = Instant::now();

        let mut batch: Vec<WriteRequest> = Vec::new();
        let mut pending_rotate: Option<oneshot::Sender<crate::seglog::SealInfo>> = None;
        match first {
            WriterMsg::Write(w) => batch.push(w),
            WriterMsg::Rotate(reply) => pending_rotate = Some(reply),
        }

        if pending_rotate.is_none() {
            while batch.len() < MAX_GROUP_BATCH {
                match rx.try_recv() {
                    Ok(WriterMsg::Write(w)) => batch.push(w),
                    Ok(WriterMsg::Rotate(reply)) => {
                        pending_rotate = Some(reply);
                        break;
                    }
                    Err(_) => break,
                }
            }
        }
        // Linger still fattens the *write* batch (fewer write_all syscalls), even
        // though it no longer gates an fsync on the caller's behalf.
        if pending_rotate.is_none() && !linger.is_zero() && batch.len() < MAX_GROUP_BATCH {
            let deadline = Instant::now() + linger;
            while batch.len() < MAX_GROUP_BATCH {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                match rx.recv_timeout(remaining) {
                    Ok(WriterMsg::Write(w)) => batch.push(w),
                    Ok(WriterMsg::Rotate(reply)) => {
                        pending_rotate = Some(reply);
                        break;
                    }
                    Err(RecvTimeoutError::Timeout) => break,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }
        }

        if !batch.is_empty() {
            let mut buf = Vec::new();
            let mut events: u64 = 0;
            let num_partitions = seg.shared().partitions();
            let mut deltas = vec![0u64; num_partitions];
            for req in &batch {
                buf.extend_from_slice(&req.bytes);
                events += req.events as u64;
                if num_partitions > 0 && (req.partition as usize) < num_partitions {
                    deltas[req.partition as usize] += req.events as u64;
                }
            }
            enter_writer_stage(WriterStage::Write);
            if let Err(e) = seg.write_all(&buf, events) {
                tracing::error!(
                    "journal write failed: {e}; aborting to avoid serving non-durable state"
                );
                std::process::abort();
            }
            if num_partitions > 0 {
                seg.shared().add_partition_events(&deltas);
            }
            unsynced_bytes += buf.len();
            unsynced_writes += batch.len();
            crate::metrics::record_write_batch(batch.len(), buf.len());

            if batch.iter().any(|req| req.sync) {
                // Also with nothing written since the last fsync: a killed
                // predecessor may have left an unsynced tail in this file.
                unsynced_bytes = unsynced_bytes.max(1);
                do_fsync(
                    &mut seg,
                    &mut unsynced_bytes,
                    &mut unsynced_writes,
                    &mut last_fsync,
                );
            }

            // Acknowledge now: the write is in the page cache and will survive a
            // process restart; the amortized fsync below upgrades it to
            // power-loss-durable.
            crate::metrics::inflight_sub(batch.len());
            crate::metrics::journal_inflight_sub(buf.len());
            enter_writer_stage(WriterStage::Ack);
            let mut positions = batch_start_positions(seg.shared(), &deltas);
            for req in batch {
                let _ = req.ack.send(());
                let position = next_position(&mut positions, req.partition, req.events);
                let export_bytes = req.bytes.len().min(u32::MAX as usize) as u32;
                forward_shared_export(
                    &exporter,
                    req.partition,
                    req.events_arc,
                    export_bytes,
                    position,
                );
                forward_shared_marker(&exporter, req.partition, req.marker);
            }

            if unsynced_bytes >= flush.max_bytes || last_fsync.elapsed() >= flush.interval {
                do_fsync(
                    &mut seg,
                    &mut unsynced_bytes,
                    &mut unsynced_writes,
                    &mut last_fsync,
                );
            }

            // A size-based seal flushes the segment it closes (seal fsyncs), so
            // the unsynced tail is now durable; reset the window.
            enter_writer_stage(WriterStage::Seal);
            match seg.maybe_seal() {
                Ok(Some(_)) => {
                    unsynced_bytes = 0;
                    unsynced_writes = 0;
                    last_fsync = Instant::now();
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::error!("journal segment seal failed: {e}; aborting");
                    std::process::abort();
                }
            }
        }

        // A rotate seals the active segment at the exact boundary. Sealing
        // fsyncs the closed segment, so the unsynced tail (now in that segment)
        // is durable; reset the window.
        if let Some(reply) = pending_rotate {
            enter_writer_stage(WriterStage::Seal);
            match seg.seal() {
                Ok(info) => {
                    unsynced_bytes = 0;
                    unsynced_writes = 0;
                    last_fsync = Instant::now();
                    let _ = reply.send(info);
                }
                Err(e) => {
                    tracing::error!("journal rotate failed: {e}; aborting");
                    std::process::abort();
                }
            }
        }
        crate::metrics::record_writer_cycle(idle, busy_start.elapsed());
    }

    // Drain on shutdown: fsync whatever tail was acked but not yet synced.
    do_fsync(
        &mut seg,
        &mut unsynced_bytes,
        &mut unsynced_writes,
        &mut last_fsync,
    );
}

/// Group-commit linger window from `NANOBPMN_JOURNAL_LINGER_US` (microseconds).
/// Default 0 = off (drain-only group commit, original behaviour). A small value
/// (e.g. 200–2000µs) coalesces fsyncs on latency-bound workloads. Clamped to a
/// 50ms ceiling so a fat-fingered value can't stall durability.
fn journal_linger_from_env() -> Duration {
    const MAX_US: u64 = 50_000;
    match std::env::var("NANOBPMN_JOURNAL_LINGER_US") {
        Ok(v) => match v.trim().parse::<u64>() {
            Ok(us) => Duration::from_micros(us.min(MAX_US)),
            Err(_) => Duration::ZERO,
        },
        Err(_) => Duration::ZERO,
    }
}

/// Wall-clock milliseconds since the Unix epoch, for stamping the timestamped
/// events a host-injected command raises (e.g. the #1384 `VariablesLost`
/// incident) when no upstream command supplied a clock reading. A clock before
/// the epoch surfaces as `0`.
fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Durability mode for the journal writer.
///
/// - [`Sync`](DurabilityMode::Sync) (default): a write is acknowledged only
///   after it has been `fsync`ed. The strongest contract — anything the server
///   returns `200` for survives power loss — at the cost of putting the ~4 ms
///   media barrier on every commit's critical path.
/// - [`Async`](DurabilityMode::Async): a write is acknowledged once it is in the
///   OS page cache (after `write_all`), and `fsync` is amortized onto a periodic
///   cadence in the background. This takes the fsync latency off the caller's
///   critical path and lets fsyncs coalesce far more aggressively (the writer no
///   longer blocks a commit per fsync), at the cost of a weaker durability
///   window: a **process** crash loses nothing (the page cache, hence the log
///   file, survives and is replayed on restart), but an **OS crash or power
///   loss** can lose the unfsynced tail (bounded by the flush interval/bytes).
///   This mirrors Zeebe's async-exporter model: ack from the in-memory/appended
///   log, guarantee durability by journal replay on restart.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DurabilityMode {
    Sync,
    Async,
}

/// Async-durability flush policy: `fsync` fires when either the bytes written
/// since the last fsync reach `max_bytes`, or `interval` elapses (whichever
/// comes first). Tunable via `NANOBPMN_ASYNC_FLUSH_MS` / `NANOBPMN_ASYNC_FLUSH_BYTES`.
#[derive(Clone, Copy)]
struct AsyncFlush {
    interval: Duration,
    max_bytes: usize,
}

/// Durability mode from `NANOBPMN_DURABILITY` (`sync` | `async`). Defaults to
/// `sync` so the strong fsync-before-ack contract — and every existing test —
/// is unchanged unless async is explicitly opted into.
fn durability_mode_from_env() -> DurabilityMode {
    match std::env::var("NANOBPMN_DURABILITY") {
        Ok(v) if v.trim().eq_ignore_ascii_case("async") => DurabilityMode::Async,
        _ => DurabilityMode::Sync,
    }
}

/// The durability tier from `NANOBPMN_DURABILITY`, as the label a standby
/// attach compares (ADR 0074 section 3): `sync` or `async`.
pub fn durability_label_from_env() -> &'static str {
    match durability_mode_from_env() {
        DurabilityMode::Sync => "sync",
        DurabilityMode::Async => "async",
    }
}

/// Async flush policy from env. `NANOBPMN_ASYNC_FLUSH_MS` (default 10, clamped to
/// 1s) bounds the unfsynced time window; `NANOBPMN_ASYNC_FLUSH_BYTES` (default
/// 8 MiB) bounds the unfsynced byte window. Either trigger forces an fsync.
fn async_flush_from_env() -> AsyncFlush {
    let interval = match std::env::var("NANOBPMN_ASYNC_FLUSH_MS") {
        Ok(v) => match v.trim().parse::<u64>() {
            Ok(ms) => Duration::from_millis(ms.clamp(1, 1000)),
            Err(_) => Duration::from_millis(10),
        },
        Err(_) => Duration::from_millis(10),
    };
    let max_bytes = match std::env::var("NANOBPMN_ASYNC_FLUSH_BYTES") {
        Ok(v) => v.trim().parse::<usize>().unwrap_or(8 << 20).max(4096),
        Err(_) => 8 << 20,
    };
    AsyncFlush {
        interval,
        max_bytes,
    }
}

/// Spawns the journal writer thread for `seg`/`rx`, selecting the sync or async
/// commit loop from `NANOBPMN_DURABILITY`. Shared by [`SharedWriter::open`],
/// [`Journal::open_partition`] and the segmented path so all honour the same
/// durability configuration.
fn spawn_writer(
    seg: ActiveSegment,
    rx: Receiver<WriterMsg>,
    exporter: Option<ExporterCell>,
) -> io::Result<JoinHandle<()>> {
    let linger = journal_linger_from_env();
    let mode = durability_mode_from_env();
    let flush = async_flush_from_env();
    thread::Builder::new()
        .name("nanobpmn-journal-writer".into())
        .spawn(move || match mode {
            DurabilityMode::Sync => writer_loop(seg, rx, linger, exporter),
            DurabilityMode::Async => writer_loop_async(seg, rx, linger, flush, exporter),
        })
}

/// file+thread. Because every partition's in-flight commands land in the *same*
/// group-commit batch, a single `fsync` drains them all — the batch coalesces
/// across the whole node's write concurrency.
///
/// This is the fix for **per-partition fsync fragmentation**: with one journal
/// file per partition, each writer only ever sees ~1/N of the node's concurrent
/// writes, so its group-commit batches are N× smaller and it must `fsync` N×
/// more often (and the disk's concurrent-fsync ceiling is hit sooner). Funneling
/// every partition through one writer makes the fsync rate independent of the
/// partition count while keeping the partitions fully independent for
/// *processing* (each still has its own single-writer engine actor and key
/// namespace; events are tagged by partition via their keys, so the shared log
/// is demultiplexed back to the owning partition on replay).
///
/// The writer thread is detached (its [`JoinHandle`] is dropped): like the
/// engine threads, durability never depends on a clean shutdown — a command is
/// acked only after its [`Commit`] resolves, i.e. after the write is fsynced —
/// so the thread can simply be reclaimed by the OS on exit. It stays alive as
/// long as any partition journal (holding a cloned sender) is alive.
pub struct SharedWriter {
    tx: Sender<WriterMsg>,
    /// Segmented seal/boundary state when this is the bounded-disk
    /// multi-partition writer; `None` for the legacy single-file shared log.
    seg: Option<Arc<SegShared>>,
    /// Exporter cell shared with the writer thread: the read-model exporter
    /// sender is dropped in here (via a shared-backed [`Journal::set_exporter`])
    /// so the writer forwards events in fsync/log order. `None` for the legacy
    /// path (which forwards from `persist()`).
    exporter: Option<ExporterCell>,
}

impl SharedWriter {
    /// Opens (creating if absent, positioned to append) the shared log at `path`
    /// and spawns its group-commit writer thread, reading the same
    /// `NANOBPMN_JOURNAL_LINGER_US` linger window as a per-partition journal.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let shared = SegShared::legacy(path.as_ref().to_path_buf());
        let seg = ActiveSegment::open(shared)?;
        let (tx, rx) = mpsc::channel::<WriterMsg>();
        spawn_writer(seg, rx, None)?;
        Ok(Self {
            tx,
            seg: None,
            exporter: None,
        })
    }

    /// Opens (or recovers) the bounded-disk **segmented multi-partition** shared
    /// log rooted at directory `dir`, sized to `num_partitions`. Rebuilds every
    /// owned partition's engine from the combined snapshot + surviving tail (see
    /// [`crate::seglog::recover_multi`]) and spawns the segment-aware writer with
    /// an exporter cell so the read model is fed a single global prefix in log
    /// order. Returns the writer plus the per-partition recovery.
    pub fn open_segmented(
        dir: impl AsRef<Path>,
        owned: &[u64],
        num_partitions: u64,
        varstore: Option<&VarStore>,
    ) -> io::Result<(Self, crate::seglog::MultiSegRecovery)> {
        Self::open_segmented_log_deployed(dir, owned, num_partitions, varstore, &[])
    }

    /// [`open_segmented`](Self::open_segmented) for a node whose partitions in
    /// `log_deployed` fold every deployment from their own replicated log
    /// (Raft partition 0): recovery never installs a sibling partition's
    /// journaled deployment copy into them (#2241, see
    /// [`crate::seglog::recover_multi_scoped_log_deployed`]).
    pub fn open_segmented_log_deployed(
        dir: impl AsRef<Path>,
        owned: &[u64],
        num_partitions: u64,
        varstore: Option<&VarStore>,
        log_deployed: &[u64],
    ) -> io::Result<(Self, crate::seglog::MultiSegRecovery)> {
        let recovery = crate::seglog::recover_multi_scoped_log_deployed(
            dir.as_ref(),
            owned,
            num_partitions as usize,
            varstore,
            owned,
            log_deployed,
        )?;
        let shared = Arc::clone(&recovery.shared);
        let seg_active = ActiveSegment::open(Arc::clone(&shared))?;
        let (tx, rx) = mpsc::channel::<WriterMsg>();
        let exporter: ExporterCell = Arc::new(Mutex::new(BTreeMap::new()));
        spawn_writer(seg_active, rx, Some(Arc::clone(&exporter)))?;
        Ok((
            Self {
                tx,
                seg: Some(shared),
                exporter: Some(exporter),
            },
            recovery,
        ))
    }

    /// A fresh sender into the shared writer, for one partition's [`Journal`].
    /// The writer thread lives until every such sender is dropped.
    fn sender(&self) -> Sender<WriterMsg> {
        self.tx.clone()
    }

    /// The segmented seal state, if this is the bounded-disk multi-partition
    /// writer (used to drive per-partition snapshot/rotate and compaction).
    pub fn seg_shared(&self) -> Option<Arc<SegShared>> {
        self.seg.clone()
    }
}

/// A caller-issued, audited command captured before its apply, so a
/// rejection records its `FAIL` audit entry (#2705, #2815).
struct AuditedRejection<'c> {
    command: Command,
    caller: &'c nanobpmn_engine_core::CallerClaims,
    store: Arc<nanobpmn_read_model::ReadStore>,
    owner: Option<nanobpmn_read_model::audit_log::AuditOwner>,
}

impl AuditedRejection<'_> {
    /// Writes the `FAIL` entry (best-effort, like every audit write).
    fn record(self, now: u64) {
        self.store
            .record_audit_rejection_owned(&self.command, self.caller, self.owner, now);
    }
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    /// Test-only crash injection for [`Journal::checkpoint_base`]: fail right
    /// after this durable step (#1405).
    pub(crate) static FAIL_AFTER_BASE_STEP: std::cell::Cell<Option<BaseStep>> =
        const { std::cell::Cell::new(None) };
}

/// The variables of every instance spilled in `snap`, a base about to be staged
/// (#4500 review). The dirty-var drain skips spilled instances, and a spill row
/// is still pending until a checkpoint of this process promotes it: a recovery
/// that finishes the base discards it. So the staged base must carry them.
/// Empty for an adopted snapshot, which is fully resident. An instance without a
/// row has already lost its variables, which its quarantine reports.
fn spilled_variables(
    snap: &nanobpmn_engine_core::EngineSnapshot,
    store: &VarStore,
) -> io::Result<VarUpsertDelta> {
    let mut spilled = Vec::new();
    for (key, instance) in snap.state.instances.iter() {
        if instance.variables_spilled
            && let Some(vars) = store.try_get(*key).map_err(io::Error::other)?
        {
            spilled.push((*key, Arc::new(vars)));
        }
    }
    Ok(spilled)
}

/// The durable steps of [`Journal::checkpoint_base`], in order, short of the
/// final one (confirming the read-model reconcile marker).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BaseStep {
    /// The whole base is staged ([`crate::seglog::stage_base`]).
    Staged,
    /// The rebase floor names it.
    Floor,
    /// Its variable delta is in the var store.
    Varstore,
    /// Its snapshot is the recovery base.
    Snapshot,
}

/// Fails after `step` of the adoption in `dir` when a test armed the injection
/// there.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn injected_base_crash(dir: &Path, step: BaseStep) -> io::Result<()> {
    #[cfg(all(test, unix))]
    crate::powerloss::step(dir, &format!("{step:?}"));
    #[cfg(not(all(test, unix)))]
    let _ = dir;
    if FAIL_AFTER_BASE_STEP.with(|f| f.get()) == Some(step) {
        return Err(io::Error::other(format!("injected crash after {step:?}")));
    }
    Ok(())
}
#[cfg(not(any(test, feature = "test-hooks")))]
pub(crate) fn injected_base_crash(_dir: &Path, _step: BaseStep) -> io::Result<()> {
    Ok(())
}

/// Arms the fan-out semantics a journal runs by default (#3558): the #3049
/// teardown continuations, off in a bare [`Engine`]. A single-node or
/// log-less journal applies every command locally, so it always runs them; a
/// replicated journal overrides the flag per entry from the leader's mark.
fn with_local_fanout_semantics(mut engine: Engine) -> Engine {
    engine.set_fanout_teardown_continuations(true);
    engine.set_scope_teardown_stages(true);
    engine.set_signal_output_staging(true);
    engine
}

impl Journal {
    /// A non-persistent journal: the engine runs purely in memory and nothing is
    /// written. Used for tests and ephemeral runs.
    pub fn in_memory() -> Self {
        Self::in_memory_partition(0)
    }

    /// Like [`Journal::in_memory`] but the engine mints keys in `partition_id`'s
    /// namespace (see [`nanobpmn_engine_core::partition_of`]).
    pub fn in_memory_partition(partition_id: u64) -> Self {
        Self {
            engine: with_local_fanout_semantics(Engine::with_partition(partition_id)),
            partition_id,
            writer: None,
            writer_thread: None,
            durable: false,
            seg: None,
            exporter: None,
            shared_exporter: None,
            export_position: None,
            fresh: true,
            spill: None,
            cold: None,
            fanout_signal_window: None,
            varstore: None,
            quarantined: Mutex::default(),
            offheap_read_failures: AtomicU64::new(0),
            stranded_sweep_at: None,
            stranded_cold_cursor: None,
            snapshot_blockers: SnapshotBlockers::default(),
            replicated_apply: false,
            disk_pressure: crate::disk_pressure::global(),
            orphans: OrphanReporting::default(),
            ended: Default::default(),
            offheap_validated: OffheapValidated::default(),
            audit_store: None,
            raft_entry: None,
            fenced: false,
            held: false,
            fence_permits: Arc::default(),
            activation_noted: false,
            projection_ledger: None,
            job_lock_expirations: 0,
            #[cfg(test)]
            resident_child_scans: 0,
            spill_check_skip: 0,
            spill_scans: 0,
            spill_shed_checks: 0,
            spill_allowance: 0,
            spill_charge: 0,
            spill_last_resident: 0,
            spill_shed_resume: None,
            spill_last_shed: 0,
            legacy_lenient_completion: false,
            enforcement_policy_fence_inline: false,
            divergence_recovery: false,
        }
    }

    /// Like [`Journal::in_memory_partition`] but seeds the engine by replaying
    /// `events` (non-persistent). Used to rebuild a volatile state machine from a
    /// snapshot body (a serialized event history) — the same replay path as crash
    /// recovery, minus the writer.
    pub fn in_memory_from_events(partition_id: u64, events: Vec<Event>) -> Self {
        let engine = if events.is_empty() {
            Engine::with_partition(partition_id)
        } else {
            Engine::replay_partition(partition_id, events)
        };
        let mut journal = Self {
            engine: with_local_fanout_semantics(engine),
            partition_id,
            writer: None,
            writer_thread: None,
            durable: false,
            seg: None,
            exporter: None,
            shared_exporter: None,
            export_position: None,
            fresh: false,
            spill: None,
            cold: None,
            fanout_signal_window: None,
            varstore: None,
            quarantined: Mutex::default(),
            offheap_read_failures: AtomicU64::new(0),
            stranded_sweep_at: None,
            stranded_cold_cursor: None,
            snapshot_blockers: SnapshotBlockers::default(),
            replicated_apply: false,
            disk_pressure: crate::disk_pressure::global(),
            orphans: OrphanReporting::default(),
            ended: Default::default(),
            offheap_validated: OffheapValidated::default(),
            audit_store: None,
            raft_entry: None,
            fenced: false,
            held: false,
            fence_permits: Arc::default(),
            activation_noted: false,
            projection_ledger: None,
            job_lock_expirations: 0,
            #[cfg(test)]
            resident_child_scans: 0,
            spill_check_skip: 0,
            spill_scans: 0,
            spill_shed_checks: 0,
            spill_allowance: 0,
            spill_charge: 0,
            spill_last_resident: 0,
            spill_shed_resume: None,
            spill_last_shed: 0,
            legacy_lenient_completion: false,
            enforcement_policy_fence_inline: false,
            divergence_recovery: false,
        };
        // #1608: re-park any still-open superseded orphan report the replayed
        // history proves pending.
        journal.rebuild_orphan_backlog();
        journal
    }

    /// Whether an installed snapshot must carry this replica's recorded
    /// `subscription-process-id-v1` latch (#3927 review): the latch is sticky
    /// over the committed log, so a pre-latch (v0.27.0) leader's snapshot must
    /// not clear it — unless the local state is known-diverged, where the
    /// leader's snapshot is the whole truth. The single decision both the
    /// in-memory install ([`restore_engine_from_snapshot`]) and the Raft
    /// layer's durable snapshot pointer use, so a restart keeps the latch too.
    ///
    /// [`restore_engine_from_snapshot`]: Self::restore_engine_from_snapshot
    pub fn subscription_process_id_latch_to_carry(&self) -> bool {
        !self.divergence_recovery && self.engine.state().subscription_process_id_latched
    }

    /// Adopt the engine state captured by a Raft snapshot **in place**, preserving
    /// this journal's read-model exporter wiring, partition id, authoritative var
    /// store and spill tiers.
    ///
    /// Used by the Raft install-snapshot ([`crate::raft`] `install_snapshot`) and
    /// boot-restore (`restore_from_current_snapshot`) paths. A snapshot install
    /// must NOT tear down the journal's exporter binding: an owned partition that
    /// catches up via a snapshot install (e.g. a returning owner reclaiming its
    /// partitions after a bounce) would otherwise silently stop projecting to the
    /// read model, so its own completed instances would never be eviction-reaped
    /// and would pile up unbounded in hot state. Owned partitions rely on the
    /// exporter to shed terminal
    /// instances, so dropping the exporter leaks the whole reclaimed backlog.
    ///
    /// The received snapshot is a full, self-contained
    /// [`nanobpmn_engine_core::EngineSnapshot`] (control state + variables), so
    /// the engine is fully resident afterward; the preserved var store / spill
    /// tiers only participate in later spill write-through / rehydrate.
    ///
    /// The snapshot's `State` is cloned wholesale by [`Engine::snapshot`], so it
    /// carries the source's resident **terminal** (Completed/Terminated) shells —
    /// the exporter-lag / retirement backlog the leader held at build time. Those
    /// instances are done and already durable in the read model at their source;
    /// they never flow through THIS node's exporter (they arrived by snapshot, not
    /// as replayed events), so nothing would ever evict them and they would pin
    /// hot state on a reclaiming owner. Shed them here so the installed hot state
    /// holds only in-flight instances — the same invariant the boot replay
    /// establishes with its post-catch-up `evict_completed` sweep. A replica
    /// that does not project the partition keeps them instead (#4517), until
    /// [`retire_projected`](Self::retire_projected) covers them.
    ///
    /// This does NOT lift the #1405 abort fence: only
    /// [`adopt_snapshot_as_base`](Self::adopt_snapshot_as_base) may, and only
    /// once the adopted state is durably checkpointed (#1691).
    ///
    /// Fails when the durable read-model reconcile marker (#2589) cannot be
    /// written; the engine is then already replaced, so the caller must fence.
    pub fn restore_engine_from_snapshot(
        &mut self,
        snapshot: nanobpmn_engine_core::EngineSnapshot,
    ) -> io::Result<()> {
        self.restore_engine_from_snapshot_marked(snapshot, None)
            .map(|_| ())
    }

    /// The retained history an adoption's settlement backfill folds, for
    /// [`AdoptionHistory::read`](crate::seglog::AdoptionHistory::read). `None`
    /// when there is nothing to fold: no segmented log, or a known-diverged
    /// one.
    pub fn loss_history_source(&self) -> Option<crate::seglog::LossHistorySource> {
        let shared = self.seg.clone().filter(|_| !self.divergence_recovery)?;
        // The shared multi-partition writer journals `<partition>\t<json>`
        // records: read them tagged and keep only this partition's own.
        let tag = self
            .shared_exporter
            .is_some()
            .then(|| (self.partition_id, shared.partitions()));
        Some(crate::seglog::LossHistorySource::new(
            shared,
            tag,
            self.floor_partition(),
        ))
    }

    /// [`restore_engine_from_snapshot`](Self::restore_engine_from_snapshot),
    /// returning the durable reconcile marker (#2589) it wrote, if any, so
    /// [`adopt_snapshot_as_base`](Self::adopt_snapshot_as_base) can confirm it
    /// once the adopted state is checkpointed.
    fn restore_engine_from_snapshot_marked(
        &mut self,
        snapshot: nanobpmn_engine_core::EngineSnapshot,
        history: Option<crate::seglog::LossHistoryRead>,
    ) -> io::Result<Option<std::path::PathBuf>> {
        // The REPLICATED lenient flag (#1661) is in the snapshot body; only the
        // pre-cutover legacy host flag is config to re-apply.
        let legacy = self.legacy_lenient_completion;
        // #3927 review: the `subscription-process-id-v1` latch is sticky over
        // the committed log, and an installed snapshot covers a later committed
        // prefix than this replica's own. A pre-latch (v0.27.0) leader's
        // snapshot can hold neither the latch nor an id-bearing subscription
        // (the last one closed and was evicted), so carry the requirement this
        // replica already recorded — unless its local state is known-diverged,
        // where the leader's snapshot is the whole truth.
        let mut snapshot = snapshot;
        if self.subscription_process_id_latch_to_carry() {
            snapshot.state.subscription_process_id_latched = true;
        }
        self.engine = Engine::from_snapshot(snapshot);
        self.projection_ledger = None;
        let instances = &self.engine.state().instances;
        // The rest were projected and reaped, or their history was deleted in
        // the entries this engine skipped: only the read model can tell.
        self.ended.retain(|key| instances.contains_key(&key));
        self.engine.set_legacy_lenient_completion(legacy);
        self.engine
            .set_enforcement_policy_fence_inline(self.enforcement_policy_fence_inline);
        self.reset_spill_window();
        // A fresh engine starts with its default envelopes; on a replicated
        // journal they are Raft-entry decisions only (#2047 review).
        self.disarm_capability_envelopes();
        // If lean-snapshot mode is wired, re-enable dirty-var tracking on the
        // fresh engine and re-seed the dirty set so the next checkpoint rewrites
        // the full resident variable state into the authoritative store
        // (idempotent — mirrors `set_varstore`).
        if self.varstore.is_some() {
            self.engine.set_track_dirty_vars(true);
            self.engine.mark_all_dirty();
        }
        // The received snapshot is self-contained: every cold (wholly off-heap)
        // instance was folded back in as resident (`fold_cold_into`), so this
        // receiver's own pre-existing cold routing index is now entirely stale.
        // Clear it — otherwise a later command for a key this node happened to
        // hold cold would route through `ensure_resident_for_command` →
        // `rehydrate_cold` and clobber the freshly installed resident state with
        // the superseded cold row (#1331). The now-unreferenced on-disk cold
        // rows are reaped by the post-recovery GC (`gc_offheap_orphans`, #1338).
        if let Some(cold) = self.cold.as_mut() {
            cold.index = ColdIndex::default();
        }
        self.discard_orphan_reports();
        // #1608 review (operator decision, option 1 — "single, multi AND
        // snapshot adoption"): backfill loss-episode settlement from whatever
        // covered prefix this receiver retained, exactly like the seglog
        // recovery paths. An adopted snapshot is USUALLY serialized by an
        // already-upgraded leader whose own recovery backfilled it — then the
        // fold is a no-op, because the live fold already recorded those
        // values and the merge only ever raises the high-water mark. During a
        // ROLLING upgrade, though, a pre-#1608 leader can send a snapshot
        // with no settlement map, and this receiver's retained prefix is the
        // SAME replicated log the sender snapshotted (Raft install-snapshot
        // only ever covers committed entries). The snapshot stays
        // AUTHORITATIVE: the backfill never resurrects state for an instance
        // the snapshot shows terminated (the local history may lag it), and
        // it also reconstructs a legacy snapshot's unresolved supersedes.
        // Best-effort: a pruned prefix leaves the documented one-extra-
        // incident residual window.
        //
        // DIVERGENCE RECOVERY (#1608 review, #1701): a recovery-only
        // receiver's local journal is KNOWN-DIVERGED — its retained prefix is
        // NOT the verified committed prefix the leader snapshotted. Folding
        // it into the authoritative snapshot would import receiver-local
        // supersedes or settlements the leader never committed (a false loss
        // report, or a suppressed valid one) and then checkpoint the altered
        // maps as the recovery base. Skip the backfill: the leader's snapshot
        // is the whole truth here, and the fence stays armed until it is
        // checkpointed.
        //
        // Chronological order, retained cold run first and active segment
        // last, so a later termination is folded AFTER the quarantine it
        // supersedes. Never below this partition's backfill floor: a previous
        // divergence recovery left the diverged pre-recovery prefix in the
        // sealed segments / cold archive (#1608 review).
        //
        // This runs on the engine thread, so an install reads the history
        // ahead (#4569) and only what was appended since is read here.
        if self.engine.raft_applied().is_some()
            && let Some(source) = self.loss_history_source()
        {
            let events = crate::seglog::loss_history(&source, history);
            self.engine.backfill_settled_orphan_episodes(events.iter());
        }
        // Drop the snapshot's terminal shells: hot state keeps only in-flight
        // work. Deliberately AFTER the backfill (#1608 review): the backfill's
        // never-resurrect-a-terminated-instance safeguard reads those shells,
        // and a completed target that has also fallen out of the bounded
        // terminal ring would otherwise have its retained supersede recreated
        // as a pending report the sender's checkpoint does not hold. Still
        // BEFORE the backlog rebuild, which must see only in-flight work.
        //
        // #2589: the adopted state never flowed through this shard's exporter,
        // so the read model must be reseeded from it. Capture it BEFORE the
        // terminal-shell eviction so the reseed keeps the snapshot's completed
        // instances too, and queue the reseed on the exporter channel — the
        // same ordered path as the events (and `projection_fence`) — so it runs
        // after every batch journaled before the adoption and ahead of every
        // event journaled after it.
        //
        // #2291 review: the same marker disables the shard's correlation GC
        // (a newer projected creation could otherwise make it treat a
        // snapshot-only, still live instance as provably absent).
        //
        // The marker rides `enqueue_export_marker`, the ordered path every
        // exporter marker shares: on the shared writer a direct send could
        // overtake pre-adoption events the writer acked but had not forwarded
        // yet, and the exporter would then project them over the adopted state.
        // A durable "reconcile pending" file (written first) covers a restart
        // before the exporter reconciles: boot catch-up then reconciles from
        // the recovered engine state (`seglog::finish_pending_reseeds`).
        // The marker also carries the adopted state itself (#2589 review): the
        // eviction below drops the snapshot's terminal shells from memory, so
        // a checkpoint taken after it no longer holds them, and boot would
        // have nothing to project them from. A marker that cannot be made
        // durable FAILS the adoption (the caller fences the journal) rather
        // than publishing a base without reconciliation coverage.
        let adopted = self
            .exporter_sender()
            .map(|_| Arc::new(self.engine.state().clone()));
        //
        // The marker also records the journal position the adopted snapshot
        // covers (#2589 review): this partition's cumulative event count at
        // the adoption, read through the writer so every event journaled
        // before the adoption is counted. Boot restores the marker state and
        // skips every tail event below that fence, so a pre-adoption event can
        // never be projected over the newer snapshot rows.
        let mut adoption_fence = None;
        let pending = match (&adopted, self.seg.clone()) {
            (Some(state), Some(seg)) => {
                let fence = self.rotate_sealing().ok_or_else(|| {
                    io::Error::other(
                        "could not read the journal position an adopted snapshot covers \
                         (#2589): the journal writer is gone",
                    )
                })?;
                adoption_fence = Some(fence);
                Some(crate::seglog::mark_reseed_pending(
                    &seg.dir,
                    self.partition_id,
                    fence,
                    state,
                )?)
            }
            _ => None,
        };
        // #4517: only a journal that projects may drop them: the marker above
        // made them durable. A replica without an exporter keeps them until the
        // projecting member reports them projected, because it may lead next
        // and be the one that member catches up from.
        if adopted.is_some() {
            self.evict_completed_retaining_cold_parents();
        }
        let marker = pending.clone();
        if let Some(state) = adopted {
            // #3624 / #4012: the adoption does not truncate the log — events
            // journaled after it continue at the fence (the log's event count
            // at the adoption, read through the writer). Re-seed the stamp
            // there so later hard pauses stay journal-backed; without a fence
            // (no segmented log) stop stamping.
            self.export_position = self.export_position.and(adoption_fence);
            let _ = self.enqueue_export_marker(ExportBatch::snapshot_adopted(state, pending));
        }
        // #1608: a report whose supersede is DURABLE survives the adoption —
        // the snapshot the leader sent covers only settled state, so a
        // supersede whose retry never committed must be re-parked from the
        // surviving tail or the loss is never reported after a failover.
        self.rebuild_orphan_backlog();
        self.fresh = false;
        Ok(marker)
    }

    /// Adopts an AUTHORITATIVE snapshot (a leader's Raft snapshot) and
    /// publishes it as this journal's durable recovery base, in ONE call so it
    /// runs in one engine-actor turn (#1405, #1691).
    ///
    /// The adopted state supersedes the #1405 abort fence — the fence retires
    /// the state this replaces — but the fence is lifted only for the
    /// duration of [`checkpoint_base`](Self::checkpoint_base) (which refuses a
    /// fenced journal) and stays lifted only if that checkpoint SUCCEEDS. On
    /// any checkpoint failure the fence is re-armed before returning, so a
    /// previously refused journal never becomes writable over a state whose
    /// recovery base was never published. A failed adoption of an UNFENCED
    /// journal fences it too: the live state is then not what the durable
    /// journal would recover, so it must be rebuilt rather than extended.
    pub fn adopt_snapshot_as_base(
        &mut self,
        snapshot: nanobpmn_engine_core::EngineSnapshot,
        permit: Option<&crate::seglog::CheckpointPermit>,
    ) -> io::Result<()> {
        self.adopt_snapshot(snapshot, permit, None)
    }

    /// Test hook: [`adopt_snapshot_as_base`](Self::adopt_snapshot_as_base),
    /// interrupted right after the rebase floor is durable. Returns the
    /// injected error; the directory then holds what a crash there leaves
    /// (#4563).
    #[cfg(feature = "test-hooks")]
    pub fn adopt_snapshot_interrupted_after_floor_for_test(
        &mut self,
        snapshot: nanobpmn_engine_core::EngineSnapshot,
        permit: &crate::seglog::CheckpointPermit,
    ) -> io::Result<()> {
        FAIL_AFTER_BASE_STEP.with(|f| f.set(Some(BaseStep::Floor)));
        let adopted = self.adopt_snapshot_as_base(snapshot, Some(permit));
        FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
        adopted
    }

    /// [`adopt_snapshot_as_base`](Self::adopt_snapshot_as_base) under the
    /// permit of a `history` already read off the engine thread (#4569).
    pub fn adopt_snapshot_with_history(
        &mut self,
        snapshot: nanobpmn_engine_core::EngineSnapshot,
        history: crate::seglog::AdoptionHistory,
    ) -> io::Result<()> {
        let (history, permit) = history.into_parts();
        self.adopt_snapshot(snapshot, Some(&permit), Some(history))
    }

    fn adopt_snapshot(
        &mut self,
        snapshot: nanobpmn_engine_core::EngineSnapshot,
        permit: Option<&crate::seglog::CheckpointPermit>,
        history: Option<crate::seglog::LossHistoryRead>,
    ) -> io::Result<()> {
        let marker = match self.restore_engine_from_snapshot_marked(snapshot, history) {
            Ok(marker) => marker,
            Err(e) => {
                // The live state is no longer what the durable journal recovers.
                self.fenced = true;
                return Err(e);
            }
        };
        self.raft_entry = None;
        self.fenced = false;
        let published = self.checkpoint_adopted_base(permit, marker.as_deref());
        if published.is_err() {
            self.fenced = true;
        }
        published
    }

    /// The backfill floor an adoption must publish with its base: during
    /// divergence recovery, the end of the whole diverged pre-recovery journal
    /// (#1608 review), so no LATER ordinary adoption or restart ever folds it
    /// into the settlement backfill: checkpointing only rotates and compaction
    /// archives, so the diverged events otherwise stay readable. Read right
    /// after the checkpoint's rotation, which sealed every diverged event below
    /// `active_start`. `None` outside divergence recovery.
    fn diverged_history_end(&self, seg: &crate::seglog::SegShared) -> Option<u64> {
        self.divergence_recovery
            .then(|| seg.active_start.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// The per-partition key of this journal's durable floor files: `None`
    /// for the single-partition layout, this partition for the shared
    /// multi-partition writer.
    fn floor_partition(&self) -> Option<u64> {
        self.seg
            .as_ref()
            .and_then(|seg| (!seg.per_partition_total.is_empty()).then_some(self.partition_id))
    }

    /// Replaces this journal's engine with one rebuilt from authoritative
    /// durable state, clearing the #1405 abort fence (#1473). Used by the Raft
    /// partition-rebuild path when the predecessor's journal was fenced by an
    /// aborted Raft entry: the live engine may hold the entry's partial,
    /// non-durable effects, so the whole engine is swapped for the
    /// disk-reconstructed one rather than merely clearing the fence.
    ///
    /// Like [`restore_engine_from_snapshot`](Self::restore_engine_from_snapshot),
    /// this preserves everything the journal carries that is NOT engine state:
    /// the writer/exporter/seg wiring, the spill tiers, and the var store are
    /// all re-linked onto the fresh engine.
    /// The cold routing index is cleared (the rebuilt engine is fully resident
    /// from its durable replay; any stale cold rows are reaped by the
    /// post-recovery GC).
    pub fn replace_engine(&mut self, engine: Engine) {
        // The REPLICATED lenient flag (#1661) is rebuilt with the durable
        // replay; only the pre-cutover legacy host flag is re-applied.
        self.engine = engine;
        self.projection_ledger = None;
        let instances = &self.engine.state().instances;
        // The rest were projected and reaped, or their history was deleted in
        // the entries this engine skipped: only the read model can tell.
        self.ended.retain(|key| instances.contains_key(&key));
        self.engine
            .set_legacy_lenient_completion(self.legacy_lenient_completion);
        self.engine
            .set_enforcement_policy_fence_inline(self.enforcement_policy_fence_inline);
        self.reset_spill_window();
        // As in `restore_engine_from_snapshot` (#2047 review).
        self.disarm_capability_envelopes();
        if self.varstore.is_some() {
            self.engine.set_track_dirty_vars(true);
            self.engine.mark_all_dirty();
        }
        if let Some(cold) = self.cold.as_mut() {
            cold.index = ColdIndex::default();
        }
        // Evict the rebuilt terminal shells (#1473): a durable replay resurrects
        // every completed instance whose terminal event survived, but those
        // events are not re-exported here, so the exporter never drives another
        // eviction for them — without this sweep the rebuilt engine pins its
        // whole completed history resident indefinitely (the boot path runs the
        // same post-catch-up `evict_completed` for the same reason).
        // #4517: a replica without an exporter keeps them, as on adoption.
        if self.exporter_sender().is_some() {
            self.evict_completed_retaining_cold_parents();
        }
        // Orphan reports describe the superseded engine (#1574 review).
        self.discard_orphan_reports();
        // #1608: a report whose supersede is DURABLE survives the rebuild —
        // re-park it from the surviving tail or a failover loses the loss.
        self.rebuild_orphan_backlog();
        // The rebuild IS the durable state: the fence and any armed (aborted)
        // raft-entry buffer are predecessor state that must not outlive it.
        self.raft_entry = None;
        self.fenced = false;
        self.fresh = false;
    }

    /// Reads and deserializes every event from the journal log at `path` (an
    /// empty vec if the file does not exist). Shared by [`Journal::open`] (to
    /// replay into the engine) and the boot-time read-model catch-up.
    pub fn read_events(path: impl AsRef<Path>) -> io::Result<Vec<Event>> {
        // Frame-aware (#1405): the single-file journal can carry atomic Raft
        // entry frames, and shares the segment reader's torn-tail contract.
        crate::seglog::read_segment_events(path.as_ref())
    }

    /// Opens (creating if absent) the journal at `path`, replaying any existing
    /// log to reconstruct engine state, then spawns the background writer thread
    /// positioned to append.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_partition(path, 0)
    }

    /// The canonical legacy (non-segmented) replay (#1664 review): re-derives
    /// every recorded chain digest in the partition's COMPLETE event stream
    /// before replaying it, and fails closed (`InvalidData`) on a mismatch —
    /// never replaying a journal whose bytes no longer reproduce their
    /// recorded chain. Every legacy recovery path goes through here, so
    /// verification can never be skipped by one of them.
    pub fn replay_verified(partition_id: u64, events: Vec<Event>) -> io::Result<Engine> {
        crate::seglog::verify_replayed_chain(None, &events, crate::digest::Coverage::Complete)?;
        Ok(Engine::replay_partition(partition_id, events))
    }

    /// Like [`Journal::open`] but the engine owns `partition_id`'s key namespace.
    /// Replay only advances this partition's local key counter (foreign keys, e.g.
    /// a deployment replicated from partition 0, are applied to state but do not
    /// advance the counter — see [`Engine::replay_partition`]).
    pub fn open_partition(path: impl AsRef<Path>, partition_id: u64) -> io::Result<Self> {
        let path = path.as_ref();
        let mut engine = Engine::with_partition(partition_id);
        let mut fresh = true;

        let events = Self::read_events(path)?;
        if !events.is_empty() {
            engine = Self::replay_verified(partition_id, events)?;
            fresh = false;
        }

        let shared = SegShared::legacy(path.to_path_buf());
        let seg_active = ActiveSegment::open(shared)?;
        let (tx, rx) = mpsc::channel::<WriterMsg>();
        let writer_thread = spawn_writer(seg_active, rx, None)?;

        let mut journal = Self {
            engine: with_local_fanout_semantics(engine),
            partition_id,
            writer: Some(tx),
            writer_thread: Some(writer_thread),
            durable: true,
            seg: None,
            exporter: None,
            shared_exporter: None,
            export_position: None,
            fresh,
            spill: None,
            cold: None,
            fanout_signal_window: None,
            varstore: None,
            quarantined: Mutex::default(),
            offheap_read_failures: AtomicU64::new(0),
            stranded_sweep_at: None,
            stranded_cold_cursor: None,
            snapshot_blockers: SnapshotBlockers::default(),
            replicated_apply: false,
            disk_pressure: crate::disk_pressure::global(),
            orphans: OrphanReporting::default(),
            ended: Default::default(),
            offheap_validated: OffheapValidated::default(),
            audit_store: None,
            raft_entry: None,
            fenced: false,
            held: false,
            fence_permits: Arc::default(),
            activation_noted: false,
            projection_ledger: None,
            job_lock_expirations: 0,
            #[cfg(test)]
            resident_child_scans: 0,
            spill_check_skip: 0,
            spill_scans: 0,
            spill_shed_checks: 0,
            spill_allowance: 0,
            spill_charge: 0,
            spill_last_resident: 0,
            spill_shed_resume: None,
            spill_last_shed: 0,
            legacy_lenient_completion: false,
            enforcement_policy_fence_inline: false,
            divergence_recovery: false,
        };
        // #1608: re-park any still-open superseded orphan report the durable
        // history proves pending (a crash between the supersede and its
        // re-stamped retry must not lose the loss).
        journal.rebuild_orphan_backlog();
        Ok(journal)
    }

    /// Opens (or recovers) a **segmented** journal rooted at directory `dir` —
    /// the bounded-disk single-partition path. Loads the latest snapshot, replays
    /// only the events it did not cover, and spawns the segment-aware writer so
    /// the active segment continues from the recovered boundary. The returned
    /// surviving event list + `first_index` let the caller catch the read model
    /// up (events compacted before `first_index` are already in the read model).
    pub fn open_segmented(dir: impl AsRef<Path>) -> io::Result<(Self, crate::seglog::SegRecovery)> {
        let (engine, recovery) = crate::seglog::recover(dir.as_ref())?;
        let fresh = recovery.fresh;
        let shared = Arc::clone(&recovery.shared);
        let seg_active = ActiveSegment::open(Arc::clone(&shared))?;
        let (tx, rx) = mpsc::channel::<WriterMsg>();
        let writer_thread = spawn_writer(seg_active, rx, None)?;

        let journal = Self {
            engine: with_local_fanout_semantics(engine),
            partition_id: 0,
            writer: Some(tx),
            writer_thread: Some(writer_thread),
            durable: true,
            seg: Some(shared),
            exporter: None,
            shared_exporter: None,
            export_position: None,
            fresh,
            spill: None,
            cold: None,
            fanout_signal_window: None,
            varstore: None,
            quarantined: Mutex::default(),
            offheap_read_failures: AtomicU64::new(0),
            stranded_sweep_at: None,
            stranded_cold_cursor: None,
            snapshot_blockers: SnapshotBlockers::default(),
            replicated_apply: false,
            disk_pressure: crate::disk_pressure::global(),
            orphans: OrphanReporting::default(),
            ended: Default::default(),
            offheap_validated: OffheapValidated::default(),
            audit_store: None,
            raft_entry: None,
            fenced: false,
            held: false,
            fence_permits: Arc::default(),
            activation_noted: false,
            projection_ledger: None,
            job_lock_expirations: 0,
            #[cfg(test)]
            resident_child_scans: 0,
            spill_check_skip: 0,
            spill_scans: 0,
            spill_shed_checks: 0,
            spill_allowance: 0,
            spill_charge: 0,
            spill_last_resident: 0,
            spill_shed_resume: None,
            spill_last_shed: 0,
            legacy_lenient_completion: false,
            enforcement_policy_fence_inline: false,
            divergence_recovery: false,
        };
        // #1608: re-park any still-open superseded orphan report the surviving
        // tail proves pending (a crash between the supersede and its
        // re-stamped retry must not lose the loss).
        let mut journal = journal;
        journal.rebuild_orphan_backlog();
        Ok((journal, recovery))
    }

    /// Builds a partition journal that persists through a [`SharedWriter`] (one
    /// fsync stream shared across every partition) instead of a private
    /// file+thread. `events` are *this* partition's events, already split out of
    /// the shared log by the caller (which reads the single log once and routes
    /// each event to `partition_of(key)`); they reconstruct the engine exactly as
    /// [`Journal::open_partition`] would. The journal owns a cloned sender into
    /// the shared writer, so the writer thread stays alive as long as it does.
    ///
    /// Fails closed (`InvalidData`) when the events' recorded chain digests do
    /// not re-derive (#1664) — see [`Journal::replay_verified`].
    pub fn from_events_shared(
        partition_id: u64,
        events: Vec<Event>,
        shared: &SharedWriter,
    ) -> io::Result<Self> {
        let fresh = events.is_empty();
        let engine = if fresh {
            Engine::with_partition(partition_id)
        } else {
            Self::replay_verified(partition_id, events)?
        };
        let mut journal = Self {
            engine: with_local_fanout_semantics(engine),
            partition_id,
            writer: Some(shared.sender()),
            writer_thread: None,
            durable: true,
            seg: shared.seg.clone(),
            exporter: None,
            shared_exporter: shared.exporter.clone(),
            export_position: None,
            fresh,
            spill: None,
            cold: None,
            fanout_signal_window: None,
            varstore: None,
            quarantined: Mutex::default(),
            offheap_read_failures: AtomicU64::new(0),
            stranded_sweep_at: None,
            stranded_cold_cursor: None,
            snapshot_blockers: SnapshotBlockers::default(),
            replicated_apply: false,
            disk_pressure: crate::disk_pressure::global(),
            orphans: OrphanReporting::default(),
            ended: Default::default(),
            offheap_validated: OffheapValidated::default(),
            audit_store: None,
            raft_entry: None,
            fenced: false,
            held: false,
            fence_permits: Arc::default(),
            activation_noted: false,
            projection_ledger: None,
            job_lock_expirations: 0,
            #[cfg(test)]
            resident_child_scans: 0,
            spill_check_skip: 0,
            spill_scans: 0,
            spill_shed_checks: 0,
            spill_allowance: 0,
            spill_charge: 0,
            spill_last_resident: 0,
            spill_shed_resume: None,
            spill_last_shed: 0,
            legacy_lenient_completion: false,
            enforcement_policy_fence_inline: false,
            divergence_recovery: false,
        };
        // #1608: re-park any still-open superseded orphan report the durable
        // history proves pending.
        journal.rebuild_orphan_backlog();
        Ok(journal)
    }

    /// Builds a partition journal that persists through a segmented
    /// [`SharedWriter`] from an already-reconstructed `engine` (the bounded-disk
    /// multi-partition recovery path). Unlike [`Journal::from_events_shared`],
    /// which replays this partition's full event history, the engine here was
    /// rebuilt from a combined snapshot + surviving-tail replay by
    /// [`crate::seglog::recover_multi`]. Inherits the writer's segmented seal
    /// state and exporter cell so snapshots/compaction and read-model forwarding
    /// work for this partition.
    ///
    /// The orphan backlog is rebuilt from the recovered engine's replicated
    /// pending-supersede set (#1608), which the snapshot carries too.
    pub fn from_engine_shared(
        partition_id: u64,
        engine: Engine,
        fresh: bool,
        shared: &SharedWriter,
    ) -> Self {
        let mut journal = Self {
            engine: with_local_fanout_semantics(engine),
            partition_id,
            writer: Some(shared.sender()),
            writer_thread: None,
            durable: true,
            seg: shared.seg.clone(),
            exporter: None,
            shared_exporter: shared.exporter.clone(),
            export_position: None,
            fresh,
            spill: None,
            cold: None,
            fanout_signal_window: None,
            varstore: None,
            quarantined: Mutex::default(),
            offheap_read_failures: AtomicU64::new(0),
            stranded_sweep_at: None,
            stranded_cold_cursor: None,
            snapshot_blockers: SnapshotBlockers::default(),
            replicated_apply: false,
            disk_pressure: crate::disk_pressure::global(),
            orphans: OrphanReporting::default(),
            ended: Default::default(),
            offheap_validated: OffheapValidated::default(),
            audit_store: None,
            raft_entry: None,
            fenced: false,
            held: false,
            fence_permits: Arc::default(),
            activation_noted: false,
            projection_ledger: None,
            job_lock_expirations: 0,
            #[cfg(test)]
            resident_child_scans: 0,
            spill_check_skip: 0,
            spill_scans: 0,
            spill_shed_checks: 0,
            spill_allowance: 0,
            spill_charge: 0,
            spill_last_resident: 0,
            spill_shed_resume: None,
            spill_last_shed: 0,
            legacy_lenient_completion: false,
            enforcement_policy_fence_inline: false,
            divergence_recovery: false,
        };
        // #1608: re-park any still-open superseded orphan report the surviving
        // tail proves pending.
        journal.rebuild_orphan_backlog();
        journal
    }

    /// Installs an already-minted deployment (the [`Event`]s from a `Deploy`
    /// command processed on another partition) into this partition's engine without minting new keys, so every partition shares the identical
    /// process definition under the identical key. Not journaled here: a
    /// multi-partition host re-derives the replication on restart from the
    /// deployment partition's log (which is the single durable record of the
    /// deployment). See [`Engine::install_deployment`].
    ///
    /// Refused on a fenced journal (#2447): the partition is out of service.
    pub fn install_deployment(&mut self, events: &[Event]) -> Result<(), EngineError> {
        self.install_deployment_receipt(events).map(|_| ())
    }

    /// [`install_deployment`](Self::install_deployment), returning the
    /// engine's [`InstallReceipt`] (#3053) so a peer can report an identity
    /// sync that merged incompletely instead of acknowledging it.
    pub fn install_deployment_receipt(
        &mut self,
        events: &[Event],
    ) -> Result<InstallReceipt, EngineError> {
        self.admit_write()?;
        Ok(self.engine.install_deployment_receipt(events))
    }

    /// Installs a deployment seed onto a freshly rebuilt engine, keeping every
    /// historical version and never regressing the latest-by-id index
    /// (version-guarded). Used by the Raft rebuild path (#1473) to reseed the
    /// canonical deployments onto an engine reconstructed from durable state —
    /// definitions journaled under a different partition are not in `p`'s own
    /// replay, so without this the rebuilt partition's creates fail with
    /// `ProcessNotFound`. See [`Engine::install_deployment_if_newer`].
    ///
    /// Refused on a fenced journal (#2447): the partition is out of service.
    pub fn install_deployment_if_newer(&mut self, events: &[Event]) -> Result<(), EngineError> {
        self.admit_write()?;
        self.engine.install_deployment_if_newer(events);
        Ok(())
    }

    /// The authoritative lean-snapshot variable store wired onto this journal,
    /// if any (#1463). The Raft rebuild's durable recovery reads it so a lean
    /// (control-only) combined snapshot's variables are installed before the
    /// surviving tail replays (#1473).
    pub fn varstore(&self) -> Option<Arc<VarStore>> {
        self.varstore.clone()
    }

    /// Durably installs a deployment replicated from another node: registers the
    /// definition(s) (no key minting, no start subscriptions — `ProcessDeployed`
    /// events only) **and** journals them so they survive this node's
    /// independent restart. Unlike [`install_deployment`](Self::install_deployment)
    /// (in-memory only, re-derived on restart from the local deployment
    /// partition's log), a clustered peer owns no deployment partition, so it must
    /// record its own durable copy. The journaled `ProcessDeployed` events carry
    /// the deployment partition's keys; the restart demux replays every
    /// `ProcessDeployed` into every owned partition (definitions are partition-
    /// agnostic), so a single durable copy reconstructs the definition on all of
    /// this node's partitions. Returns a [`Commit`] the caller awaits before
    /// acknowledging the install.
    ///
    /// A fenced journal refuses the install BEFORE touching the engine, and a
    /// write that fences it fails the install (#2447 review): either way the
    /// caller must not acknowledge it.
    pub fn install_deployment_durable(&mut self, events: &[Event]) -> Result<Commit, EngineError> {
        self.install_deployment_durable_ref(events, None)
    }

    /// [`install_deployment_durable`](Self::install_deployment_durable) for a
    /// deployment broadcast carrying the deploying request's
    /// `operationReference` (#1556 step 4, #1600): the durable copies of the
    /// deployment records are journaled as record envelopes stamped with it.
    pub fn install_deployment_durable_ref(
        &mut self,
        events: &[Event],
        operation_reference: Option<i64>,
    ) -> Result<Commit, EngineError> {
        self.install_deployment_durable_receipt(events, operation_reference)
            .map(|(commit, _)| commit)
    }

    /// [`install_deployment_durable_ref`](Self::install_deployment_durable_ref),
    /// also returning the engine's [`InstallReceipt`] (#3053). The events are
    /// journaled either way: replaying an incomplete merge is the same
    /// idempotent merge, so recovery never fails on it.
    pub fn install_deployment_durable_receipt(
        &mut self,
        events: &[Event],
        operation_reference: Option<i64>,
    ) -> Result<(Commit, InstallReceipt), EngineError> {
        self.admit_write()?;
        let receipt = self.engine.install_deployment_receipt(events);
        let deployed: Vec<Event> = events
            .iter()
            .filter(|e| e.is_deployment())
            .cloned()
            .collect();
        let commit = self.persist_with(&Arc::new(deployed), operation_reference)?;
        Ok((commit, receipt))
    }

    /// Wires the disk-backed variable spill. `budget` is the maximum number of
    /// resident instances allowed to hold their variables in hot RAM; once the
    /// active backlog exceeds it, each command that grows the backlog sheds the
    /// oldest instances' variables to `store` (rehydrated on job activation). Set
    /// before serving. A `budget` of 0 spills aggressively (keeps nothing extra
    /// resident); leaving the spill unset keeps the original all-resident
    /// behaviour.
    pub fn set_spill(&mut self, store: Arc<VarSpillStore>, budget: usize) {
        self.spill = Some(VarSpill {
            store,
            trigger: VarSpillTrigger::Budget(budget),
        });
    }

    /// Wires the authoritative durable variable store (lean-snapshot mode) and
    /// enables engine dirty-variable tracking so the periodic checkpoint can write
    /// just the delta. Under lean mode the snapshot carries only control state;
    /// variable spill write-through, job-activation rehydration and terminal
    /// forget all target this store instead of the destructive spill cache. Set
    /// before serving.
    /// Marks this journal as applied under replicated (Raft) state-machine
    /// application (#1384): command-path off-heap-orphan quarantines never raise
    /// the durable incident inline (that would mint a replica-local key +
    /// wall-clock timestamp and diverge replicas whose spill state differs).
    /// With an [`orphan_sink`](Self::set_orphan_sink) wired (#1447) the orphan is
    /// handed to the Raft leader for a replicated re-propose instead; without
    /// one it is observed (log + metric) only.
    pub fn set_replicated_apply(&mut self, replicated: bool) {
        self.replicated_apply = replicated;
        // A replicated journal arms its capability envelopes only inside a
        // Raft entry (#2054, #2047 review): drop any engine default.
        self.disarm_capability_envelopes();
    }

    /// Whether this journal is marked as applied under replicated (Raft)
    /// state-machine application (see [`set_replicated_apply`](Self::set_replicated_apply)).
    pub fn replicated_apply(&self) -> bool {
        self.replicated_apply
    }

    /// Wires the read-model shard that records the `FAIL` audit entries of
    /// this partition's rejected commands (#2705).
    pub fn set_audit_store(&mut self, store: Arc<nanobpmn_read_model::ReadStore>) {
        self.audit_store = Some(store);
    }

    /// Wires the engine-actor → Raft-leader propose channel (#1447). Called by
    /// the replication layer when this journal drives a Raft state machine.
    pub fn set_orphan_sink(&mut self, sink: Arc<dyn OrphanSink>) {
        self.orphans.sink = Some(sink);
        self.orphans.in_flight.clear();
        self.drain_orphan_backlog();
    }

    /// The shared inbox an off-thread snapshot writer records definitive
    /// absences into (#1447, see [`OrphanInbox`]).
    pub fn orphan_inbox(&self) -> OrphanInbox {
        self.orphans.inbox.clone()
    }

    /// Publishes this replica's current leadership of its Raft partition
    /// (#1447). Any change forgets the in-flight set (a former leader's
    /// proposals may never land; a new leader owns no proposals yet), and a
    /// promotion drains the backlog immediately.
    pub fn set_orphan_leadership(&mut self, leader: bool) {
        if self.orphans.leader != leader {
            self.orphans.in_flight.clear();
        }
        let promoted = leader && !self.orphans.leader;
        self.orphans.leader = leader;
        if promoted {
            // #1608: a follower applied supersedes into replicated state
            // without parking a local report; rebuild on promotion so the
            // pending loss is re-proposed (this also drains).
            self.rebuild_orphan_backlog();
        } else if leader {
            self.drain_orphan_backlog();
        }
    }

    /// Absorbs the [`OrphanInbox`] into the backlog, then (leader + sink only)
    /// hands every backlog key not already in flight to the sink, in key
    /// order. Keys stay in the backlog until their stamped command applies.
    /// Returns the number of keys newly enqueued.
    pub fn drain_orphan_backlog(&mut self) -> usize {
        for (key, kind) in self.orphans.inbox.take() {
            // Off-thread (streaming-snapshot) discoveries are revalidated against
            // CURRENT routing before parking (#1574 review): the capture may have
            // referenced a spill/cold row that a later command rehydrated and
            // deleted before the writer read it, so the writer's miss can be
            // stale. In-apply detections (restore / fold) run on the actor and
            // are already current, so they park directly.
            self.park_orphan_revalidated(key, kind, "off-thread snapshot");
        }
        // A key whose incident already landed here needs no proposal.
        let resolved: Vec<Key> = self
            .orphans
            .backlog
            .keys()
            .copied()
            .filter(|k| self.engine.has_active_variables_lost(*k))
            .collect();
        for key in resolved {
            self.orphans.backlog.remove(&key);
            self.orphans.in_flight.remove(&key);
        }
        self.retain_pending_cold_losses();
        if !self.orphans.leader {
            return 0;
        }
        let Some(sink) = self.orphans.sink.clone() else {
            return 0;
        };
        let mut enqueued = 0;
        let pending: Vec<(Key, OrphanKind)> = self
            .orphans
            .backlog
            .iter()
            .filter(|(k, _)| !self.orphans.in_flight.contains(k))
            .map(|(k, v)| (*k, *v))
            .collect();
        for (key, kind) in pending {
            if !sink.enqueue_orphan(key, kind) {
                break; // channel closed: everything stays parked
            }
            self.orphans.in_flight.insert(key);
            enqueued += 1;
        }
        enqueued
    }

    /// The replication layer's proposal for `key` failed (leadership lost,
    /// batcher teardown, rejected): it stays in the backlog and is re-enqueued
    /// by the next drain (#1447).
    pub fn orphan_proposal_failed(&mut self, key: Key) {
        self.orphans.in_flight.remove(&key);
    }

    /// The leader resolved that `key` needs no proposal (already incidented or
    /// terminal in its state, [`Engine::orphan_incident_stamp`] → `None`): the
    /// report is settled (#1447).
    pub fn orphan_proposal_settled(&mut self, key: Key) {
        self.orphans.in_flight.remove(&key);
        self.orphans.backlog.remove(&key);
        self.orphans.cold_losses.remove(&key);
    }

    /// Drops tracked cold losses (#2380) whose report has left the backlog,
    /// keeping `cold_losses` a subset of the pending reports.
    fn retain_pending_cold_losses(&mut self) {
        let backlog = &self.orphans.backlog;
        self.orphans
            .cold_losses
            .retain(|key, _| backlog.contains_key(key));
    }

    /// The first cold instance of definition `resource_key` (or, when it is
    /// a legacy instance, of `process_id`) whose loss is pending replicated
    /// resolution (#2380): a live witness that blocks its deletion.
    fn pending_cold_loss_witness(
        &self,
        resource_key: Key,
        process_id: Option<&str>,
    ) -> Option<Key> {
        self.orphans
            .cold_losses
            .iter()
            .find(|(_, (definition, legacy))| {
                *definition == resource_key
                    || (*definition == 0 && legacy.is_some() && legacy.as_deref() == process_id)
            })
            .map(|(key, _)| *key)
    }

    /// A stamped quarantine for `key` applied SUPERSEDED (#1587 review): its
    /// episode id no longer matched the allocator's position, so the loss is
    /// still outstanding. Take the report out of `in_flight` (it stays in the
    /// backlog) so it is re-stamped at the allocator's now-current position
    /// and re-proposed by the next (gated) drain — never silently cleared
    /// without raising `VariablesLost`.
    pub fn orphan_stamp_superseded(&mut self, key: Key) {
        self.orphans.in_flight.remove(&key);
    }

    /// Orphan keys reported but whose stamped quarantine has not applied here
    /// yet, in key order (#1447).
    pub fn orphan_backlog(&self) -> Vec<Key> {
        self.orphans.backlog.keys().copied().collect()
    }

    /// Discards every pending orphan report — backlog, in-flight set, and the
    /// off-thread inbox — on ENGINE ADOPTION (snapshot install or durable
    /// rebuild, #1574 review). Every report was detected against the
    /// superseded engine's off-heap routing; the adopted engine is
    /// self-contained, so a stale report proposed after promotion would stamp a
    /// false `VariablesLost` incident on a healthy instance. A proposal already
    /// queued in the sink is dropped too: [`orphan_pending_stamp`](Self::orphan_pending_stamp)
    /// stamps only keys still in the backlog. A genuine loss in the adopted
    /// state is re-detected afresh by its next restore/fold.
    ///
    /// This discards only REPLICA-LOCAL detections. Reports whose supersede
    /// was journaled ([`Event::OrphanStampSuperseded`]) are DURABLE pending
    /// state (#1608): the caller must follow with
    /// [`rebuild_orphan_backlog`](Self::rebuild_orphan_backlog) so a
    /// crash/failover between a supersede and its re-stamped retry cannot
    /// silently lose the loss.
    fn discard_orphan_reports(&mut self) {
        self.orphans.backlog.clear();
        self.orphans.in_flight.clear();
        self.orphans.cold_losses.clear();
        let _ = self.orphans.inbox.take();
    }

    /// Rebuilds the pending orphan-report backlog from REPLICATED engine
    /// state (#1608) — the durability half of the #1587 supersede mechanism.
    ///
    /// A stamped `QuarantineOffheapOrphan` that applies SUPERSEDED journals
    /// [`Event::OrphanStampSuperseded`], which records the report in
    /// `State::pending_orphan_supersedes` until a `VariablesLostQuarantined`
    /// or the instance's terminal event settles it. The report itself lives in
    /// the in-memory backlog, so a crash or leader failover in that window
    /// would lose it — and a dormant lost instance is never re-detected
    /// (re-detection only fires on access). Because the pending set is engine
    /// state, it survives snapshots, compaction and Raft snapshot adoption
    /// (a tail scan would miss a supersede compacted into a snapshot) and is
    /// per-partition by construction (no shared-segment demux needed). The
    /// parked report is re-stamped against CURRENT engine state at propose
    /// time (`orphan_pending_stamp`), which resolves the truth — an already
    /// rehydrated or already-incidented key stamps `None` and settles without
    /// proposing.
    ///
    /// Call this after the engine is rebuilt (boot replay, snapshot+tail
    /// recovery) and after an engine adoption (snapshot install / durable
    /// rebuild).
    pub fn rebuild_orphan_backlog(&mut self) {
        let open: Vec<(Key, OrphanKind)> = self
            .engine
            .state()
            .pending_orphan_supersedes
            .iter()
            .map(|(k, kind)| (*k, *kind))
            .collect();
        for (key, kind) in open {
            // Revalidate against the RECOVERED routing and stores (#1608
            // review): a healthy snapshot can still carry a pending supersede
            // whose payload has since been restored, and re-parking it would
            // let adoption/promotion raise a false `VariablesLost`. Only a
            // DEFINITIVELY present payload settles the report; an unreadable
            // row (`Err`, possibly transient) keeps the confirmed loss parked.
            if self.orphan_payload_present(key, kind) {
                tracing::info!(
                    instance_key = key,
                    ?kind,
                    "recovery rebuild (#1608): pending orphan report's payload is \
                     present; settling any parked report for an intact instance"
                );
                // A report parked by an EARLIER rebuild (e.g. the constructor's,
                // which runs before the spill/var stores are wired, so the
                // payload then read as absent) must be settled here too, or the
                // drain below would still propose a false `VariablesLost`
                // (#1608 review).
                self.settle_orphan_report(key);
                continue;
            }
            // `park_orphan` dedups and skips a key whose `VariablesLost`
            // incident is already active (e.g. raised by a cold-orphan
            // quarantine the set cannot attribute to this report).
            self.park_orphan(key, kind, "recovery rebuild (#1608)");
        }
        self.drain_orphan_backlog();
    }

    /// The leader's stamp for a queued orphan proposal (#1447): `None` when the
    /// report is no longer pending here (settled, or discarded on engine
    /// adoption — the queued item is stale and must not be proposed);
    /// `Some(stamp)` otherwise, where `stamp` is
    /// [`Engine::orphan_incident_stamp`] (`None` = nothing to propose).
    pub fn orphan_pending_stamp(
        &self,
        key: Key,
        kind: OrphanKind,
    ) -> Option<Option<nanobpmn_engine_core::OrphanIncidentStamp>> {
        self.orphans
            .backlog
            .contains_key(&key)
            .then(|| self.engine.orphan_incident_stamp(key, kind))
    }

    /// Adds a report to the backlog (deduped; counted once per new report).
    fn park_orphan(&mut self, key: Key, kind: OrphanKind, context: &str) {
        if self.engine.has_active_variables_lost(key) {
            return;
        }
        if self.orphans.backlog.insert(key, kind).is_none() {
            crate::metrics::record_offheap_orphan_unreported();
            tracing::error!(
                instance_key = key,
                ?kind,
                leader = self.orphans.leader,
                backlog = self.orphans.backlog.len(),
                "{context}: off-heap orphan detected during replicated apply; \
                 VariablesLost incident deferred to a leader-proposed stamped \
                 QuarantineOffheapOrphan (#1447)"
            );
        }
    }

    /// Whether the payload an orphan report names DEFINITIVELY reads back
    /// under current routing (the spill / var-store row for a resident
    /// report, the cold row for a cold one). Only a successful read counts:
    /// a cleared spill flag or missing index entry is not evidence (the loss
    /// path itself clears them), and an unreadable row (`Err`) is not present.
    fn orphan_payload_present(&self, key: Key, kind: OrphanKind) -> bool {
        match kind {
            OrphanKind::Resident => matches!(self.peek_spilled_variables(key), Ok(Some(_))),
            OrphanKind::Cold => matches!(self.peek_cold_instance(key), Ok(Some(_))),
        }
    }

    /// [`park_orphan`](Self::park_orphan) for an OFF-THREAD (streaming-snapshot)
    /// discovery, which can be stale (#1574 review): the capture referenced a
    /// spill/cold row that a later command rehydrated and deleted before the
    /// writer read it, so the writer's miss may describe a legitimately-gone row
    /// rather than a lost payload. The report is revalidated against CURRENT
    /// routing and parked only when the row is still DEFINITIVELY absent
    /// (`Ok(None)`); a now-readable payload (`Ok(Some)`), a spill flag that has
    /// since cleared, or a merely UNREADABLE row (`Err` — possibly transient,
    /// fail closed) drops the report instead of quarantining an intact instance.
    fn park_orphan_revalidated(&mut self, key: Key, kind: OrphanKind, context: &str) {
        let still_absent = match kind {
            // A resident report is stale once the instance is no longer spilled
            // (a later command rehydrated it) — there is no outstanding loss.
            OrphanKind::Resident if !self.engine.is_variables_spilled(key) => false,
            OrphanKind::Resident => matches!(self.peek_spilled_variables(key), Ok(None)),
            // A cold report is stale once the key has left the cold index (a
            // successful rehydrate_cold removed it AND its row): the miss then
            // describes a legitimately-consumed row, not a lost payload (#1574).
            OrphanKind::Cold
                if !self
                    .cold
                    .as_ref()
                    .is_some_and(|cold| cold.index.contains(key)) =>
            {
                false
            }
            OrphanKind::Cold => matches!(self.peek_cold_instance(key), Ok(None)),
        };
        if !still_absent {
            tracing::info!(
                instance_key = key,
                ?kind,
                "{context}: off-heap orphan report is stale (payload since rehydrated \
                 or only transiently unreadable); not quarantining an intact instance"
            );
            return;
        }
        self.park_orphan(key, kind, context);
    }

    /// Routes an orphan detected under replicated apply to the leader-propose
    /// channel (#1447): parked in the backlog, then drained (a no-op on a
    /// follower or with no sink wired). The apply itself stays deterministic —
    /// no key is minted and no event emitted here.
    fn report_orphan_for_replication(&mut self, key: Key, kind: OrphanKind, context: &str) {
        self.park_orphan(key, kind, context);
        self.drain_orphan_backlog();
    }

    /// Settles the replica-local orphan report once a STAMPED
    /// `QuarantineOffheapOrphan` for `key` applies (#1447). Proposal bookkeeping
    /// only: it touches no engine state and no off-heap row. The
    /// payload-carrying repair (variable install, spill/cold row forget) was
    /// dropped (#1574) because it was not replica-deterministic; deterministic
    /// apply-time repair is the #1447 follow-up.
    fn settle_orphan_report(&mut self, key: Key) {
        self.orphans.backlog.remove(&key);
        self.orphans.cold_losses.remove(&key);
        self.orphans.in_flight.remove(&key);
        self.orphans.inbox.forget(key);
    }

    pub fn set_varstore(&mut self, store: Arc<VarStore>) {
        self.engine.set_track_dirty_vars(true);
        // Seed the dirty set with every currently-resident instance so the FIRST
        // lean checkpoint writes the full current variable state into the store.
        // This migrates a deployment booting from a pre-existing full snapshot
        // (var store empty) and is a harmless idempotent re-write on a normal
        // lean restart (recovery already installed the same maps).
        self.engine.mark_all_dirty();
        self.varstore = Some(store);
    }

    /// Whether lean-snapshot mode (authoritative durable var store) is wired.
    pub fn has_varstore(&self) -> bool {
        self.varstore.is_some()
    }

    /// Wires *adaptive* variable spill onto `store`. The oldest active-backlog
    /// variables are shed strictly on **measured memory** (see
    /// [`VarSpillTrigger::Adaptive`]):
    ///
    /// - below `high_water` with free RAM: never spill — full throughput;
    /// - resident `>= high_water`: reclaim to `low_water` — the OOM guard;
    /// - live system available memory below `reserve`: reclaim to `floor` (free
    ///   RAM contended — reclaim harder).
    ///
    /// The memory check runs on the periodic sweep
    /// ([`maybe_var_spill_pressure`](Journal::maybe_var_spill_pressure));
    /// `hard_cap` is a per-command instance-count backstop for a runaway between
    /// sweeps (0 disables it); `reserve == 0` disables the available-memory guard.
    /// Set before serving.
    pub fn set_var_spill_adaptive(
        &mut self,
        store: Arc<VarSpillStore>,
        floor: u64,
        high_water: u64,
        low_water: u64,
        reserve: u64,
        hard_cap: usize,
    ) {
        self.spill = Some(VarSpill {
            store,
            trigger: VarSpillTrigger::Adaptive {
                floor,
                high_water,
                low_water,
                reserve,
                hard_cap,
            },
        });
    }

    /// Wires cold spill onto the same disk-backed `store`. Once the engine's
    /// resident memory crosses `high_water` bytes, the periodic sweep
    /// ([`maybe_cold_spill`](Journal::maybe_cold_spill)) evicts whole dormant
    /// instances to the store — oldest first — until resident memory falls back
    /// under `low_water`, keeping only a slim routing index resident. A cold
    /// instance is rehydrated on demand the moment an event targets it. Set
    /// before serving; leaving it unset keeps every instance resident.
    pub fn set_cold_spill(&mut self, store: Arc<VarSpillStore>, high_water: u64, low_water: u64) {
        self.cold = Some(ColdSpill {
            store,
            index: ColdIndex::default(),
            high_water,
            low_water,
            shedding: false,
        });
    }

    /// How many instances are currently cold (off-heap). Zero when cold spill is
    /// unset or nothing is parked. Exposed for observability/tests.
    pub fn cold_count(&self) -> usize {
        self.cold.as_ref().map(|c| c.index.len()).unwrap_or(0)
    }

    /// The state of every instance this journal holds, resident or cold
    /// (#4560). Which instances are cold depends on this process's own memory
    /// pressure, so only the union is comparable between replicas.
    pub fn held_instance_states(&self) -> impl Iterator<Item = ProcessInstanceState> + '_ {
        let cold = self.cold.iter().flat_map(|c| c.index.instance_states());
        self.state().instances.values().map(|i| i.state).chain(cold)
    }

    /// The state of every job this journal holds, including the jobs of cold
    /// instances (#4560).
    pub fn held_job_states(&self) -> impl Iterator<Item = JobState> + '_ {
        let cold = self.cold.iter().flat_map(|c| c.index.job_states());
        self.state().jobs.values().map(|j| j.state).chain(cold)
    }

    /// Every instance key this journal still holds, in ANY state (hot, incl.
    /// resident terminal shells awaiting exporter eviction, plus cold). The
    /// remote in-flight reconcile (#2634) keeps a retired key's terminal
    /// report pending exactly while its instance is still in this set.
    pub fn collect_resident_instance_keys(&self, out: &mut std::collections::BTreeSet<Key>) {
        out.extend(self.state().instances.values().map(|inst| inst.key));
        if let Some(cold) = self.cold.as_ref() {
            out.extend(cold.index.keys());
        }
    }

    /// Collects every live (non-terminal) instance key the engine holds for this
    /// partition — hot resident instances plus cold-spilled ones — into `out`.
    /// This is the authoritative set reconciliation compares the read model's
    /// `Active` rows against: any read row whose key is absent here corresponds to
    /// an instance the engine has already driven to a terminal state, so its read
    /// row is an orphan (its terminal event was never projected).
    ///
    /// The hot side is filtered to **non-terminal** instances: `Active`,
    /// `Suspended` and `Terminating` all retain their full runtime state (a
    /// suspended instance resumes exactly; a terminating one is still draining
    /// its `canceling` task listeners) and either can still carry
    /// `variables_spilled`, so both the read-model reconciler and the
    /// post-recovery off-heap GC ([#1338], reworked after #1467 excluded the
    /// two non-`Active` nonterminal states and reaped their still-referenced
    /// spill rows) must treat them as live. The engine normally evicts a
    /// terminal instance the moment it is reached, but a leader keeps terminal
    /// shells resident until its exporter drives eviction, and a node that
    /// reclaimed a partition can retain a large backlog of resident terminal
    /// shells whose completions it applied via raft catch-up (never
    /// exporter-evicted). Counting those resident-but-terminal shells as "live"
    /// would defeat reconciliation: an orphaned `Active` read row whose engine
    /// instance is resident-`Completed` would be treated as still live and never
    /// retired, pinning the active-backlog gauge forever (the post-bounce "stuck
    /// active instances" symptom). The cold side needs no filter — a terminal
    /// instance is `forget`-ten from the store on eviction, never spilled, so
    /// `cold.index` only ever holds dormant (non-terminal) instances.
    pub fn collect_live_instance_keys(&self, out: &mut std::collections::BTreeSet<Key>) {
        out.extend(
            self.state()
                .instances
                .values()
                .filter(|inst| live_instance_state(inst.state))
                .map(|inst| inst.key),
        );
        if let Some(cold) = self.cold.as_ref() {
            out.extend(cold.index.keys());
        }
    }

    /// The spill-reference set for the post-recovery GC ([#1338]): every
    /// non-terminal instance whose `variables_spilled` flag is still set. A
    /// legacy (pre-self-contained-snapshot) snapshot records a spilled instance
    /// as an empty placeholder, so after log compaction the spill row is the
    /// ONLY surviving copy of that instance's variables; the flag is what keeps
    /// it referenced. The filter spans every nonterminal state — `Active`,
    /// `Suspended` and `Terminating` alike can retain the flag (suspending or
    /// cancel-listener-deferring never rehydrates the payload) — matching
    /// [`collect_live_instance_keys`](Self::collect_live_instance_keys).
    pub fn gc_spill_reference_keys(&self) -> std::collections::BTreeSet<Key> {
        self.state()
            .instances
            .values()
            .filter(|inst| {
                inst.variables_spilled
                    && matches!(
                        inst.state,
                        nanobpmn_engine_core::ProcessInstanceState::Active
                            | nanobpmn_engine_core::ProcessInstanceState::Suspended
                            | nanobpmn_engine_core::ProcessInstanceState::Terminating
                    )
            })
            .map(|inst| inst.key)
            .collect()
    }

    /// Post-recovery garbage collection of orphaned cold/spill rows ([#1338])
    /// scoped to THIS partition's recovered engine. The node-level entry point
    /// is the server's post-bootstrap sweep, which drives
    /// [`gc_offheap_orphans_locked`](Self::gc_offheap_orphans_locked) once per
    /// hosted partition through its engine actor; this unfenced per-journal
    /// variant exists for tests that already hold the journal exclusively.
    /// Returns the number of orphaned rows reaped.
    pub fn gc_offheap_orphans(&self) -> u64 {
        let mut live = std::collections::BTreeSet::new();
        self.collect_live_instance_keys(&mut live);
        let spill_referenced = self.gc_spill_reference_keys();
        self.gc_offheap_orphans_with(&live, &spill_referenced)
    }

    /// Post-recovery garbage collection of orphaned cold/spill rows ([#1338])
    /// scoped to THIS partition's recovered engine, fenced against concurrent
    /// writes. The node-level entry point is the server's post-bootstrap sweep,
    /// which drives this once per hosted partition through the engine actor
    /// (`DeepthiHandle::with`): the closure holds the partition's single-writer
    /// thread for the whole sweep, so no create/complete/replicated apply can
    /// mint or spill a key between the live-set capture and the deletes — a
    /// detached sweep over fixed sets could reap an instance created after the
    /// capture (its spill row written, its key absent from the sets), leaving a
    /// spilled flag pointing at a missing row (the #1479 review finding). The
    /// store's paged commits release the connection lock between pages, so
    /// OTHER partitions' live traffic is not starved while this one sweeps.
    ///
    /// Runs AFTER recovery completes for this partition (under Raft: after
    /// `bootstrap_member` restored its durable snapshot — the server skips the
    /// sweep entirely when any hosted partition failed to recover), so the
    /// engine state is authoritative for liveness. Returns the number of
    /// orphaned rows reaped.
    pub fn gc_offheap_orphans_locked(&mut self) -> u64 {
        // Durability barrier (#1479 review): the actor fence orders the sweep
        // after every earlier command, but not after their journal WRITES. A
        // cancel applied in memory whose events are still queued on the writer
        // would drop the key from `live`, and a crash before that write lands
        // would restore the instance with its only spill row reaped. Block (we
        // are on the engine's dedicated OS thread, never an async runtime)
        // until every already-enqueued write is fsynced before capturing the
        // protection sets; the fence is still held, so nothing new enqueues.
        self.barrier().blocking_wait();
        let mut live = std::collections::BTreeSet::new();
        self.collect_live_instance_keys(&mut live);
        let spill_referenced = self.gc_spill_reference_keys();
        self.gc_offheap_orphans_with(&live, &spill_referenced)
    }

    /// The store-diffing core of the post-recovery GC ([#1338], reworked after
    /// the reverted #1467), split out so the fenced entry point
    /// ([`gc_offheap_orphans_locked`](Self::gc_offheap_orphans_locked)) and
    /// tests can drive it with an explicit live set. The sweep reaps only rows
    /// THIS partition minted (`gc_orphans` bounds the delete to
    /// `self.partition_id()`), so a partition's fenced pass can never delete a
    /// row its own single-writer fence does not cover — cross-partition rows
    /// are reaped when their own partition sweeps (the #1479 fence-vs-union
    /// finding: a per-partition sweep over the shared store with a
    /// store-wide delete would reap the other partitions' live rows, the #1467
    /// data-loss defect).
    ///
    /// **Durability/ordering contract.** `live` must be the authoritative
    /// live-instance set (every nonterminal instance — `Active`, `Suspended`,
    /// `Terminating` — hot or cold) and `spill_referenced` the set of live
    /// instances whose `variables_spilled` flag is still set, both taken AFTER
    /// recovery completes for every partition the store serves (under Raft:
    /// after bootstrap has hosted every replica and restored its durable
    /// snapshot, so a live instance restored later is never missed). At that
    /// point no command is mid-flight for a key the sweep would delete:
    ///
    /// - a **cold** row is reachable only through the routing index of a live
    ///   instance; a row whose key is absent from `live` is dead (its terminal
    ///   eviction `forget` was lost to a crash, or its routing index was never
    ///   persisted by a pre-self-contained-snapshot engine) and is reaped;
    /// - a **spill** row is reachable while its instance is live AND still
    ///   carries the `variables_spilled` flag (a legacy snapshot can leave that
    ///   flag pointing at the row — the only surviving copy of its variables);
    ///   a row whose instance is terminal/evicted is dead and is reaped. The
    ///   sweep conservatively retains every `live` key's spill row too (see
    ///   [`VarSpillStore::gc_orphans`]); it is not the mechanism that reclaims
    ///   live-but-no-longer-spilled rows.
    ///
    /// A SQLite failure is latched into the store's `forget_faults` (never
    /// silent) and surfaced in the log; already-committed pages stay deleted
    /// and the next boot retries the remainder.
    pub fn gc_offheap_orphans_with(
        &self,
        live: &std::collections::BTreeSet<Key>,
        spill_referenced: &std::collections::BTreeSet<Key>,
    ) -> u64 {
        let store = match self.spill_store() {
            Some(store) => store,
            None => return 0,
        };
        match store.gc_orphans(live, spill_referenced, self.partition_id()) {
            Ok(collected) => {
                if collected > 0 {
                    tracing::info!(
                        collected,
                        live = live.len(),
                        spill_referenced = spill_referenced.len(),
                        "post-recovery GC: reaped orphaned cold/spill rows (crash between \
                         row write and terminal forget, or a pre-self-contained-snapshot row)"
                    );
                }
                collected
            }
            Err(err) => {
                // The store already latched the typed error into `forget_faults`;
                // surface it here too so the boot log names the GC failure. The
                // next boot retries the un-deleted remainder.
                tracing::error!(
                    error = %err,
                    "post-recovery GC of orphaned cold/spill rows failed (latched for retry)"
                );
                0
            }
        }
    }

    /// Whether `command` can drive a token onward and so cascade a
    /// completion or termination through the call-activity tree (#2104
    /// review). Fails open towards PREPARATION: every command not named
    /// here as non-advancing is treated as cascade-capable. Job settlements
    /// of a resident job that is no longer live (`Completed`/`Errored`/
    /// `Canceled`, or parked `Failed`) are answered by the engine before any
    /// token moves (idempotent replay success or a rejection), so they too
    /// need no tree.
    fn command_can_cascade(&self, command: &Command) -> bool {
        match command {
            Command::ActivateJobsByKey { .. }
            | Command::UpdateJobTimeout { .. }
            | Command::UpdateJobRetries { .. }
            | Command::UpdateJob { .. }
            | Command::AssignUserTask { .. }
            | Command::UnassignUserTask { .. }
            | Command::UpdateUserTask { .. }
            | Command::SuspendInstance { .. }
            | Command::DeleteProcessInstanceHistory { .. }
            | Command::DeleteResource { .. }
            | Command::BeginResourceDeletion { .. }
            | Command::ReleaseResourceDeletionFenceThrough { .. }
            | Command::AckResourceDeletionRelease { .. }
            | Command::FinalizeResourceDeletion { .. }
            | Command::CompleteDeferredHistoryCleanup { .. }
            | Command::FenceResourceDeletion { .. } => false,
            Command::CompleteJob { job_key, .. }
            | Command::FailJob { job_key, .. }
            | Command::ThrowJobError { job_key, .. } => {
                self.engine.state().jobs.get(job_key).is_none_or(|job| {
                    matches!(
                        job.state,
                        nanobpmn_engine_core::JobState::Created
                            | nanobpmn_engine_core::JobState::Activated
                    )
                })
            }
            _ => true,
        }
    }

    /// The RESIDENT instance a key-targeted, completion-capable command
    /// addresses (the cold routing index only names cold ones). Used to walk
    /// its ancestor chain before apply (#2104).
    ///
    /// Only a command that can still settle something is named (#2135): a
    /// retry against a job, user task or incident already in a terminal state
    /// resolves exactly as before — rejected or ignored by the engine — so it
    /// must not trigger a cold-tree read that could fail it or stall it.
    fn resident_command_instance(&self, command: &Command) -> Option<Key> {
        let state = self.engine.state();
        let addressed = match command {
            Command::CompleteJob { job_key, .. }
            | Command::FailJob { job_key, .. }
            | Command::ThrowJobError { job_key, .. } => state
                .jobs
                .get(job_key)
                .filter(|j| job_can_settle(&j.state))
                .map(|j| j.instance_key),
            Command::CompleteUserTask { user_task_key, .. } => state
                .user_tasks
                .get(user_task_key)
                .filter(|t| t.state == UserTaskState::Created)
                .map(|t| t.instance_key),
            Command::ResolveIncident { incident_key, .. } => state
                .incidents
                .get(incident_key)
                .filter(|i| i.state == IncidentState::Active)
                .map(|i| i.instance_key),
            Command::CancelInstance { instance_key, .. }
            | Command::ModifyInstance { instance_key, .. }
            | Command::ResumeInstance { instance_key }
            // A recreated message catch can consume a buffered message during
            // migration and complete the instance (#2104 review).
            | Command::MigrateInstance { instance_key, .. }
            | Command::CorrelateMessageSubscription { instance_key, .. } => Some(*instance_key),
            // A conditional catch can complete on a variable write: resolve
            // the owner exactly as the engine's `SetVariables` does.
            Command::SetVariables { scope_key, .. } => self.engine.variable_scope_owner(*scope_key),
            // `cancel_remaining: true` can complete the ad-hoc container and
            // advance its owner (e.g. to a terminate end event): resolve the
            // owner as `resolve_cascade_terminal_deadlines_with` does.
            Command::ActivateAdHocActivities {
                ad_hoc_instance_key,
                ..
            } => self.engine.variable_scope_owner(*ad_hoc_instance_key),
            _ => None,
        };
        // #2135: a command against a terminal instance resolves (rejects or
        // no-ops) without cascading, so it needs no tree preparation.
        addressed.filter(|k| instance_is_live(state, *k))
    }

    /// The nonterminal RESIDENT instances — top-level or call-activity
    /// children — that a trigger-routed command may drive onward: due timers
    /// (`TriggerTimers`), matching message subscriptions (`CorrelateMessage`)
    /// and matching signal subscriptions (`BroadcastSignal`). Top-level
    /// recipients are included because a trigger can take them to a
    /// terminate end event whose cascade must reach cold children (#2104
    /// review). A superset is harmless — paging in emits no events.
    fn resident_trigger_instances(&self, command: &Command) -> Vec<Key> {
        let state = self.engine.state();
        let mut keys: BTreeSet<Key> = BTreeSet::new();
        // The engine never fires a timer or correlates a message on a
        // SUSPENDED instance (it makes no progress until resumed), so such a
        // recipient is not driven onward and needs no preparation — an
        // unreadable row in its tree must not block the tick or publication
        // for every other recipient (#2104 review). Signals, by contrast, are
        // delivered to suspended instances too.
        let skips_suspended = matches!(
            command,
            Command::TriggerTimers { .. } | Command::CorrelateMessage { .. }
        );
        match command {
            Command::TriggerTimers { now } => {
                for timer in state.timers.values() {
                    // Triggered / canceled timers are retained but never
                    // fire again: their (possibly completed) instance needs
                    // no ancestor preparation.
                    if timer.state == TimerState::Created && timer.due_at <= *now {
                        keys.insert(timer.instance_key);
                    }
                }
            }
            Command::CorrelateMessage {
                message_name,
                correlation_key,
                ..
            } => {
                for sub in state.message_subscriptions.values() {
                    // The engine only delivers to `Open` subscriptions; a
                    // closed one's instance must not gate the publication.
                    if sub.state == MessageSubscriptionState::Open
                        && &sub.message_name == message_name
                        && &sub.correlation_key == correlation_key
                    {
                        keys.insert(sub.instance_key);
                    }
                }
            }
            Command::BroadcastSignal { signal_name, .. } => {
                let window = self.fanout_signal_window;
                for (sub_key, sub) in &state.signal_subscriptions {
                    if window.is_some_and(|(cursor, watermark)| {
                        *sub_key <= cursor || *sub_key > watermark
                    }) {
                        continue;
                    }
                    if sub.state == MessageSubscriptionState::Open
                        && &sub.signal_name == signal_name
                    {
                        keys.insert(sub.instance_key);
                    }
                }
            }
            _ => {}
        }
        // #2578 review: the engine drives no recipient under a chunked cancel
        // (no timer fires, no message or signal correlates), so its tree
        // needs no preparation for any trigger kind.
        keys.into_iter()
            .filter(|k| !self.engine.cancel_is_pending(*k))
            .filter(|k| {
                state.instances.get(k).is_some_and(|i| match i.state {
                    ProcessInstanceState::Completed | ProcessInstanceState::Terminated => false,
                    ProcessInstanceState::Suspended => !skips_suspended,
                    _ => true,
                })
            })
            .collect()
    }

    /// The trigger recipients in `recipients` that cannot safely be driven
    /// onward because their ancestor chain or call-activity tree has an
    /// unreadable cold row, each mapped to that unreadable key (#2104). Pages
    /// in every readable cold member as a side effect. Each tree is walked
    /// once, however many recipients share it.
    fn impaired_trigger_recipients(&mut self, recipients: &[Key]) -> BTreeMap<Key, Key> {
        let mut impaired = BTreeMap::new();
        let mut tree_of_root: BTreeMap<Key, Option<Key>> = BTreeMap::new();
        for &key in recipients {
            if let Some(blocked) = self.rehydrate_parent_chain_of(key) {
                impaired.insert(key, blocked);
                continue;
            }
            let root = self.call_tree_root(key);
            let blocked = match tree_of_root.get(&root) {
                Some(cached) => *cached,
                None => {
                    let found = self.rehydrate_trees_of(&[key]);
                    tree_of_root.insert(root, found);
                    found
                }
            };
            if let Some(blocked) = blocked {
                impaired.insert(key, blocked);
            }
        }
        impaired
    }

    /// The resident call-activity root above `key` (bounded climb).
    fn call_tree_root(&self, key: Key) -> Key {
        let instances = &self.engine.state().instances;
        let mut cur = key;
        let mut hops = 0usize;
        while let Some(p) = instances
            .get(&cur)
            .and_then(|i| i.parent_process_instance_key)
        {
            hops += 1;
            if hops > instances.len() {
                break;
            }
            cur = p;
        }
        cur
    }

    /// [`Self::rehydrate_ancestor_chain`] from the parent of resident `key`.
    fn rehydrate_parent_chain_of(&mut self, key: Key) -> Option<Key> {
        let parent = self
            .engine
            .state()
            .instances
            .get(&key)
            .and_then(|i| i.parent_process_instance_key);
        self.rehydrate_ancestor_chain(parent)
    }

    /// Pages in every cold ancestor on the call-activity chain starting at
    /// `start` (a parent key), climbing through RESIDENT ancestors as well as
    /// cold ones (#2104): residency along a chain can be mixed (some ancestors
    /// spilled, some resident), and a completion cascade releases each level
    /// through a resident lookup, so any cold ancestor left anywhere above
    /// would silently drop its release — and a replica holding it resident
    /// would journal different events for the same command. Returns the first
    /// ancestor whose cold row is unreadable (the caller fails closed), else
    /// `None`. Bounded: each key is visited at most once.
    fn rehydrate_ancestor_chain(&mut self, start: Option<Key>) -> Option<Key> {
        let mut seen = BTreeSet::new();
        let mut next = start;
        while let Some(key) = next {
            if !seen.insert(key) {
                break;
            }
            match self.rehydrate_cold(key) {
                ColdRehydration::Unreadable => return Some(key),
                // A restored ancestor already walked its own chain (above);
                // an absent one is quarantined — there is nothing to climb.
                ColdRehydration::Restored | ColdRehydration::Absent => break,
                ColdRehydration::NotCold => {}
            }
            next = self
                .engine
                .state()
                .instances
                .get(&key)
                .and_then(|i| i.parent_process_instance_key);
        }
        None
    }

    /// Rehydrates the cold instance `key` back into hot state. A no-op (returns
    /// `false`) if cold spill is unset or `key` is not cold. Never destructive
    /// before the instance is safe (#1388): the snapshot is read
    /// non-destructively, restored into the engine, and only then is the routing
    /// entry dropped and the row forgotten.
    ///
    /// - **Unreadable** (SQLite/IO error or undecodable row): logged at ERROR and
    ///   counted ([`offheap_read_failures`](Journal::offheap_read_failures)); the
    ///   index entry and the row are KEPT, so the instance stays routable and the
    ///   next command/poll retries.
    /// - **Definitively absent** (readable store, no row): the instance is
    ///   already lost; quarantined via the #1383 orphan path (logged once,
    ///   listed in [`quarantined_orphans`](Journal::quarantined_orphans)) and
    ///   the stale index entry dropped so it cannot loop.
    fn rehydrate_cold(&mut self, key: Key) -> ColdRehydration {
        self.rehydrate_cold_with(key, None)
    }

    /// [`Self::rehydrate_cold`] for the cold owner a key-targeted `command`
    /// addresses. When the snapshot shows the command cannot cascade — a
    /// settlement retry against a terminal job / user task / incident, or any
    /// command against a terminal instance — only the owner is restored
    /// (so the engine judges the retry exactly as when resident) and its
    /// ancestor chain is NOT read: an unreadable ancestor must not fail a
    /// retry that never reaches it (#2135 review).
    fn rehydrate_cold_for(&mut self, key: Key, command: &Command) -> ColdRehydration {
        self.rehydrate_cold_with(key, Some(command))
    }

    fn rehydrate_cold_with(&mut self, key: Key, command: Option<&Command>) -> ColdRehydration {
        let store = match self.cold.as_ref() {
            Some(cold) if cold.index.contains(key) => Arc::clone(&cold.store),
            _ => return ColdRehydration::NotCold,
        };
        match store.try_get_cold(key) {
            Ok(Some(snapshot)) => {
                // #2087: a call-activity child never comes back without its
                // calling parent. Whatever the command does to the child may
                // complete it, and the completion releases the parent's call
                // activity through a RESIDENT lookup — a parent left cold would
                // be silently skipped and wedge on its call activity forever.
                // The ancestor chain is restored FIRST: an unreadable ancestor
                // fails closed with the child still cold, so a retried command
                // re-enters this path instead of finding a resident child above
                // a cold parent (#2087 review).
                // The walk covers MIXED residency (#2104): a resident parent
                // above a cold grandparent is climbed through, not stopped at.
                let cascades = command.is_none_or(|c| snapshot_can_cascade(c, &snapshot));
                if cascades
                    && self
                        .rehydrate_ancestor_chain(snapshot.instance.parent_process_instance_key)
                        .is_some()
                {
                    return ColdRehydration::Unreadable;
                }
                self.engine.rehydrate_instance(snapshot);
                // A restored instance is a new resident spill candidate that may
                // emit no event, and a same-command eviction can hide it from the
                // net growth delta: charge it directly (#2866 review).
                self.spill_charge = self.spill_charge.saturating_add(1);
                if let Some(cold) = self.cold.as_mut() {
                    cold.index.remove(key);
                }
                // The instance is resident; the row is now dead. A failed delete
                // is latched in the store's forget faults (never silent) and the
                // row is reaped on a later forget/retire.
                if let Err(err) = store.forget(&[key]) {
                    tracing::error!(
                        instance_key = key,
                        error = %err,
                        "cold rehydration: instance restored but its cold row could not \
                         be forgotten (latched for retry)"
                    );
                }
                ColdRehydration::Restored
            }
            Ok(None) => {
                self.note_orphan(
                    key,
                    "cold rehydration: cold instance has no row in the spill store; it is \
                     lost — quarantined (routing entry dropped)",
                );
                // Journal the durable `VariablesLost` incident AT DISCOVERY
                // (#1481 review): once the index entry is dropped below, no
                // sealing fold can rediscover the key, so a loss found by a
                // poll/tick before rotation would otherwise vanish on restart.
                // `raise_quarantine_incident` routes it through
                // `QuarantineColdOrphan` while the key is still indexed and
                // drops the entry on success. Under replicated (Raft) apply a
                // locally minted incident would diverge replicas, so the orphan
                // goes to the leader-propose channel instead (#1447; same rule
                // as the resident quarantine path, #1384). The index entry is
                // still dropped — the loss is durably reported by the
                // replicated incident, and keeping the entry would re-quarantine
                // on every poll. A failed enqueue keeps the key in the orphan
                // backlog, so the next drain retries the report.
                if self.strict_cold_reads() {
                    // #2380: keep the lost instance visible to the deletion
                    // gate until its replicated resolution applies — the
                    // routing entry dropped below was its only witness.
                    if let Some(facets) = self
                        .cold
                        .as_ref()
                        .and_then(|cold| cold.index.deletion_facets(key))
                    {
                        self.orphans.cold_losses.insert(key, facets);
                    }
                    self.report_orphan_for_replication(key, OrphanKind::Cold, "cold rehydration");
                    self.retain_pending_cold_losses();
                    if let Some(cold) = self.cold.as_mut() {
                        cold.index.remove(key);
                    }
                } else {
                    self.raise_quarantine_incident(key, "cold rehydration");
                }
                ColdRehydration::Absent
            }
            Err(err) => {
                self.offheap_read_failures.fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    instance_key = key,
                    error = %err,
                    "cold rehydration: cold instance's row could not be read; keeping it \
                     cold and routable (will retry)"
                );
                ColdRehydration::Unreadable
            }
        }
    }

    /// Restores spilled root variables of the instance an instance-addressed
    /// command is about to evaluate expressions against. Migration and
    /// modification may arm new boundary/catch subscriptions whose correlation
    /// keys / timer expressions read root variables; job activation (the only
    /// other restore path) is not part of either command, so without this the
    /// engine would evaluate against the empty spill placeholder.
    ///
    /// Fails closed like the cold path (#1388): an unreadable variable row
    /// rejects the command with the retryable
    /// [`EngineError::InstanceUnavailable`] instead of running it against an
    /// instance missing its variables.
    fn ensure_variables_resident_for_command(
        &mut self,
        command: &Command,
    ) -> Result<(), EngineError> {
        let instance_keys: Vec<Key> = match command {
            Command::MigrateInstance { instance_key, .. }
            | Command::ModifyInstance { instance_key, .. } => vec![*instance_key],
            // #2087 review: recovery completes each named instance and runs
            // the completion cascade into its ancestors (output mappings,
            // parent continuation), so every one of them needs real variables.
            Command::RecoverStrandedCompletions {
                instance_keys,
                call_releases,
            } => {
                let mut keys = Vec::new();
                let parents = call_releases.iter().map(|(parent, _)| *parent);
                // #2118: a legacy-named child is resolved through its retained
                // release record, so its parent's variables are prepared too.
                let retained = self.retained_release_parents(instance_keys);
                let starts: Vec<Key> = instance_keys
                    .iter()
                    .copied()
                    .chain(parents)
                    .chain(retained)
                    .collect();
                for key in starts {
                    keys.extend(self.instance_and_ancestors(Some(key)));
                }
                keys
            }
            // #2126 review: a name-routed trigger resumes its subscribers
            // without job activation, so a subscriber (or an ancestor the
            // completion cascades into) whose root variables are spilled
            // must be restored first, or it advances — gateways, output
            // mappings — against the empty spill placeholder. The recipient
            // set is derived from the replicated subscription state, so
            // every replica restores the same instances; an unreadable row
            // rejects the command (fail closed) rather than advancing.
            Command::BroadcastSignal { .. } | Command::CorrelateMessage { .. } => {
                let mut keys = Vec::new();
                for key in self.resident_trigger_instances(command) {
                    keys.extend(self.instance_and_ancestors(Some(key)));
                }
                keys
            }
            // #3397: completing work in a CHILD runs the completion cascade
            // into its ancestors (call-activity output mappings, the parent's
            // continuation — gateways, its next element's input mappings), so
            // every spilled ancestor must be restored first. Restoring after
            // the fact would let the cascade evaluate against (and write into)
            // the empty spill placeholder.
            //
            // The owner is resolved through `resident_command_instance`, so a
            // settled job, a terminal user task or a terminal owner (a retry
            // that replays or rejects without cascading) restores nothing: an
            // unreadable spill row must not turn its normal result into
            // `InstanceUnavailable`.
            Command::CompleteJob { .. }
            | Command::FailJob { .. }
            | Command::ThrowJobError { .. }
            | Command::CompleteUserTask { .. } => {
                let owner = self.resident_command_instance(command);
                self.instance_and_ancestors(owner)
            }
            _ => return Ok(()),
        };
        for instance_key in instance_keys {
            self.ensure_instance_variables_resident(instance_key)?;
        }
        Ok(())
    }

    /// `start` followed by its call-activity ancestor chain (cycle-guarded).
    fn instance_and_ancestors(&self, start: Option<Key>) -> Vec<Key> {
        let mut keys = Vec::new();
        let mut hops = BTreeSet::new();
        let mut cur = start;
        while let Some(k) = cur {
            if !hops.insert(k) {
                break;
            }
            keys.push(k);
            cur = self
                .engine
                .state()
                .instances
                .get(&k)
                .and_then(|i| i.parent_process_instance_key);
        }
        keys
    }

    /// Parents of named children that carry a retained call-release record
    /// (#2118): the legacy recovery path resolves every named child through
    /// that record alone, so command preparation pages in the same parents
    /// on every replica — never filtered by whether the child is cached here.
    fn retained_release_parents(&self, instance_keys: &[Key]) -> Vec<Key> {
        if instance_keys.is_empty() {
            return Vec::new();
        }
        let named: BTreeSet<Key> = instance_keys.iter().copied().collect();
        self.engine
            .state()
            .pending_call_releases
            .values()
            .filter(|r| named.contains(&r.child_instance_key))
            .map(|r| r.parent_instance_key)
            .collect()
    }

    fn ensure_instance_variables_resident(&mut self, instance_key: Key) -> Result<(), EngineError> {
        if !self.engine.is_variables_spilled(instance_key) {
            return Ok(());
        }
        self.restore_spilled_variables(instance_key, "command")
            .map_err(|err| {
                tracing::error!(
                    instance_key,
                    error = %err,
                    "command: spilled instance's variable row could not be read; the \
                     command is rejected as retryable (row kept)"
                );
                EngineError::InstanceUnavailable { instance_key }
            })?;
        // Post-condition, not just the restore's verdict: the restore is a
        // no-op when no spill tier is wired, which would otherwise let the
        // command evaluate against the empty placeholder (Copilot on #1418).
        if self.engine.is_variables_spilled(instance_key) {
            tracing::error!(
                instance_key,
                "command: spilled instance's variables are still not resident (no \
                 spill tier wired?); the command is rejected as retryable"
            );
            return Err(EngineError::InstanceUnavailable { instance_key });
        }
        Ok(())
    }

    /// Rehydrates any cold instance a command is about to target, so the engine
    /// processes the command against complete hot state. Cheap when cold spill is
    /// unset or nothing relevant is cold (a few index lookups). Routing mirrors
    /// the engine's own: by job key (`CompleteJob`/`FailJob`/...), user-task key,
    /// incident key, message name+correlation (`CorrelateMessage`), timer due-time
    /// (`TriggerTimers`), the instance key (`CancelInstance`), or an instance-root
    /// or element-instance scope key (`SetVariables`).
    ///
    /// Fails closed (#1388): if any targeted cold instance's row is unreadable
    /// the command is rejected with the retryable
    /// [`EngineError::InstanceUnavailable`] BEFORE it reaches the engine, so it
    /// can never run against state missing that instance (a misleading 404, or
    /// a message correlated/buffered as if the cold subscriber did not exist).
    fn ensure_resident_for_command(&mut self, command: &Command) -> Result<(), EngineError> {
        // #2578: a continuation chunk needs what the command it continues
        // needs (the same recipients, the same instance tree).
        if let Command::ContinueFanout { key } = command
            && let Some(proxy) = self.engine.fanout_residency_proxy(*key)
        {
            // #2578 review: a signal chunk reaches only the subscribers left
            // in its saved `(cursor, watermark]` window; scope preparation to
            // them so an unreadable subscriber outside it (one created after
            // the broadcast) cannot reject the chunk and halt Raft apply.
            let previous = self.fanout_signal_window;
            self.fanout_signal_window = self.engine.fanout_signal_window(*key);
            // The proxy is prepared WITHOUT the pending-cancel shortcut: a
            // cancel continuation's proxy is the very `CancelInstance` whose
            // chunk is pending, and its cascade must see every descendant
            // (one spilled cold between chunks included).
            let result = self.ensure_resident_for_prepared(&proxy);
            self.fanout_signal_window = previous;
            return result;
        }
        // #2578 review: a command the pending cancel rejects (or a repeated
        // cancel, a no-op) reads no instance tree; preparing one could turn
        // that deterministic outcome into `InstanceUnavailable` on a replica
        // with an unreadable cold descendant and halt Raft apply. Only an
        // original command takes this shortcut, never a continuation proxy.
        if self.engine.decided_by_pending_cancel(command) {
            self.engine.clear_timer_holds();
            return Ok(());
        }
        self.ensure_resident_for_prepared(command)
    }

    /// The residency preparation proper, shared by original commands and
    /// continuation proxies (see [`Self::ensure_resident_for_command`]).
    fn ensure_resident_for_prepared(&mut self, command: &Command) -> Result<(), EngineError> {
        // Timer holds are per-tick: never let one leak into a later command.
        self.engine.clear_timer_holds();
        let Some(cold) = self.cold.as_ref() else {
            return self.ensure_variables_resident_for_command(command);
        };
        // Key-targeted routing (single source shared with proposal-time
        // deadline stamping, #1856 review); the batch commands below page in
        // on their own terms.
        let mut targets = match command {
            // #2578 review: only the capped prefix of a planned batch is
            // applied; a discarded key's unreadable row must not reject it.
            Command::ActivateJobsByKey { job_keys, .. } => {
                let take = self.engine.activation_keys_within_cap(job_keys).len();
                let mut capped = command.clone();
                if let Command::ActivateJobsByKey { job_keys, .. } = &mut capped {
                    job_keys.truncate(take);
                }
                cold.index.command_targets(&capped)
            }
            _ => cold.index.command_targets(command),
        };
        // #2578 review: a signal chunk delivers only to subscriptions keyed in
        // its `(cursor, watermark]` window. Page in exactly the cold instances
        // holding one: an already-delivered persistent subscriber (at or below
        // the cursor) or one created after the broadcast (above the
        // watermark) never receives the chunk, so its unreadable row must not
        // reject it.
        if let (Command::BroadcastSignal { signal_name, .. }, Some((cursor, watermark))) =
            (command, self.fanout_signal_window)
        {
            targets = cold
                .index
                .instances_for_signal_window(signal_name, cursor, watermark);
            // Recipients under a chunked cancel are skipped by the chunk too.
            targets.retain(|k| !self.engine.cancel_is_pending(*k));
        }
        // #2447 review: the index routes every gated command to a witness,
        // but only the engine knows whether the decision will read the live
        // count at all. A stale or tombstoned fence (or begin) reads none and
        // has no other target, so it must page nothing in: an unreadable
        // witness would otherwise reject a committed no-op and halt a replica.
        let gate = self.engine.consulted_live_instance_gate(command);
        if gate.is_none() && command.live_instance_gate().is_some() {
            targets.clear();
        }
        // #1954 review: with no pinned cold witness, a legacy (unpinned) cold
        // instance of the definition's PROCESS ID still blocks the deletion
        // (the resident gate counts it fail-closed); resolve the process id
        // here, where the deployed definitions are known.
        if let Some(resource_key) = gate
            && targets.is_empty()
            && let Some(process) = self.engine.state().process_by_key(resource_key)
        {
            targets.extend(cold.index.legacy_deletion_witness(&process.definition.id));
        }
        match command {
            // Opportunistic batch commands (#1388): locally, an unreadable
            // candidate must not fail the whole poll/tick closed (that would
            // let one bad row starve every healthy job or timer). Rehydrate
            // best-effort — the unreadable instance stays cold and is retried
            // next time. Under replicated (Raft) apply the skip would let a
            // healthy and an impaired replica apply the same committed entry
            // to DIFFERENT job/timer sets, so it fails closed instead (#1470).
            Command::ActivateJobs {
                job_type,
                max_jobs,
                now,
                with_lease,
                ..
            } => {
                let (job_type, max_jobs) = (job_type.clone(), *max_jobs);
                let (now, with_lease) = (*now, *with_lease);
                if self.strict_cold_reads() {
                    return self.rehydrate_activation_candidates_strict(&job_type, max_jobs);
                }
                self.rehydrate_activation_candidates(&job_type, max_jobs, now, with_lease);
                return Ok(());
            }
            Command::TriggerTimers { now } => {
                let strict = self.strict_cold_reads();
                let mut unavailable = None;
                for key in cold.index.instances_due(*now) {
                    // Locally an unreadable row stays cold and armed; the next
                    // tick retries. Under Raft apply it fails the entry closed
                    // (#1470) so no replica fires a different timer set.
                    if self.rehydrate_cold(key) == ColdRehydration::Unreadable && strict {
                        unavailable.get_or_insert(key);
                    }
                }
                // #2104: a RESIDENT due instance may also complete and
                // cascade into a cold ancestor or (via a terminate end event)
                // a cold sibling — page its ancestor chain and whole tree in.
                // Firing it with part of that tree unreadable would DROP a
                // release, so it must not fire. Zeebe-style failure isolation:
                // locally only the impaired recipient is held (its timers stay
                // armed and the next tick retries) while every other
                // recipient's timers fire. Under Raft apply a replica-local
                // read failure must not change the fired set (#1470), so the
                // entry fails closed instead.
                let resident = self.resident_trigger_instances(command);
                let impaired = self.impaired_trigger_recipients(&resident);
                if strict {
                    if let Some((_, blocked)) = impaired.first_key_value() {
                        unavailable.get_or_insert(*blocked);
                    }
                } else if !impaired.is_empty() {
                    self.engine
                        .hold_timers_for_next_tick(impaired.into_keys().collect());
                }
                return match unavailable {
                    Some(instance_key) => Err(EngineError::InstanceUnavailable { instance_key }),
                    None => Ok(()),
                };
            }
            _ => {}
        }
        let mut unavailable = None;
        // A resource deletion (#1954) is a negative gate: "no live instance of
        // this definition". A cold row found MISSING is a live instance whose
        // loss is not yet replicated, not proof of absence — a replica holding
        // it resident rejects the deletion, so this one must fail closed too.
        let absent_blocks = gate.is_some();
        // #2380: a cold row found missing EARLIER (e.g. by a job-selection
        // poll) has already lost its routing entry, so `targets` cannot name
        // it; its pending loss is tracked separately and blocks the deletion
        // until the replicated resolution applies.
        // #3209: a process copy decides drain-or-delete on the live count,
        // and a finalize removes the definition only once none is live, so
        // both are gated here exactly like the deciding deletion (matches
        // `ColdIndex::command_targets`); a non-process copy never is.
        if let Some(resource_key) = gate {
            let process_id = self
                .engine
                .state()
                .process_by_key(resource_key)
                .map(|process| process.definition.id.clone());
            if let Some(key) = self.pending_cold_loss_witness(resource_key, process_id.as_deref()) {
                unavailable.get_or_insert(key);
            }
        }
        for &key in &targets {
            match self.rehydrate_cold_for(key, command) {
                ColdRehydration::Unreadable => {
                    unavailable.get_or_insert(key);
                }
                ColdRehydration::Absent if absent_blocks => {
                    unavailable.get_or_insert(key);
                }
                _ => {}
            }
        }
        // Commands that cannot advance a token (keyed activation, timeout /
        // retry / property updates, user-task assignment, suspension, history
        // deletion) and settlement replays of an already-settled job cannot
        // complete anything, so they need no ancestor or whole-tree
        // preparation: an unreadable cold sibling must not reject them
        // (#2104 review).
        if !self.command_can_cascade(command) {
            return match unavailable {
                Some(instance_key) => Err(EngineError::InstanceUnavailable { instance_key }),
                None => self.ensure_variables_resident_for_command(command),
            };
        }
        // #2104: any key-targeted command may complete its instance and
        // cascade releases up the call-activity chain. Walk the chain of every
        // instance it addresses — paged in above OR already resident — through
        // any residency mix, so no cold ancestor drops a release and every
        // replica (whatever it holds resident) journals the same events.
        // A settlement's owner (now resident if it was cold) is named only
        // through the eligibility filter of `resident_command_instance`, so a
        // terminal retry against a formerly-cold owner skips the walk too
        // (#2135 review).
        let mut addressed = if settlement_command(command) {
            Vec::new()
        } else {
            targets
        };
        addressed.extend(self.resident_command_instance(command));
        // Name-routed triggers (message / signal) reach RESIDENT subscribers
        // the cold index never names; walk theirs as well.
        addressed.extend(self.resident_trigger_instances(command));
        for &key in &addressed {
            if let Some(blocked) = self.rehydrate_parent_chain_of(key) {
                unavailable.get_or_insert(blocked);
            }
        }
        // A completion (job, timer, message, variable write, recovery …) can
        // drive any ancestor to a terminate end event or scope teardown,
        // cascading into that ancestor's OTHER call-activity children. Page
        // each addressed instance's whole tree in, so a cold sibling is
        // terminated like a resident one and every replica journals the same
        // events (#2104 review). Unreadable rows fail closed.
        if let Some(key) = self.rehydrate_trees_of(&addressed) {
            unavailable.get_or_insert(key);
        }
        // #2087: the stranded-completion replay may release a named child's
        // parent — page a cold parent of a RESIDENT named child in too (a
        // cold named child brings its ancestors along in `rehydrate_cold`).
        if let Command::RecoverStrandedCompletions {
            instance_keys,
            call_releases,
        } = command
        {
            // #2145: a leader-decided release names the parent itself; page
            // it, its ancestors and its whole call tree (live children
            // included) in, so the parent-side re-check reads the same state
            // on every replica whatever its residency.
            let mut released: Vec<Key> = call_releases.iter().map(|(parent, _)| *parent).collect();
            // #2118: a legacy-named child is released through its retained
            // record; page that parent (and its tree) in exactly like a
            // leader-named one.
            released.extend(self.retained_release_parents(instance_keys));
            for parent in &released {
                if let Some(key) = self.rehydrate_ancestor_chain(Some(*parent)) {
                    unavailable.get_or_insert(key);
                }
            }
            // The WHOLE ancestor chain, through any residency mix (#2104).
            let parents: Vec<Key> = instance_keys
                .iter()
                .filter_map(|k| self.engine.state().instances.get(k))
                .filter_map(|i| i.parent_process_instance_key)
                .collect();
            for parent in parents {
                if let Some(key) = self.rehydrate_ancestor_chain(Some(parent)) {
                    unavailable.get_or_insert(key);
                }
            }
            let trees: Vec<Key> = instance_keys.iter().copied().chain(released).collect();
            if let Some(key) = self.rehydrate_trees_of(&trees) {
                unavailable.get_or_insert(key);
            }
        }
        // Instance-wide teardown/restructuring commands also reach the
        // instance's call-activity descendants (terminating a call activity
        // terminates its child): page every cold descendant in too, or the
        // engine's resident-only child lookup misses it and the child later
        // resumes orphaned work (Copilot on #1418).
        if let Command::ModifyInstance { instance_key, .. }
        | Command::MigrateInstance { instance_key, .. }
        | Command::CancelInstance { instance_key, .. } = command
            && let Some(key) = self.rehydrate_cold_descendants(*instance_key)
        {
            unavailable.get_or_insert(key);
        }
        match unavailable {
            Some(instance_key) => Err(EngineError::InstanceUnavailable { instance_key }),
            // Variables last: cold paging above may have brought ancestors
            // in whose spilled variable rows the command also needs.
            None => self.ensure_variables_resident_for_command(command),
        }
    }

    /// The proposer-side soft-job deadline resolution for `command` (#1570),
    /// walking the call-activity tree through this journal's cold tier too, so
    /// a cold intermediate (or a cold instance the command addresses) cannot
    /// hide a resident soft job from the stamp (#1856 review).
    pub fn resolve_cascade_terminal_deadlines(&self, command: &Command) -> BTreeMap<Key, u64> {
        match self.cold.as_ref() {
            Some(cold) => self
                .engine
                .resolve_cascade_terminal_deadlines_with(command, &cold.index),
            None => self.engine.resolve_cascade_terminal_deadlines(command),
        }
    }

    /// Pages in the whole call-activity tree (from its root) of every
    /// instance in `keys`, so a cascade from any of them reaches cold
    /// siblings and cousins too (#2104). Free when no cold instance has a
    /// parent. Returns the first unreadable row (the caller fails closed).
    fn rehydrate_trees_of(&mut self, keys: &[Key]) -> Option<Key> {
        if !self
            .cold
            .as_ref()
            .is_some_and(|cold| cold.index.has_cold_children())
        {
            return None;
        }
        let mut roots: BTreeSet<Key> = BTreeSet::new();
        for &key in keys {
            let cur = self.call_tree_root(key);
            if self.engine.state().instances.contains_key(&cur) {
                roots.insert(cur);
            }
        }
        let mut unavailable = None;
        for root in roots {
            if let Some(key) = self.rehydrate_cold_descendants(root) {
                unavailable.get_or_insert(key);
            }
        }
        unavailable
    }

    /// Rehydrates every cold call-activity descendant of `root` (through
    /// resident and cold intermediates alike). Returns the first descendant
    /// whose row is unreadable, if any (it stays cold; the caller fails
    /// closed).
    fn rehydrate_cold_descendants(&mut self, root: Key) -> Option<Key> {
        // Resident children come from the engine's maintained
        // `children_by_parent` index (kept in lockstep as instances page in
        // and out), so no partition-wide scan runs per root (#2104 review).
        let mut unavailable = None;
        let mut frontier = vec![root];
        let mut seen: BTreeSet<Key> = BTreeSet::new();
        while let Some(parent) = frontier.pop() {
            if !seen.insert(parent) {
                continue;
            }
            let cold_children = self
                .cold
                .as_ref()
                .map(|cold| cold.index.children_of(parent))
                .unwrap_or_default();
            for child in cold_children {
                match self.rehydrate_cold(child) {
                    ColdRehydration::Unreadable => {
                        unavailable.get_or_insert(child);
                    }
                    _ => frontier.push(child),
                }
            }
            frontier.extend(
                self.engine
                    .state()
                    .children_by_parent
                    .get(&parent)
                    .into_iter()
                    .flatten()
                    .copied(),
            );
        }
        unavailable
    }

    /// Sheds dormant instances to disk when hot RAM crosses the high-water mark.
    /// Cheap below the mark (one resident-bytes read). Above it, snapshots the
    /// oldest cold-spillable instances in bounded batches — lifting each whole
    /// instance (control state, jobs, timers, subscriptions) out of the engine
    /// and into the store, recording only its routing facets in the resident
    /// index — until resident memory falls under the low-water mark or no dormant
    /// instance remains. Run from the background tick on the engine thread. The
    /// snapshots are derived from the durable journal, so a lost one is
    /// reconstructable: this is a memory cache, not a system of record.
    pub fn maybe_cold_spill(&mut self) {
        if self.fenced {
            return;
        }
        let (high, low, shedding) = match self.cold.as_ref() {
            Some(cold) if cold.high_water > 0 => (cold.high_water, cold.low_water, cold.shedding),
            _ => return,
        };
        let Some(resident) = crate::memory::resident_bytes() else {
            return;
        };
        let resident = resident as u64;
        // Hysteresis: engage at `high_water`, then keep shedding across ticks until
        // resident falls under `low_water` (the OOM guard's reclaim target).
        let threshold = if shedding { low } else { high };
        if resident < threshold {
            if shedding && let Some(cold) = self.cold.as_mut() {
                cold.shedding = false;
            }
            return;
        }
        // Total: the match above returned unless `self.cold` is `Some`, so the
        // spill state is present here by construction.
        // expect_used: invariant by construction — see the match guard above.
        #[allow(
            clippy::expect_used,
            reason = "self.cold is Some by the match guard at function entry"
        )]
        let cold = self.cold.as_mut().expect("cold set");
        cold.shedding = true;
        let store = Arc::clone(&cold.store);
        // Evict dormant instances under a bounded per-tick wall-clock budget
        // ([`SPILL_TICK_BUDGET`]), then purge ONCE — same rationale as the variable
        // sweep: holding the single writer through a `shrink()` + `purge()` per
        // 64-instance batch until resident fell under the low-water mark stalled
        // create/complete under a deep backlog. Successive ticks resume where this
        // one left off (latched by `shedding`).
        let deadline = std::time::Instant::now() + SPILL_TICK_BUDGET;
        let mut spilled = 0usize;
        loop {
            let batch = self.engine.cold_spillable_instances(64);
            if batch.is_empty() {
                break;
            }
            let mut spilled_in_batch = 0usize;
            for key in batch {
                let Some(snapshot) = self.engine.snapshot_instance(key) else {
                    continue;
                };
                if store.put_cold(key, &snapshot).is_ok() {
                    // Total: `self.cold` is `Some` for the whole sweep (bound
                    // above and never cleared here).
                    if let Some(cold) = self.cold.as_mut() {
                        cold.index.insert(&snapshot);
                    }
                    spilled_in_batch += 1;
                } else {
                    // Store write failed: keep the instance resident rather than
                    // drop it from hot state with no durable cold copy.
                    self.engine.rehydrate_instance(snapshot);
                }
            }
            spilled += spilled_in_batch;
            if spilled_in_batch == 0 || std::time::Instant::now() >= deadline {
                break;
            }
        }
        if spilled > 0 {
            let _ = crate::memory::purge();
            let cold_len = self.cold.as_ref().map_or(0, |cold| cold.index.len());
            tracing::info!(
                "cold spill: shed {spilled} dormant instance(s) to disk ({cold_len} now cold, budgeted)",
            );
            // Clear the latch once this sweep has dropped resident under the
            // low-water target. Cold spill removes *whole* instances (unlike a
            // variable spill), so the engine's state maps now carry dead capacity:
            // compact them ONCE here, at the end of the shedding episode, rather
            // than `shrink_to_fit`-ing all ten maps on every firing tick.
            if crate::memory::resident_bytes().is_some_and(|now| (now as u64) < low) {
                if let Some(cold) = self.cold.as_mut() {
                    cold.shedding = false;
                }
                self.engine.shrink();
            }
        }
    }

    /// Test-only: shrinks the engine's per-drain activation budget so a
    /// replicated test can exhaust it with a small model (#2370).
    /// Test-only: caps every fan-out this journal's engine applies, whatever
    /// the entry's mark, so a replicated test chunks at small scale (#2578).
    #[cfg(feature = "test-hooks")]
    pub fn set_fanout_cap_ceiling_for_test(&mut self, ceiling: usize) {
        self.engine.set_fanout_cap_ceiling_for_test(ceiling);
    }

    /// Test-only: lowers every bounded fan-out byte budget this journal's
    /// engine applies, whatever the entry's mark, so a replicated test can
    /// split a teardown at small scale (#3558).
    #[cfg(feature = "test-hooks")]
    pub fn set_fanout_byte_budget_ceiling_for_test(&mut self, ceiling: u64) {
        self.engine.set_fanout_byte_budget_ceiling_for_test(ceiling);
    }

    #[cfg(feature = "test-hooks")]
    pub fn set_activation_budget_for_test(&mut self, budget: u32) {
        self.engine.set_activation_budget_for_test(budget);
    }

    /// Test hook: whether cold-spill is configured (a cold store is wired). Used
    /// to assert that lazily-created Raft replica engines inherit the same spill
    /// tiers as owned engines, so a follower can reclaim hot RAM.
    // Also compiled under `test-hooks` (enabled by the gateway bin's
    // dev-dependencies) so the bin's own inline tests — which link this crate as
    // a non-test library since the ADR 0064 extraction — keep seeing the hook.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn cold_spill_configured(&self) -> bool {
        self.cold.is_some()
    }

    /// Test hook: kills the journal writer thread (drops this handle's sender
    /// and joins the thread), so every subsequent write/barrier fails to
    /// enqueue and returns [`Commit::failed`]. Models a crashed writer for
    /// durability-gating tests (#1582): a write that never reached the writer
    /// must report non-durable, not the historical "treat as settled".
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn kill_writer(&mut self) {
        self.writer = None;
        if let Some(handle) = self.writer_thread.take() {
            let _ = handle.join();
        }
    }

    /// Test hook: cold-spills every currently dormant instance regardless of the
    /// memory watermark, returning the number shed. Lets tests exercise the
    /// spill/rehydrate seams deterministically without driving real RAM pressure.
    /// Also compiled under `test-hooks` so downstream crates' tests (the Raft
    /// snapshot-streaming test, #1337) can force the cold tier deterministically.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn force_cold_spill_all(&mut self) -> usize {
        let store = match self.cold.as_ref() {
            Some(cold) => Arc::clone(&cold.store),
            None => return 0,
        };
        let mut spilled = 0usize;
        loop {
            let batch = self.engine.cold_spillable_instances(64);
            if batch.is_empty() {
                break;
            }
            let mut spilled_in_batch = 0usize;
            for key in batch {
                let Some(snapshot) = self.engine.snapshot_instance(key) else {
                    continue;
                };
                if store.put_cold(key, &snapshot).is_ok() {
                    // Total: `self.cold` is `Some` for the whole sweep (bound
                    // above and never cleared here).
                    if let Some(cold) = self.cold.as_mut() {
                        cold.index.insert(&snapshot);
                    }
                    spilled_in_batch += 1;
                } else {
                    self.engine.rehydrate_instance(snapshot);
                }
            }
            spilled += spilled_in_batch;
            if spilled_in_batch == 0 {
                break;
            }
        }
        spilled
    }

    /// Test hook (#2145): spills `key` the way a pre-pin binary did — ignoring
    /// the #2087 spill pin — so a test can reproduce a legacy cold layout.
    #[cfg(test)]
    pub(crate) fn legacy_spill_unpinned(&mut self, key: Key) -> bool {
        let Some(store) = self.cold.as_ref().map(|c| Arc::clone(&c.store)) else {
            return false;
        };
        let Some(snapshot) = self.engine.snapshot_instance_unpinned(key) else {
            return false;
        };
        if store.put_cold(key, &snapshot).is_err() {
            self.engine.rehydrate_instance(snapshot);
            return false;
        }
        if let Some(cold) = self.cold.as_mut() {
            cold.index.insert(&snapshot);
        }
        true
    }

    /// Test hook: rehydrates every cold instance back into hot state through the
    /// production rehydration path, returning `(restored, failed)` where `failed`
    /// counts instances that were absent or unreadable. Lets a replica-parity
    /// test (#100) compare full per-instance/per-job state across replicas after
    /// proving each replica's off-heap rows are readable.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn rehydrate_all_cold(&mut self) -> (usize, usize) {
        let keys: Vec<Key> = match self.cold.as_ref() {
            Some(cold) => cold.index.keys().collect(),
            None => return (0, 0),
        };
        let mut restored = 0usize;
        let mut failed = 0usize;
        for key in keys {
            match self.rehydrate_cold(key) {
                ColdRehydration::Restored => restored += 1,
                ColdRehydration::NotCold => {}
                ColdRehydration::Absent | ColdRehydration::Unreadable => failed += 1,
            }
        }
        (restored, failed)
    }

    /// Wires the read-model exporter channel. Set before any command is applied
    /// (including demo seeding) so every journaled event is projected.
    ///
    /// For a journal backed by a **segmented shared writer** the exporter is
    /// dropped into the writer's cell instead of `self.exporter`, so the writer
    /// forwards events to the read model in fsync (log) order — keeping
    /// `exported_position` a true global prefix across partitions — and
    /// `persist()` does not also forward (which would double-project).
    ///
    /// `queued` is the partition's exporter-queue byte gauge, wired into the
    /// shared cell so the writer can account each forwarded command's size for
    /// create-admission backpressure. It is unused on the non-shared path (which
    /// does not participate in exporter-queue accounting; `bytes` is always 0
    /// there).
    /// Whether this journal's exporter traffic is counted in the partition's
    /// exporter-queue byte gauge (#2634): true only for a journal backed by the
    /// segmented shared writer, which bumps the gauge on every forward. On the
    /// non-shared path (in-memory, legacy single-file, Raft apply without a
    /// shared cell) batches carry 0 bytes, so a zero gauge proves nothing about
    /// whether terminals are still queued and must not be read as "drained".
    pub fn exporter_queue_accounted(&self) -> bool {
        self.shared_exporter.is_some()
    }

    /// Whether an exporter is wired to this journal's partition (#3732
    /// review): a replica actor rebuilt for a newer lineage starts without
    /// one, so a promoted projection bound to its predecessor must rebind.
    pub fn has_exporter(&self) -> bool {
        match self.shared_exporter.as_ref() {
            Some(cell) => cell
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&self.partition_id),
            None => self.exporter.is_some(),
        }
    }

    pub fn set_exporter(&mut self, exporter: Sender<ExportBatch>, queued: Arc<AtomicU64>) {
        if let Some(cell) = self.shared_exporter.as_ref() {
            cell.lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(self.partition_id, (exporter, queued));
        } else {
            self.exporter = Some(exporter);
            // #3624: a single-partition segmented log is re-readable by
            // absolute position; every event it journals is forwarded here.
            self.export_position = match (&self.seg, &self.writer) {
                (Some(seg), Some(_)) if seg.partitions() == 0 => {
                    Some(seg.total_events.load(Ordering::Acquire))
                }
                _ => None,
            };
        }
    }

    /// Detaches this partition's exporter: the member no longer projects the
    /// partition, so it keeps and reaps ended instances like any other replica
    /// (#4517 review).
    pub fn clear_exporter(&mut self) {
        if let Some(cell) = self.shared_exporter.as_ref() {
            cell.lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.partition_id);
        } else {
            self.exporter = None;
            self.export_position = None;
        }
    }

    /// The batch `persist()` forwards for `events` (#3624: stamped with its
    /// end position on a single-partition segmented journal).
    fn local_export_batch(&mut self, events: &Arc<Vec<Event>>) -> ExportBatch {
        let mut batch = ExportBatch::events(Arc::clone(events), 0);
        if let Some(position) = self.export_position.as_mut() {
            *position = position.saturating_add(events.len() as u64);
            batch.position = Some(*position);
        }
        batch
    }

    /// Evicts a batch of completed instances in a single pass over hot state.
    /// Mirrors [`Engine::evict_instances`]. Used on the steady-state exporter
    /// path once the read model has the completions. Also drops any spilled
    /// variable / cold rows the evicted (now terminal) instances left behind, so
    /// the spill store stays bounded to the live backlog rather than accumulating
    /// orphan payloads for every completed or cancelled instance.
    pub fn evict_instances(&mut self, keys: &[Key]) -> usize {
        if let Some(store) = self.spill_store() {
            // A spill-delete failure is latched into the store's observable
            // `forget_faults` (#1366); the eviction itself is hot-state only and
            // must still proceed, so the typed error is surfaced there rather
            // than aborting the eviction pass.
            let _ = store.forget(keys);
        }
        // The exporter projected these (#4517).
        if let Some(ledger) = self.projection_ledger.as_mut() {
            ledger.projected(keys);
        }
        let cold = self.cold.as_ref().map(|c| &c.index);
        self.engine
            .evict_instances_with(keys, &|k| cold.is_some_and(|i| i.contains(k)))
    }

    /// Follower-side reaping for the partition leader's out-of-band retirement
    /// digest: drops the named instances that are TERMINAL in this replica's own
    /// applied state (and forgets their spilled rows). Mirrors
    /// [`Engine::retire_instances`]; live, unknown and cold keys are ignored.
    ///
    /// The digest is not ordered with the raft log, so it routinely names an
    /// instance this (lagging) replica still holds live — reaping that would
    /// make the follower reject the completion the leader already applied and
    /// fail-stop on a replica divergence (#1908). A cold-spilled instance is
    /// dormant, i.e. live, by construction, so the cold tier is never touched:
    /// it is rehydrated and evicted through the log like any live instance.
    ///
    /// A no-op on a member that projects the partition, like every out-of-band
    /// reap (#4517 review): only its own exporter evicts there. The shells it
    /// backfilled a read model from are in no ledger, and an in-memory shard is
    /// rebuilt from them after a restart.
    pub fn retire_instances(&mut self, keys: &[Key]) -> usize {
        if self.has_exporter() {
            return 0;
        }
        let cold = self.cold.as_ref().map(|c| &c.index);
        let reaped = self
            .engine
            .retire_instances_with(keys, &|k| cold.is_some_and(|i| i.contains(k)));
        self.forget_reaped(reaped)
    }

    /// Owned-`Vec` variant of [`Journal::retire_instances`] for the digest apply
    /// path, whose caller already owns the key vec.
    pub fn retire_instances_owned(&mut self, keys: Vec<Key>) -> usize {
        self.retire_instances(&keys)
    }

    /// Acknowledges a read-model backfill (#4517 review): it projected every
    /// instance this engine holds, so nothing that ended so far awaits
    /// projection. Without this a member that starts projecting after they
    /// ended never sees their ends again, and they pin
    /// [`projected_through`](Self::projected_through).
    ///
    /// Starts an empty ledger instead of clearing keys from the current one:
    /// after a snapshot adoption or an engine rebuild there is none yet, and one
    /// seeded later would count the retained shells as pending again.
    ///
    /// Their shells stay in the engine: a backfilled shard may be in memory
    /// only (a promoted observer), and a later snapshot plus restart rebuilds
    /// it from this engine, so evicting them here would lose them for good.
    pub fn acknowledge_backfill(&mut self) {
        let applied = self.engine.raft_applied().map_or(0, |(index, _)| *index);
        self.projection_ledger = Some(ProjectionLedger::seeded(applied, []));
        self.ended.all_projected();
    }

    /// The projection ledger (#4517), seeded at applied index `index` from the
    /// ended instances the engine holds if it has none yet.
    fn projection_ledger_at(&mut self, index: u64) -> &mut ProjectionLedger {
        let cold = self.cold.as_ref().map(|c| &c.index);
        let engine = &self.engine;
        self.projection_ledger.get_or_insert_with(|| {
            ProjectionLedger::seeded(
                index,
                engine.reapable_instances_with(&|k| cold.is_some_and(|i| i.contains(k))),
            )
        })
    }

    /// Drops ledger entries of instances that left the engine by another route.
    fn prune_projection_ledger(&mut self) {
        let instances = &self.engine.state().instances;
        if let Some(ledger) = self.projection_ledger.as_mut() {
            ledger.prune(|k| instances.contains_key(&k));
        }
    }

    /// The Raft index up to which every instance ended in this partition has
    /// been projected, on the member that projects it (#4517): what that member
    /// broadcasts for [`retire_projected`](Self::retire_projected). `None` when
    /// nothing is projected through any applied entry yet (see
    /// [`ProjectionLedger::projected_through`]).
    pub fn projected_through(&mut self) -> Option<u64> {
        let applied = self.engine.raft_applied().map(|(index, _)| *index)?;
        if self.projection_ledger_at(applied).prune_due() {
            self.prune_projection_ledger();
        }
        self.projection_ledger_at(applied)
            .projected_through(applied)
    }

    /// Replica-side reaping for the projecting member's retirement mark (#4517):
    /// drops the ended instances whose ending Raft entry `projected` covers, then
    /// sweeps below `low_water` ([`retire_below`](Self::retire_below)) without
    /// passing an instance that still awaits projection. `projected` is `None`
    /// from a member that predates it, and ignored above this replica's own
    /// applied index; every recorded instance is then kept for the per-key
    /// digest, which names projected instances only. A no-op on a member that
    /// projects the partition (see [`retire_instances`](Self::retire_instances)).
    pub fn retire_projected(
        &mut self,
        projected: Option<u64>,
        low_water: Key,
        max_remove: usize,
    ) -> usize {
        if self.has_exporter() {
            return 0;
        }
        let applied = self.engine.raft_applied().map_or(0, |(index, _)| *index);
        // A mark ahead of this replica's apply names entries it cannot place.
        let projected = projected.filter(|&p| p <= applied);
        let covered = projected
            .map(|p| self.projection_ledger_at(applied).covered_by(p, max_remove))
            .unwrap_or_default();
        // Leaf-first and bounded by `max_remove` removals, not by selected
        // roots: one ended parent must not purge its whole tree in one turn.
        let cold = self.cold.as_ref().map(|c| &c.index);
        let (removed, deferred) =
            self.engine
                .retire_instances_leaf_first_with(&covered, max_remove, &|k| {
                    cold.is_some_and(|i| i.contains(k))
                });
        let reaped = self.forget_reaped(removed);
        // Covered entries are projected whether or not they were still resident,
        // so they leave the ledger here, except the ended ones kept for their
        // descendants, which a later tick retires; a full prune stays amortized.
        // A set, not the Vec: a large forest defers many parents at once and a
        // linear `contains` per covered key would be quadratic in one turn.
        let deferred: std::collections::BTreeSet<Key> = deferred.into_iter().collect();
        let ledger = self.projection_ledger_at(applied);
        let done: Vec<Key> = covered
            .into_iter()
            .filter(|k| !deferred.contains(k))
            .collect();
        ledger.projected(&done);
        if ledger.prune_due() {
            self.prune_projection_ledger();
        }
        let low_water = self
            .projection_ledger_at(applied)
            .first_uncovered(projected)
            .map_or(low_water, |first| low_water.min(first));
        reaped.saturating_add(self.retire_below(low_water, max_remove.saturating_sub(reaped)))
    }

    /// Forgets the spilled rows of instances an out-of-band reap removed,
    /// moving the set into the forget worker (this runs on the single-writer
    /// replica actor). Returns how many were reaped.
    fn forget_reaped(&mut self, reaped: Vec<Key>) -> usize {
        let n = reaped.len();
        self.ended.projected(&reaped);
        // A reaped instance is no longer resident, so it no longer awaits
        // projection here (#4517); dropping it keeps the ledger pruned without
        // a full scan per tick.
        if let Some(ledger) = self.projection_ledger.as_mut() {
            ledger.projected(&reaped);
        }
        if n > 0
            && let Some(store) = self.spill_store()
        {
            store.forget_async_owned(reaped);
        }
        n
    }

    /// The shared disk-backed spill/cold store, if either tier is wired. Both
    /// tiers share one [`VarSpillStore`] (one file, one WAL), so either handle
    /// reaches the same `spill` and `cold` tables.
    fn spill_store(&self) -> Option<Arc<VarSpillStore>> {
        if let Some(vs) = self.spill.as_ref() {
            return Some(Arc::clone(&vs.store));
        }
        self.cold.as_ref().map(|c| Arc::clone(&c.store))
    }

    /// Evicts every completed instance from hot state (used after a boot replay,
    /// once the read model is caught up). Mirrors [`Engine::evict_completed`].
    pub fn evict_completed(&mut self) -> usize {
        self.evict_completed_retaining_cold_parents()
    }

    /// The single cold-aware completed sweep (#2145): a completed child whose
    /// parent sits in the cold tier is kept, because the sweep can run before
    /// the recovery scan rehydrates that parent and the child is then the only
    /// record of its lost release.
    fn evict_completed_retaining_cold_parents(&mut self) -> usize {
        let cold = self.cold.as_ref().map(|c| &c.index);
        self.engine
            .evict_completed_with(&|k| cold.is_some_and(|i| i.contains(k)))
    }

    /// The owner-side low-water mark broadcast to this partition's follower
    /// replicas. Passes through to [`Engine::retirement_low_water`].
    pub fn retirement_low_water(&self) -> Key {
        self.engine.retirement_low_water()
    }

    /// Follower-side reconciliation sweep: drops every resident instance below
    /// the owner's `low_water` that is TERMINAL in this replica's own applied
    /// state (and forgets their spilled rows), bounded to `max_remove` per
    /// call. Mirrors [`Engine::retire_below`]; the loss-tolerant backstop for
    /// the best-effort per-key retirement digest.
    ///
    /// The cold tier is deliberately NOT swept: the owner's mark is computed
    /// over resident instances only, so it passes live cold-spilled backlog
    /// instances, and reaping them here would make this replica answer later
    /// activations and completions differently from the leader (#1908).
    ///
    /// A no-op on a member that projects the partition (see
    /// [`retire_instances`](Self::retire_instances)).
    pub fn retire_below(&mut self, low_water: Key, max_remove: usize) -> usize {
        if self.has_exporter() {
            return 0;
        }
        let cold = self.cold.as_ref().map(|c| &c.index);
        let reaped = self.engine.retire_below_with(low_water, max_remove, &|k| {
            cold.is_some_and(|i| i.contains(k))
        });
        self.forget_reaped(reaped)
    }

    /// Shrinks the hot-state map capacities to fit their live contents, returning
    /// the bucket arrays freed by prior eviction back to the allocator. Mirrors
    /// [`Engine::shrink`]; called on the idle-purge path, where steady-state
    /// eviction has already removed the entries but left the maps at peak
    /// capacity.
    pub fn shrink(&mut self) {
        self.engine.shrink();
    }

    /// Whether the journal started empty (no prior log).
    pub fn is_fresh(&self) -> bool {
        self.fresh
    }

    /// A read-model **projection fence** (#2395): the returned receiver
    /// resolves once this partition's read-model exporter has projected every
    /// event this journal journaled before the call. It is the
    /// "projected-through" primitive a read that must see every committed
    /// effect (for example the ended-instance enumeration of a `deleteHistory`
    /// resource deletion) waits on.
    ///
    /// The fence rides the same strictly ordered path as the events it trails:
    /// on the shared multi-partition writer it is queued on the writer (whose
    /// exporter forwarding is log ordered), on every other path it goes straight
    /// onto the exporter channel, which `persist` feeds in command order from
    /// this same actor. Must run on the engine actor thread.
    ///
    /// `None` when no exporter is wired (nothing to wait for). A receiver whose
    /// sender is dropped (writer or exporter gone) reports an error: callers
    /// must treat that as "not projected", never as settled. So does a fence
    /// taken while exporting is hard-paused (#4706 review): the exporter would
    /// hold it in memory until resume, so it is refused here, in the same
    /// actor turn that reads the phase, instead of being enqueued. The same
    /// goes for a fence past [`MAX_OUTSTANDING_PROJECTION_FENCES`].
    pub fn projection_fence(&self) -> Option<oneshot::Receiver<()>> {
        let (fence, rx) = oneshot::channel();
        // Only this actor thread takes permits, so the count cannot rise
        // between the check and the clone. The journal holds one itself.
        let full = Arc::strong_count(&self.fence_permits) > MAX_OUTSTANDING_PROJECTION_FENCES;
        if full || self.engine.exporting_phase() == nanobpmn_engine_core::ExportingPhase::Paused {
            let wired = self.shared_exporter.is_some() || self.exporter.is_some();
            return wired.then_some(rx);
        }
        self.enqueue_export_marker(ExportBatch::fence(fence, Arc::clone(&self.fence_permits)))
            .then_some(rx)
    }

    /// Enqueues an ordered, eventless exporter `marker` (a projection fence
    /// #2395, a snapshot adoption reconcile #2589) on this partition's
    /// exporter channel, behind every event this journal already handed to
    /// the writer. The single ordered path for every marker: on the shared
    /// multi-partition writer the marker rides the writer queue (the writer
    /// acks a write BEFORE forwarding its events, so a direct send could
    /// overtake them); elsewhere events reach the channel from `persist()`
    /// synchronously, so a direct send is ordered. Returns whether an
    /// exporter is wired (`false`: the marker is dropped).
    fn enqueue_export_marker(&self, marker: ExportBatch) -> bool {
        if let Some(cell) = self.shared_exporter.as_ref() {
            match self.writer.as_ref() {
                Some(writer) => {
                    let (ack, _ack_rx) = oneshot::channel();
                    if writer
                        .send(WriterMsg::Write(WriteRequest {
                            bytes: Vec::new(),
                            events: 0,
                            partition: self.partition_id,
                            events_arc: None,
                            marker: Some(marker),
                            sync: false,
                            ack,
                        }))
                        .is_ok()
                    {
                        // The writer decrements `inflight` once per processed
                        // request, markers included.
                        crate::metrics::inflight_inc();
                    }
                }
                None => {
                    forward_shared_marker(&Some(Arc::clone(cell)), self.partition_id, Some(marker))
                }
            }
            return true;
        }
        let Some(exporter) = self.exporter.as_ref() else {
            return false;
        };
        let _ = exporter.send(marker);
        true
    }

    /// The read-model exporter sender currently wired to this journal's
    /// partition, if any (the shared writer's cell entry, or this journal's
    /// own). Lets a caller re-wire the exporter (e.g. a test holding the
    /// projection back) and restore it afterwards.
    pub fn exporter_sender(&self) -> Option<(Sender<ExportBatch>, Arc<AtomicU64>)> {
        if let Some(cell) = self.shared_exporter.as_ref() {
            return cell
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&self.partition_id)
                .cloned();
        }
        self.exporter
            .as_ref()
            .map(|tx| (tx.clone(), Arc::new(AtomicU64::new(0))))
    }

    /// A **durability barrier** for a command that produced no events (#1181):
    /// the returned [`Commit`] resolves only after every write already enqueued
    /// on this journal's writer is durable (written and fsynced). An idempotent
    /// settlement replay applies with an empty event batch — nothing new to
    /// persist — but it must not be acknowledged before the ORIGINAL
    /// settlement it restates is durable: a crash in between would lose a
    /// settlement the worker was told succeeded, and the job would re-execute.
    /// The barrier rides the writer's strictly ordered queue (an empty write
    /// request), so it joins the same group-commit batch as the still-pending
    /// original and resolves with it. An in-memory journal (no writer) is
    /// already durable, so the barrier is ready immediately; a durable journal
    /// whose writer is GONE fails closed — the barrier never enqueued, so it
    /// reports [`Commit::failed`] (never durable, #1582).
    pub fn barrier(&self) -> Commit {
        self.barrier_with(false)
    }

    /// [`barrier`](Self::barrier); with `sync` it settles only after an fsync,
    /// also in `async` durability mode.
    fn barrier_with(&self, sync: bool) -> Commit {
        if self.fenced {
            // A fenced journal's live state may hold non-durable effects
            // (#1405, #2447): a barrier must not report them settled.
            return Commit::failed();
        }
        let Some(writer) = self.writer.as_ref() else {
            // No writer: trivially durable only when this journal never
            // persisted (in-memory); a durable journal whose writer was killed
            // must not report a barrier it never enqueued as settled.
            return if self.durable {
                Commit::failed()
            } else {
                Commit::ready()
            };
        };
        let (ack, rx) = oneshot::channel();
        match writer.send(WriterMsg::Write(WriteRequest {
            bytes: Vec::new(),
            events: 0,
            partition: self.partition_id,
            events_arc: None,
            marker: None,
            sync,
            ack,
        })) {
            Ok(()) => {
                // The writer decrements `inflight` by one per processed
                // request, barriers included — account for it on enqueue.
                crate::metrics::inflight_inc();
                Commit(CommitInner::Pending(rx))
            }
            // The writer thread is gone (shutting down): the barrier never
            // enqueued, so it must not report durable (#1582) — `wait` still
            // resolves immediately, so callers never hang.
            Err(_) => Commit::failed(),
        }
    }

    /// Serializes `events` for the durable writer and forwards them to the
    /// read-model exporter, returning a [`Commit`] that resolves once they are
    /// fsynced. The events are shared via `Arc`, so the exporter handoff is a
    /// refcount bump rather than a deep copy of the (up to 50 KB) payloads — the
    /// single command thread never clones them. Empty batches and in-memory
    /// journals are already durable, so they return a ready commit.
    /// #2847: the single counting step for job-lock expiries — feeds the
    /// process-global metric and this journal's own tally.
    fn record_job_lock_expirations(&mut self, events: &[Event]) {
        let n = crate::metrics::record_job_lock_expirations(events);
        self.job_lock_expirations = self.job_lock_expirations.saturating_add(n);
    }

    fn persist(&mut self, events: &Arc<Vec<Event>>) -> Result<Commit, EngineError> {
        self.persist_with(events, None)
    }

    /// THE fenced-write choke point (#2447): every engine mutation on this
    /// journal — a command apply, a timer tick, a deployment install, a lease
    /// recovery, an incident — is admitted here first, and every durable write
    /// passes it again inside [`persist_with`](Self::persist_with). Once the
    /// journal is fenced (an aborted Raft entry, #1405, or a refused non-Raft
    /// batch) its live state is ahead of the durable log, so the partition is
    /// OUT OF SERVICE: nothing may mutate it or report a write durable until it
    /// is rebuilt from disk. The refusal is a typed, retryable
    /// [`EngineError::PartitionFenced`] (503 on every surface), and the
    /// `#[must_use]` `Result` makes the compiler flag any caller that would
    /// drop it and act as if the mutation happened.
    #[must_use = "a fenced journal refused the mutation; the caller must not act as if it happened"]
    fn admit_write(&self) -> Result<(), EngineError> {
        if self.refuses_writes() {
            return Err(EngineError::PartitionFenced {
                partition: self.partition_id,
            });
        }
        Ok(())
    }

    /// [`persist`](Self::persist) for one command's events carrying its
    /// `operationReference` (#1556), journaled on every record.
    fn persist_with(
        &mut self,
        events: &Arc<Vec<Event>>,
        operation_reference: Option<i64>,
    ) -> Result<Commit, EngineError> {
        // A fenced journal (#1405, or a refused batch below) holds live state
        // the log never saw: no further write may report durable.
        self.admit_write()?;
        if events.is_empty() {
            return Ok(Commit::ready());
        }

        // Build (and atomically frame) the durable bytes BEFORE exporting: an
        // oversized batch is refused below, and a refused write must never be
        // projected into the read model (#2447 review) — the same order
        // `commit_raft_entry` uses (frame first, then export).
        let framed = if self.writer.is_some() {
            // The shared multi-partition segmented writer records each event line
            // with its GLOBAL write-partition tag (`<partition>\t<json>`), so
            // recovery can demultiplex by the partition that actually produced the
            // write rather than by the event's key. This matters for a clustered
            // node's durable replicated `ProcessDeployed`: it is journaled under the
            // node's first-owned partition but keyed to the deployment partition (0),
            // which a node not owning partition 0 could not otherwise route back. The
            // single-partition / legacy / in-memory paths keep the bare `<json>` line
            // format (their reader does not expect a tag).
            let refs = match operation_reference {
                Some(_) => vec![operation_reference; events.len()],
                None => Vec::new(),
            };
            let bytes = self.serialize_events(events, &refs);
            // On EVERY durable writer — the segmented log and the legacy
            // single-file journal alike (`NANOBPMN_JOURNAL_SEGMENTED=0`), whose
            // reader is frame-aware too — a multi-event batch is ONE atomic
            // frame (#2447 review, as `commit_raft_entry` does for a Raft
            // entry): a torn tail then drops the command's records whole, so
            // recovery never keeps a decision while losing the records that
            // follow it (e.g. a deletion abort without its queued fence
            // releases). An oversized batch fails closed rather than splitting
            // into non-atomic writes.
            let bytes = if events.len() > 1 {
                let compress = self.seg.as_ref().is_some_and(|s| s.compress);
                match crate::seglog::frame_atomic(&bytes, events.len() as u64, compress) {
                    Ok(frame) => frame,
                    Err(e) => {
                        tracing::error!("refusing a non-atomic journal batch write: {e}");
                        // The engine already applied these events, so live state
                        // now holds effects the log never saw. FENCE the journal
                        // (as `abort_raft_entry` does, #1405): every later
                        // command, write, barrier and snapshot fails closed until
                        // it is rebuilt from disk, so an eventless retry or the
                        // outbox drainer can never report the refused batch
                        // durable (#2447 review).
                        self.fenced = true;
                        return self.admit_write().map(|()| Commit::failed());
                    }
                }
            } else {
                bytes
            };
            Some(bytes)
        } else {
            None
        };

        // Forward to the read-model exporter in command order (the actor applies
        // commands serially). Independent of disk persistence, so the in-memory
        // journal still feeds an in-memory read store. `Arc::clone` is cheap.
        //
        // A segmented shared-writer-backed journal does NOT forward here: its
        // writer forwards in fsync (log) order via the exporter cell (see
        // `set_exporter`), so `exported_position` stays a true global prefix
        // across partitions. Forwarding here too would double-project.
        let shared_backed = self.shared_exporter.is_some();
        if !shared_backed && self.exporter.is_some() {
            // Non-shared path (in-memory / legacy single-file): forward with a
            // zero byte estimate — this path has no exporter-queue backpressure
            // gauge, so it never accounts (and never sheds) here.
            let batch = self.local_export_batch(events);
            if let Some(exporter) = self.exporter.as_ref() {
                let _ = exporter.send(batch);
            }
        }

        let Some(bytes) = framed else {
            // No writer: trivially durable only for a journal that never
            // persisted (in-memory); a durable journal whose writer is gone
            // must not report the write it never enqueued as durable (#1582).
            return Ok(if self.durable {
                Commit::failed()
            } else {
                Commit::ready()
            });
        };
        Ok(self.send_write(bytes, events, shared_backed))
    }

    /// Serializes `events` to the journal's newline-terminated record format
    /// (`<partition>\t<json>` on the shared multi-partition writer, bare
    /// `<json>` otherwise — see [`persist`](Self::persist)).
    ///
    /// Each line is a record envelope ([`encode_record_json`], #1556):
    /// `refs[i]` is event `i`'s `operationReference`; a missing entry (e.g. an
    /// empty `refs`) means none, which journals the legacy bare-`Event` line.
    fn serialize_events(&self, events: &[Event], refs: &[Option<i64>]) -> Vec<u8> {
        let tagged = self.shared_exporter.is_some();
        let mut bytes = Vec::new();
        for (i, event) in events.iter().enumerate() {
            if tagged {
                bytes.extend_from_slice(self.partition_id.to_string().as_bytes());
                bytes.push(b'\t');
            }
            // expect_used: `Event`'s serde derive is total (every field is a
            // serializable value type), so serialization cannot fail; `persist`
            // returns a `Commit` (no error channel), so there is no typed path
            // to propagate through here.
            #[allow(
                clippy::expect_used,
                reason = "Event serialization is total (serde derive over value types); Commit carries no error channel"
            )]
            let line = encode_record_json(event, refs.get(i).copied().flatten())
                .expect("event serializes");
            bytes.extend_from_slice(line.as_bytes());
            bytes.push(b'\n');
        }
        bytes
    }

    /// Hands already-serialized `bytes` (carrying `events`) to the writer and
    /// returns their durability barrier.
    fn send_write(&self, bytes: Vec<u8>, events: &Arc<Vec<Event>>, shared_backed: bool) -> Commit {
        let Some(writer) = self.writer.as_ref() else {
            // As in `persist`: only an in-memory journal is trivially durable
            // with no writer; a durable journal whose writer is gone fails
            // closed (#1582).
            return if self.durable {
                Commit::failed()
            } else {
                Commit::ready()
            };
        };
        let (ack, rx) = oneshot::channel();
        let events_count = events.len();
        let bytes_len = bytes.len();
        // Only the segmented shared-writer path needs the events Arc (for
        // log-order exporter forwarding) and partition tagging; everything else
        // leaves `events_arc` `None` to avoid an extra refcount/clone.
        let events_arc = shared_backed.then(|| Arc::clone(events));
        match writer.send(WriterMsg::Write(WriteRequest {
            bytes,
            events: events_count,
            partition: self.partition_id,
            events_arc,
            marker: None,
            sync: false,
            ack,
        })) {
            Ok(()) => {
                crate::metrics::inflight_inc();
                crate::metrics::journal_inflight_add(bytes_len);
                Commit(CommitInner::Pending(rx))
            }
            // The writer thread is gone (shutting down): the write never
            // enqueued, so it must not report durable (#1582) — `wait` still
            // resolves immediately, so callers never hang.
            Err(_) => Commit::failed(),
        }
    }

    /// Applies a durable command at logical instant `now`, journaling its events
    /// on success. Returns the events (shared via `Arc` with the read-model
    /// exporter) and a [`Commit`] the caller should await before acknowledging the
    /// request. Mirrors [`Engine::apply_command_at`].
    ///
    /// Under a Raft entry ([`begin_raft_entry`](Self::begin_raft_entry)) the
    /// events are BUFFERED, not written, and the returned [`Commit`] is
    /// already-ready: the entry's single durable barrier is the one
    /// [`commit_raft_entry`](Self::commit_raft_entry) returns (#1405).
    pub fn apply_command_at(
        &mut self,
        command: Command,
        now: u64,
    ) -> Result<(Arc<Vec<Event>>, Commit), EngineError> {
        self.apply_command_ref_at(command, now, None)
    }

    /// [`apply_command_at`](Self::apply_command_at) for a command carrying a
    /// caller `operationReference` (#1556): the engine stamps it on every
    /// record the command produces
    /// ([`Engine::apply_command_records_at`](nanobpmn_engine_core::Engine::apply_command_records_at))
    /// and the journal persists each as the record envelope.
    pub fn apply_command_ref_at(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
    ) -> Result<(Arc<Vec<Event>>, Commit), EngineError> {
        self.apply_command_stamped_at(command, now, operation_reference, &BTreeMap::new())
    }

    /// [`apply_command_ref_at`](Self::apply_command_ref_at) with the proposing
    /// leader's per-job terminal-deadline stamps (#1570) for soft-activated
    /// jobs that `command` may terminate by cascade.
    pub fn apply_command_stamped_at(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        terminal_deadlines: &BTreeMap<Key, u64>,
    ) -> Result<(Arc<Vec<Event>>, Commit), EngineError> {
        // #2700: the caller of the engine job (or task) applying it; `None`
        // for engine-generated work outside any request scope.
        let caller = crate::caller_scope::engine_caller();
        self.apply_command_attributed_at(
            command,
            now,
            operation_reference,
            terminal_deadlines,
            caller.as_ref(),
        )
    }

    /// [`apply_command_ref_at`](Self::apply_command_ref_at) for a command
    /// carrying its authenticated caller (#2700): the engine records it once,
    /// as the command's lead record
    /// ([`Engine::apply_command_records_attributed_at`](nanobpmn_engine_core::Engine::apply_command_records_attributed_at)),
    /// which this journal persists and exports like any other record.
    pub fn apply_command_caller_ref_at(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        caller: Option<&nanobpmn_engine_core::CallerClaims>,
    ) -> Result<(Arc<Vec<Event>>, Commit), EngineError> {
        self.apply_command_attributed_at(
            command,
            now,
            operation_reference,
            &BTreeMap::new(),
            caller,
        )
    }

    /// [`apply_command_stamped_at`](Self::apply_command_stamped_at) with the
    /// command's authenticated caller (#2700); the one journal apply body
    /// every variant delegates to.
    pub fn apply_command_attributed_at(
        &mut self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        terminal_deadlines: &BTreeMap<Key, u64>,
        caller: Option<&nanobpmn_engine_core::CallerClaims>,
    ) -> Result<(Arc<Vec<Event>>, Commit), EngineError> {
        // Environmental + retryable: a peer (or this replica once rebuilt
        // from its journal) applies the command; this one must not (#1405).
        self.admit_write()?;
        self.ensure_resident_for_command(&command)?;
        self.arm_apply_semantics(&command);
        let usage_armed = self.arm_local_usage_metrics_activation();
        // Commands whose eventless success restates an earlier write: a job
        // settlement replay (#1181), or a deduplicated routed redelivery
        // (#1497) whose original delivery may still be in flight.
        // A retried per-partition resource-deletion copy (#1954) likewise.
        let settles_job = command.eventless_success_restates_earlier_write();
        // A STAMPED orphan quarantine (#1447) settles this replica's pending
        // report for the key once it applies — unless it applies SUPERSEDED
        // (#1607 review), in which case the report stays pending for the
        // reissue. The decision is taken after the apply, from its events.
        let orphan_settled = match &command {
            Command::QuarantineOffheapOrphan {
                instance_key,
                stamp: Some(_),
            } => Some(*instance_key),
            _ => None,
        };
        let audited = self.audited_rejection(&command, caller);
        // #3209: resident state cannot prove a draining definition has no
        // cold instance, so a hosted engine never finalizes a drained
        // deletion inline; the host proposes the live-gated
        // `FinalizeResourceDeletion` (paged witness) instead. Re-asserted on
        // every apply, so a replaced or restored engine cannot miss it.
        self.engine.set_inline_drain_finalize(false);
        let records = self.engine.apply_command_records_attributed_at(
            command,
            now,
            operation_reference,
            terminal_deadlines,
            caller,
        );
        // The latch armed for THIS timed apply ends with it, landed or not,
        // so a rejected command never lends it to a later untimed apply.
        self.disarm_local_usage_metrics_activation(usage_armed);
        let records = match records {
            Ok(records) => records,
            Err(e) => {
                if let Some(rejection) = audited {
                    rejection.record(now);
                }
                return Err(e);
            }
        };
        // #2578 review: persist the EFFECTIVE reference the engine stamped,
        // not the caller's argument — a tick-proposed `ContinueFanout` chunk
        // passes `None` but runs under its originating command's reference.
        // `stamp_all` stamps one value on every record, so the first record's
        // is the batch's; an eventless batch persists nothing.
        let operation_reference = records
            .first()
            .map_or(operation_reference, |record| record.operation_reference);
        let events = Arc::new(
            records
                .into_iter()
                .map(|record| record.event)
                .collect::<Vec<_>>(),
        );
        // A superseded orphan stamp (#1587 review) applied: the report is still
        // pending, so re-enqueue it (out of `in_flight`) for a FRESH stamp at
        // the allocator's now-current position: clear the in-flight marker,
        // then re-drain through the GATED backlog drain (#1607 review) — it
        // proposes only on the leader with a wired sink, and only keys not
        // already in flight, so followers never propose and a key is never
        // queued twice.
        //
        // Settlement is decided AFTER the apply (#1607 review): a superseded
        // stamp must NOT settle — `settle_orphan_report` would remove the
        // backlog entry, and the queued retry would then get `None` from
        // `orphan_pending_stamp` and be discarded, losing the loss report. So
        // a stamped quarantine settles only when it did NOT supersede.
        let mut superseded = false;
        for event in events.iter() {
            if let Event::OrphanStampSuperseded { instance_key, .. } = event {
                superseded = true;
                self.orphan_stamp_superseded(*instance_key);
            }
        }
        // #2847: durable lock expiries are counted here, the one journal
        // apply body every command goes through.
        self.record_job_lock_expirations(&events);
        if let Some(key) = orphan_settled
            && !superseded
        {
            self.settle_orphan_report(key);
        }
        if superseded {
            self.drain_orphan_backlog();
        }
        let mut activated: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Event::JobActivated { job_key, .. } => self.engine.activated_job(*job_key),
                _ => None,
            })
            .collect();
        self.rehydrate_activated_variables(&mut activated);
        if let Some(buffer) = self.raft_entry.as_mut() {
            // Raft entry (#1405): buffer for the entry's atomic frame. No
            // spill either — spilling state whose events are not yet durable
            // would let the off-heap store run ahead of the journal; the
            // deferred `maybe_spill` runs in `commit_raft_entry`.
            buffer.0.extend(events.iter().cloned());
            buffer
                .1
                .extend(std::iter::repeat_n(operation_reference, events.len()));
            // Charge the spill backstop's skip window per command even though
            // the entry checks once at commit: a batched entry can create many
            // spill candidates (#2866 review).
            self.spill_check_skip = self.spill_check_skip.saturating_sub(1);
            self.charge_spill_window(&events);
            return Ok((events, Commit::ready()));
        }
        // An eventless success (an idempotent settlement replay, #1181) has
        // nothing new to persist, but acknowledging it must still wait until
        // the ORIGINAL settlement it restates is durable — otherwise a crash
        // loses an acknowledged settlement and the job re-executes. `persist`
        // short-circuits empty batches to a ready commit, so take a writer
        // barrier instead: it resolves once every write enqueued before it
        // (the original included) is fsynced.
        // Only settlement commands can be idempotent replays; any other eventless
        // no-op (e.g. an idle expiry sweep) keeps its ready commit so it costs
        // no fsync and no commit statistics.
        let commit = if events.is_empty() && settles_job {
            self.barrier()
        } else {
            // A write refused here fences the journal and fails the command
            // as an apply ERROR, not a `Failed` commit (#2447 review): callers
            // that only `wait()` would otherwise report success and route
            // events that were never journaled.
            self.persist_with(&events, operation_reference)?
        };
        self.charge_spill_window(&events);
        self.maybe_spill();
        Ok((events, commit))
    }

    /// Arms entry-level atomicity for one committed Raft entry (#1405): until
    /// [`commit_raft_entry`](Self::commit_raft_entry) or
    /// [`abort_raft_entry`](Self::abort_raft_entry), applied commands buffer
    /// their events instead of journaling them.
    pub fn begin_raft_entry(&mut self) {
        self.raft_entry = Some((Vec::new(), Vec::new()));
        // Per entry, so neither a snapshot install (a new engine) nor an
        // exporter attached or detached later can leave the flag stale.
        self.engine.set_track_ended_vars(!self.has_exporter());
    }

    /// The recent instance ends of this partition (#4716), shared with whoever
    /// must [`hold`](crate::ended_watch::EndedInstances::hold) them.
    pub fn ended_instances(&self) -> &Arc<crate::ended_watch::EndedInstances> {
        &self.ended
    }

    /// Watches for the end of `instance_key` (#4716). Resolves at once when it
    /// already ended: with its final variables while its end is recent, else
    /// from the terminal shell, without them. Runs on the engine actor, so no
    /// end can fall between the check and the registration.
    pub fn watch_ended(&self, instance_key: Key) -> crate::ended_watch::EndedWatch {
        let shell = self
            .engine
            .state()
            .instances
            .get(&instance_key)
            .and_then(|i| match i.state {
                ProcessInstanceState::Completed => Some(true),
                ProcessInstanceState::Terminated => Some(false),
                _ => None,
            });
        let mut watch = crate::ended_watch::EndedInstances::watch(&self.ended, instance_key, shell);
        watch.resident = self.engine.instance(instance_key).is_some()
            || self
                .cold
                .as_ref()
                .is_some_and(|cold| cold.index.contains(instance_key));
        watch
    }

    /// Journals the armed Raft entry as ONE atomic frame (#1405): every
    /// buffered event followed by an [`Event::RaftEntryApplied`] record for
    /// `index` (`raft_state` is the replication layer's opaque log-id +
    /// membership), with a single durability barrier. A torn frame is dropped
    /// whole on recovery, so a crash can never keep part of an entry. Returns
    /// the entry's events (the record included, for log-order export) and the
    /// barrier. Errors — journaling nothing — when the frame would exceed the
    /// frame cap; the caller must fail closed.
    pub fn commit_raft_entry(
        &mut self,
        index: u64,
        raft_state: String,
    ) -> io::Result<(Arc<Vec<Event>>, Commit)> {
        // The envelopes armed for this entry's commands end with it (#2054).
        self.disarm_capability_envelopes();
        if self.fenced {
            self.raft_entry = None;
            return Err(io::Error::other(
                "journal fenced (aborted Raft entry or refused batch write); rebuild from disk (#1405)",
            ));
        }
        let (mut events, refs) = self.raft_entry.take().unwrap_or_default();
        events.push(Event::RaftEntryApplied {
            index,
            raft_state: raft_state.clone(),
            start_dispatch_rr: self.engine.start_dispatch_rr(),
        });
        let events = Arc::new(events);
        let shared_backed = self.shared_exporter.is_some();
        let commit = if self.writer.is_some() {
            let compress = self.seg.as_ref().is_some_and(|s| s.compress);
            let frame = crate::seglog::frame_atomic(
                &self.serialize_events(&events, &refs),
                events.len() as u64,
                compress,
            )?;
            if !shared_backed && self.exporter.is_some() {
                let batch = self.local_export_batch(&events);
                if let Some(exporter) = self.exporter.as_ref() {
                    let _ = exporter.send(batch);
                }
            }
            self.send_write(frame, &events, shared_backed)
        } else {
            // In-memory journal: nothing to frame, but the exporter still sees
            // the entry exactly as `persist` would forward it.
            let _ = refs;
            self.persist(&events)
                .map_err(|e| io::Error::other(e.to_string()))?
        };
        self.ended.record(self.engine.take_ended_vars());
        // Only an ended instance can be deleted, so a deletion follows its end.
        for event in events.iter() {
            if let Event::ProcessInstanceHistoryDeleted { instance_key } = event {
                self.ended.forget(*instance_key);
            }
        }
        self.engine.set_raft_applied(index, raft_state);
        let ledger = self.projection_ledger_at(index);
        ledger.record(
            index,
            events.iter().filter_map(|e| e.terminal_instance_key()),
        );
        if ledger.prune_due() {
            self.prune_projection_ledger();
        }
        self.maybe_spill();
        Ok((events, commit))
    }

    /// The chain digest (ADR 0066 slice 5, #1664) the armed Raft entry at
    /// `index` will record: this replica's chain after its last applied record
    /// folded with exactly the command events the entry buffered — the events
    /// [`commit_raft_entry`](Self::commit_raft_entry) journals ahead of the
    /// `RaftEntryApplied` record. Pure: call it between the entry's commands
    /// and its commit, then carry the result in that commit's `raft_state`.
    ///
    /// `cutover` marks a replicated digest cutover entry (#1692): the chain
    /// re-bases at `index` instead of continuing the previous record's.
    pub fn raft_entry_digest(&self, index: u64, cutover: bool) -> crate::digest::EntryDigest {
        self.sized_raft_entry_digest(index, cutover).0
    }

    /// [`raft_entry_digest`](Self::raft_entry_digest), plus the serialized size
    /// in bytes of the command events the entry buffered.
    pub fn sized_raft_entry_digest(
        &self,
        index: u64,
        cutover: bool,
    ) -> (crate::digest::EntryDigest, u64) {
        let prev = self.engine.raft_applied().map(|(_, state)| state.as_str());
        let events: &[Event] = self
            .raft_entry
            .as_ref()
            .map(|(events, _)| events.as_slice())
            .unwrap_or(&[]);
        // The cursor `commit_raft_entry` journals in the same frame (#1664
        // review): it is replayed state, so it is part of the chain.
        let rr = self.engine.start_dispatch_rr();
        crate::digest::sized_entry_digest(prev, index, rr, events, cutover)
    }

    /// TEST-ONLY divergence injection (#1664): perturbs THIS replica's
    /// recorded chain, as if a non-deterministic input had made it journal
    /// different bytes for its last applied entry. The next entry's digest then
    /// folds from the perturbed value, so a peer comparing at that index sees a
    /// mismatch — exactly what a real divergence looks like on the wire.
    /// TEST-ONLY rolling-upgrade simulation (#1692): drops THIS replica's
    /// recorded chain from its last applied record, exactly as if it had run a
    /// pre-#1664 binary until now and was just upgraded in place — its next
    /// folded entry re-bases the chain at that entry's own index, so it no
    /// longer shares a base with replicas that hashed from genesis.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn drop_chain_for_test(&mut self) {
        if let Some((index, state)) = self.engine.raft_applied().cloned()
            && let Ok(serde_json::Value::Object(mut v)) = serde_json::from_str(&state)
        {
            v.remove("digest");
            self.engine
                .set_raft_applied(index, serde_json::Value::Object(v).to_string());
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn perturb_chain_for_test(&mut self) {
        if let Some((index, state)) = self.engine.raft_applied().cloned()
            && let Ok(mut v) = serde_json::from_str::<serde_json::Value>(&state)
        {
            let mut d = crate::digest::next_entry_digest(Some(&state), index, 0, &[]);
            d.chain.hash[0] ^= 0xff;
            if let Ok(dv) = serde_json::to_value(d) {
                v["digest"] = dv;
                self.engine.set_raft_applied(index, v.to_string());
            }
        }
    }

    /// Disarms the Raft entry WITHOUT journaling anything (#1405): the entry
    /// failed closed on an environmental error. The live engine state may hold
    /// the entry's partial, non-durable effects; the replica must shut down and
    /// rebuild from the durable journal, which never saw them.
    pub fn abort_raft_entry(&mut self) {
        self.disarm_capability_envelopes();
        self.raft_entry = None;
        self.engine.set_track_ended_vars(false);
        self.fenced = true;
    }

    /// Whether this journal is fenced after an aborted Raft entry (#1405) or a
    /// refused non-Raft batch write (#2447); see the
    /// `fenced` field.
    pub fn is_fenced(&self) -> bool {
        self.fenced
    }

    /// Whether [`admit_write`](Self::admit_write) refuses every mutation now:
    /// the journal is fenced, or held for a planned handover (#4333). The
    /// clock tick skips such a journal.
    pub fn refuses_writes(&self) -> bool {
        self.fenced || self.held
    }

    /// Starts a planned handover's write pause (#4333, ADR 0074 S1): journals
    /// every soft activation grant, so none is lost to the next leader, then
    /// refuses every later mutation. The returned commit settles once
    /// everything this journal ever accepted is fsynced, also in `async`
    /// durability mode; the journal's end is the fence position from then on.
    /// Repeating it while held only waits.
    pub fn hold_for_handover(&mut self) -> Result<Commit, EngineError> {
        if !self.held {
            let grants = Arc::new(self.engine.soft_activation_events());
            self.persist(&grants)?.detach();
            self.held = true;
        }
        Ok(self.barrier_with(true))
    }

    /// Lifts [`hold_for_handover`](Self::hold_for_handover): the handover was
    /// aborted before its fence. A fenced (poisoned) journal stays fenced.
    pub fn release_handover_hold(&mut self) {
        self.held = false;
    }

    /// The live engine's [`HandoverDigests`](nanobpmn_engine_core::digest::HandoverDigests)
    /// with the job locks held past `locks_at`, instances held off-heap
    /// included; `None` when one cannot be read. It
    /// reads those one at a time and no spilled variables, which it does not
    /// cover, so its memory does not grow with the backlog.
    pub fn handover_digests(
        &self,
        locks_at: u64,
    ) -> Option<nanobpmn_engine_core::digest::HandoverDigests> {
        let mut digest = nanobpmn_engine_core::digest::HandoverDigest::new(locks_at);
        let cold = self.cold.as_ref();
        let held = |key| cold.is_some_and(|c| c.index.contains(key));
        digest.add_engine(&self.engine, &held).ok()?;
        if let Some(cold) = cold {
            for key in cold.index.keys() {
                match cold.store.try_get_cold(key) {
                    Ok(Some(instance)) => digest.add_instance(&instance).ok()?,
                    row => {
                        let error = row.err().map(|e| e.to_string());
                        tracing::error!(
                            instance_key = key,
                            ?error,
                            "no go-live: a cold instance is lost or unreadable"
                        );
                        return None;
                    }
                }
            }
        }
        Some(digest.finish())
    }

    /// Marks (or clears) divergence-recovery mode (#1608 review, #1701) —
    /// see the `divergence_recovery` field. The Raft layer sets it when a
    /// recovery-only receiver boots over a divergence marker and clears it
    /// once the leader's authoritative snapshot is adopted and checkpointed.
    pub fn set_divergence_recovery(&mut self, recovering: bool) {
        self.divergence_recovery = recovering;
    }

    /// The last Raft applied-entry record this journal wrote or recovered
    /// (#1405): `(raft log index, opaque replication state)`.
    pub fn raft_applied(&self) -> Option<(u64, String)> {
        self.engine.raft_applied().cloned()
    }

    /// The authoritative ownership tuple `(element_id, process_instance_key)` of
    /// the agent instance identified by `agent_instance_key`, resolved on the
    /// engine thread against primary state. The REST `PATCH` handler uses it to
    /// fill the ownership assertion [`Command::UpdateAgentInstance`] requires but
    /// the 8.10 request body omits, without racing the read-model projection.
    pub fn agent_instance_ownership(
        &self,
        agent_instance_key: Key,
    ) -> Option<(nanobpmn_engine_core::ElementId, Key)> {
        self.engine.agent_instance_ownership(agent_instance_key)
    }

    /// #2705: the `FAIL` audit entry a rejection of `command` by `caller`
    /// writes, captured BEFORE the apply (the owning instance is resolved from
    /// the pre-apply state). `None` for an unattributed or unaudited command,
    /// so nothing else pays the clone. Every journal apply path records its
    /// rejections through this one helper (#2815).
    fn audited_rejection<'c>(
        &self,
        command: &Command,
        caller: Option<&'c nanobpmn_engine_core::CallerClaims>,
    ) -> Option<AuditedRejection<'c>> {
        match (caller, &self.audit_store) {
            (Some(caller), Some(store))
                if nanobpmn_read_model::audit_log::audit_descriptor(command.kind()).is_some() =>
            {
                // The instance the entry is about: the owner of the command's
                // keyed target, else the instance the command itself names
                // (a cancel, suspension, ...). Its definition is read from the
                // engine NOW: the read model trails it, so its instance row
                // may be missing, deleted, or still pre-migration (#2815).
                let owner = self
                    .engine
                    .command_target_instance(command)
                    .or_else(|| {
                        nanobpmn_read_model::audit_log::AuditFacts::of_command(command)
                            .process_instance_key
                    })
                    .map(|key| nanobpmn_read_model::audit_log::AuditOwner {
                        instance_key: key,
                        definition: self
                            .engine
                            .instance(key)
                            .filter(|i| i.process_definition_key != 0)
                            .map(|i| (i.process_definition_key, i.process_id.clone())),
                    });
                Some(AuditedRejection {
                    owner,
                    command: command.clone(),
                    caller,
                    store: Arc::clone(store),
                })
            }
            _ => None,
        }
    }

    /// Read-only authorization preflight of `command` for `caller` (#2703
    /// review), audited exactly as the journaled apply audits a rejection:
    /// a refused caller leaves the same `FAIL` entry its deciding command
    /// would have, through the one [`audited_rejection`](Self::audited_rejection)
    /// path. Nothing is applied or journaled.
    pub fn preflight_authorization_audited(
        &self,
        command: &Command,
        caller: Option<&nanobpmn_engine_core::CallerClaims>,
    ) -> Result<(), EngineError> {
        let verdict = self.engine.preflight_authorization(command, caller);
        if verdict.is_err()
            && let Some(rejection) = self.audited_rejection(command, caller)
        {
            // The host clock, as `apply_command` stamps a rejection: preflight
            // never advances the engine clock (the last applied command's).
            rejection.record(now_millis());
        }
        verdict
    }

    /// Applies a durable command using the engine's current clock, journaling its
    /// events on success. Mirrors [`Engine::apply_command`].
    pub fn apply_command(
        &mut self,
        command: Command,
    ) -> Result<(Arc<Vec<Event>>, Commit), EngineError> {
        self.admit_write()?;
        self.ensure_resident_for_command(&command)?;
        self.arm_apply_semantics(&command);
        // #2700: the ambient caller, as for every other apply.
        let caller = crate::caller_scope::engine_caller();
        let audited = self.audited_rejection(&command, caller.as_ref());
        // #3209: as on the shared apply body, a hosted engine never
        // finalizes a drained deletion inline (a cold instance may remain).
        self.engine.set_inline_drain_finalize(false);
        let events = match self
            .engine
            .apply_command_attributed(command, caller.as_ref())
        {
            Ok(events) => Arc::new(events),
            Err(e) => {
                if let Some(rejection) = audited {
                    // The engine's logical clock is the last supplied time
                    // (zero on a fresh engine), so this node-local entry is
                    // stamped with wall-clock time instead (#2815).
                    rejection.record(now_millis());
                }
                return Err(e);
            }
        };
        // #2847: this entry point bypasses the shared apply body, so it
        // counts its own lock expiries.
        self.record_job_lock_expirations(&events);
        let commit = self.persist(&events)?;
        self.charge_spill_window(&events);
        self.maybe_spill();
        Ok((events, commit))
    }

    /// [`apply_command`](Self::apply_command) followed by
    /// [`Commit::blocking_wait`]: the journal writer has *settled* this
    /// command's write when this returns. Settled is not "confirmed on disk":
    /// `blocking_wait` treats a failed commit and a closed acknowledgement
    /// channel as settled, and in async durability mode the acknowledgement is
    /// page-cache admission, not fsync — so `Ok(events)` reports the engine
    /// command's outcome, not confirmed persistence. The canonical form for synchronous callers (tests, tooling) that
    /// do not need to overlap the write with other work — discarding the commit
    /// instead is the #1477 race, and trips the `Commit` drop bomb (#1855).
    /// Must NOT be called from within an async runtime (use `apply_command`
    /// and `.wait().await` there).
    pub fn apply_synced(&mut self, command: Command) -> Result<Arc<Vec<Event>>, EngineError> {
        let (events, commit) = self.apply_command(command)?;
        commit.blocking_wait();
        Ok(events)
    }

    /// Per-command variable-spill check. Sheds the oldest backlog's variables to
    /// the spill store when the resident spill-candidate set exceeds the mode's
    /// per-command cap (the fixed budget in `Budget` mode, or the emergency
    /// `hard_cap` in `Adaptive` mode). The variables are already durable in the
    /// journal, so a spill write that is later lost is reconstructable — it is a
    /// cache, not a system of record, which makes the exact shed timing a soft
    /// bound we can amortise.
    ///
    /// Hot-path cost: an O(1) resident-count guard skips everything while the
    /// whole resident set fits the cap (the steady state — and in `Adaptive` mode
    /// the normal case, since its real trigger is the RSS sweep). Once
    /// persistently over the cap, the precise O(N) spillable scan/shed runs only
    /// once every [`SPILL_CHECK_INTERVAL`] commands rather than on every apply, so
    /// a deep backlog no longer pays an O(N) scan per command (which was quadratic
    /// in the backlog and drove congestion collapse).
    /// Approximate resident variable-payload bytes held by this partition's
    /// instances (spilled instances contribute ~0). Attribution gauge for the
    /// burst RSS balloon — see [`Engine::resident_variable_bytes`]. O(N); called
    /// off the hot path by the mem-pressure sampler.
    pub fn resident_variable_bytes(&self) -> u64 {
        self.engine.resident_variable_bytes()
    }

    /// The skip window counts commands: buffered Raft-entry commands charge it
    /// as they apply, so a batched entry cannot slip many new candidates past
    /// one check (#2866 review).
    fn maybe_spill(&mut self) {
        if self.fenced {
            return;
        }
        let Some(cap) = self
            .spill
            .as_ref()
            .and_then(|vs| vs.trigger.per_command_cap())
        else {
            return;
        };
        // O(1) fast path: spill candidates are a subset of resident instances, so
        // when the resident set already fits the cap nothing can be over it.
        if self.engine.resident_instance_count() <= cap {
            self.spill_check_skip = 0;
            self.spill_shed_resume = None;
            return;
        }
        // Over the cheap bound: amortise the precise scan/shed across commands,
        // unless candidate additions (`spill_charge`) have used up its headroom.
        if self.spill_check_skip > 0 && self.spill_charge <= self.spill_allowance {
            self.spill_check_skip -= 1;
            return;
        }
        // Continue an unfinished chunked shed without re-counting (#2879): the
        // candidates left after the last chunk plus the window's charge bound the
        // current count from above.
        // A resumed chunk also sheds the window's additions (#2879 review); a
        // fresh scan measured them already.
        let (resident, from, plan_target, skip, added) = match self.spill_shed_resume.take() {
            Some(r) => (
                r.remaining.saturating_add(self.spill_charge),
                r.from,
                r.target,
                r.skip,
                self.spill_charge,
            ),
            None => {
                self.spill_scans = self.spill_scans.saturating_add(1);
                let resident = self.engine.spill_candidate_count();
                let (target, skip) = spill_backstop_plan(cap, resident);
                // #3188: lets a perf rerun see the backstop's scan cadence
                // (`RUST_LOG=nano_server_storage::journal=debug`).
                tracing::debug!(
                    scans = self.spill_scans,
                    instances = self.engine.resident_instance_count(),
                    candidates = resident,
                    target,
                    skip,
                    "var-spill backstop full scan"
                );
                (resident, Key::MIN, target, skip, 0)
            }
        };
        // Shed at most one bounded chunk per command (#2879); an unfinished plan
        // re-checks on the next command rather than arming the skip window.
        let (target, more) = spill_backstop_chunk(resident, plan_target, added);
        let (shed, next_from) = self.shed_variables_from(resident, target, from);
        self.spill_last_shed = shed;
        self.spill_shed_checks = self.spill_shed_checks.saturating_add(1);
        let skip = spill_backstop_skip_after(target, resident, skip, shed);
        let remaining = resident.saturating_sub(shed);
        if more && shed >= resident.saturating_sub(target) {
            self.spill_check_skip = 0;
            self.spill_shed_resume = Some(SpillShedResume {
                from: next_from,
                remaining,
                target: plan_target,
                skip,
            });
        } else {
            self.spill_check_skip = skip;
        }
        self.spill_charge = 0;
        self.spill_last_resident = self.engine.resident_instance_count();
        // Charge the window by candidate additions too (#2866 review): one create can
        // add several candidates (parent + called child), so a count of commands
        // alone could let candidates outrun the cap. New instances may consume at
        // most the measured headroom left under the cap before the next scan.
        // A short shed (store writes failed) leaves no headroom to measure; it
        // keeps the plain short retry window rather than rescanning every command.
        // Floored at SPILL_CHECK_INTERVAL (#2866 review): a small or exhausted
        // headroom (zero budget, or a cap's worth of candidates plus empty-variable
        // creates that shed nothing) must not force a full scan on every create.
        let allowance = if remaining > target {
            skip as usize
        } else {
            cap.saturating_sub(remaining)
        }
        .max(SPILL_CHECK_INTERVAL as usize);
        self.spill_allowance = allowance;
    }

    /// Charges one applied command against the backstop skip window (see
    /// `spill_charge`). An instance can only become a spill candidate through
    /// a state change, and every such change emits an event naming it, so the
    /// count of distinct instances the command's events touch bounds the
    /// candidates it added (#2866 review): a released waiter and the child it
    /// creates count as two, while a create emitting hundreds of lifecycle
    /// events for one instance counts as one. Events naming no instance are
    /// charged one each (fail closed). Positive instance growth is a floor, so
    /// evicting terminal shells never masks additions.
    ///
    /// A no-op without a per-command spill cap: [`maybe_spill`] never consumes
    /// the window then, so the event walk would be pure hot-path waste.
    fn charge_spill_window(&mut self, events: &[Event]) {
        if self
            .spill
            .as_ref()
            .and_then(|vs| vs.trigger.per_command_cap())
            .is_none()
        {
            return;
        }
        let now = self.engine.resident_instance_count();
        let growth = now.saturating_sub(self.spill_last_resident);
        self.spill_last_resident = now;
        let touched = spill_touched_instances(events);
        self.spill_charge = self.spill_charge.saturating_add(growth.max(touched));
    }

    /// Ends the backstop skip window so the next command runs a full scan.
    /// Used when the engine is replaced wholesale: the installed state is fully
    /// resident and was never charged against the window (#2866 review).
    fn reset_spill_window(&mut self) {
        self.spill_check_skip = 0;
        self.spill_shed_resume = None;
        self.spill_charge = 0;
        self.spill_allowance = 0;
        self.spill_last_resident = self.engine.resident_instance_count();
    }

    /// Rehydrates `key`'s spilled variables and charges the backstop window
    /// (see `spill_charge`). Every rehydrate outside the shed loop's own
    /// failed-write rollback goes through here.
    fn rehydrate_variables(&mut self, key: Key, variables: Arc<BTreeMap<String, Value>>) {
        self.engine.rehydrate_variables(key, variables);
        self.spill_charge = self.spill_charge.saturating_add(1);
    }

    /// Sheds the oldest spill-candidate instances' variables to disk until the
    /// resident spill-candidate count is back down to `target`. Returns how many
    /// instances were shed. Shared by the per-command cap check and the adaptive
    /// RAM-pressure sweep so the two triggers never diverge on *how* they shed.
    pub(crate) fn shed_variables(&mut self, target: usize) -> usize {
        let resident = self.engine.spill_candidate_count();
        self.shed_variables_from(resident, target, Key::MIN).0
    }

    /// [`shed_variables`](Self::shed_variables) with the spill-candidate count
    /// already measured, so a caller that just counted does not scan twice.
    /// Considers only candidates keyed `>= from`, and also returns the key the
    /// next chunk should continue from (#2879).
    fn shed_variables_from(&mut self, resident: usize, target: usize, from: Key) -> (usize, Key) {
        if resident <= target {
            return (0, from);
        }
        // Lean mode: spill write-through targets the authoritative durable store
        // (the row must be durable before the payload leaves RAM, since the store
        // is the only copy recovery reads). Classic mode uses the destructive
        // spill cache.
        let varstore = self.varstore.clone();
        let spill_store = self.spill.as_ref().map(|vs| Arc::clone(&vs.store));
        if varstore.is_none() && spill_store.is_none() {
            return (0, from);
        }
        let over = resident - target;
        let mut shed = 0;
        let mut next_from = from;
        for key in self.engine.spill_candidates_from(from, over) {
            next_from = key.saturating_add(1);
            if let Some(vars) = self.engine.spill_variables(key) {
                let ok = if let Some(vstore) = varstore.as_ref() {
                    vstore.put_current(self.partition_id, key, &vars).is_ok()
                } else if let Some(spill) = spill_store.as_ref() {
                    // Total: the early return above guarantees at least one of
                    // varstore / spill_store is `Some`; with varstore `None`
                    // here, the spill store is present by construction.
                    spill.put(key, &vars).is_ok()
                } else {
                    false
                };
                if ok {
                    shed += 1;
                } else {
                    // Spill failed: keep the payload resident rather than lose it.
                    self.engine.rehydrate_variables(key, vars);
                }
            }
        }
        (shed, next_from)
    }

    /// Adaptive variable spill — the RAM-pressure tier. Run on the periodic sweep
    /// (alongside [`maybe_cold_spill`](Journal::maybe_cold_spill), and *before* it:
    /// shedding an instance's variables keeps it live and is cheaper than evicting
    /// the whole instance). Only active in [`Adaptive`](VarSpillTrigger::Adaptive)
    /// mode; a no-op otherwise (`Budget`/off self-regulate per command).
    ///
    /// **Memory is the sole trigger.** Spill exists to bound resident memory, so
    /// it fires strictly on measured memory — jemalloc `resident` over the
    /// `high_water` mark, or live system-available memory below `reserve` — and
    /// sheds toward the reclaim target. Instance *count* is deliberately not a
    /// signal: a count is a poor proxy for bytes (N tiny-var instances is trivial
    /// RAM, N large-var instances is not), and steering on it throttles throughput
    /// for a vanity metric. A large but *stable* working set below the mark keeps
    /// every variable resident at full throughput.
    ///
    /// Once over the mark it sheds the oldest active-backlog variables in batches
    /// — compacting and purging between batches so the reading reflects the shed —
    /// until resident memory falls under the reclaim target or nothing spillable
    /// remains. There is no RSS-delta bail: under concurrent inbound allocation a
    /// shed batch may not visibly drop RSS even though it helped, so the loop
    /// steers to the memory target and stops only when genuinely under it (or out
    /// of candidates). A single up-front byte check
    /// ([`VAR_SPILL_MIN_RELIEF_DIVISOR`]) skips the sweep when variables are too
    /// small a fraction of the overshoot to matter, so a tiny-payload backlog is
    /// not thrashed for negligible relief.
    pub fn maybe_var_spill_pressure(&mut self) {
        if self.fenced {
            return;
        }
        let (floor, high, low, reserve) = match self.spill.as_ref().map(|vs| &vs.trigger) {
            Some(VarSpillTrigger::Adaptive {
                floor,
                high_water,
                low_water,
                reserve,
                ..
            }) if *high_water > 0 => (*floor, *high_water, *low_water, *reserve),
            _ => return,
        };
        let Some(resident) = crate::memory::resident_bytes() else {
            return;
        };
        let resident = resident as u64;

        // Pure memory trigger: resident heap over the high-water OOM mark, or live
        // system-available memory below the reserve (another tenant eating RAM).
        // Nothing else — no instance-count trend.
        let avail_pressure =
            reserve > 0 && crate::memory::available_bytes().is_some_and(|a| a < reserve);
        if resident < high && !avail_pressure {
            // Below the mark: use free RAM at full throughput.
            return;
        }
        // Reclaim to the floor budget on external (reserve) pressure — free RAM is
        // contended, get aggressive; otherwise relax only to the low-water mark
        // (hysteresis below high-water).
        let target_low = if avail_pressure { floor } else { low };

        // Futile-shed guard (byte-based, not count-based): if the resident variable
        // payloads we could shed are a small fraction of the overshoot, variables
        // are not the memory driver — shedding them thrashes the backlog for ~no
        // relief. Hand the residual to cold spill / admission backpressure. Decided
        // once, up front, from a direct byte measurement rather than a noisy
        // per-batch RSS delta.
        let overshoot = resident.saturating_sub(target_low);
        let spillable_bytes = self.engine.resident_variable_bytes();
        if spillable_bytes < overshoot / VAR_SPILL_MIN_RELIEF_DIVISOR {
            return;
        }

        // Shed the oldest active-backlog variables under a bounded per-tick
        // wall-clock budget ([`SPILL_TICK_BUDGET`]), then purge ONCE. The original
        // design ran `shrink()` + jemalloc `purge()` + a resident re-read after
        // *every* batch, looping until resident fell under the target — a >100 ms
        // single-writer hold per tick under a deep backlog that starved
        // create/complete. Now the hold is bounded: shed what fits the budget,
        // then return the freed pages to the OS once so the next sweep's resident
        // reading is accurate (jemalloc's background thread would otherwise defer
        // the page return past its decay window and over-fire the RSS gate).
        //
        // No `shrink()` here: a variable spill keeps the *instance* resident (only
        // its `variables` map is emptied), so the engine's state maps do not
        // shrink — a `shrink_to_fit` across all ten of them would reallocate huge
        // maps for zero relief. The relief is the freed variable payloads, which
        // `purge()` returns to the OS. Successive sweeps converge under the mark.
        let deadline = std::time::Instant::now() + SPILL_TICK_BUDGET;
        let mut total = 0usize;
        loop {
            let resident_candidates = self.engine.spill_candidate_count();
            if resident_candidates == 0 {
                break;
            }
            let target = resident_candidates.saturating_sub(VAR_SPILL_SWEEP_BATCH);
            let shed = self.shed_variables(target);
            total += shed;
            if shed == 0 || std::time::Instant::now() >= deadline {
                break;
            }
        }
        if total > 0 {
            let _ = crate::memory::purge();
            tracing::info!(
                "variable spill (adaptive): shed {total} instance(s)' variables \
                 (resident {} MiB -> target {} MiB, budgeted)",
                resident / (1024 * 1024),
                target_low / (1024 * 1024),
            );
        }
    }

    /// Test hook: candidates the last per-command backstop check shed (#2879).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn spill_last_shed(&self) -> usize {
        self.spill_last_shed
    }

    /// Test hook: backstop checks that shed a chunk, including resumed chunks
    /// (#2879 review).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn spill_shed_check_count(&self) -> u64 {
        self.spill_shed_checks
    }

    /// Test hook: how many precise spillable scans the per-command backstop ran.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn spill_scan_count(&self) -> u64 {
        self.spill_scans
    }

    /// Test hook: force an immediate, un-throttled spill scan. Production spills
    /// are amortised (see [`maybe_spill`]/[`SPILL_CHECK_INTERVAL`]), so tests that
    /// assert on the fully-shed state drive it deterministically through here
    /// instead of depending on the amortisation cadence.
    // Also compiled under `test-hooks` (enabled by the gateway bin's
    // dev-dependencies) so the bin's inline tests — the Raft replica-parity
    // guards (#100), which run under `VarSpillCfg::Budget(0)` where the
    // RAM-pressure sweep is a no-op — can force the per-command budget shed
    // deterministically instead of waiting out the 256-command amortisation.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn force_spill_scan(&mut self) {
        self.spill_check_skip = 0;
        self.spill_shed_resume = None;
        self.maybe_spill();
    }

    /// Activates jobs **without** journaling: activation locks are volatile lease
    /// state, forfeited on restart. Mirrors [`Engine::activate_jobs`].
    ///
    /// When variable spill is wired, an activated job's instance may have had its
    /// variables shed to disk. Activation is exactly the moment they are needed
    /// again (the worker receives them, and completion may follow), so each
    /// spilled instance is rehydrated here: its payload is taken back from the
    /// store, restored into hot state, and used to fill the activated job. This
    /// is the read side of the memory/disk fusion — a single keyed SQLite read,
    /// served from the page cache for a warm working set.
    pub fn activate_jobs(
        &mut self,
        job_type: impl Into<String>,
        worker: impl Into<String>,
        max_jobs: usize,
        timeout: u64,
        now: u64,
    ) -> Vec<ActivatedJob> {
        self.activate_jobs_with_fetch(job_type, worker, max_jobs, timeout, now, Vec::new())
    }

    /// Like [`Journal::activate_jobs`] but records the declared read-set
    /// (`fetchVariables`) on each resulting [`Event::JobActivated`], so the
    /// activation's read provenance is journaled durably. An empty
    /// `fetch_variables` is exactly [`Journal::activate_jobs`] and keeps the
    /// activation event byte-identical.
    pub fn activate_jobs_with_fetch(
        &mut self,
        job_type: impl Into<String>,
        worker: impl Into<String>,
        max_jobs: usize,
        timeout: u64,
        now: u64,
        fetch_variables: Vec<String>,
    ) -> Vec<ActivatedJob> {
        if self.admit_write().is_err() {
            // Fenced after an aborted entry (#1405): the resident state holds a
            // non-durable prefix; never hand its jobs to a worker.
            return Vec::new();
        }
        let job_type = job_type.into();
        self.rehydrate_activation_candidates(&job_type, max_jobs, now, false);
        if !self.note_first_activation(&job_type, max_jobs, now) {
            return Vec::new();
        }
        let mut activated = self.engine.activate_jobs_with_fetch(
            &job_type,
            worker,
            max_jobs,
            timeout,
            now,
            fetch_variables,
        );
        self.rehydrate_activated_variables(&mut activated);
        activated
    }

    /// Before this journal's first soft lock: makes it durable that the node
    /// hands out jobs, which rules out a go-live's rollback (#4333). `false`
    /// when that failed; no job may be handed out then.
    fn note_first_activation(&mut self, job_type: &str, max_jobs: usize, now: u64) -> bool {
        if self.activation_noted {
            return true;
        }
        let Some(seg) = self.seg.clone() else {
            self.activation_noted = true;
            return true;
        };
        let none = self
            .engine
            .select_activatable_job_keys(job_type, max_jobs, now, false)
            .is_empty();
        if none {
            return true;
        }
        match crate::handover::note_activation(&seg.dir) {
            Ok(()) => self.activation_noted = true,
            Err(e) => tracing::error!("no job is handed out: cannot update the handover: {e}"),
        }
        self.activation_noted
    }

    pub fn select_activatable_job_keys(
        &mut self,
        job_type: &str,
        max_jobs: usize,
        now: u64,
        with_lease: bool,
    ) -> Vec<Key> {
        if self.admit_write().is_err() {
            return Vec::new(); // see `activate_jobs_with_fetch` (#1405)
        }
        self.rehydrate_activation_candidates(job_type, max_jobs, now, with_lease);
        self.engine
            .select_activatable_job_keys(job_type, max_jobs, now, with_lease)
    }

    /// `true` while a command is applied as replicated (Raft) state-machine
    /// application — an armed Raft entry or a replicated-apply journal (#1470).
    /// There a cold-read failure must fail the command closed: skipping it
    /// best-effort would make replicas with differing off-heap readability
    /// apply the same committed entry to different results.
    fn strict_cold_reads(&self) -> bool {
        self.replicated_apply || self.raft_entry.is_some()
    }

    /// Replicated-apply variant of
    /// [`rehydrate_activation_candidates`](Self::rehydrate_activation_candidates)
    /// (#1470): pages in EVERY cold instance holding a job of this type (not
    /// just `max_jobs` of them), in
    /// deterministic key order (no replica-local rotation cursor), and fails
    /// closed with [`EngineError::InstanceUnavailable`] on the first unreadable
    /// row, so an impaired replica never activates a different job set than a
    /// healthy one.
    fn rehydrate_activation_candidates_strict(
        &mut self,
        job_type: &str,
        max_jobs: usize,
    ) -> Result<(), EngineError> {
        let Some(cold) = self.cold.as_ref() else {
            return Ok(());
        };
        if max_jobs == 0 {
            return Ok(()); // a zero-job request activates nothing on any replica
        }
        // No `max_jobs` cutoff: which jobs win selection depends on engine
        // ordering across ALL candidates, and residency differs per replica.
        // Stopping early could leave a later cold-and-unreadable candidate
        // unread on one replica while a resident copy is selected on another.
        for key in cold.index.instances_for_job_type(job_type) {
            match self.rehydrate_cold(key) {
                ColdRehydration::Restored => {}
                ColdRehydration::Unreadable => {
                    return Err(EngineError::InstanceUnavailable { instance_key: key });
                }
                ColdRehydration::NotCold | ColdRehydration::Absent => {}
            }
        }
        Ok(())
    }

    /// Restores the cold instances whose jobs belong to the best `max_jobs`
    /// activatable at `now`, so a worker poll reaches a parked-then-cold
    /// backlog and serves it in the order it would if it were resident (#4663).
    ///
    /// Each pass merges the jobs the engine would select now with the cold
    /// line and restores the owners of the cold jobs among the first
    /// `max_jobs`. It ends when there are none: every cold job left is behind
    /// the whole selection. A restored job the index cannot tell is ineligible
    /// (its scope is being torn down, say) is not selected, so the next pass looks
    /// further. An unreadable row (kept cold and routable) goes to the back of
    /// the line (#1388) and is not tried again this poll. The read budget
    /// bounds what one poll restores (#933); restored rows are resident, so the
    /// next poll continues past them.
    ///
    /// Before that, a few unreadable rows are tried again at intervals even
    /// when enough other jobs are ready, so a job whose row became readable
    /// does not wait behind them for good.
    fn rehydrate_activation_candidates(
        &mut self,
        job_type: &str,
        max_jobs: usize,
        now: u64,
        with_lease: bool,
    ) {
        let mut reads_left = max_jobs
            .saturating_add(ACTIVATION_EXTRA_READS)
            .saturating_mul(ACTIVATION_MAX_PASSES);
        let mut seen: BTreeSet<Key> = BTreeSet::new();
        if max_jobs == 0 {
            return;
        }
        let retries = self.cold.as_mut().map_or_else(Vec::new, |cold| {
            cold.index
                .unreadable_rows_to_retry(job_type, now, ACTIVATION_EXTRA_READS)
        });
        for key in retries {
            seen.insert(key);
            reads_left = reads_left.saturating_sub(1);
            self.rehydrate_cold_candidate(job_type, key);
        }
        loop {
            let Some(cold) = self.cold.as_mut() else {
                return;
            };
            let cold_jobs = cold.index.activation_line(job_type, now, &seen, max_jobs);
            if cold_jobs.is_empty() {
                return;
            }
            let jobs = &self.engine.state().jobs;
            let mut line: Vec<(ActivationRank, Option<Key>)> = self
                .engine
                .select_activatable_job_keys(job_type, max_jobs, now, with_lease)
                .into_iter()
                .filter_map(|key| jobs.get(&key))
                .map(|job| (ActivationRank::new(job.priority, job.key), None))
                .chain(cold_jobs.into_iter().map(|(rank, key)| (rank, Some(key))))
                .collect();
            line.sort_unstable();
            let mut done = true;
            for key in line.into_iter().take(max_jobs).filter_map(|(_, key)| key) {
                if !seen.insert(key) {
                    continue; // another job of an instance this pass restored
                }
                if reads_left == 0 {
                    return;
                }
                reads_left -= 1;
                done = false;
                self.rehydrate_cold_candidate(job_type, key);
            }
            if done {
                return;
            }
        }
    }

    /// Restores one cold instance for a poll of `job_type`, or moves it to the
    /// back of the line when that fails.
    fn rehydrate_cold_candidate(&mut self, job_type: &str, key: Key) {
        match self.rehydrate_cold(key) {
            ColdRehydration::Restored => {}
            ColdRehydration::Unreadable | ColdRehydration::NotCold | ColdRehydration::Absent => {
                if let Some(cold) = self.cold.as_mut() {
                    cold.index.demote(job_type, key);
                }
            }
        }
    }

    /// Rehydrates the spilled variables every activated job needs (#1331), and
    /// drops from `activated` any job whose instance could not be rehydrated
    /// (#1388) — a job is never handed out with the empty spill placeholder as
    /// its variables. In lean mode the authoritative var store is read
    /// non-destructively (the row must survive for the next recovery); classic
    /// mode reads the spill cache non-destructively, restores, then forgets the
    /// row.
    ///
    /// - **Unreadable**: logged at ERROR, counted, the row kept, the instance
    ///   left spilled. The job stays activated in the engine (its lease expires
    ///   and it becomes activatable again), so the activation is retried.
    /// - **Definitively absent**: the payload is lost; the instance is
    ///   quarantined via the #1383 orphan path (spilled flag cleared, surviving
    ///   resident variables kept) and the job proceeds with those.
    fn rehydrate_activated_variables(&mut self, activated: &mut Vec<ActivatedJob>) {
        if self.varstore.is_none() && self.spill.is_none() {
            return;
        }
        // A single spilled instance can have *several* jobs activated in the
        // same batch (parallel gateway / multi-instance). Rehydrate each unique
        // instance exactly once, but refresh the variable projection for EVERY
        // job of a rehydrated instance (#1331).
        // Pass 1: attempt restoration once per instance. Pass 2: refresh EVERY
        // retained job's projection, so a job whose instance was restored by a
        // later attempt in the batch never keeps the empty placeholder (#1388).
        let mut attempted: BTreeSet<Key> = BTreeSet::new();
        let mut rehydrated: BTreeSet<Key> = BTreeSet::new();
        let targets: Vec<(Key, Key)> = activated.iter().map(|j| (j.instance_key, j.key)).collect();
        for (instance_key, job_key) in targets {
            if attempted.insert(instance_key) && self.engine.is_variables_spilled(instance_key) {
                self.rehydrate_spilled_variables(instance_key, job_key);
                if !self.engine.is_variables_spilled(instance_key) {
                    rehydrated.insert(instance_key);
                }
            }
        }
        for job in activated.iter_mut() {
            if rehydrated.contains(&job.instance_key) {
                // Root is resident again; recompute the merged scoped view so a
                // job on a nested scope regains its scope-local bindings.
                job.variables = self
                    .engine
                    .element_variables(job.instance_key, job.element_instance_key);
            }
        }
        activated.retain(|job| !self.engine.is_variables_spilled(job.instance_key));
    }

    /// Restores `instance_key`'s spilled variables into the engine (see
    /// [`rehydrate_activated_variables`](Journal::rehydrate_activated_variables)).
    /// On an unreadable row the instance is left spilled.
    fn rehydrate_spilled_variables(&mut self, instance_key: Key, job_key: Key) {
        if let Err(err) = self.restore_spilled_variables(instance_key, "activation") {
            self.offheap_read_failures.fetch_add(1, Ordering::Relaxed);
            tracing::error!(
                instance_key,
                job_key,
                error = %err,
                "activation: spilled instance's variable row could not be read; the \
                 job is withheld from the worker (row kept, retried when its lease \
                 expires)"
            );
        }
    }

    /// The single spilled-variable restore (#1388/#1389): a non-destructive
    /// legacy-aware read; on success the variables are rehydrated and (classic
    /// mode) only then the dead cache row forgotten; a definitively absent row
    /// is quarantined as an orphan (the instance keeps its surviving resident
    /// variables). `Err` = the row is unreadable: nothing is changed, the caller
    /// fails closed. `context` prefixes the log lines. No-op when no tier is
    /// wired.
    fn restore_spilled_variables(
        &mut self,
        instance_key: Key,
        context: &str,
    ) -> Result<(), String> {
        let lean = self.varstore.is_some();
        if !lean && self.spill.is_none() {
            return Ok(());
        }
        // Legacy-aware (#1388): a lean miss is only "absent" once the legacy
        // tier is wired and also has no row; otherwise it fails closed.
        match self.peek_spilled_variables(instance_key)? {
            Some(vars) => {
                self.rehydrate_variables(instance_key, Arc::new(vars));
                if !lean {
                    // Classic: the payload is resident again — only now is the
                    // destructive cache row dead (#1388).
                    if let Some(Err(err)) = self
                        .spill
                        .as_ref()
                        .map(|vs| vs.store.forget(&[instance_key]))
                    {
                        tracing::error!(
                            instance_key,
                            error = %err,
                            "{context}: variables restored but the spill row could \
                             not be forgotten (latched for retry)"
                        );
                    }
                }
            }
            None => {
                self.note_orphan(
                    instance_key,
                    &format!(
                        "{context}: spilled instance's variable row is definitively absent \
                         from a readable store; its spilled variables are lost — quarantined \
                         (continuing with its surviving resident variables)"
                    ),
                );
                let resident = self
                    .engine
                    .instance(instance_key)
                    .map(|i| Arc::clone(&i.variables))
                    .unwrap_or_default();
                self.rehydrate_variables(instance_key, resident);
                // Under replicated (Raft) application this path runs inside the
                // state machine: raising the incident here would mint a
                // replica-local key and stamp wall-clock time, diverging replicas
                // whose spill state differs. Hand the orphan to the leader-propose
                // channel instead (#1447): the Raft leader re-proposes it as a
                // `QuarantineOffheapOrphan` with a replicated timestamp, so every
                // replica applies the identical incident. A follower (or an
                // unwired sink) parks the key in the backlog for the next drain.
                if self.replicated_apply {
                    self.report_orphan_for_replication(instance_key, OrphanKind::Resident, context);
                    return Ok(());
                }
                // Raise the durable incident (#1384) — idempotent, so
                // a repeated activation/reconcile does not double-raise.
                // Raised WITHOUT the per-command spill housekeeping: the
                // caller (an outer command or activation) is about to consume
                // the surviving resident variables, and a due spill check with
                // an exhausted budget would re-spill the orphan first
                // (Copilot review on #1442).
                self.raise_quarantine_incident(instance_key, context);
            }
        }
        Ok(())
    }

    /// Fires every due timer at logical instant `now`, journaling the resulting
    /// events (timers are durable business facts). Mirrors
    /// [`Engine::trigger_timers`]; returns the events produced (empty if none
    /// were due) and their [`Commit`].
    ///
    /// A fenced journal refuses the tick ([`EngineError::PartitionFenced`]),
    /// and so does a tick whose own write fences it (#2447 review): the
    /// caller must then neither route nor act on the fired events.
    pub fn trigger_timers(&mut self, now: u64) -> Result<(Arc<Vec<Event>>, Commit), EngineError> {
        self.admit_write()?;
        // Same preparation as the applied `TriggerTimers` command (#2104
        // review): page in due cold instances, every fired instance's
        // ancestor chain and its whole call-activity tree, so a cascade to a
        // terminate end event reaches cold siblings. An unreadable ancestor or
        // tree member fails the tick closed (nothing fires; the next tick
        // retries) rather than dropping a release.
        if self
            .ensure_resident_for_command(&Command::TriggerTimers { now })
            .is_err()
        {
            return Ok((Arc::new(Vec::new()), Commit::ready()));
        }
        self.arm_apply_semantics(&Command::TriggerTimers { now });
        let usage_armed = self.arm_local_usage_metrics_activation();
        let events = Arc::new(self.engine.trigger_timers(now));
        self.disarm_local_usage_metrics_activation(usage_armed);
        let commit = self.persist(&events)?;
        // Fired timers can release waiters into spill candidates without
        // instance growth: charge the backstop window like any applied
        // command (#2866 review).
        self.charge_spill_window(&events);
        self.maybe_spill();
        Ok((events, commit))
    }

    /// Whether any timer — hot or cold — is due at or before `now`. The Raft
    /// tick pre-check (#1483) gates proposing `TriggerTimers` on this: gating
    /// on hot timers alone strands a partition whose every due timer is
    /// cold-spilled (the command that would rehydrate and fire them is never
    /// proposed), so the check must cover the cold routing index too.
    /// The stranded-completion safety net (#2087): at startup and then at
    /// most every [`STRANDED_SWEEP_INTERVAL_MS`], returns the leader's
    /// [`Command::RecoverStrandedCompletions`] decision for every lost
    /// completion step — a child token resting on a plain end event with
    /// nothing pending, or a parent call activity a completed child never
    /// released (named by the parent, #2145) — applied locally on a
    /// single-replica journal, proposed through the log by a Raft leader.
    /// `None` when not due or nothing is stranded. The scan (and its cold
    /// cursor) only decides WHAT the leader proposes; followers apply the
    /// logged decision and never run it.
    ///
    /// Before scanning it pages in the cold parent of every live or completed
    /// resident call-activity child (a pure residency op, safe on any replica): a
    /// parent spilled before the #2087 spill pin existed would otherwise be
    /// invisible to the child's completion and wedge.
    pub fn stranded_completions_due(&mut self, now: u64) -> Option<Command> {
        if self
            .stranded_sweep_at
            .is_some_and(|at| now.saturating_sub(at) < STRANDED_SWEEP_INTERVAL_MS)
        {
            return None;
        }
        let first_sweep = self.stranded_sweep_at.is_none();
        self.stranded_sweep_at = Some(now);
        if self.cold.is_some() {
            // #3216: only the first (startup) sweep walks every resident
            // instance — that is where a pre-pin binary's legacy shapes
            // surface. Later sweeps page in the parents of the stranded
            // suspects only, so a sweep costs O(stranded work), not
            // O(backlog); a legacy child paged in later by the cold cursor
            // below brings its ancestors with it (`rehydrate_cold`).
            let suspects = (!first_sweep).then(|| self.engine.stranded_suspects());
            let state = self.engine.state();
            let parents: BTreeSet<Key> = suspects
                .as_ref()
                .map(|keys| {
                    keys.iter()
                        .filter_map(|k| state.instances.get(k))
                        .filter_map(|i| i.parent_process_instance_key)
                        .collect()
                })
                .unwrap_or_else(|| {
                    state
                        .instances
                        .values()
                        .filter(|i| {
                            matches!(
                                i.state,
                                ProcessInstanceState::Active
                            | ProcessInstanceState::Suspended
                            | ProcessInstanceState::Terminating
                            // #2087 review: a completed child with a cold
                            // parent is the legacy lost-release shape.
                            | ProcessInstanceState::Completed
                            )
                        })
                        .filter_map(|i| i.parent_process_instance_key)
                        .collect()
                });
            // Walk each chain through any residency mix (#2104): a resident
            // parent may sit under a cold grandparent the cascade reaches.
            for parent in parents {
                let _ = self.rehydrate_ancestor_chain(Some(parent));
            }
            // #2145: a stranded instance (child or root) a pre-pin binary spilled
            // is cold itself, so the resident scan above never sees it. Page in
            // every cold instance that could hold the evidence (its ancestors come first,
            // via `rehydrate_cold`); an unreadable row is retried next cycle.
            // Budgeted and resumable so a large cold backlog never stalls the
            // single-writer tick: each sweep pages in at most
            // `STRANDED_COLD_PAGE_BUDGET` cold entries, continuing after the
            // last one examined.
            let (suspects, cursor) = self
                .cold
                .as_ref()
                .map(|cold| {
                    cold.index.stranded_child_suspects(
                        self.stranded_cold_cursor,
                        STRANDED_COLD_PAGE_BUDGET,
                    )
                })
                .unwrap_or_default();
            self.stranded_cold_cursor = cursor;
            for child in suspects {
                let _ = self.rehydrate_cold(child);
            }
        }
        let command = self.engine.stranded_completion_command_indexed();
        if let Some(command) = &command {
            tracing::warn!(
                ?command,
                "stranded-completion safety net: replaying lost completion steps (#2087)"
            );
        }
        command
    }

    /// Single-replica form of the stranded-completion safety net (#2087):
    /// scans when due (see [`Journal::stranded_completions_due`]) and applies
    /// the replay command locally. A Raft journal must propose instead.
    pub fn recover_stranded_completions(&mut self, now: u64) -> Option<(Arc<Vec<Event>>, Commit)> {
        if self.strict_cold_reads() {
            return None;
        }
        let command = self.stranded_completions_due(now)?;
        match self.apply_command_at(command, now) {
            Ok(applied) => Some(applied),
            Err(err) => {
                tracing::error!(error = %err, "stranded-completion safety net: replay rejected");
                None
            }
        }
    }

    /// Whether the Raft tick should propose `TriggerTimers` (#2277): any due
    /// timer, except that due process-level start timers alone do not count
    /// while `start_timers_held` (the leader's start-admission shed is active)
    /// — the shed tick would only re-hold them, so proposing would write an
    /// empty entry every tick on a partition already under disk pressure.
    /// They count again once the shed clears, so held starts resume.
    pub fn timer_tick_due(&self, now: u64, start_timers_held: bool) -> bool {
        self.has_due_timers_except_start_timers(now)
            || (!start_timers_held && self.engine.state().has_due_start_timer(now))
    }

    pub fn has_due_timers(&self, now: u64) -> bool {
        self.timer_tick_due(now, false)
    }

    fn has_due_timers_except_start_timers(&self, now: u64) -> bool {
        // Armed (`Created`) timers only — fired ones are retained so they
        // never re-fire — read from the due index in O(log n) (#3215).
        let hot_due = self.engine.state().has_due_timer(now);
        hot_due
            // Deferred message starts past their TTL (#2137) are swept by
            // `TriggerTimers` too; without this the Raft tick never issues it
            // while a holder parks on a service task with no BPMN timers.
            || self.engine.state().has_expired_deferred_start(now)
            // A capped expiry sweep (#2578) can leave buffered messages past
            // their deadline after the last due timer fired; keep ticking
            // until that backlog is swept.
            || self.engine.state().has_expired_buffered_message(now)
            || self
                .cold
                .as_ref()
                .is_some_and(|cold| cold.index.has_due_timers(now))
    }

    /// Releases only token-free, volatile activation locks without journaling.
    /// Token-bearing leases must expire through a durable command.
    /// Nothing on a fenced journal (#2447): the partition is out of service.
    pub fn expire_jobs(&mut self, now: u64) -> Vec<Event> {
        if self.admit_write().is_err() {
            return Vec::new();
        }
        let events = self.engine.expire_jobs_by_durability(now, false);
        self.record_job_lock_expirations(&events);
        // #3189: a soft expiry is never journaled, so a journal tap cannot see
        // why a job was delivered again. Log each key so a per-key trace can
        // attribute the redelivery to this sweep (`RUST_LOG=nanobpm::job_lock=debug`).
        for event in &events {
            if let Event::JobLockExpired { job_key, .. } = event {
                tracing::debug!(target: "nanobpm::job_lock", job_key, "soft job lock expired (not journaled)");
            }
        }
        events
    }

    /// Read-only access to the underlying engine (for projections that take an
    /// `&Engine`).
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Sets the cluster-wide partition count on the underlying engine so it
    /// places message subscriptions on the partition owning their correlation
    /// key (see [`Engine::set_num_partitions`]). A no-op effect when `1`.
    pub fn set_num_partitions(&mut self, num_partitions: u64) {
        self.engine.set_num_partitions(num_partitions);
    }

    /// Sets, for the NEXT applied command, whether it may deliver a buffered
    /// message to a remote instance (#1949; see
    /// [`Engine::set_remote_buffered_delivery`]). The Raft apply loop sets it
    /// from each replicated command's envelope before applying it.
    ///
    /// On a replicated-apply (Raft) journal the envelope is a Raft-entry
    /// decision: arming it outside an open entry is refused (#2054), else a
    /// local command (a mid-bootstrap tick, a leader-local op) would journal
    /// the activation latch outside the log and the replicas' chain digests
    /// would diverge at the next entry.
    pub fn set_remote_buffered_delivery(&mut self, enabled: bool) {
        let enabled = enabled && self.capability_envelope_armable();
        self.engine.set_remote_buffered_delivery(enabled);
    }

    /// Sets, for the NEXT applied command, whether every cluster member
    /// advertises `event-gateway-runtime-v1` (#2004; see
    /// [`Engine::set_event_gateway_runtime`]): the first event-based gateway
    /// activation it enables records the replicated latch. The Raft apply loop
    /// sets it from each replicated command's envelope before applying it.
    /// Refused outside a Raft entry on a replicated-apply journal, like
    /// [`set_remote_buffered_delivery`](Self::set_remote_buffered_delivery)
    /// (#2047 review), and disarmed at the entry boundary.
    pub fn set_event_gateway_runtime(&mut self, enabled: bool) {
        let enabled = enabled && self.capability_envelope_armable();
        self.engine.set_event_gateway_runtime(enabled);
    }

    /// Sets, for the NEXT applied command, whether a routed message
    /// subscription opening may carry the subscribing process id (#3927; see
    /// [`Engine::set_subscription_process_id`](nanobpmn_engine_core::Engine::set_subscription_process_id)):
    /// the leader's replicated decision on a Raft host, the host's own
    /// capability decision on a non-replicated journal.
    pub fn set_subscription_process_id(&mut self, enabled: bool) {
        let enabled = enabled && self.capability_envelope_armable();
        self.engine.set_subscription_process_id(enabled);
    }

    /// Sets, for the NEXT applied command, whether every cluster member
    /// advertises `boundary-canceling-listeners-v1` (#3464; see
    /// [`Engine::set_boundary_canceling_listeners`]): the first interrupting
    /// timer boundary it lets defer behind `canceling` task listeners records
    /// the replicated latch. Armed and disarmed exactly like
    /// [`set_event_gateway_runtime`](Self::set_event_gateway_runtime).
    pub fn set_boundary_canceling_listeners(&mut self, enabled: bool) {
        let enabled = enabled && self.capability_envelope_armable();
        self.engine.set_boundary_canceling_listeners(enabled);
    }

    /// Sets, for the NEXT applied command, the activation-budget semantics
    /// stamped into its replicated entry (#2370; see
    /// [`Engine::set_budget_scope`]). Not a capability: every replica applies
    /// the stamp as written, so members built before and after #2370 record
    /// identical events for the same entry. Reset to the current semantics at
    /// the entry boundary, so no local command inherits a legacy stamp.
    pub fn set_budget_scope(&mut self, scope: nanobpmn_engine_core::BudgetScope) {
        self.engine.set_budget_scope(scope);
    }

    /// Sets, for the NEXT applied command, the per-command fan-out cap marked
    /// into its replicated entry (#2578; see [`Engine::set_fanout_cap`]):
    /// applied as written on every replica, so an entry written before every
    /// member bounded fan-out runs unbounded everywhere. Reset to the current
    /// cap at the entry boundary, so no local command inherits a legacy mark.
    pub fn set_fanout_cap(&mut self, cap: usize) {
        self.engine.set_fanout_cap(cap);
    }

    /// Sets, for the NEXT applied command, the #2584 fan-out emitted-bytes
    /// budget marked into its replicated entry (see
    /// [`Engine::set_fanout_byte_budget`]): an unmarked entry (`u64::MAX`)
    /// chunks a broadcast by count only, as the previous release did. Reset
    /// to the bounded budget at the entry boundary, so no local command
    /// inherits a legacy mark.
    pub fn set_fanout_byte_budget(&mut self, budget: u64) {
        self.engine.set_fanout_byte_budget(budget);
    }

    /// Sets, for the NEXT applied command, the #632 ad-hoc tool-boundary
    /// semantics marked into its replicated entry (see
    /// [`Engine::set_adhoc_tool_boundaries`]): applied as written on every
    /// replica, so an entry written before every member supports them applies
    /// the previous release's routing everywhere. Reset to the current
    /// semantics at the entry boundary, so no local command inherits a
    /// legacy mark.
    pub fn set_adhoc_tool_boundaries(&mut self, enabled: bool) {
        self.engine.set_adhoc_tool_boundaries(enabled);
    }

    /// Sets whether the next commands run the #2906 ad-hoc script-tool
    /// semantics (see
    /// [`Engine::set_adhoc_script_tools`](nanobpmn_engine_core::Engine::set_adhoc_script_tools)):
    /// applied as written on every replica from the entry's mark.
    pub fn set_adhoc_script_tools(&mut self, enabled: bool) {
        self.engine.set_adhoc_script_tools(enabled);
    }

    /// Sets, for the NEXT applied command, whether the #3049 fan-out
    /// teardown continuations run (see
    /// [`Engine::set_fanout_teardown_continuations`](nanobpmn_engine_core::Engine::set_fanout_teardown_continuations)):
    /// applied as written on every replica from the entry's mark, so an
    /// entry written before every member supports them tears down inline
    /// everywhere. Reset to enabled at the entry boundary, so no local
    /// command inherits a legacy mark.
    pub fn set_fanout_teardown_continuations(&mut self, enabled: bool) {
        self.engine.set_fanout_teardown_continuations(enabled);
    }

    /// Sets, for the NEXT applied command, whether a scope teardown stages
    /// its announcements (#3698, see
    /// [`Engine::set_scope_teardown_stages`](nanobpmn_engine_core::Engine::set_scope_teardown_stages)):
    /// applied as written on every replica from the entry's mark. Reset to
    /// enabled at the entry boundary.
    pub fn set_scope_teardown_stages(&mut self, enabled: bool) {
        self.engine.set_scope_teardown_stages(enabled);
    }

    /// Sets, for the NEXT applied command, whether a byte-bounded broadcast
    /// may stage an oversized signal recipient output (#3611, #4052, see
    /// [`Engine::set_signal_output_staging`](nanobpmn_engine_core::Engine::set_signal_output_staging)):
    /// applied as written on every replica from the entry's mark. Reset to
    /// enabled at the entry boundary.
    pub fn set_signal_output_staging(&mut self, enabled: bool) {
        self.engine.set_signal_output_staging(enabled);
    }

    /// Whether the next applied command may stage signal recipient output.
    pub fn signal_output_staging(&self) -> bool {
        self.engine.signal_output_staging()
    }

    /// Whether the next applied command stages scope-teardown announcements.
    pub fn scope_teardown_stages(&self) -> bool {
        self.engine.scope_teardown_stages()
    }

    /// Whether the next applied command runs the #3049 fan-out teardown
    /// continuations.
    pub fn fanout_teardown_continuations(&self) -> bool {
        self.engine.fanout_teardown_continuations()
    }

    /// Sets whether the next commands name the reused definition on an
    /// identical redeployment (#3080, see
    /// [`Engine::set_deployment_reused_definition`](nanobpmn_engine_core::Engine::set_deployment_reused_definition)):
    /// applied as written on every replica from the entry's mark. Reset to the
    /// current semantics at the entry boundary.
    pub fn set_deployment_reused_definition(&mut self, enabled: bool) {
        self.engine.set_deployment_reused_definition(enabled);
    }

    /// Allows Camunda job-priority resolution (#4663) without the partition's
    /// activation latch (see `Engine::set_camunda_job_priority`).
    pub fn set_camunda_job_priority(&mut self, enabled: bool) {
        self.engine.set_camunda_job_priority(enabled);
    }

    /// Sets whether the next commands apply an ad-hoc sub-process's own
    /// output mappings on completion (#4222, see
    /// [`Engine::set_adhoc_container_outputs`](nanobpmn_engine_core::Engine::set_adhoc_container_outputs)):
    /// applied as written on every replica from the entry's mark. Reset to the
    /// current semantics at the entry boundary.
    pub fn set_adhoc_container_outputs(&mut self, enabled: bool) {
        self.engine.set_adhoc_container_outputs(enabled);
    }

    /// Sets, for the NEXT applied command, the replicated entry's
    /// `adhoc_container_outputs` mark (#4222; see
    /// [`Engine::set_adhoc_container_outputs_envelope`](nanobpmn_engine_core::Engine::set_adhoc_container_outputs_envelope)):
    /// the first command applied under a marked entry records the
    /// partition's one-way activation latch, after which an unmarked entry
    /// still applies the mappings. Refused outside a Raft entry on a
    /// replicated-apply journal, like the other capability envelopes.
    pub fn set_adhoc_container_outputs_envelope(&mut self, marked: bool) {
        let marked = marked && self.capability_envelope_armable();
        self.engine.set_adhoc_container_outputs_envelope(marked);
    }

    /// Sets, for the NEXT applied command, the capabilities the replicated
    /// entry activates through the generic one-way latch (#4237; see
    /// [`Engine::set_capability_activation_envelope`](nanobpmn_engine_core::Engine::set_capability_activation_envelope)).
    /// Refused outside a Raft entry on a replicated-apply journal, like the
    /// other capability envelopes.
    pub fn set_capability_activation_envelope(&mut self, features: Vec<String>) {
        let features = if self.capability_envelope_armable() {
            features
        } else {
            Vec::new()
        };
        self.engine.set_capability_activation_envelope(features);
    }

    /// Whether the partition durably activated `feature` through the
    /// generic latch (#4237).
    pub fn capability_activated(&self, feature: &str) -> bool {
        self.engine.capability_activated(feature)
    }

    /// Every capability the partition durably activated (#4237), including
    /// names this build may not know (recovered from a newer snapshot).
    pub fn activated_capabilities(&self) -> &nanobpmn_engine_core::shared_map::SharedSet<String> {
        self.engine.activated_capabilities()
    }

    /// Whether the partition recorded the one-way
    /// `adhoc-container-outputs-v1` activation latch (#4222).
    pub fn adhoc_container_outputs_latched(&self) -> bool {
        self.engine.adhoc_container_outputs_latched()
    }

    /// Whether the next applied command applies ad-hoc container outputs.
    pub fn adhoc_container_outputs(&self) -> bool {
        self.engine.adhoc_container_outputs()
    }

    /// Sets whether the next configuration commands run the ordered
    /// distribution semantics (#3606, #3733; see
    /// [`Engine::set_config_distribution`](nanobpmn_engine_core::Engine::set_config_distribution)):
    /// applied as written on every replica from the entry's mark. Reset to the
    /// current semantics at the entry boundary.
    pub fn set_config_distribution(&mut self, enabled: bool) {
        self.engine.set_config_distribution(enabled);
    }

    /// Sets whether the next commands journal `UserTaskAssigned::assigned_at`
    /// (#3278, see
    /// [`Engine::set_usage_assigned_at`](nanobpmn_engine_core::Engine::set_usage_assigned_at)):
    /// applied as written on every replica from the entry's mark.
    pub fn set_usage_assigned_at(&mut self, enabled: bool) {
        self.engine.set_usage_assigned_at(enabled);
    }

    /// The keys of every pending chunked fan-out (#2578), for the standalone
    /// tick to apply one [`continue_fanout`](Self::continue_fanout) per key —
    /// each in its OWN engine-actor turn, so queued client work interleaves
    /// between chunks instead of waiting out every overlapping fan-out.
    pub fn pending_fanout_keys(&self) -> Vec<nanobpmn_engine_core::Key> {
        self.engine.pending_fanout_keys()
    }

    /// Applies the next chunk of the pending fan-out at `key` (#2578): the
    /// standalone tick's counterpart of the Raft leader proposing
    /// `ContinueFanout` through the log. Returns the chunk's events and the
    /// originating command's `operationReference` (read BEFORE the chunk, as
    /// the final chunk clears the continuation), so the caller routes the
    /// chunk's cross-partition follow-ups under that reference.
    pub fn continue_fanout(
        &mut self,
        key: nanobpmn_engine_core::Key,
        now: u64,
    ) -> (Vec<Event>, Option<i64>) {
        let operation_reference = self.engine.fanout_operation_reference(key);
        match self.apply_command_at(Command::ContinueFanout { key }, now) {
            Ok((applied, commit)) => {
                commit.detach();
                (applied.iter().cloned().collect(), operation_reference)
            }
            Err(err) => {
                tracing::warn!(error = %err, key, "fan-out continuation deferred");
                (Vec::new(), operation_reference)
            }
        }
    }

    /// Sets, for the NEXT applied command, the input bounds marked into its
    /// replicated entry (#2390; see [`Engine::set_input_bounds`]): applied as
    /// written on every replica, so an entry written before every member
    /// supported the bounds keeps the previous release's limits. Reset to
    /// the current bounds at the entry boundary, so no local command inherits
    /// a legacy mark.
    pub fn set_input_bounds(&mut self, bounds: nanobpmn_engine_core::InputBounds) {
        self.engine.set_input_bounds(bounds);
    }

    /// Sets, for the NEXT applied command, the replicated
    /// `message-correlation-ack-v2` envelope bit (#2037; see
    /// [`Engine::set_message_correlation_ack_v2`]). Refused outside a Raft
    /// entry on a replicated-apply journal, like
    /// [`set_remote_buffered_delivery`](Self::set_remote_buffered_delivery).
    pub fn set_message_correlation_ack_v2(&mut self, enabled: bool) {
        let enabled = enabled && self.capability_envelope_armable();
        self.engine.set_message_correlation_ack_v2(enabled);
    }

    /// Sets, for the NEXT applied command, the replicated
    /// `start-dispatch-ack-v1` envelope bit (#2404; see
    /// [`Engine::set_start_dispatch_ack`]). Refused outside a Raft entry on a
    /// replicated-apply journal, like
    /// [`set_message_correlation_ack_v2`](Self::set_message_correlation_ack_v2).
    pub fn set_start_dispatch_ack(&mut self, enabled: bool) {
        let enabled = enabled && self.capability_envelope_armable();
        self.engine.set_start_dispatch_ack(enabled);
    }

    /// Sets, for the NEXT applied command, the replicated start-admission
    /// stamp (#2277; see [`Engine::set_start_admission_shed`]): the proposing
    /// leader's disk-pressure decision, applied as written on every replica.
    /// Refused outside a Raft entry on a replicated-apply journal, like the
    /// other envelope bits.
    pub fn set_start_admission_shed(&mut self, shed: bool) {
        let shed = shed && self.capability_envelope_armable();
        self.engine.set_start_admission_shed(shed);
    }

    /// Points a non-replicated journal's start admission (#2277) at
    /// `pressure` instead of the process-wide rail (tests).
    pub fn set_disk_pressure(&mut self, pressure: &'static crate::disk_pressure::DiskPressure) {
        self.disk_pressure = pressure;
    }

    /// Arms the engine settings that depend on whether this apply is
    /// replicated, before every apply, so a restored or replaced engine and a
    /// journal turned replicated never keep a stale one.
    fn arm_apply_semantics(&mut self, command: &Command) {
        // The latch-only capabilities (#4055 incremental stage cleanup, #4779
        // ad-hoc completion wait, #4761 terminated ad-hoc tools, #4798
        // compensation around an event sub-process, #4839 listener job errors,
        // #4853 `end` listeners of a cancelled ad-hoc container, #4906 element
        // lifecycle instants): a local journal has no leader to activate them
        // through the log and no peer to agree with, so it always runs them; a
        // replicated one only once the latch is applied.
        let local = !(self.replicated_apply || self.raft_entry.is_some());
        self.engine.set_scope_teardown_stage_cleanup(local);
        self.engine.set_adhoc_completion_waits(local);
        self.engine.set_adhoc_terminated_tool_release(local);
        self.engine
            .set_event_subprocess_enclosing_compensation(local);
        self.engine.set_listener_job_error_rejection(local);
        self.engine.set_adhoc_cancelled_end_listeners(local);
        self.engine.set_element_lifecycle_instants(local);
        self.arm_local_start_admission(command);
    }

    /// The start-admission decision of a NON-replicated journal (#2277),
    /// armed before each local apply: with no Raft log this apply is the
    /// proposal, so the node's own disk pressure decides, for the commands
    /// that can start an instance on the engine's initiative. Its events (not
    /// the command) are journaled, so replay never re-decides it. A
    /// replicated journal (or an open Raft entry) keeps the envelope's stamp.
    fn arm_local_start_admission(&mut self, command: &Command) {
        if self.replicated_apply || self.raft_entry.is_some() {
            return;
        }
        let shed = nanobpmn_engine_core::Engine::command_may_start_instances(command)
            && self.disk_pressure.degraded();
        self.engine.set_start_admission_shed(shed);
    }

    /// Arms the `usage-metrics-v1` activation latch (#4441) on a
    /// NON-replicated journal whose partition has not journalled it yet:
    /// with no Raft log the local apply is the only arbiter, so the next
    /// local command records `CapabilitiesActivated` at its logical instant.
    /// That bounds the usage ledger's coverage after a pre-ledger restore,
    /// exactly as the Raft latch does on a cluster (#4426). Armed only while
    /// coverage is unknown: a ledger that saw its whole history needs no
    /// bound, and the latch raises the snapshot format, so a fresh node
    /// stays restartable by the previous release. Called only from the
    /// explicitly TIMED local applies (`apply_command_attributed_at`,
    /// `trigger_timers`): the untimed `apply_command` runs on the engine's
    /// last clock, which after a snapshot restore is the snapshot's instant,
    /// so latching there would date coverage before writes the ledger
    /// never saw.
    ///
    /// Returns whether it armed; the caller passes that to
    /// [`disarm_local_usage_metrics_activation`](Self::disarm_local_usage_metrics_activation)
    /// right after the engine call, so the arming is scoped to that one apply.
    fn arm_local_usage_metrics_activation(&mut self) -> bool {
        if self.replicated_apply || self.raft_entry.is_some() {
            return false;
        }
        let usage = nanobpmn_engine_core::USAGE_METRICS_CAPABILITY;
        let unknown =
            self.engine.state().usage.coverage_starts_at == nanobpmn_engine_core::COVERAGE_UNKNOWN;
        if unknown && !self.engine.capability_activated(usage) {
            self.engine
                .set_capability_activation_envelope(vec![usage.to_string()]);
            return true;
        }
        false
    }

    /// Ends a local usage-latch arming (#4441) after its one apply, whether
    /// the engine accepted or rejected the command. Clears only what
    /// [`arm_local_usage_metrics_activation`](Self::arm_local_usage_metrics_activation)
    /// armed, so Raft-entry scoping is untouched.
    fn disarm_local_usage_metrics_activation(&mut self, armed: bool) {
        if armed {
            self.engine.set_capability_activation_envelope(Vec::new());
        }
    }

    /// Whether the replicated capability envelopes (#1949, #2037) may be armed
    /// now: always on a non-replicated journal (its local tick is the only
    /// arbiter), only inside an open Raft entry on a replicated one (#2054).
    fn capability_envelope_armable(&self) -> bool {
        !self.replicated_apply || self.raft_entry.is_some()
    }

    /// Ends the capability envelopes' scope at the Raft entry boundary, so no
    /// later local command inherits an entry's arming (#2054).
    fn disarm_capability_envelopes(&mut self) {
        if self.replicated_apply || self.raft_entry.is_some() {
            self.engine.set_remote_buffered_delivery(false);
            self.engine.set_message_correlation_ack_v2(false);
            self.engine.set_start_dispatch_ack(false);
            self.engine.set_start_admission_shed(false);
            self.engine.set_event_gateway_runtime(false);
            self.engine.set_boundary_canceling_listeners(false);
            self.engine.set_subscription_process_id(false);
            self.engine
                .set_budget_scope(nanobpmn_engine_core::BudgetScope::default());
            self.engine
                .set_fanout_cap(nanobpmn_engine_core::MAX_FANOUT_PER_COMMAND);
            self.engine
                .set_fanout_byte_budget(nanobpmn_engine_core::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND);
            self.engine
                .set_input_bounds(nanobpmn_engine_core::InputBounds::default());
            self.engine.set_adhoc_tool_boundaries(true);
            self.engine.set_adhoc_script_tools(true);
            self.engine.set_deployment_reused_definition(true);
            self.engine.set_adhoc_container_outputs(true);
            self.engine.set_config_distribution(true);
            self.engine.set_usage_assigned_at(true);
            self.engine.set_camunda_job_priority(true);
            // #4237 review: the activation list too, so an entry whose
            // command was rejected or deferred never lends it to a later
            // local command.
            self.engine.set_capability_activation_envelope(Vec::new());
        }
        // #3558: a fresh engine (snapshot restore, replacement) starts with
        // the teardown continuations off; a local command always runs them,
        // and a replicated entry re-sets them from its mark before applying.
        self.engine.set_fanout_teardown_continuations(true);
        // #3698: likewise the staged scope-teardown announcements.
        self.engine.set_scope_teardown_stages(true);
        // #4052: likewise the staged signal recipient output.
        self.engine.set_signal_output_staging(true);
    }

    /// Sets the pre-cutover LEGACY lenient-completion host flag (#1661, ADR 0066
    /// "Rolling upgrade"; see `Engine::set_legacy_lenient_completion`). Set
    /// identically on every node from the activation policy at startup; kept
    /// across snapshot restores / engine replacement like other host config.
    pub fn set_legacy_lenient_completion(&mut self, lenient: bool) {
        self.legacy_lenient_completion = lenient;
        self.engine.set_legacy_lenient_completion(lenient);
    }

    /// Sets whether this journal's engine records the enforcement-policy
    /// downgrade fence inline (#3597; see
    /// [`Engine::set_enforcement_policy_fence_inline`]). Host config for a
    /// journal no other binary replicates (a single node); never armed on a
    /// replicated journal, whose fence is a replicated Raft command. Kept
    /// across snapshot restores / engine replacement.
    pub fn set_enforcement_policy_fence_inline(&mut self, enabled: bool) {
        let enabled = enabled && !self.replicated_apply;
        self.enforcement_policy_fence_inline = enabled;
        self.engine.set_enforcement_policy_fence_inline(enabled);
    }

    /// The currently-held activation leases `(job_key, deadline)` on the
    /// underlying engine — the body of a best-effort lease digest broadcast (see
    /// [`Engine::activated_leases`]). Pure read.
    pub fn activated_leases(&self) -> Vec<(u64, u64)> {
        self.engine.activated_leases()
    }

    /// Ends the soft lock `activation` holds on `job_key` (#4902). Journals
    /// nothing. See [`Engine::end_soft_activation`].
    pub fn end_soft_activation(
        &mut self,
        job_key: u64,
        activation: &nanobpmn_engine_core::ActivationIdentity,
        now: u64,
    ) -> bool {
        // A fenced journal (#2447) is out of service.
        self.admit_write().is_ok() && self.engine.end_soft_activation(job_key, activation, now)
    }

    /// Recovers a soft activation lease from a digest on the underlying engine
    /// (Created → Activated until `deadline`). Soft state only — journals nothing.
    /// See [`Engine::recover_lease`].
    pub fn recover_lease(
        &mut self,
        job_key: u64,
        deadline: u64,
        worker: Option<&str>,
        activated_at: Option<u64>,
        now: u64,
    ) -> bool {
        // A promoted follower may hold this job only in its cold index (#963):
        // page the owning instance in first, or the lease — and the digest's
        // worker attribution — would be silently missed. Best-effort, like the
        // digest itself: an unreadable row stays cold and is retried next tick.
        // An already-expired lease is rejected *before* paging anything in —
        // the engine would refuse it anyway, and rehydrating first would churn
        // a cold instance in and out on every digest tick until the longest
        // lease in the digest expires.
        // A fenced journal (#2447) is out of service: restore nothing.
        if deadline <= now || self.admit_write().is_err() {
            return false;
        }
        if let Some(instance) = self
            .cold
            .as_ref()
            .and_then(|cold| cold.index.instance_for_job(job_key))
        {
            let _ = self.rehydrate_cold(instance);
        }
        self.engine
            .recover_lease(job_key, deadline, worker, activated_at, now)
    }

    /// The activating worker of each soft lease (see
    /// [`Engine::activated_lease_workers`]), broadcast in the lease digest so
    /// a promoted leader restores the real attribution (#963).
    pub fn activated_lease_workers(&self) -> Vec<(u64, String)> {
        self.engine.activated_lease_workers()
    }

    /// When each soft lease was activated (see
    /// [`Engine::activated_lease_instants`]), broadcast in the lease digest.
    pub fn activated_lease_instants(&self) -> Vec<(u64, u64)> {
        self.engine.activated_lease_instants()
    }

    // --- Read delegations mirroring the engine API the server uses. ---

    pub fn state(&self) -> &State {
        self.engine.state()
    }

    /// Captures a compact, serializable snapshot of the engine's live state (see
    /// [`Engine::snapshot`]) with its off-heap payloads folded back in — the
    /// **best-effort** form, for consumers that need a value regardless of fold
    /// completeness. It currently has only test callers; it is **not** the
    /// capture behind any durable recovery point: both of those — the
    /// compaction-gating classic rotation
    /// ([`snapshot_and_rotate`](Journal::snapshot_and_rotate)) and the Raft
    /// snapshot builder (`get_snapshot_builder`, after which openraft may purge
    /// the covered log) — use the fail-closed [`try_engine_snapshot`] instead, so
    /// an incomplete snapshot is never sealed or published. (The Raft catch-up /
    /// snapshot-serving path likewise never calls this: `get_current_snapshot`
    /// serves the **stored** snapshot that `get_snapshot_builder` captured
    /// fail-closed.) This wrapper ignores a
    /// failed fold (an unreadable/absent off-heap payload is logged and left
    /// as-is, see `fold_offheap_into`), so it can return a spilled placeholder or
    /// omit a later cold row; do not persist its result as a recovery point.
    ///
    /// Spill is a live-memory artefact and must never leak into a snapshot
    /// (#1331): a spilled instance holds only an empty placeholder in hot state,
    /// and a cold instance is absent from it entirely. Both are folded back in
    /// from the spill tiers here, by **non-destructive** reads, so the live
    /// instances stay off-heap while the snapshot restores every variable and
    /// every instance with no dependency on the spill store.
    ///
    /// **Memory (#1337, #1463):** neither snapshot path materializes the whole
    /// cold set any more. The Raft path captures the streaming halves
    /// ([`streaming_snapshot_parts`](Journal::streaming_snapshot_parts)) and
    /// `build_snapshot` streams the cold/spilled rows straight from the spill
    /// store to disk in bounded chunks; the local (non-Raft) rotation uses
    /// [`streaming_snapshot_and_rotate`](Journal::streaming_snapshot_and_rotate)
    /// and
    /// [`seglog::write_snapshot_streaming`](crate::seglog::write_snapshot_streaming),
    /// which seal the same chunked sidecar framing (snapshot format v3). This
    /// best-effort value wrapper still folds, but it backs no durable recovery
    /// point.
    pub fn engine_snapshot(&self) -> nanobpmn_engine_core::EngineSnapshot {
        let mut snap = self.engine.snapshot();
        // Best-effort (see the doc above): a failed fold is logged and left
        // as-is; durable recovery points use `try_engine_snapshot` instead.
        let _ = self.fold_offheap_into(&mut snap, OrphanPolicy::Strict);
        snap
    }

    /// The fail-closed counterpart of [`engine_snapshot`](Journal::engine_snapshot):
    /// `Some(snapshot)` only when **every** indexed off-heap payload (each cold
    /// instance, each spilled variable map) folded in successfully, `None` if any
    /// read **failed** (an unreadable store/row). A *definitively absent* row is
    /// not a failure: its payload is already lost, so the instance is quarantined
    /// and the snapshot proceeds (#1383). Snapshot rotation + compaction
    /// ([`snapshot_and_rotate`](Journal::snapshot_and_rotate)) gates on this: an
    /// incomplete snapshot must never be sealed and written, or compacting the
    /// covered journal prefix would permanently discard the state the fold could
    /// not read (a transient SQLite/read/deserialization failure turned into
    /// durable data loss). Returning `None` aborts the rotation before the seal,
    /// so no segment becomes eligible for compaction and the next tick retries.
    ///
    /// **Strict** (Copilot review on #1387): a definitively absent row also
    /// fails the capture here. This is the Raft snapshot builder's capture
    /// (`get_snapshot_builder`): a Raft snapshot lets openraft purge the covered
    /// log and is shipped to peers, so a replica-local cache miss must never be
    /// turned into replicated state loss without a replicated transition
    /// recording it. Only the local journal rotation tolerates orphans — see
    /// [`try_engine_snapshot_quarantining`](Journal::try_engine_snapshot_quarantining).
    pub fn try_engine_snapshot(&self) -> Option<nanobpmn_engine_core::EngineSnapshot> {
        if self.fenced {
            return None;
        }
        let mut snap = self.engine.snapshot();
        self.fold_offheap_into(&mut snap, OrphanPolicy::Strict)?;
        Some(snap)
    }

    /// The local-journal-rotation capture (#1383): like
    /// [`try_engine_snapshot`](Journal::try_engine_snapshot), fail-closed on an
    /// *unreadable* store, but a row that is **definitively absent** from a
    /// readable, wired store is quarantined (logged once, see `note_orphan`) so a
    /// permanently lost payload cannot block local snapshots + compaction forever.
    pub fn try_engine_snapshot_quarantining(&self) -> Option<nanobpmn_engine_core::EngineSnapshot> {
        if self.fenced {
            return None;
        }
        let mut snap = self.engine.snapshot();
        self.fold_offheap_into(&mut snap, OrphanPolicy::Quarantine)?;
        Some(snap)
    }

    /// The sealing counterpart of
    /// [`try_engine_snapshot_quarantining`](Journal::try_engine_snapshot_quarantining)
    /// (#1384 review): identical capture, but a definitively-absent spill row is
    /// first routed through the durable [`Command::QuarantineOffheapOrphan`] so the
    /// `VariablesLost` incident is **journaled** (and, under Raft, replicated)
    /// before the snapshot seals and the covered log compacts away. Without this a
    /// snapshot-first discovery cleared the spilled flag and sealed the snapshot
    /// with no incident, so a restart restored the cleared flag and boot
    /// reconciliation never reported the loss. The command is idempotent, so a
    /// re-raised orphan (or one already incidented by boot reconciliation) is a
    /// no-op. `&mut self` because raising the incident mutates engine state.
    pub fn try_engine_snapshot_quarantining_with_incidents(
        &mut self,
    ) -> Option<nanobpmn_engine_core::EngineSnapshot> {
        if self.fenced {
            return None;
        }
        // Under replicated (Raft) application the classic rotation still runs on
        // the Raft-owned actor, but raising an incident here would mint a
        // replica-local key + wall-clock stamp outside any Raft proposal and
        // diverge replicas (#1384 review). Route each orphan to the
        // leader-propose channel instead (#1447) and capture STRICT: the orphan
        // aborts this rotation (exactly like the Raft snapshot builder) and the
        // leader's replicated incident lands on every replica. Reporting does
        // NOT unblock rotation: the incident leaves `variables_spilled` and the
        // off-heap rows untouched, so subsequent strict captures stay blocked
        // for a snapshot-only orphan until the deterministic apply-time repair
        // lands (#1587). The loss is reported without a replicated transition
        // ever discarding state.
        if self.replicated_apply {
            // A strict fold records the aborting absence in the orphan inbox
            // BEFORE returning `None`, so it is reported even though the
            // capture fails (#1447 review): drain it before propagating.
            let mut snap = self.engine.snapshot();
            let folded = self.fold_offheap_into(&mut snap, OrphanPolicy::Strict);
            self.drain_orphan_backlog();
            folded?;
            return Some(snap);
        }
        let mut snap = self.engine.snapshot();
        let orphans = self.fold_offheap_into(&mut snap, OrphanPolicy::Quarantine)?;
        if orphans.is_empty() {
            return Some(snap);
        }
        // Release the first capture BEFORE raising the incidents and
        // recapturing: it owns every off-heap payload the fold just
        // materialized, and the recapture below reads and allocates them all
        // again — holding both at once would double the off-heap working set
        // on the memory-constrained nodes spilling targets (Copilot review on
        // #1442).
        drop(snap);
        // Only keys whose row was DEFINITIVELY ABSENT (the fold's `Ok(None)`
        // arm) are orphans — a healthy fold also clears the snapshot copy's
        // spilled flag, so the flag pair cannot identify orphans (#1384 review).
        for key in orphans {
            // Clear the LIVE spilled flag too, keeping the surviving resident
            // map (as boot reconciliation does), so resolving the incident does
            // not leave the instance spilled and re-raise on the next snapshot.
            // A cold orphan (#1481) is not resident — nothing to rehydrate; its
            // incident is recorded by `raise_quarantine_incident`'s cold arm.
            if let Some(resident) = self.engine.instance(key).map(|i| Arc::clone(&i.variables)) {
                self.rehydrate_variables(key, resident);
            }
            // Idempotent: an orphan already carrying an active incident is a no-op.
            self.raise_quarantine_incident(key, "snapshot");
        }
        // Re-capture so the sealed snapshot CARRIES the incident(s) just raised.
        // The orphans are no longer spilled, so this cannot re-quarantine them.
        self.try_engine_snapshot_quarantining()
    }

    /// Raises the durable [`Command::QuarantineOffheapOrphan`] incident for `key`
    /// and journals it, WITHOUT the per-command spill housekeeping
    /// (`maybe_spill`) the full [`apply_command_at`](Journal::apply_command_at)
    /// path runs (#1384 review). Every quarantine site has just restored the
    /// orphan's surviving resident variables for a consumer that needs them
    /// next — the outer Modify/Migrate command, the activated job, or the
    /// snapshot recapture — and a spill check that is due with an exhausted
    /// budget would immediately re-spill the orphan, failing that outer command
    /// with `InstanceUnavailable` or filtering its job out of activation. The
    /// incident command emits only `IncidentRaised`, so the activated-job
    /// rehydration step is a no-op here; spill housekeeping is left to the
    /// outer command that follows.
    ///
    /// A **cold** orphan (#1481) — indexed in the cold tier, absent from engine
    /// state — is routed through [`Command::QuarantineColdOrphan`] instead (the
    /// resident command is a no-op for a non-resident instance, so its loss was
    /// never journaled and vanished on restart). Once its incident is
    /// journaled the key leaves the cold index: the row is gone, so there is
    /// nothing left to route to, and keeping it would re-quarantine every tick.
    fn raise_quarantine_incident(&mut self, key: Key, context: &str) {
        let cold = self.engine.instance(key).is_none()
            && self.cold.as_ref().is_some_and(|c| c.index.contains(key));
        if let Err(error) = self.admit_write() {
            // Out of service (#2447): the rebuild from disk re-detects the loss.
            tracing::error!(instance_key = key, %error, "quarantine incident skipped");
            return;
        }
        let command = if cold {
            Command::QuarantineColdOrphan { instance_key: key }
        } else {
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: None,
            }
        };
        self.engine.set_inline_drain_finalize(false);
        match self.engine.apply_command_at(command, now_millis()) {
            Ok(events) => {
                // The incident's durability is carried by the writer's ordered
                // group commit (any later barrier covers it); nothing here waits
                // on it, so abandon the receipt explicitly (#1855).
                let events = Arc::new(events);
                match self.persist(&events) {
                    Ok(commit) => {
                        commit.detach();
                        // Every persisted batch charges the spill window
                        // (#2866 review).
                        self.charge_spill_window(&events);
                    }
                    Err(error) => {
                        // The incident's own write fenced the journal: the
                        // partition is out of service; leave the index as is.
                        tracing::error!(instance_key = key, %error, "quarantine incident not journaled");
                        return;
                    }
                }
                if cold && let Some(cold) = self.cold.as_mut() {
                    cold.index.remove(key);
                }
            }
            Err(error) => {
                tracing::error!(
                    instance_key = key,
                    error = %error,
                    "{context}: failed to raise the VariablesLost incident for a \
                     quarantined orphan (will retry on the next quarantine path)"
                );
            }
        }
    }

    /// Folds cold instances and spilled variable payloads into `snap` (see
    /// [`engine_snapshot`](Journal::engine_snapshot)). Fail-closed: returns `None`
    /// the moment any indexed payload cannot be folded in (a cold row that will
    /// not read, or a spilled variable map whose row will not read), so a
    /// caller that will go on to seal + compact can abort instead of persisting an
    /// incomplete snapshot. A row that is *definitively absent* from a readable
    /// store is instead quarantined (#1383, see `note_orphan`). The `engine_snapshot` wrapper ignores the `None` (a
    /// payload that cannot be found is logged as an error and left as-is rather
    /// than silently serialized as an empty map); `try_engine_snapshot` honours it.
    fn fold_offheap_into(
        &self,
        snap: &mut nanobpmn_engine_core::EngineSnapshot,
        policy: OrphanPolicy,
    ) -> Option<Vec<Key>> {
        let mut orphans = Vec::new();
        self.begin_fold();
        // Cold rows carry their variables inline (a variable-spilled instance is
        // never cold-shed — `Engine::snapshot_instance` refuses it), so the classic
        // fold keeps them as-is; the loop below only resolves *resident*
        // variable-spilled instances.
        // Cold orphans (#1481) join the returned set so the sealing caller
        // journals their `VariablesLost` incident too.
        let (_, cold_orphans) = self.fold_cold_into(&mut snap.state, policy)?;
        orphans.extend(cold_orphans);
        for instance in snap.state.instances.values_mut() {
            if !instance.variables_spilled {
                continue;
            }
            match self.peek_spilled_variables(instance.key) {
                Ok(Some(vars)) => {
                    instance.variables = Arc::new(vars);
                    instance.variables_spilled = false;
                }
                // Definitive absence (#1383): the store read fine and has no row,
                // so retrying can never succeed. The variables are already lost;
                // blocking the snapshot would only stall compaction for every
                // other instance forever. Quarantine: clear the spilled flag and
                // KEEP the resident map — a legacy spilled instance may already
                // hold values merged in from journal-tail variable updates, and
                // those survive (Copilot review on #1387). Strict captures (Raft)
                // fail closed instead.
                Ok(None) if policy == OrphanPolicy::Quarantine => {
                    self.note_orphan(
                        instance.key,
                        "snapshot: spilled instance has no variable row in the spill store; \
                         its spilled variables are lost — quarantined (snapshotted with its \
                         surviving resident variables) so snapshots and compaction are not \
                         blocked",
                    );
                    instance.variables_spilled = false;
                    orphans.push(instance.key);
                }
                Ok(None) => {
                    self.note_blocker(
                        instance.key,
                        None,
                        "snapshot (strict): spilled instance has no variable row; aborting \
                         this snapshot",
                    );
                    // Definitive absence: report it (#1447) even though the
                    // strict capture fails.
                    self.orphans
                        .inbox
                        .record(instance.key, OrphanKind::Resident);
                    return None;
                }
                // Unreadable (SQLite/IO/decode): possibly transient — fail closed
                // so the rotation aborts before the seal and the next tick retries.
                Err(err) => {
                    self.note_blocker(
                        instance.key,
                        Some(&err),
                        "snapshot: spilled instance's variable row could not be read; \
                         aborting this snapshot (will retry)",
                    );
                    return None;
                }
            }
        }
        self.fold_succeeded();
        Some(orphans)
    }

    /// Records `key` as a quarantined off-heap orphan, logging `msg` at ERROR
    /// only the first time it is seen (#1383 — the fold runs every snapshot
    /// tick, and an orphan is permanent).
    fn note_orphan(&self, key: Key, msg: &str) {
        let first = self
            .quarantined
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key);
        if first {
            tracing::error!(instance_key = key, "{msg}");
        }
    }

    /// Starts a snapshot fold attempt: forgets the previous attempt's blockers
    /// (the log-dedupe set survives until a fold succeeds).
    fn begin_fold(&self) {
        self.snapshot_blockers
            .current
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// A fold completed: the outage (if any) is over, so a later recurrence of
    /// the same blocker is logged afresh.
    fn fold_succeeded(&self) {
        self.begin_fold();
        self.snapshot_blockers
            .logged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Records `key` as blocking the current fold, logging `msg` at ERROR only
    /// the first time the key blocks during this outage (#1385); repeats are
    /// counted in [`snapshot_blocker_logs_suppressed`](Journal::snapshot_blocker_logs_suppressed).
    fn note_blocker(&self, key: Key, err: Option<&str>, msg: &str) {
        self.snapshot_blockers
            .current
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(key);
        let first = self
            .snapshot_blockers
            .logged
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key);
        if first {
            match err {
                Some(error) => tracing::error!(instance_key = key, error, "{msg}"),
                None => tracing::error!(instance_key = key, "{msg}"),
            }
        } else {
            self.snapshot_blockers
                .suppressed
                .fetch_add(1, Ordering::Relaxed);
            tracing::debug!(instance_key = key, "{msg} (repeat)");
        }
    }

    /// Instance keys whose off-heap payload aborted the most recent snapshot
    /// fold (#1385); empty after a successful fold.
    pub fn snapshot_blockers(&self) -> Vec<Key> {
        self.snapshot_blockers
            .current
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Repeat snapshot-blocker ERROR lines suppressed so far (#1385).
    pub fn snapshot_blocker_logs_suppressed(&self) -> u64 {
        self.snapshot_blockers.suppressed.load(Ordering::Relaxed)
    }

    /// Number of off-heap rehydration reads that failed as unreadable so far
    /// (#1388) — the row was kept and the read will be retried.
    pub fn offheap_read_failures(&self) -> u64 {
        self.offheap_read_failures.load(Ordering::Relaxed)
    }

    /// The worker-facing [`ActivatedJob`] for `job_key` (#1388): `None` while the
    /// owning instance's variables are still spilled off-heap, so a job is never
    /// handed to a worker with the empty spill placeholder as its variables.
    /// The instance is rehydrated at this boundary first: `apply_command_at`
    /// may have re-spilled it right after activation (`maybe_spill`), and a
    /// healthy activation must not be withheld for that.
    pub fn resident_activated_job(&mut self, job_key: Key) -> Option<ActivatedJob> {
        if self.admit_write().is_err() {
            return None; // see `activate_jobs_with_fetch` (#1405)
        }
        let mut job = self.engine.activated_job(job_key)?;
        if self.engine.is_variables_spilled(job.instance_key)
            && (self.varstore.is_some() || self.spill.is_some())
        {
            self.rehydrate_spilled_variables(job.instance_key, job_key);
            if !self.engine.is_variables_spilled(job.instance_key) {
                job.variables = self
                    .engine
                    .element_variables(job.instance_key, job.element_instance_key);
            }
        }
        if self.engine.is_variables_spilled(job.instance_key) {
            tracing::error!(
                job_key,
                instance_key = job.instance_key,
                "activation: withholding job whose instance variables are still spilled"
            );
            return None;
        }
        Some(job)
    }

    /// Instance keys quarantined as off-heap orphans so far (#1383), sorted.
    pub fn quarantined_orphans(&self) -> Vec<Key> {
        let mut keys: Vec<Key> = self
            .quarantined
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect();
        keys.sort_unstable();
        keys
    }

    /// Boot-time reconciliation (#1383): checks every variable-spilled instance
    /// in hot state against the off-heap stores and quarantines each one whose
    /// row is **definitively absent** — clearing its spilled flag (it becomes
    /// resident with an empty variable set; the payload was already lost, e.g.
    /// state carried over from a pre-#1331 snapshot whose spill store was wiped).
    /// Logs a single summary line and returns the quarantined keys. An
    /// *unreadable* store is left alone (the snapshot fold fails closed on it and
    /// retries). Run once after recovery, with the spill tiers wired.
    pub fn reconcile_offheap_orphans(&mut self) -> Vec<Key> {
        let spilled: Vec<Key> = self
            .engine
            .state()
            .instances
            .iter()
            .filter(|(_, i)| i.variables_spilled)
            .map(|(k, _)| *k)
            .collect();
        let mut orphans = Vec::new();
        for key in spilled {
            if matches!(self.peek_spilled_variables(key), Ok(None)) {
                // Keep the resident map (it may hold journal-tail updates merged
                // in after the legacy snapshot) — only the spilled flag clears.
                let current = self
                    .engine
                    .state()
                    .instances
                    .get(&key)
                    .map(|i| Arc::clone(&i.variables))
                    .unwrap_or_default();
                self.rehydrate_variables(key, current);
                self.quarantined
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(key);
                // Raise the durable, replicated incident (#1384): route the
                // quarantine through the engine command path so the
                // `VariablesLost` incident is journaled (and, under Raft,
                // replicated) like any other — not just a local log line. The
                // command is idempotent, so a repeated reconcile after a crash
                // between the note and the journal write does not double-raise.
                // Raised WITHOUT the per-command spill housekeeping
                // (`maybe_spill`): reconcile has just restored the orphan's
                // surviving resident variables, and a due spill check with an
                // exhausted budget would immediately re-spill it (Copilot
                // review on #1442).
                self.raise_quarantine_incident(key, "boot reconciliation");
                orphans.push(key);
            }
        }
        if !orphans.is_empty() {
            orphans.sort_unstable();
            tracing::error!(
                count = orphans.len(),
                instance_keys = ?orphans,
                "boot reconciliation: quarantined spilled instance(s) whose variable row \
                 is missing from the spill store; their spilled variables are lost and \
                 they keep only their surviving resident variables"
            );
        }
        orphans
    }

    /// Folds every cold (wholly off-heap) instance's control state back into
    /// `state` as a resident instance, returning each folded instance's
    /// `(key, variables)`.
    ///
    /// Shared by the classic snapshot ([`fold_offheap_into`](Journal::fold_offheap_into))
    /// and the lean checkpoint ([`snapshot_and_rotate_lean`](Journal::snapshot_and_rotate_lean)):
    /// cold spill removes a *whole* instance from engine state and is configured
    /// independently of lean mode, and nothing rebuilds the cold table at boot
    /// (the in-RAM index is populated only by in-process shedding), so **every**
    /// snapshot path must fold cold instances back in or they silently vanish on
    /// the next restart — the #1331 cold-tier defect. Fail-closed: a cold row that
    /// cannot be read is logged and the whole fold returns `None`, so a caller
    /// that seals + compacts aborts rather than persisting a snapshot that omits a
    /// live instance. A cold row always carries its variables inline (a
    /// variable-spilled instance is never cold-shed —
    /// [`Engine::snapshot_instance`] refuses it), so the returned payloads are
    /// authoritative.
    fn fold_cold_into(
        &self,
        state: &mut nanobpmn_engine_core::State,
        policy: OrphanPolicy,
    ) -> Option<(VarUpsertDelta, Vec<Key>)> {
        let mut folded = Vec::new();
        let mut orphans = Vec::new();
        // No cold tier configured is not a failure — nothing to fold, so succeed
        // with an empty delta. Only an indexed cold row that will not read fails
        // the fold (`None`).
        let Some(cold) = self.cold.as_ref() else {
            return Some((folded, orphans));
        };
        for key in cold.index.keys() {
            match cold.store.try_get_cold(key) {
                Ok(Some(instance)) => {
                    nanobpmn_engine_core::restore_instance_snapshot(state, instance);
                    if let Some(inst) = state.instances.get(&key) {
                        folded.push((key, Arc::clone(&inst.variables)));
                    }
                }
                // Definitive absence (#1383): the whole instance is already lost
                // and can never be folded in; quarantine it (log once) rather
                // than block every future snapshot and all compaction.
                // The key is returned so a sealing caller journals the durable
                // `VariablesLost` incident before the seal (#1481).
                Ok(None) if policy == OrphanPolicy::Quarantine => {
                    self.note_orphan(
                        key,
                        "snapshot: cold instance has no row in the spill store; it is lost \
                         — quarantined (omitted) so snapshots and compaction are not blocked",
                    );
                    orphans.push(key);
                }
                Ok(None) => {
                    self.note_blocker(
                        key,
                        None,
                        "snapshot (strict): cold instance has no row; aborting this snapshot",
                    );
                    // Definitive absence: report it (#1447) even though the
                    // strict capture fails.
                    self.orphans.inbox.record(key, OrphanKind::Cold);
                    return None;
                }
                // Unreadable: possibly transient — fail closed and retry.
                Err(err) => {
                    self.note_blocker(
                        key,
                        Some(&err.to_string()),
                        "snapshot: cold instance's row could not be read; aborting this \
                         snapshot (will retry)",
                    );
                    return None;
                }
            }
        }
        Some((folded, orphans))
    }

    /// Decomposes the live engine into the streaming halves and the store handles
    /// needed to stream them to disk — everything the caller needs to run the
    /// serialize **off** the engine thread (#1337). Runs on the engine thread (a
    /// consistent read of the live state + the cold routing index); the returned
    /// parts own only `Arc` store handles and the resident payloads, so the
    /// follow-up [`write_streaming_snapshot_from_stores`](crate::snapstream::write_streaming_snapshot_from_stores)
    /// is purely synchronous and never folds the whole cold set into one
    /// in-memory [`EngineSnapshot`].
    ///
    /// A variable-spilled resident instance keeps its placeholder here; its real
    /// payload is resolved from the spill tier as it streams out. A cold instance
    /// is not read at all here — only its key is captured, and the row is read
    /// lazily during the stream.
    ///
    /// Returns `None` while the journal is fenced after an aborted Raft entry
    /// (#1405): the live engine may hold the entry's partial, non-durable
    /// effects, so no capture of it may be persisted or shipped.
    pub fn streaming_snapshot_parts(
        &self,
    ) -> Option<(
        crate::snapstream::StreamingCapture,
        Vec<Key>,
        crate::snapstream::SpillStores,
    )> {
        if self.fenced {
            return None;
        }
        // Only the clone runs here; the O(live state) decomposition into the
        // control skeleton + per-instance payloads is deferred to the off-actor
        // writer (#3218, `StreamingCapture::into_parts`).
        let full = self.engine.snapshot();
        // The variable-spilled resident instances, whose off-heap rows must be
        // pinned at capture time (a key scan, not a decomposition).
        let spilled: Vec<Key> = full
            .state
            .instances
            .values()
            .filter(|i| i.variables_spilled)
            .map(|i| i.key)
            .collect();
        let cold_keys: Vec<Key> = self
            .cold
            .as_ref()
            .map(|c| c.index.keys().collect())
            .unwrap_or_default();
        let stores = crate::snapstream::SpillStores {
            cold: self.cold.as_ref().map(|c| Arc::clone(&c.store)),
            spill: self.spill.as_ref().map(|s| Arc::clone(&s.store)),
            varstore: self.varstore.as_ref().map(Arc::clone),
            // Legacy fallback for a lean var-store miss (#1574 review): the same
            // spill-or-cold tier `peek_spilled_variables` consults before it
            // refuses to declare a loss.
            legacy: self
                .spill
                .as_ref()
                .map(|s| Arc::clone(&s.store))
                .or_else(|| self.cold.as_ref().map(|c| Arc::clone(&c.store))),
            // Under replicated apply this capture feeds the off-thread Raft
            // snapshot writer: a definitive absence it hits is reported to the
            // leader-propose machinery (#1447) before the build fails closed.
            absences: self.replicated_apply.then(|| self.orphans.inbox.clone()),
            pins: self.pin_offheap_rows(cold_keys.iter().copied().chain(spilled.iter().copied())),
            // Lean mode (#1893): the var store's capture-bound read view over
            // the variable-spilled instances, so a re-spill after capture
            // never leaks a newer payload into the snapshot.
            varstore_pin: self
                .varstore
                .as_ref()
                .map(|vs| vs.pin_view(spilled.iter().copied())),
            // A row the writer cannot resolve requests a full revalidation on
            // the next capture (#3579).
            revalidate: Some(self.offheap_validated.signal.clone()),
        };
        Some((
            crate::snapstream::StreamingCapture::deferred(full),
            cold_keys,
            stores,
        ))
    }

    /// Pins every distinct classic off-heap store (cold tier and variable
    /// spill, usually one shared store) for a snapshot capture (#1880), so the
    /// off-thread writer can read each row the capture references even when a
    /// later command rehydrates it. See [`crate::varspill::RowPin`].
    ///
    /// `scope` is every key the capture references; only those rows are
    /// preserved on overwrite (bounded memory, #1885).
    fn pin_offheap_rows(
        &self,
        scope: impl IntoIterator<Item = Key>,
    ) -> Vec<crate::varspill::RowPin> {
        let scope: BTreeSet<Key> = scope.into_iter().collect();
        let mut stores: Vec<&Arc<VarSpillStore>> = Vec::new();
        for store in [
            self.cold.as_ref().map(|c| &c.store),
            self.spill.as_ref().map(|s| &s.store),
        ]
        .into_iter()
        .flatten()
        {
            if !stores.iter().any(|seen| Arc::ptr_eq(seen, store)) {
                stores.push(store);
            }
        }
        stores
            .into_iter()
            .map(|store| store.pin_rows(scope.iter().copied()))
            .collect()
    }

    /// Streaming/sidecar counterpart of [`try_engine_snapshot`](Journal::try_engine_snapshot)
    /// (#1337): captures a self-contained snapshot **without** materializing the
    /// whole cold/spilled set in one in-memory [`EngineSnapshot`], streaming it
    /// to `path` as bounded chunk frames. Fail-closed, exactly like
    /// [`try_engine_snapshot`](Journal::try_engine_snapshot): returns `Err` the
    /// moment any cold row or spilled payload cannot be read, and the partial
    /// file is removed, so an incomplete snapshot is never sealed.
    pub fn write_streaming_snapshot_to(
        &self,
        path: &std::path::Path,
        header_line: &str,
        covered_events: u64,
    ) -> std::io::Result<()> {
        let (capture, cold_keys, stores) = self.streaming_snapshot_parts().ok_or_else(|| {
            std::io::Error::other(
                "journal fenced (aborted Raft entry or refused batch write); refusing to snapshot (#1405)",
            )
        })?;
        crate::snapstream::write_streaming_snapshot_from_stores(
            path,
            header_line,
            covered_events,
            // Not a seglog journal base: no rebase-floor identity (#1405).
            None,
            capture,
            &cold_keys,
            stores,
            false,
        )
    }

    /// Reads a cold instance's whole snapshot row without restoring it into the
    /// engine — the validation read for the streaming capture (#1463 review).
    /// `Ok(Some)` the row is present and readable; `Ok(None)` it is definitively
    /// absent (the payload is already lost); `Err` the store/row is unreadable
    /// (possibly transient). Never becomes resident in engine state.
    fn peek_cold_instance(&self, key: Key) -> Result<Option<()>, String> {
        let Some(cold) = self.cold.as_ref() else {
            return Err("no cold store wired; cannot establish row presence".to_string());
        };
        cold.store
            .try_get_cold(key)
            .map(|opt| opt.map(|_| ()))
            .map_err(|e| e.to_string())
    }

    /// Reads a spilled instance's variables without consuming them: from the
    /// authoritative var store in lean mode, else from the spill cache.
    ///
    /// `Ok(None)` is a definitive absence — **only** a successful lookup in a
    /// wired, readable store establishes it. `Err` covers an unreadable
    /// store/row (#1383), **no store wired at all** (startup may continue
    /// without the spill tier, so an unwired store proves nothing about the row
    /// on disk), and a lean-mode miss whose legacy spill row still exists (a
    /// lean-over-legacy transition that has not migrated it yet) — all of which
    /// must fail closed rather than be quarantined (Copilot review on #1387).
    fn peek_spilled_variables(&self, key: Key) -> Result<Option<BTreeMap<String, Value>>, String> {
        let legacy = self
            .spill
            .as_ref()
            .map(|vs| &vs.store)
            .or(self.cold.as_ref().map(|c| &c.store));
        if let Some(vstore) = self.varstore.as_ref() {
            return match vstore.try_get(key).map_err(|e| e.to_string())? {
                Some(vars) => Ok(Some(vars)),
                // Don't restore the (possibly stale) legacy row; just refuse to
                // call the payload lost while it still exists.
                None => match legacy {
                    // Either legacy table (spill row OR whole-instance cold row)
                    // keeps the payload alive (#1574 review) — the same check the
                    // streaming writer makes (`try_has_legacy_payload`).
                    Some(store) => match store
                        .try_has_legacy_payload(key)
                        .map_err(|e| e.to_string())?
                    {
                        true => Err("var store has no row but a legacy spill/cold row exists \
                                     (unmigrated lean-over-legacy state)"
                            .to_string()),
                        false => Ok(None),
                    },
                    // No legacy tier to check: an empty var store cannot prove
                    // a lean-over-legacy placeholder's payload is gone — fail
                    // closed (Copilot review on #1387).
                    None => Err("var store has no row and no legacy spill tier is wired \
                                 to rule out an unmigrated legacy row"
                        .to_string()),
                },
            };
        }
        match legacy {
            Some(store) => store.try_get(key).map_err(|e| e.to_string()),
            None => Err("no spill store wired; cannot establish row absence".to_string()),
        }
    }

    /// Whether this journal is backed by a segmented (bounded-disk) log.
    pub fn is_segmented(&self) -> bool {
        self.seg.is_some()
    }

    /// This journal's live engine [`State`], as recovered at boot (snapshot +
    /// surviving-tail replay). Used to reproject a read model that has fallen
    /// below the journal compaction floor (issue #732).
    pub fn engine_state(&self) -> &nanobpmn_engine_core::State {
        self.engine.state()
    }

    /// The global partition id this journal's engine owns (0 for single-partition).
    pub fn partition_id(&self) -> u64 {
        self.partition_id
    }

    /// Captures the engine snapshot and seals (rotates) the active segment at the
    /// exact boundary the snapshot covers, returning `(snapshot, covered_events)`
    /// — the absolute count of events the snapshot subsumes. `None` for a journal
    /// that is not segmented (or whose writer is gone).
    ///
    /// Must run **on the engine actor thread** (e.g. via `DeepthiHandle::with`):
    /// the snapshot reflects every command applied so far, and routing the rotate
    /// through the same ordered writer channel — after the writes those commands
    /// already enqueued — makes the sealed boundary line up exactly with the
    /// snapshot. No command runs between the snapshot and the seal because the
    /// actor is single-threaded.
    pub fn snapshot_and_rotate(&mut self) -> Option<(nanobpmn_engine_core::EngineSnapshot, u64)> {
        if self.fenced {
            return None;
        }
        self.seg.as_ref()?;
        // Fail-closed: abort the rotation (returning `None` before the seal) if any
        // off-heap payload could not be folded in, so an incomplete snapshot is
        // never sealed/written and its covered prefix never becomes eligible for
        // compaction — the caller skips this tick and retries. A definitively
        // absent spill row is quarantined AND its `VariablesLost` incident is
        // journaled before the seal (#1384 review), so the loss survives restart.
        // The capture borrows `self` mutably, so it runs before the `writer` borrow.
        let snap = self.try_engine_snapshot_quarantining_with_incidents()?;
        self.rotate_sealing().map(|covered| (snap, covered))
    }

    /// The streaming/sidecar counterpart of
    /// [`snapshot_and_rotate`](Journal::snapshot_and_rotate) (#1463): captures the
    /// same consistent engine state and seals the active segment at the same
    /// boundary, but returns the **decomposed streaming parts**
    /// ([`streaming_snapshot_parts`](Journal::streaming_snapshot_parts)) instead
    /// of one folded in-memory [`EngineSnapshot`]. The caller streams them to
    /// disk off the engine thread with
    /// [`write_streaming_snapshot_from_stores`](crate::snapstream::write_streaming_snapshot_from_stores)
    /// (via [`seglog::write_snapshot_streaming`](crate::seglog::write_snapshot_streaming)),
    /// so the whole cold/spilled set is never resident at once on the local
    /// (non-Raft) snapshot path either.
    ///
    /// Fail-closed like [`snapshot_and_rotate`](Journal::snapshot_and_rotate),
    /// but without peeking every off-heap row on the engine actor (#3579): the
    /// off-actor writer reads every row and aborts the write on a missing or
    /// unreadable one (an incomplete snapshot is never sealed), recording the
    /// key. The NEXT capture re-peeks that key; a definitively-absent row is
    /// then quarantined with its journaled `VariablesLost` incident before the
    /// seal (#1384), together with every other lost row (a full sweep), and a
    /// proven-absent COLD key is excluded from the returned `cold_keys` so the
    /// streaming writer does not reject the lost row on every tick (which would
    /// block snapshots and compaction forever). Rows are peeked one at a time
    /// and dropped (never folded into one in-memory snapshot, #1463 review).
    ///
    /// **Capture→write races (#1463 review):** the returned store handles are
    /// shared `Arc`s, so a command resuming between the capture and the off-thread
    /// write can rehydrate (forgetting a row) or re-spill (rewriting one). That
    /// race is **fail-closed, never a torn snapshot**: a row the writer can no
    /// longer read aborts the write and removes the partial file (exactly like an
    /// unreadable row), so an incomplete snapshot is never sealed and the covered
    /// prefix never compacts — the tick retries. A re-spilled row is rewritten
    /// under the same key with equal-or-newer state, so the write either resolves
    /// the current payload or fails closed; it never seals a stale one.
    pub fn streaming_snapshot_and_rotate(
        &mut self,
    ) -> Option<(
        crate::snapstream::StreamingCapture,
        Vec<Key>,
        crate::snapstream::SpillStores,
        u64,
    )> {
        // Fenced after an aborted Raft entry (#1405): refuse BEFORE validation
        // can journal anything or the seal can rotate.
        if self.fenced {
            return None;
        }
        self.seg.as_ref()?;
        let started = std::time::Instant::now();
        let out = self.streaming_snapshot_and_rotate_inner();
        crate::metrics::observe_snapshot_capture(started.elapsed());
        out
    }

    fn streaming_snapshot_and_rotate_inner(
        &mut self,
    ) -> Option<(
        crate::snapstream::StreamingCapture,
        Vec<Key>,
        crate::snapstream::SpillStores,
        u64,
    )> {
        // Re-peek only the rows the last streaming write could not resolve
        // (#3579), quarantining any lost row (journaling its `VariablesLost`
        // incident BEFORE the seal) and collecting the cold keys proven ABSENT
        // so they are excluded from the streaming write.
        // Every phase runs ON the engine actor, so its duration is time no
        // command is served. Log each phase so a stalled drain names the phase
        // it is stuck in (#3270), and warn when the whole capture is slow.
        let started = std::time::Instant::now();
        tracing::debug!("snapshot capture: validating off-heap rows");
        let absent_cold = self.validate_offheap_for_streaming()?;
        let validated = started.elapsed();
        tracing::debug!(
            elapsed_ms = validated.as_millis() as u64,
            "snapshot capture: collecting streaming parts"
        );
        let (capture, cold_keys, stores) = self.streaming_snapshot_parts()?;
        let cold_keys: Vec<Key> = cold_keys
            .into_iter()
            .filter(|k| !absent_cold.contains(k))
            .collect();
        let parts = started.elapsed();
        tracing::debug!(
            elapsed_ms = parts.as_millis() as u64,
            "snapshot capture: sealing the active segment"
        );
        let covered = self.rotate_sealing()?;
        let total = started.elapsed();
        let fields = (
            validated.as_millis() as u64,
            parts.saturating_sub(validated).as_millis() as u64,
            total.saturating_sub(parts).as_millis() as u64,
            cold_keys.len(),
        );
        if total >= SLOW_CAPTURE_WARN {
            tracing::warn!(
                validate_ms = fields.0,
                parts_ms = fields.1,
                seal_ms = fields.2,
                cold_rows = fields.3,
                "snapshot capture held the engine actor for {} ms (no commands served meanwhile)",
                total.as_millis()
            );
        } else {
            tracing::debug!(
                validate_ms = fields.0,
                parts_ms = fields.1,
                seal_ms = fields.2,
                cold_rows = fields.3,
                "snapshot capture finished"
            );
        }
        Some((capture, cold_keys, stores, covered))
    }

    /// The fail-closed off-heap validation behind
    /// [`streaming_snapshot_and_rotate`](Journal::streaming_snapshot_and_rotate)
    /// (#1463 review, #3579). No row is peeked on the engine actor unless the
    /// last streaming write failed on one: the writer reads every row off the
    /// actor and records the failing key. Those keys are re-peeked here and the
    /// pure kernel [`recheck_decision`](crate::offheap_validation::recheck_decision)
    /// decides: an UNREADABLE row aborts (`None`, retry next tick); a
    /// DEFINITIVELY ABSENT row runs the full
    /// [`sweep`](Journal::sweep_offheap_for_streaming), which quarantines every
    /// lost row before the seal; otherwise the capture proceeds. Returns the cold
    /// keys proven absent (to be excluded from the streaming write).
    fn validate_offheap_for_streaming(&mut self) -> Option<Vec<Key>> {
        use crate::offheap_validation::{Recheck, recheck_decision};

        // Off-actor validation (#3579): the streaming writer reads every row
        // and records any key it could not resolve. Only those keys are peeked
        // here; a capture with no writer failure makes no store reads at all.
        let signalled = self.offheap_validated.signal.take();
        if signalled.is_empty() {
            self.fold_succeeded();
            return Some(Vec::new());
        }
        let started = std::time::Instant::now();
        let mut probes = Vec::with_capacity(signalled.len());
        let mut unreadable: Option<(Key, String)> = None;
        for &key in &signalled {
            let (probe, err) = self.probe_offheap(key);
            if let (Some(err), None) = (err, unreadable.as_ref()) {
                unreadable = Some((key, err));
            }
            probes.push(probe);
        }
        let decision = recheck_decision(&probes);
        tracing::info!(
            signalled = signalled.len(),
            decision = ?decision,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "snapshot capture: re-peeked the off-heap rows the last streaming write \
             could not resolve"
        );
        match decision {
            Recheck::Proceed => {
                self.fold_succeeded();
                Some(Vec::new())
            }
            Recheck::Abort => {
                // Keep the keys pending so the retry re-peeks them even if no
                // writer runs in between.
                for &key in &signalled {
                    self.offheap_validated.signal.raise(key);
                }
                self.begin_fold();
                if let Some((key, err)) = unreadable {
                    self.note_blocker(
                        key,
                        Some(&err),
                        "snapshot: an off-heap row could not be read; aborting this \
                         snapshot (will retry)",
                    );
                }
                None
            }
            Recheck::FullSweep => self.sweep_offheap_for_streaming(),
        }
    }

    /// One signalled key's re-peek: whether it is still off-heap, and if so
    /// whether its row is present, definitively absent, or unreadable (with
    /// the error).
    fn probe_offheap(&mut self, key: Key) -> (crate::offheap_validation::Probe, Option<String>) {
        use crate::offheap_validation::Probe;
        let spilled = self
            .engine
            .instance(key)
            .is_some_and(|i| i.variables_spilled);
        let cold = !spilled && self.cold.as_ref().is_some_and(|c| c.index.contains(key));
        if !spilled && !cold {
            return (Probe::NotOffheap, None);
        }
        self.offheap_validated.reads = self.offheap_validated.reads.saturating_add(1);
        let peeked = if spilled {
            self.peek_spilled_variables(key).map(|row| row.is_some())
        } else {
            self.peek_cold_instance(key).map(|row| row.is_some())
        };
        match peeked {
            Ok(true) => (Probe::Present, None),
            Ok(false) => (Probe::Absent, None),
            Err(err) => (Probe::Unreadable, Some(err)),
        }
    }

    /// The full off-heap sweep, run only after a signalled row proved
    /// definitively absent (a real loss): every resident spilled instance and
    /// every indexed cold row is peeked (read + dropped), so EVERY lost row is
    /// quarantined in this one capture. An UNREADABLE row fails closed (`None`
    /// — abort before the seal, retry next tick). A DEFINITIVELY ABSENT row is
    /// quarantined and its `VariablesLost` incident journaled before the seal
    /// (local policy; under replicated apply the capture is STRICT — an orphan
    /// aborts the rotation, #1384 — but is first handed to the leader-propose
    /// channel so the loss is reported by a replicated incident, #1447).
    /// Returns the cold keys proven absent (excluded from the streaming write).
    fn sweep_offheap_for_streaming(&mut self) -> Option<Vec<Key>> {
        use std::collections::BTreeSet;
        let strict = self.replicated_apply;
        let mut absent_cold: Vec<Key> = Vec::new();
        let mut orphans: BTreeSet<Key> = BTreeSet::new();

        self.begin_fold();

        // Resident spilled instances: peek each new payload (dropped immediately).
        let spilled_keys: Vec<Key> = self
            .engine
            .state()
            .instances
            .values()
            .filter(|i| i.variables_spilled)
            .map(|i| i.key)
            .collect();
        let validate_started = std::time::Instant::now();
        let spilled_total = spilled_keys.len();
        for (i, &key) in spilled_keys.iter().enumerate() {
            log_validate_progress("spilled", i, spilled_total, validate_started);
            self.offheap_validated.reads = self.offheap_validated.reads.saturating_add(1);
            match self.peek_spilled_variables(key) {
                Ok(Some(_)) => {}
                Ok(None) if !strict => {
                    self.note_orphan(
                        key,
                        "snapshot: spilled instance has no variable row in the spill store; \
                         its spilled variables are lost — quarantined (snapshotted with its \
                         surviving resident variables) so snapshots and compaction are not \
                         blocked",
                    );
                    orphans.insert(key);
                }
                Ok(None) => {
                    self.note_blocker(
                        key,
                        None,
                        "snapshot (strict): spilled instance has no variable row; aborting \
                         this snapshot",
                    );
                    // Under replicated apply the strict capture aborts, but the
                    // definitive absence is still reported (#1447).
                    self.report_orphan_for_replication(key, OrphanKind::Resident, "snapshot");
                    return None;
                }
                Err(err) => {
                    self.note_blocker(
                        key,
                        Some(&err),
                        "snapshot: spilled instance's variable row could not be read; \
                         aborting this snapshot (will retry)",
                    );
                    return None;
                }
            }
        }

        // Cold rows: peek each (read + dropped, never restored into the engine).
        let cold_keys: Vec<Key> = self
            .cold
            .as_ref()
            .map(|c| c.index.keys().collect())
            .unwrap_or_default();
        let cold_total = cold_keys.len();
        for (i, &key) in cold_keys.iter().enumerate() {
            log_validate_progress("cold", i, cold_total, validate_started);
            self.offheap_validated.reads = self.offheap_validated.reads.saturating_add(1);
            match self.peek_cold_instance(key) {
                Ok(Some(())) => {}
                Ok(None) if !strict => {
                    self.note_orphan(
                        key,
                        "snapshot: cold instance has no row in the spill store; it is lost \
                         — quarantined (omitted) so snapshots and compaction are not blocked",
                    );
                    absent_cold.push(key);
                    orphans.insert(key);
                }
                Ok(None) => {
                    self.note_blocker(
                        key,
                        None,
                        "snapshot (strict): cold instance has no row; aborting this snapshot",
                    );
                    self.report_orphan_for_replication(key, OrphanKind::Cold, "snapshot");
                    return None;
                }
                Err(err) => {
                    self.note_blocker(
                        key,
                        Some(&err.to_string()),
                        "snapshot: cold instance's row could not be read; aborting this \
                         snapshot (will retry)",
                    );
                    return None;
                }
            }
        }
        self.fold_succeeded();
        let swept = validate_started.elapsed();
        let peeks = spilled_total.saturating_add(cold_total);
        tracing::warn!(
            spilled_rows = spilled_total,
            cold_rows = cold_total,
            lost_rows = orphans.len(),
            elapsed_ms = swept.as_millis() as u64,
            per_peek_us = (swept.as_micros() / (peeks.max(1) as u128)) as u64,
            "snapshot capture: full off-heap sweep on the engine actor after a lost row"
        );

        // Journal the VariablesLost incident for each orphan BEFORE the seal
        // (#1384), mirroring `try_engine_snapshot_quarantining_with_incidents`.
        // Under replicated apply we returned None on the first orphan already.
        for &key in &orphans {
            // Clear the LIVE spilled flag for a resident orphan (a cold orphan is
            // off-heap already), keeping the surviving resident map, so resolving
            // the incident does not leave it spilled and re-raise next snapshot.
            let resident = self
                .engine
                .instance(key)
                .map(|i| Arc::clone(&i.variables))
                .unwrap_or_default();
            self.rehydrate_variables(key, resident);
            self.raise_quarantine_incident(key, "snapshot");
        }
        Some(absent_cold)
    }

    /// How many off-heap store reads streaming-capture validation has made
    /// on the engine actor (#3579): the cost-ratchet observable — zero while no
    /// streaming write has failed, never proportional to the backlog except in
    /// the full sweep after a lost row.
    pub fn offheap_validation_reads(&self) -> u64 {
        self.offheap_validated.reads
    }

    /// The seal half of a snapshot rotation, shared by
    /// [`snapshot_and_rotate`](Journal::snapshot_and_rotate) and
    /// [`streaming_snapshot_and_rotate`](Journal::streaming_snapshot_and_rotate):
    /// routes the rotate through the ordered writer channel (after every write
    /// the captured state already reflects) and returns this partition's covered
    /// event count at the sealed boundary. `None` when the writer is gone.
    fn rotate_sealing(&mut self) -> Option<u64> {
        let writer = self.writer.as_ref()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if writer.send(WriterMsg::Rotate(reply_tx)).is_err() {
            return None;
        }
        let info = reply_rx.blocking_recv().ok()?;
        // On the multi-partition path the seal carries per-partition boundaries;
        // this journal's covered count is its own partition's cumulative total.
        // On the single-partition path `per_partition_end` is empty and the whole
        // log belongs to partition 0, so `info.end` is the covered count.
        let covered = info
            .per_partition_end
            .get(self.partition_id as usize)
            .copied()
            .unwrap_or(info.end);
        Some(covered)
    }

    /// Makes the engine's CURRENT state this journal's durable recovery base
    /// (#1405): seals the active segment at the current boundary and persists a
    /// snapshot covering it (lean: the variable delta goes to the var store
    /// first), in the layout this journal recovers from (single-partition
    /// snapshot file, or this partition's entry in the combined multi-partition
    /// snapshot). Called right after the engine adopts a Raft snapshot that is
    /// NEWER than the journal: without it the journal would hold only the older
    /// history, and once later entries were journaled a restart preferring the
    /// journal would lose everything only the snapshot carried.
    ///
    /// An in-memory journal (no writer) has nothing durable to rebase and is a
    /// no-op. A durable journal that cannot hold a snapshot base (non-segmented),
    /// or a failed/refused checkpoint (fenced, unfoldable cold state), errors —
    /// the caller must fail closed rather than run on a journal that would
    /// silently lose state on the next restart.
    ///
    /// A segmented journal requires its directory's
    /// [`CheckpointPermit`](crate::seglog::CheckpointPermit) (else it errors): the whole cycle is serialized with the periodic
    /// checkpoint, so an older periodic capture cannot be published over the
    /// adopted base. A durable REBASE FLOOR is recorded before the base snapshot
    /// is published, so recovery fails closed (never replays a history lacking
    /// the adopted state) if that snapshot is later missing or unreadable. The
    /// base is staged before the floor, so a crash between the two is finished
    /// by the next recovery instead of leaving a member that cannot boot.
    pub fn checkpoint_base(
        &mut self,
        permit: Option<&crate::seglog::CheckpointPermit>,
    ) -> io::Result<()> {
        self.checkpoint_adopted_base(permit, None)
    }

    /// [`checkpoint_base`](Self::checkpoint_base) of an adoption whose
    /// read-model reconcile is pending at `marker`, which a recovery that
    /// finishes an interrupted checkpoint then confirms.
    fn checkpoint_adopted_base(
        &mut self,
        permit: Option<&crate::seglog::CheckpointPermit>,
        marker: Option<&Path>,
    ) -> io::Result<()> {
        if self.writer.is_none() {
            return Ok(());
        }
        let Some(seg) = self.seg.clone() else {
            return Err(io::Error::other(
                "a non-segmented (legacy single-file) durable journal cannot hold a Raft \
                 snapshot as its recovery base, so booting it over a newer snapshot would \
                 lose that snapshot's state on a later restart; re-enable the segmented \
                 journal (the default) for this replica (#1405)",
            ));
        };
        if !permit.is_some_and(|p| p.is_for(&seg)) {
            return Err(io::Error::other(
                "checkpoint_base requires this journal directory's checkpoint permit (#1405)",
            ));
        }
        let refused = || io::Error::other("journal checkpoint refused (fenced or incomplete)");
        let floor_partition = self.floor_partition();
        let varstore = self.varstore.clone();
        let (snap, covered, upserts, forgets) = if let Some(vs) = varstore.as_ref() {
            let (snap, covered, mut upserts, forgets) =
                self.snapshot_and_rotate_lean().ok_or_else(refused)?;
            upserts.extend(spilled_variables(&snap, vs)?);
            (snap, covered, upserts, forgets)
        } else {
            let (snap, covered) = self.snapshot_and_rotate().ok_or_else(refused)?;
            (snap, covered, Vec::new(), Vec::new())
        };
        let base = crate::seglog::StagedBase::new(covered, varstore.is_some(), snap, marker)
            .with_vars(upserts, forgets)
            .with_backfill_floor(self.diverged_history_end(&seg));
        // Stage the whole base, THEN publish the rebase floor naming it, and
        // only then touch any authoritative state. A crash before the floor
        // leaves the old state whole; a crash after it leaves a floor no older
        // snapshot satisfies, so recovery never mixes newly adopted variables
        // with the old control state (#1405) but finishes the staged base.
        crate::seglog::stage_base(&seg.dir, floor_partition, &base)?;
        injected_base_crash(&seg.dir, BaseStep::Staged)?;
        crate::seglog::publish_rebase_floor(&seg.dir, floor_partition, covered, base.id())?;
        injected_base_crash(&seg.dir, BaseStep::Floor)?;
        crate::seglog::publish_base(&seg.dir, floor_partition, base, varstore.as_deref())
    }

    /// This journal's segmented seal state, if segmented — the source of the
    /// [`CheckpointPermit`](crate::seglog::CheckpointPermit) that
    /// [`checkpoint_base`](Journal::checkpoint_base) requires.
    pub fn seg_shared(&self) -> Option<Arc<SegShared>> {
        self.seg.clone()
    }

    /// The directory of this journal's durable segmented log, when it has one
    /// (#1691 review): the STABLE per-partition location a crash-durable fence
    /// (the divergence marker) is anchored to, independent of whether the
    /// partition's Raft log is durable this boot. `None` for in-memory and
    /// legacy single-file journals.
    pub fn durable_dir(&self) -> Option<&Path> {
        self.seg.as_ref().map(|seg| seg.dir.as_path())
    }

    /// The lean-snapshot counterpart of
    /// [`snapshot_and_rotate`](Journal::snapshot_and_rotate): drains this
    /// partition's variable delta since the last checkpoint (the current maps of
    /// instances whose variables changed, plus the keys of instances that reached
    /// a terminal state), captures a **control-only** snapshot (empty variable
    /// maps), and seals the active segment at the covered boundary — all on the
    /// engine actor thread, so the delta, snapshot and seal describe the same
    /// point. The caller writes the delta to the durable var store and the lean
    /// snapshot to disk (both off the engine thread). Returns
    /// `(lean_snapshot, covered_events, upserts, forgets)`, or `None` if not
    /// segmented / the writer is gone. Only meaningful when a var store is wired
    /// ([`set_varstore`](Journal::set_varstore)); the drain is empty otherwise.
    ///
    /// Cold (wholly off-heap) instances are folded back in too: cold spill is
    /// configured independently of lean mode, so a cold instance is absent from
    /// both the control-only snapshot and the var store's working set, and would
    /// silently vanish on restart (the #1331 cold-tier defect). Its control state
    /// goes into the snapshot and its variables are routed through the upsert
    /// delta — keeping the snapshot variable-free while the var store stays the
    /// authoritative, consistent source for variables (no recovery rewind).
    /// Fail-closed: returns `None` (aborting before the seal) if a cold instance
    /// cannot be folded in, so an incomplete lean checkpoint never gates
    /// compaction.
    pub fn snapshot_and_rotate_lean(&mut self) -> Option<LeanCheckpoint> {
        if self.fenced {
            return None;
        }
        self.seg.as_ref()?;
        // Fold cold instances FIRST: it is a pure read of engine + cold store (no
        // mutation), so doing it before the drain is equivalent on the success
        // path, and on the fail-closed abort path it returns `None` WITHOUT having
        // drained the dirty-var delta — leaving the accumulated upserts/forgets
        // intact so the next checkpoint still captures them (draining first and
        // then aborting would silently drop them).
        let (mut snap, mut cold_upserts, cold_orphans) = self.lean_snapshot_and_cold_upserts()?;
        // A definitively-absent cold row (#1481): journal its durable
        // `VariablesLost` incident BEFORE the seal, then recapture so the sealed
        // checkpoint carries it (the orphan leaves the cold index once recorded,
        // so the recapture cannot re-quarantine it). Under replicated apply the
        // checkpoint aborts (the orphan's row cannot be folded in), but the
        // orphan is first handed to the leader-propose channel so the loss is
        // still reported by a replicated incident (#1447).
        if !cold_orphans.is_empty() {
            if self.replicated_apply {
                for key in cold_orphans {
                    self.report_orphan_for_replication(key, OrphanKind::Cold, "lean snapshot");
                }
                return None;
            }
            drop(snap);
            drop(cold_upserts);
            for key in cold_orphans {
                self.raise_quarantine_incident(key, "lean snapshot");
            }
            (snap, cold_upserts, _) = self.lean_snapshot_and_cold_upserts()?;
        }
        // Mark the var store's pending-spill watermark at this capture (#1487):
        // instances spilled now are skipped by the drain below, so the matching
        // checkpoint must promote exactly the spill rows written before it.
        if let Some(vs) = self.varstore.as_ref() {
            vs.mark_capture(self.partition_id).ok()?;
        }
        // Drain BEFORE the seal so the delta reflects exactly the state the
        // control-only snapshot captures.
        let (mut upserts, forgets) = self.engine.drain_dirty_vars();
        upserts.extend(cold_upserts);
        let writer = self.writer.as_ref()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        if writer.send(WriterMsg::Rotate(reply_tx)).is_err() {
            return None;
        }
        let info = reply_rx.blocking_recv().ok()?;
        let covered = info
            .per_partition_end
            .get(self.partition_id as usize)
            .copied()
            .unwrap_or(info.end);
        Some((snap, covered, upserts, forgets))
    }

    /// Puts back the delta of a [`snapshot_and_rotate_lean`](Self::snapshot_and_rotate_lean)
    /// whose var-store commit failed (#4561). Without it the next checkpoint would
    /// record a later position without these changes, which recovery cannot detect.
    pub fn requeue_lean_delta(&mut self, upserts: &VarUpsertDelta, forgets: &[Key]) {
        self.engine
            .requeue_dirty_vars(upserts.iter().map(|(k, _)| *k), forgets);
    }

    /// Builds the lean control-only snapshot together with the cold-instance
    /// variable upserts that must accompany it (see
    /// [`snapshot_and_rotate_lean`](Journal::snapshot_and_rotate_lean)). Folds
    /// each cold instance's control state into the snapshot and empties its
    /// variables there, returning those variables as upserts so the var store —
    /// authoritative in lean mode — is written in lockstep with the snapshot that
    /// omits them. Factored out so it is unit-testable without a segmented writer.
    /// Fail-closed: `None` if a cold instance cannot be folded in (see
    /// [`fold_cold_into`](Journal::fold_cold_into)).
    fn lean_snapshot_and_cold_upserts(
        &self,
    ) -> Option<(
        nanobpmn_engine_core::EngineSnapshot,
        VarUpsertDelta,
        Vec<Key>,
    )> {
        let mut snap = self.engine.snapshot_control_only();
        self.begin_fold();
        let (cold_upserts, cold_orphans) =
            self.fold_cold_into(&mut snap.state, OrphanPolicy::Quarantine)?;
        self.fold_succeeded();
        for (key, _) in &cold_upserts {
            if let Some(inst) = snap.state.instances.get_mut(key)
                && !inst.variables.is_empty()
            {
                inst.variables = Arc::new(BTreeMap::new());
            }
        }
        Some((snap, cold_upserts, cold_orphans))
    }

    pub fn instance(&self, key: Key) -> Option<&ProcessInstance> {
        self.engine.instance(key)
    }

    /// Instance `key` wherever this journal holds it: resident, or parked in
    /// the cold tier (read from the spill store WITHOUT rehydrating, so a read
    /// never mutates engine state). `Ok(None)` when the journal holds no such
    /// instance; `Err` when an indexed cold row cannot be read. For read paths
    /// that must not miss a spilled instance (#4165).
    pub fn instance_any(
        &self,
        key: Key,
    ) -> Result<Option<std::borrow::Cow<'_, ProcessInstance>>, String> {
        if let Some(inst) = self.engine.instance(key) {
            return Ok(Some(std::borrow::Cow::Borrowed(inst)));
        }
        match self.cold.as_ref() {
            Some(cold) if cold.index.contains(key) => match cold.store.try_get_cold(key) {
                Ok(Some(snap)) => Ok(Some(std::borrow::Cow::Owned(snap.instance))),
                Ok(None) => Err(format!("cold instance {key} has no spill-store row")),
                Err(e) => Err(format!("cold instance {key} unreadable: {e}")),
            },
            _ => Ok(None),
        }
    }

    pub fn incident(&self, key: Key) -> Option<&Incident> {
        self.engine.incident(key)
    }

    pub fn incidents(&self) -> Vec<&Incident> {
        self.engine.incidents()
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        // Close the channel so the writer thread drains any remaining requests
        // and exits, then join it to guarantee fire-and-forget writes hit disk.
        self.writer = None;
        if let Some(handle) = self.writer_thread.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    /// #3732 review: a fresh (e.g. rebuilt replica) journal reports no
    /// exporter until one is wired, so a promoted projection can rebind it.
    #[test]
    fn has_exporter_tracks_set_exporter() {
        let mut journal = Journal::in_memory_partition(3);
        assert!(!journal.has_exporter());
        let (tx, _rx) = std::sync::mpsc::channel::<ExportBatch>();
        journal.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        assert!(journal.has_exporter());
    }

    /// #3558: a local (single-node / log-less) journal always runs the #3049
    /// fan-out teardown continuations, whichever way its engine was built or
    /// replaced; a replicated entry's mark overrides them for that entry only
    /// (an unmarked entry tears down inline, as the previous release did).
    #[test]
    fn local_journals_run_fanout_teardown_continuations() {
        assert!(
            !Engine::new().fanout_teardown_continuations(),
            "engine default off"
        );
        let mut journal = Journal::in_memory();
        assert!(journal.fanout_teardown_continuations());
        assert!(Journal::in_memory_partition(1).fanout_teardown_continuations());
        assert!(Journal::in_memory_from_events(0, Vec::new()).fanout_teardown_continuations());
        journal.set_fanout_teardown_continuations(false);
        assert!(
            !journal.fanout_teardown_continuations(),
            "an unmarked entry applies as before"
        );
        journal.replace_engine(Engine::new());
        assert!(
            journal.fanout_teardown_continuations(),
            "a replaced engine is re-armed"
        );
        journal.set_replicated_apply(true);
        journal.set_fanout_teardown_continuations(false);
        journal.set_scope_teardown_stages(false);
        journal.set_signal_output_staging(false);
        journal.set_replicated_apply(true);
        assert!(
            journal.fanout_teardown_continuations(),
            "reset at the entry boundary"
        );
        assert!(journal.scope_teardown_stages(), "#3698: reset alike");
        assert!(journal.signal_output_staging(), "#4052: reset alike");
    }

    /// Tears down a scope of 40 sibling sub-processes under a signal boundary
    /// on `journal`, a [`Journal::continue_fanout`] per pending key and round
    /// as the standalone tick does, bounded to 4 records and 1 KiB per
    /// command. `reopen` swaps the journal once, mid-teardown. Returns the
    /// journal, the stage-clear count of every command and all its events.
    fn drive_staged_teardown(
        mut journal: Journal,
        reopen: impl Fn(Journal, &[Event]) -> Journal,
    ) -> (Journal, Vec<usize>, Vec<Event>) {
        fn bound(journal: &mut Journal) {
            journal.set_fanout_cap(4);
            journal.set_fanout_byte_budget(1024);
        }
        let mut b = ProcessBuilder::new("p")
            .start_event("start")
            .end_event("end")
            .end_event("after")
            .sub_process("outer", "outer_start")
            .start_event("outer_start")
            .parallel_gateway("fork")
            .parallel_gateway("join")
            .end_event("outer_end")
            .connect("start", "outer")
            .connect("outer", "end")
            .connect("outer_start", "fork")
            .connect("join", "outer_end")
            .contained_in("outer_start", "outer")
            .contained_in("fork", "outer")
            .contained_in("join", "outer")
            .contained_in("outer_end", "outer")
            .signal_boundary_event("sig", "outer", "all-clear")
            .connect("sig", "after");
        for i in 0..40 {
            let s = format!("s{i}");
            let (ss, t, se) = (
                format!("{s}_start"),
                format!("{s}_task"),
                format!("{s}_end"),
            );
            b = b
                .sub_process(s.clone(), ss.clone())
                .start_event(ss.clone())
                .user_task(t.clone())
                .end_event(se.clone())
                .connect(ss.clone(), t.clone())
                .connect(t.clone(), se.clone())
                .connect("fork", s.clone())
                .connect(s.clone(), "join")
                .contained_in(s.clone(), "outer")
                .contained_in(ss, s.clone())
                .contained_in(t, s.clone())
                .contained_in(se, s);
        }
        bound(&mut journal);
        let mut log = Vec::new();
        for command in [
            Command::DeployProcess(b.build().expect("valid model")),
            Command::create_instance("p"),
            Command::BroadcastSignal {
                signal_name: "all-clear".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            },
        ] {
            let (events, commit) = journal.apply_command_at(command, 1).expect("applies");
            commit.detach();
            log.extend(events.iter().cloned());
        }
        let mut clears = Vec::new();
        for round in 0..1_000 {
            let keys = journal.pending_fanout_keys();
            if keys.is_empty() {
                return (journal, clears, log);
            }
            for key in keys {
                let (events, _) = journal.continue_fanout(key, 2);
                clears.push(
                    events
                        .iter()
                        .filter(|e| matches!(e, Event::FanoutContinuationCleared { .. }))
                        .count(),
                );
                log.extend(events);
            }
            if round == 5 {
                journal = reopen(journal, &log);
                bound(&mut journal);
            }
        }
        panic!(
            "the teardown never ends: {:?}",
            journal.pending_fanout_keys()
        );
    }

    /// #4055: a local (non-Raft) journal has no leader to activate the
    /// stage-cleanup capability, so it runs the incremental cleanup itself,
    /// fresh, rebuilt from its events and with a replaced engine. A
    /// replicated journal keeps the previous release's bulk clear until the
    /// partition activated it, or a mixed-version group would diverge.
    #[test]
    fn local_journals_clear_teardown_stages_incrementally() {
        type Reopen = fn(Journal, &[Event]) -> Journal;
        let reopens: [Reopen; 3] = [
            |journal, _| journal,
            |_, log| Journal::in_memory_from_events(0, log.to_vec()),
            |mut journal, log| {
                journal.replace_engine(Engine::replay_partition(0, log.to_vec()));
                journal
            },
        ];
        for (i, reopen) in reopens.into_iter().enumerate() {
            let (journal, clears, _) = drive_staged_teardown(Journal::in_memory(), reopen);
            assert!(clears.iter().sum::<usize>() > 10, "{i}: many stages");
            assert!(
                clears.iter().all(|n| *n <= 8),
                "{i}: a command cleared past the 1 KiB budget: {clears:?}"
            );
            assert!(
                journal
                    .engine()
                    .state()
                    .instances
                    .values()
                    .all(|i| i.state == nanobpmn_engine_core::ProcessInstanceState::Completed),
                "{i}: the instance completes"
            );
            assert!(journal.activated_capabilities().is_empty());
        }

        let mut replicated = Journal::in_memory();
        replicated.set_replicated_apply(true);
        let (_, clears, _) = drive_staged_teardown(replicated, |journal, _| journal);
        assert!(
            clears.iter().any(|n| *n > 10),
            "unactivated, a replicated journal clears in bulk: {clears:?}"
        );
    }

    /// #4779: a local journal makes a container wait for a tool activated
    /// while its `end` listeners run. A replicated one keeps the previous
    /// release's completion until the partition activated the capability.
    #[test]
    fn local_journals_make_adhoc_containers_wait_for_running_tools() {
        const XML: &str = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="p">
              <bpmn:startEvent id="s" />
              <bpmn:adHocSubProcess id="host">
                <bpmn:extensionElements>
                  <zeebe:adHoc activeElementsCollection='=["A"]' />
                  <zeebe:executionListeners><zeebe:executionListener eventType="end" type="audit" /></zeebe:executionListeners>
                </bpmn:extensionElements>
                <bpmn:serviceTask id="A"><bpmn:extensionElements><zeebe:taskDefinition type="A" /></bpmn:extensionElements></bpmn:serviceTask>
                <bpmn:serviceTask id="B"><bpmn:extensionElements><zeebe:taskDefinition type="B" /></bpmn:extensionElements></bpmn:serviceTask>
              </bpmn:adHocSubProcess>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="host" />
              <bpmn:sequenceFlow id="f2" sourceRef="host" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;
        fn apply(journal: &mut Journal, command: Command) {
            let (_, commit) = journal.apply_command_at(command, 1).expect("applies");
            commit.detach();
        }
        fn complete(journal: &mut Journal, job_type: &str) {
            let key = journal
                .activate_jobs(job_type, "w", 1, 60_000, 1)
                .first()
                .expect("an open job")
                .key;
            apply(journal, Command::complete_job(key));
        }
        for replicated in [false, true] {
            let mut journal = Journal::in_memory();
            journal.set_replicated_apply(replicated);
            let def = nanobpmn_engine_core::bpmn::parse_bpmn(XML)
                .expect("valid model")
                .remove(0);
            apply(&mut journal, Command::DeployProcess(def));
            apply(&mut journal, Command::create_instance("p"));
            complete(&mut journal, "A");
            let container = *journal
                .engine()
                .state()
                .instances
                .values()
                .flat_map(|i| i.adhoc_instances.keys())
                .next()
                .expect("a live container");
            apply(
                &mut journal,
                Command::ActivateAdHocActivities {
                    ad_hoc_instance_key: container,
                    activate_elements: vec![nanobpmn_engine_core::AdHocActivateElement {
                        element_id: "B".into(),
                        variables: BTreeMap::new(),
                    }],
                    cancel_remaining: false,
                },
            );
            complete(&mut journal, "audit");
            let running = journal
                .engine()
                .state()
                .instances
                .values()
                .any(|i| i.adhoc_instances.contains_key(&container));
            assert_eq!(running, !replicated);
        }
    }

    /// #4761: a local journal releases an ad-hoc tool a modification
    /// terminates; a replicated one keeps the previous release's events until
    /// the partition activated the capability.
    #[test]
    fn local_journals_release_terminated_adhoc_tools() {
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:process id="p"><bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="host">
            <bpmn:extensionElements><zeebe:adHoc activeElementsCollection="=[&#34;B&#34;,&#34;C&#34;]" /></bpmn:extensionElements>
            <bpmn:serviceTask id="B"><bpmn:extensionElements><zeebe:taskDefinition type="B" /></bpmn:extensionElements></bpmn:serviceTask>
            <bpmn:serviceTask id="C"><bpmn:extensionElements><zeebe:taskDefinition type="C" /></bpmn:extensionElements></bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" />
          </bpmn:process></bpmn:definitions>"#;
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
            .unwrap()
            .remove(0);
        for replicated in [false, true] {
            let mut journal = Journal::in_memory();
            journal.set_replicated_apply(replicated);
            let mut run = |command| {
                let (events, commit) = journal.apply_command(command).unwrap();
                commit.detach();
                events
            };
            run(Command::DeployProcess(def.clone()));
            let instance_key = run(Command::create_instance_with("p", Default::default()))
                .iter()
                .find_map(|e| match e {
                    Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                })
                .unwrap();
            let events = run(Command::ModifyInstance {
                instance_key,
                activate_instructions: Vec::new(),
                terminate_instructions: Vec::new(),
                terminate_element_ids: vec!["C".into()],
                move_instructions: Vec::new(),
            });
            let released = events
                .iter()
                .any(|e| matches!(e, Event::AdHocToolCompleted { .. }));
            assert_eq!(released, !replicated, "{events:?}");
        }
    }

    /// #4798: on a local journal a compensation throw in an event sub-process
    /// compensates the process around it; on a replicated one only once the
    /// partition activated the capability.
    #[test]
    fn local_journals_compensate_around_an_event_subprocess() {
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:signal id="Sig" name="sig" />
          <bpmn:process id="p"><bpmn:startEvent id="s" />
          <bpmn:manualTask id="book" />
          <bpmn:boundaryEvent id="comp" attachedToRef="book"><bpmn:compensateEventDefinition /></bpmn:boundaryEvent>
          <bpmn:serviceTask id="cancel" isForCompensation="true"><bpmn:extensionElements><zeebe:taskDefinition type="cancel" /></bpmn:extensionElements></bpmn:serviceTask>
          <bpmn:association id="a" sourceRef="comp" targetRef="cancel" />
          <bpmn:serviceTask id="hold"><bpmn:extensionElements><zeebe:taskDefinition type="hold" /></bpmn:extensionElements></bpmn:serviceTask>
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="book" />
          <bpmn:sequenceFlow id="f2" sourceRef="book" targetRef="hold" />
          <bpmn:subProcess id="esp" triggeredByEvent="true">
            <bpmn:startEvent id="es" isInterrupting="false"><bpmn:signalEventDefinition signalRef="Sig" /></bpmn:startEvent>
            <bpmn:endEvent id="undo"><bpmn:compensateEventDefinition /></bpmn:endEvent>
            <bpmn:sequenceFlow id="f3" sourceRef="es" targetRef="undo" />
          </bpmn:subProcess>
          </bpmn:process></bpmn:definitions>"#;
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
            .unwrap()
            .remove(0);
        for replicated in [false, true] {
            let mut journal = Journal::in_memory();
            journal.set_replicated_apply(replicated);
            let mut run = |command| {
                let (events, commit) = journal.apply_command(command).unwrap();
                commit.detach();
                events
            };
            run(Command::DeployProcess(def.clone()));
            run(Command::create_instance_with("p", Default::default()));
            let events = run(Command::BroadcastSignal {
                signal_key: None,
                signal_name: "sig".into(),
                variables: Default::default(),
            });
            let compensated = events
                .iter()
                .any(|e| matches!(e, Event::CompensationTriggered { .. }));
            assert_eq!(compensated, !replicated, "{events:?}");
        }
    }

    /// #4839: a local journal rejects a BPMN error thrown from a listener job; a
    /// replicated one accepts it like the previous release until the partition
    /// activated the capability.
    #[test]
    fn local_journals_reject_listener_job_errors() {
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:process id="p"><bpmn:startEvent id="s" />
          <bpmn:serviceTask id="A"><bpmn:extensionElements><zeebe:taskDefinition type="A" />
            <zeebe:executionListeners><zeebe:executionListener eventType="start" type="hi" /></zeebe:executionListeners>
          </bpmn:extensionElements></bpmn:serviceTask>
          <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="A" />
          </bpmn:process></bpmn:definitions>"#;
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
            .unwrap()
            .remove(0);
        for replicated in [false, true] {
            let mut journal = Journal::in_memory();
            journal.set_replicated_apply(replicated);
            let mut run = |command| {
                journal.apply_command(command).map(|(events, commit)| {
                    commit.detach();
                    events
                })
            };
            run(Command::DeployProcess(def.clone())).unwrap();
            run(Command::create_instance_with("p", Default::default())).unwrap();
            let job_key = run(Command::activate_jobs("hi", "w", 1, 60_000, 0))
                .unwrap()
                .iter()
                .find_map(|e| match e {
                    Event::JobActivated { job_key, .. } => Some(*job_key),
                    _ => None,
                })
                .unwrap();
            let thrown = run(Command::throw_job_error(job_key, "E", ""));
            assert_eq!(thrown.is_ok(), replicated, "{thrown:?}");
        }
    }

    /// #4853: a local journal runs the `end` listeners of an ad-hoc container
    /// that completes by cancelling its remaining instances; a replicated one
    /// skips them like the previous release until the partition activated the
    /// capability.
    #[test]
    fn local_journals_run_end_listeners_of_a_cancelled_adhoc_container() {
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:process id="p"><bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="host"><bpmn:extensionElements><zeebe:taskDefinition type="agent" />
            <zeebe:executionListeners><zeebe:executionListener eventType="end" type="bye" /></zeebe:executionListeners>
          </bpmn:extensionElements><bpmn:serviceTask id="A"><bpmn:extensionElements><zeebe:taskDefinition type="A" /></bpmn:extensionElements></bpmn:serviceTask></bpmn:adHocSubProcess>
          <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="host" />
          </bpmn:process></bpmn:definitions>"#;
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
            .unwrap()
            .remove(0);
        for replicated in [false, true] {
            let mut journal = Journal::in_memory();
            journal.set_replicated_apply(replicated);
            let mut run = |command| {
                let (events, commit) = journal.apply_command(command).unwrap();
                commit.detach();
                events
            };
            run(Command::DeployProcess(def.clone()));
            let created = run(Command::create_instance_with("p", Default::default()));
            let ad_hoc_instance_key = created
                .iter()
                .find_map(|e| match e {
                    Event::AdHocActivated { container_key, .. } => Some(*container_key),
                    _ => None,
                })
                .unwrap();
            let events = run(Command::ActivateAdHocActivities {
                ad_hoc_instance_key,
                activate_elements: vec![],
                cancel_remaining: true,
            });
            let listening = events
                .iter()
                .any(|e| matches!(e, Event::ExecutionListenerJobCreated { .. }));
            assert_eq!(listening, !replicated, "{events:?}");
        }
    }

    // --- #1855: drop bomb on an unwaited pending Commit ---------------------

    // The bomb is `cfg!(debug_assertions)`-only, so the panic tests are gated
    // on it; `dropping_a_pending_commit_panics_only_in_debug` covers both
    // profiles via `cfg!` (compiled — and clippy-linted — in every profile),
    // so `make server-test-release` (debug-assertions off) checks the silent
    // drop.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "pending storage Commit was dropped")]
    fn dropping_a_pending_commit_panics_in_debug() {
        let (_tx, rx) = oneshot::channel::<()>();
        drop(Commit::from_ack(rx));
    }

    #[test]
    fn dropping_a_pending_commit_panics_only_in_debug() {
        let dropped = std::panic::catch_unwind(|| {
            let (_tx, rx) = oneshot::channel::<()>();
            drop(Commit::from_ack(rx));
        });
        assert_eq!(dropped.is_err(), cfg!(debug_assertions));
    }

    #[test]
    fn detached_waited_ready_and_failed_commits_drop_silently() {
        let (_tx, rx) = oneshot::channel::<()>();
        Commit::from_ack(rx).detach();
        let (tx, rx) = oneshot::channel::<()>();
        tx.send(()).expect("send");
        Commit::from_ack(rx).blocking_wait();
        drop(Commit::ready());
        drop(Commit::failed());
    }

    #[test]
    fn pending_commits_dropped_inside_a_detaching_scope_are_silent() {
        let (_tx, rx) = oneshot::channel::<()>();
        let pending = Commit::from_ack(rx);
        Commit::detaching(move || drop(pending));
        // Nested scopes restore the outer state, and the scope ends afterwards.
        Commit::detaching(|| Commit::detaching(|| ()));
        let armed = std::panic::catch_unwind(|| {
            let (_tx, rx) = oneshot::channel::<()>();
            drop(Commit::from_ack(rx));
        });
        assert_eq!(armed.is_err(), cfg!(debug_assertions), "bomb re-armed");
    }

    #[cfg(debug_assertions)]
    #[test]
    fn journal_apply_command_discarded_commit_panics() {
        // The #1477 shape: `let _ = journal.apply_command(..)` on a real
        // file-backed journal must now fail deterministically.
        let dir = std::env::temp_dir().join(format!("nanobpmn-drop-bomb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut journal = Journal::open(dir.join("test.journal")).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = journal.apply_command(Command::DeployProcess(demo()));
        }));
        drop(journal);
        let _ = std::fs::remove_dir_all(&dir);
        assert!(result.is_err(), "discarding a pending commit must panic");
    }

    use nanobpmn_engine_core::ProcessBuilder;

    use super::*;

    /// #1582: `tee` relays the source outcome to both halves — an fsync ack
    /// makes both durable; a writer that vanishes without acking makes neither
    /// durable, so a gated side effect (cross-partition forward) never outruns
    /// a write that was never persisted.
    #[tokio::test]
    async fn commit_tee_relays_durable_and_lost_outcomes() {
        assert!(Commit::ready().wait_durable().await);
        let (a, b) = Commit::ready().tee();
        assert!(a.wait_durable().await && b.wait_durable().await);

        let (tx, rx) = oneshot::channel();
        let (a, b) = Commit(CommitInner::Pending(rx)).tee();
        tx.send(()).unwrap();
        assert!(a.wait_durable().await);
        assert!(b.wait_durable().await);

        let (tx, rx) = oneshot::channel::<()>();
        let (a, b) = Commit(CommitInner::Pending(rx)).tee();
        drop(tx);
        assert!(!a.wait_durable().await);
        assert!(!b.wait_durable().await);
    }

    /// #2839 review: `hold_until_settled` keeps its token alive for exactly as
    /// long as the write is pending (a stalled fsync stays "in flight") and
    /// relays the durable / lost outcome unchanged.
    #[tokio::test]
    async fn commit_hold_until_settled_keeps_token_until_write_settles() {
        let live = std::sync::Arc::new(());
        assert!(
            Commit::ready()
                .hold_until_settled(live.clone())
                .wait_durable()
                .await
        );
        assert_eq!(std::sync::Arc::strong_count(&live), 1);

        let (tx, rx) = oneshot::channel();
        let held = Commit(CommitInner::Pending(rx)).hold_until_settled(live.clone());
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(std::sync::Arc::strong_count(&live), 2, "held while pending");
        tx.send(()).unwrap();
        assert!(held.wait_durable().await);
        assert_eq!(
            std::sync::Arc::strong_count(&live),
            1,
            "released once durable"
        );

        let (tx, rx) = oneshot::channel::<()>();
        let held = Commit(CommitInner::Pending(rx)).hold_until_settled(live.clone());
        drop(tx);
        assert!(!held.wait_durable().await);
        assert_eq!(std::sync::Arc::strong_count(&live), 1);
    }

    /// #2839 review (cancellation): the direct settlement path attaches the
    /// token on the engine thread (outside the runtime, via an entered handle)
    /// and the requester may be gone. The token must still live until the
    /// write settles, not until the abandoned result is dropped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn token_held_from_engine_thread_survives_dropped_result() {
        let live = std::sync::Arc::new(());
        let (tx, rx) = oneshot::channel();
        let rt = tokio::runtime::Handle::current();
        let keep = live.clone();
        let held = std::thread::spawn(move || {
            let _rt = rt.enter();
            Commit(CommitInner::Pending(rx)).hold_until_settled(keep)
        })
        .join()
        .unwrap();
        // The cancelled requester abandons the result.
        held.detach();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(std::sync::Arc::strong_count(&live), 2, "held while pending");
        tx.send(()).unwrap();
        for _ in 0..100 {
            if std::sync::Arc::strong_count(&live) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            std::sync::Arc::strong_count(&live),
            1,
            "released once settled"
        );
    }

    /// #1582: a write that never reached the writer (enqueue failed / writer
    /// gone) must NOT report durable — otherwise a routing gate could forward a
    /// delivery key whose source records were lost, and the peer's durable
    /// dedup would silently discard the real delivery when the key is reused.
    /// `wait`/`blocking_wait` still resolve immediately (callers never hang).
    #[tokio::test]
    async fn failed_commit_is_never_durable_but_never_hangs() {
        assert!(!Commit::failed().wait_durable().await);
        // `wait` resolves (does not hang) on a failed commit.
        Commit::failed().wait().await;
        // `tee` propagates the failure to both halves.
        let (a, b) = Commit::failed().tee();
        assert!(!a.wait_durable().await);
        assert!(!b.wait_durable().await);
    }

    /// #2700: a command applied as a caller (the engine job's ambient caller,
    /// as the engine mailbox establishes it) journals the caller as its lead
    /// record; the journal reads back with it and replays (a no-op record);
    /// a command applied with no caller journals none.
    #[test]
    fn caller_round_trips_through_the_journal_and_replay() {
        use nanobpmn_engine_core::CallerClaims;
        let dir = std::env::temp_dir().join(format!("nanobpmn-caller-{}", std::process::id()));
        let path = dir.join("test.journal");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let bob = CallerClaims::client("static:bob");
        {
            let mut journal = Journal::open(&path).unwrap();
            let (events, commit) = crate::caller_scope::run_as(Some(Arc::new(bob.clone())), || {
                journal
                    .apply_command(Command::DeployProcess(demo()))
                    .unwrap()
            });
            commit.blocking_wait();
            assert!(matches!(
                events.first(),
                Some(Event::CallerAttributed { .. })
            ));
            let (events, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .unwrap();
            commit.blocking_wait();
            assert!(
                !events
                    .iter()
                    .any(|e| matches!(e, Event::CallerAttributed { .. }))
            );
        }
        let persisted = Journal::read_events(&path).unwrap();
        let callers: Vec<_> = persisted
            .iter()
            .filter_map(|e| match e {
                Event::CallerAttributed {
                    caller, command, ..
                } => Some((command.clone(), caller.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(callers, vec![("deploy_process".to_string(), bob)]);
        // `replay_verified` rebuilds the engine from the records and verifies
        // it: the caller record is a replay no-op.
        Journal::replay_verified(0, persisted).expect("replays");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2815: a caller's command the engine rejects is a `FAIL` audit entry
    /// on EVERY journal apply path, the clock-less `apply_command` (the local
    /// deployment path) as much as `apply_command_at`.
    #[test]
    fn every_apply_path_audits_a_rejected_callers_command() {
        use nanobpmn_engine_core::CallerClaims;
        let store = Arc::new(nanobpmn_read_model::ReadStore::open(None).unwrap());
        let mut journal = Journal::in_memory();
        journal.set_audit_store(Arc::clone(&store));
        let bob = Some(Arc::new(CallerClaims::user("bob")));
        crate::caller_scope::run_as(bob.clone(), || {
            assert!(
                journal
                    .apply_command(Command::cancel_instance(4242))
                    .is_err()
            );
        });
        crate::caller_scope::run_as(bob, || {
            assert!(
                journal
                    .apply_command_at(Command::cancel_instance(4243), 5)
                    .is_err()
            );
        });
        let mut keys: Vec<_> = store
            .audit_logs()
            .into_iter()
            .filter(|r| r.result == "FAIL")
            .filter_map(|r| r.entity_key)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, vec![4242, 4243]);
    }

    /// #2815 review: a rejection on a fresh journal (engine clock still zero)
    /// is stamped with wall-clock time, never 1970.
    #[test]
    fn a_rejection_on_a_fresh_journal_carries_wall_clock_time() {
        use nanobpmn_engine_core::CallerClaims;
        let store = Arc::new(nanobpmn_read_model::ReadStore::open(None).unwrap());
        let mut journal = Journal::in_memory();
        journal.set_audit_store(Arc::clone(&store));
        let before = now_millis();
        crate::caller_scope::run_as(Some(Arc::new(CallerClaims::user("bob"))), || {
            assert!(
                journal
                    .apply_command(Command::cancel_instance(4242))
                    .is_err()
            );
        });
        let fail = store
            .audit_logs()
            .into_iter()
            .find(|r| r.result == "FAIL")
            .unwrap();
        assert!(fail.timestamp_ms >= before, "{fail:?}");
    }

    /// #3409 review: a preflight denial is stamped with the host clock, not
    /// the engine clock (here still zero: the last applied command's time).
    #[test]
    fn a_preflight_denial_carries_wall_clock_time() {
        use nanobpmn_engine_core::CallerClaims;
        let store = Arc::new(nanobpmn_read_model::ReadStore::open(None).unwrap());
        let mut journal = Journal::in_memory();
        journal.set_audit_store(Arc::clone(&store));
        journal
            .apply_command_at(
                Command::Identity {
                    command: nanobpmn_engine_core::identity::IdentityCommand::SetEnforcementPolicy(
                        nanobpmn_engine_core::identity::authz::AuthorizationPolicy {
                            authorizations_enabled: true,
                            multi_tenancy_checks_enabled: false,
                        },
                    ),
                    local_users_enabled: false,
                    stamp_revisions: false,
                },
                1,
            )
            .map(|_| ())
            .unwrap();
        let def = nanobpmn_engine_core::ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let before = now_millis();
        let bob = CallerClaims::user("bob");
        assert!(
            journal
                .preflight_authorization_audited(&Command::DeployProcess(def), Some(&bob))
                .is_err()
        );
        let fail = store
            .audit_logs()
            .into_iter()
            .find(|r| r.result == "FAIL")
            .unwrap();
        assert!(fail.timestamp_ms >= before, "{fail:?}");
    }

    /// #2815 review: a rejected command's `FAIL` entry names the definition
    /// its instance is on in the ENGINE when refused, attributed to the
    /// refusing caller, whatever the trailing read model holds: here its
    /// instance row is exported but still pre-migration, and the migration is
    /// exported only after the rejection.
    #[test]
    fn a_rejection_names_the_engine_definition_despite_a_delayed_migration_export() {
        use nanobpmn_engine_core::{CallerClaims, ProcessBuilder};
        let store = Arc::new(nanobpmn_read_model::ReadStore::open(None).unwrap());
        let mut journal = Journal::in_memory();
        journal.set_audit_store(Arc::clone(&store));
        let mut deploy = |id: &str| {
            let def = ProcessBuilder::new(id)
                .start_event("s")
                .service_task("t", "w")
                .end_event("e")
                .connect("s", "t")
                .connect("t", "e")
                .build()
                .unwrap();
            let (events, _) = journal
                .apply_command_at(Command::DeployProcess(def), 1)
                .unwrap();
            let key = events
                .iter()
                .find_map(|e| match e {
                    Event::ProcessDeployed {
                        process_definition_key,
                        ..
                    } => Some(*process_definition_key),
                    _ => None,
                })
                .unwrap();
            (events.to_vec(), key)
        };
        let (mut early, _) = deploy("p");
        let (more, target) = deploy("q");
        early.extend(more.iter().cloned());
        let (created, _) = journal
            .apply_command_at(Command::create_instance("p"), 2)
            .unwrap();
        early.extend(created.iter().cloned());
        let pik = created.iter().find_map(|e| e.instance_key()).unwrap();
        let job = created
            .iter()
            .find_map(|e| match e {
                Event::JobCreated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .unwrap();
        // The read model has the instance on `p` ...
        store.export(&early.iter().collect::<Vec<_>>()).unwrap();
        // ... while the engine migrates it to `q`, not yet exported.
        let (migrated, _) = journal
            .apply_command_at(
                Command::migrate_instance(pik, target, vec![("t".into(), "t".into())]),
                3,
            )
            .unwrap();
        let bob = Some(Arc::new(CallerClaims::user("bob")));
        crate::caller_scope::run_as(bob, || {
            assert!(
                journal
                    .apply_command_at(Command::update_job_retries(job, -1), 4)
                    .is_err()
            );
        });
        store.export(&migrated.iter().collect::<Vec<_>>()).unwrap();
        let fails: Vec<_> = store
            .audit_logs()
            .into_iter()
            .filter(|r| r.result == "FAIL")
            .collect();
        assert_eq!(fails.len(), 1, "{fails:#?}");
        assert_eq!(fails[0].facts.process_instance_key, Some(pik));
        assert_eq!(fails[0].facts.process_definition_key, Some(target));
        assert_eq!(fails[0].facts.process_definition_id.as_deref(), Some("q"));
        assert_eq!(fails[0].actor_id.as_deref(), Some("bob"), "{fails:#?}");
    }

    /// #1582: a journal whose writer thread is gone reports non-durable on
    /// `wait_durable` for both real writes and barriers, instead of the
    /// historical "treat as settled" that let a routing gate forward an
    /// unpersisted write — while `wait` still resolves (callers never hang).
    #[tokio::test]
    async fn dead_writer_reports_not_durable() {
        let dir = std::env::temp_dir().join(format!("nanobpmn-dead-writer-{}", std::process::id()));
        let path = dir.join("test.journal");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut journal = Journal::open(&path).unwrap();
        // A file-backed journal with a live writer IS durable once acked.
        let (_events, commit) = journal
            .apply_command(Command::DeployProcess(demo()))
            .unwrap();
        assert!(
            commit.wait_durable().await,
            "a live writer acks a durable write"
        );

        // Kill the writer: a real write and a barrier now fail to enqueue, so
        // both must report NOT durable (never hang, never "settled").
        journal.kill_writer();
        let write_commit = journal
            .persist(&Arc::new(vec![Event::ProcessInstanceCompleted {
                instance_key: 1,
            }]))
            .expect("an unfenced journal admits the write");
        assert!(
            !write_commit.wait_durable().await,
            "a write that never reached the writer is not durable"
        );
        assert!(
            !journal.barrier().wait_durable().await,
            "a barrier that never reached the writer is not durable"
        );
        // `wait` still resolves immediately on the failed enqueue path.
        journal.barrier().wait().await;

        // An in-memory journal (no writer at all) is already durable.
        let mem = Journal::in_memory();
        assert!(
            mem.barrier().wait_durable().await,
            "an in-memory journal is already durable"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Minimal no-runtime `block_on` for the commit handles (a `Commit` resolves
    /// on a plain `oneshot`, so a thread-parking waker suffices — no tokio
    /// reactor needed).
    fn block_on<F: std::future::Future>(fut: F) -> F::Output {
        use std::sync::mpsc;
        use std::task::{Context, Poll, Wake, Waker};

        struct Parker(mpsc::Sender<()>);
        impl Wake for Parker {
            fn wake(self: Arc<Self>) {
                let _ = self.0.send(());
            }
        }
        let (tx, rx) = mpsc::channel::<()>();
        let waker = Waker::from(Arc::new(Parker(tx)));
        let mut cx = Context::from_waker(&waker);
        let mut fut = std::pin::pin!(fut);
        loop {
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => rx.recv().unwrap(),
            }
        }
    }

    fn demo() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("demo")
            .start_event("start")
            .service_task("work", "demo-work")
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .expect("valid demo process")
    }

    /// #3270: the bounded durability wait reports each outcome, and a write
    /// the writer never answers (a wedged writer) resolves as `TimedOut`
    /// instead of stranding the waiter.
    #[tokio::test]
    async fn bounded_durable_wait_never_strands_the_waiter() {
        let limit = Duration::from_millis(50);
        let (tx, rx) = oneshot::channel();
        tx.send(()).unwrap();
        assert_eq!(
            Commit::from_ack(rx).wait_durable_within(limit).await,
            DurableWait::Durable
        );
        assert_eq!(
            Commit::ready().wait_durable_within(limit).await,
            DurableWait::Durable
        );
        let (tx, rx) = oneshot::channel::<()>();
        drop(tx);
        assert_eq!(
            Commit::from_ack(rx).wait_durable_within(limit).await,
            DurableWait::NotDurable
        );
        assert_eq!(
            Commit::failed().wait_durable_within(limit).await,
            DurableWait::NotDurable
        );
        let (_held, rx) = oneshot::channel::<()>();
        assert_eq!(
            Commit::from_ack(rx).wait_durable_within(limit).await,
            DurableWait::TimedOut
        );
    }

    #[test]
    fn most_stuck_stage_prefers_the_wedged_writer_over_a_fresh_idle_one() {
        // Partition A wedged in fsync since t=100; partition B just went idle.
        let slots = [(WriterStage::Fsync, 100), (WriterStage::Idle, 990)];
        assert_eq!(
            most_stuck_stage(&slots, 1000),
            (WriterStage::Fsync, Duration::from_millis(900))
        );
        let rev = [(WriterStage::Idle, 990), (WriterStage::Fsync, 100)];
        assert_eq!(most_stuck_stage(&rev, 1000).0, WriterStage::Fsync);
        // Even an older idle writer does not mask a busy one.
        let slots = [(WriterStage::Idle, 0), (WriterStage::Write, 900)];
        assert_eq!(most_stuck_stage(&slots, 1000).0, WriterStage::Write);
        assert_eq!(
            most_stuck_stage(&[], 5),
            (WriterStage::Idle, Duration::ZERO)
        );
    }

    #[test]
    fn writer_stage_reports_a_wedged_writer_while_another_keeps_transitioning() {
        let (wedged_tx, wedged_rx) = std::sync::mpsc::channel::<()>();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let wedged = thread::spawn(move || {
            enter_writer_stage(WriterStage::Fsync);
            ready_tx.send(()).ok();
            wedged_rx.recv().ok();
            enter_writer_stage(WriterStage::Idle);
        });
        ready_rx.recv().ok();
        thread::sleep(Duration::from_millis(5));
        let healthy = thread::spawn(|| {
            for _ in 0..100 {
                enter_writer_stage(WriterStage::Write);
                enter_writer_stage(WriterStage::Ack);
                enter_writer_stage(WriterStage::Idle);
            }
        });
        healthy.join().ok();
        // Other tests' writers share the registry, so assert on membership:
        // the healthy writer's transitions did not overwrite the wedged slot.
        assert!(
            writer_stage_snapshots()
                .iter()
                .any(|&(s, _)| s == WriterStage::Fsync)
        );
        assert_ne!(writer_stage().0, WriterStage::Idle);
        wedged_tx.send(()).ok();
        wedged.join().ok();
    }

    #[test]
    fn writer_stage_round_trips_every_stage() {
        for stage in [
            WriterStage::Idle,
            WriterStage::Write,
            WriterStage::Fsync,
            WriterStage::Ack,
            WriterStage::Seal,
        ] {
            assert_eq!(WriterStage::from_code(stage.code()), stage);
        }
    }

    /// Epic #1357 failure-injection guard: a poisoned shared-exporter-cell
    /// mutex must be RECOVERED (the guard is taken from the poison), never a
    /// panic — a poisoned cell must not take down the journal write path.
    #[test]
    fn poisoned_exporter_cell_lock_is_recovered_not_panicked() {
        let cell: ExporterCell =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()));

        // Poison the mutex: panic while holding the guard.
        let poison_target = std::sync::Arc::clone(&cell);
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = poison_target.lock().unwrap();
            panic!("deliberate poison for the recovery test");
        }));
        std::panic::set_hook(prev);
        assert!(poisoned.is_err(), "the poisoning panic must propagate");
        assert!(
            cell.lock().is_err(),
            "the mutex is now poisoned (test precondition)"
        );

        // Exercise BOTH poisoned-lock acquisitions, not just `set_exporter`:
        // register partition 0 (insert-side recovery), then forward a NONEMPTY
        // batch (write-side recovery) and assert the batch is delivered and the
        // queued-byte gauge is updated. Passing `None`/an empty batch would make
        // `forward_shared_export` return before it ever acquires the poisoned
        // mutex, so the write-side recovery would go untested and a regression to
        // `.unwrap()` there would still pass (#1366).
        let (tx, rx) = std::sync::mpsc::channel();
        let queued = std::sync::Arc::new(AtomicU64::new(0));
        let mut journal = Journal::in_memory();
        journal.shared_exporter = Some(cell.clone());
        journal.set_exporter(tx, std::sync::Arc::clone(&queued));

        let events = std::sync::Arc::new(vec![Event::ProcessInstanceCompleted { instance_key: 7 }]);
        let bytes: u32 = 42;
        forward_shared_export(
            &Some(cell),
            0,
            Some(std::sync::Arc::clone(&events)),
            bytes,
            None,
        );

        let batch = rx
            .try_recv()
            .expect("batch delivered through the recovered (poisoned) cell");
        assert_eq!(batch.bytes, bytes, "forwarded byte count");
        assert_eq!(batch.events.len(), events.len(), "forwarded events");
        assert_eq!(
            queued.load(Ordering::Relaxed),
            bytes as u64,
            "queued-byte gauge accounts the forwarded batch",
        );
    }

    /// #1473 (review): `replace_engine` installs an engine rebuilt from durable
    /// state, whose replay resurrects every completed instance whose terminal
    /// event survived. Those events are NOT re-exported, so the exporter never
    /// drives another eviction for them — the swap must evict the rebuilt
    /// terminal shells itself, or the rebuilt engine pins its whole completed
    /// history resident indefinitely.
    #[test]
    fn replace_engine_evicts_the_rebuilt_completed_instances() {
        // Build the durable history of an instance that runs to COMPLETION.
        let mut history: Vec<Event> = Vec::new();
        let mut source = Journal::in_memory();
        let d = source.apply_synced(Command::DeployProcess(demo())).unwrap();
        history.extend(d.iter().cloned());
        let c = source
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let key = c.iter().find_map(|e| e.instance_key()).unwrap();
        history.extend(c.iter().cloned());
        let jobs = source.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(jobs.len(), 1);
        let done = source
            .apply_synced(Command::complete_job(jobs[0].key))
            .unwrap();
        assert!(done.iter().any(
            |e| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == key)
        ));
        history.extend(done.iter().cloned());
        assert!(
            source.instance(key).is_some(),
            "the completed shell is resident"
        );

        // The durable replay of that history resurrects the completed shell.
        let replayed = nanobpmn_engine_core::Engine::replay_partition(0, history.clone());
        assert!(
            replayed.state().instances.contains_key(&key),
            "the replay resurrects the completed instance"
        );

        // #4517: a replica that projects nothing keeps the shell for the
        // member that does.
        let mut replica = Journal::in_memory();
        replica.replace_engine(nanobpmn_engine_core::Engine::replay_partition(0, history));
        assert!(
            replica.instance(key).is_some(),
            "a replica keeps the ended instance until it is projected"
        );

        // On a projecting journal, swapping it in must evict the terminal shell.
        let mut target = Journal::in_memory();
        let (tx, _rx) = mpsc::channel();
        target.set_exporter(tx, Arc::default());
        target.replace_engine(replayed);
        assert!(
            target.instance(key).is_none(),
            "replace_engine evicts the rebuilt terminal shell"
        );
    }

    #[test]
    fn volatile_expiry_never_mutates_durable_leases() {
        let mut journal = Journal::in_memory();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        for _ in 0..2 {
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
        }
        let (events, _) = journal
            .apply_command_at(
                Command::activate_jobs_with_options(
                    "demo-work",
                    "leased",
                    1,
                    10,
                    0,
                    nanobpmn_engine_core::JobActivationOptions {
                        with_lease: true,
                        ..Default::default()
                    },
                ),
                0,
            )
            .unwrap();
        let leased = events
            .iter()
            .find_map(|event| match event {
                Event::JobActivated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .unwrap();
        let soft = journal.activate_jobs("demo-work", "soft", 1, 10, 0)[0].key;
        let expired = journal.expire_jobs(10);
        assert_eq!(expired.len(), 1);
        assert!(journal.state().jobs[&leased].deadline.is_some());
        assert!(journal.state().jobs[&soft].deadline.is_none());
    }

    /// #4333: the handover hold refuses every mutation, keeps barriers
    /// settling, journals the soft grants first, and can be lifted.
    #[tokio::test]
    async fn handover_hold_refuses_writes_until_released() {
        let mut journal = Journal::in_memory();
        deploy_and_create(&mut journal);
        let soft = journal.activate_jobs("demo-work", "soft", 1, 60_000, 0);
        assert_eq!(soft.len(), 1);
        let before = journal.handover_digests(0);
        assert!(journal.hold_for_handover().unwrap().wait_durable().await);
        assert!(journal.refuses_writes() && !journal.is_fenced());
        assert!(matches!(
            journal.apply_command_at(Command::complete_job(soft[0].key), 1),
            Err(EngineError::PartitionFenced { .. })
        ));
        assert!(journal.activate_jobs("demo-work", "x", 1, 10, 0).is_empty());
        assert_eq!(journal.handover_digests(0), before);
        assert!(journal.barrier().wait_durable().await);
        journal.release_handover_hold();
        let _ = journal
            .apply_command_at(Command::complete_job(soft[0].key), 2)
            .expect("serves again");
    }

    /// #4333: the drain's digest reads cold instances one at a time and never a
    /// spilled variable map, so an off-heap backlog larger than memory cannot
    /// end the source. Here a map cannot even be read.
    #[test]
    fn handover_digest_equals_the_resident_one_without_spilled_payloads() {
        let mut journal = cold_journal();
        deploy_and_create(&mut journal);
        for _ in 0..3 {
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
        }
        let resident = journal.handover_digests(0).unwrap();
        assert_eq!(journal.force_cold_spill_all(), 4);
        assert!(journal.state().instances.is_empty());
        assert_eq!(journal.handover_digests(0).as_ref(), Some(&resident));

        let path = restart_store_path("handover-digest");
        let (mut journal, keys) = spilled_journal(&path, 2);
        let resident = journal.handover_digests(0).unwrap();
        let cold = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_cold_spill(cold, 1, 0);
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let all = journal.handover_digests(0).unwrap();
        assert_ne!(all, resident);
        assert_eq!(journal.force_cold_spill_all(), 1);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&keys).unwrap();
        assert_eq!(journal.handover_digests(0), Some(all));
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// #4333: a cold instance that is gone or unreadable ends the go-live.
    #[test]
    fn handover_digest_fails_on_a_lost_cold_instance() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        assert_eq!(journal.force_cold_spill_all(), 1);
        let store = Arc::clone(&journal.cold.as_ref().unwrap().store);
        store.forget(&[key]).unwrap();
        assert_eq!(journal.handover_digests(0), None);
    }

    /// #4333: in `async` durability mode an ordinary barrier settles at the page
    /// cache; the handover's must not settle before an fsync.
    #[test]
    fn handover_hold_waits_for_an_fsync_in_async_mode() {
        let dir = crate::basecopy::tests::temp_dir("handover-async");
        std::fs::create_dir_all(&dir).unwrap();
        let (mut journal, recovery) = Journal::open_segmented(&dir).unwrap();
        let seg = ActiveSegment::open(Arc::clone(&recovery.shared)).unwrap();
        let fsyncs = Arc::clone(&seg.fsyncs);
        let (tx, rx) = mpsc::channel();
        let hour = Duration::from_secs(3600);
        let flush = AsyncFlush {
            interval: hour,
            max_bytes: usize::MAX,
        };
        journal.writer = Some(tx);
        let sync_writer = journal.writer_thread.replace(std::thread::spawn(move || {
            writer_loop_async(seg, rx, Duration::ZERO, flush, None);
        }));
        sync_writer.unwrap().join().unwrap();
        deploy_and_create(&mut journal);
        journal.barrier().blocking_wait();
        let count = || fsyncs.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(count(), 0, "an ordinary barrier does not sync");
        journal.hold_for_handover().unwrap().blocking_wait();
        assert_eq!(count(), 1);
        // Nothing new was written, but a predecessor's tail may be unsynced.
        journal.hold_for_handover().unwrap().blocking_wait();
        assert_eq!(count(), 2);
    }

    /// #4333: the first soft lock after a go-live is noted durably before the
    /// job is handed out, and no job is when that fails.
    #[test]
    fn the_first_soft_activation_marks_a_new_leader() {
        use crate::handover::{HANDOVER_NAME, Record, Ticket, load, store};
        let dir = crate::basecopy::tests::temp_dir("handover-activated");
        std::fs::create_dir_all(&dir).unwrap();
        let (mut journal, _recovery) = Journal::open_segmented(&dir).unwrap();
        deploy_and_create(&mut journal);
        let leading = |activated| Record::Leading {
            ticket: Ticket {
                attempt: "a".into(),
                position: 1,
                standby_id: "s".into(),
                documents: None,
            },
            source_unreachable: false,
            activated,
            documents_changed: false,
        };
        store(&dir, &leading(false)).unwrap();
        assert!(journal.activate_jobs("other", "w", 1, 10, 0).is_empty());
        assert_eq!(load(&dir).unwrap(), Some(leading(false)), "no job, no mark");
        std::fs::write(dir.join(HANDOVER_NAME), b"torn").unwrap();
        assert!(journal.activate_jobs("demo-work", "w", 1, 10, 0).is_empty());
        store(&dir, &leading(false)).unwrap();
        assert_eq!(journal.activate_jobs("demo-work", "w", 1, 10, 0).len(), 1);
        assert_eq!(load(&dir).unwrap(), Some(leading(true)));
    }

    /// #4333: a mark left by a failed write may not be on disk; it does not
    /// count until it is written again.
    #[test]
    fn an_unsettled_activation_mark_hands_out_no_job() {
        use crate::handover::{HANDOVER_NAME, Record, Ticket, store};
        let dir = crate::basecopy::tests::temp_dir("handover-unsettled");
        std::fs::create_dir_all(&dir).unwrap();
        let (mut journal, _recovery) = Journal::open_segmented(&dir).unwrap();
        deploy_and_create(&mut journal);
        let marked = Record::Leading {
            ticket: Ticket {
                attempt: "a".into(),
                position: 1,
                standby_id: "s".into(),
                documents: None,
            },
            source_unreachable: false,
            activated: true,
            documents_changed: false,
        };
        store(&dir, &marked).unwrap();
        // No record can be written while its temporary name is a directory.
        let blocked = dir.join(format!("{HANDOVER_NAME}.tmp"));
        std::fs::create_dir(&blocked).unwrap();
        assert!(journal.activate_jobs("demo-work", "w", 1, 10, 0).is_empty());
        std::fs::remove_dir(&blocked).unwrap();
        assert_eq!(journal.activate_jobs("demo-work", "w", 1, 10, 0).len(), 1);
    }

    /// #2847: every job-lock expiry — the leader-local soft sweep and the
    /// journaled durable one — is counted in
    /// `nanobpm_job_lock_expirations_total`, so 404s on late completes can be
    /// tied to activation timeouts and re-activation.
    #[test]
    fn job_lock_expirations_are_counted_on_both_expiry_paths() {
        let mut journal = Journal::in_memory();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        for _ in 0..2 {
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
        }
        let leased = nanobpmn_engine_core::JobActivationOptions {
            with_lease: true,
            ..Default::default()
        };
        let _ = journal
            .apply_command_at(
                Command::activate_jobs_with_options(
                    "demo-work",
                    "leased",
                    1,
                    10,
                    0,
                    leased.clone(),
                ),
                0,
            )
            .unwrap();
        let _ = journal.activate_jobs("demo-work", "soft", 1, 10, 0);

        // A second durable lease, expired through `apply_synced` (the
        // `apply_command` entry point, which bypasses the shared apply body).
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let _ = journal
            .apply_command_at(
                Command::activate_jobs_with_options(
                    "demo-work",
                    "leased2",
                    1,
                    10,
                    0,
                    leased.clone(),
                ),
                0,
            )
            .unwrap();

        // The per-journal tally is test-local, so each path is asserted to
        // add EXACTLY its own expiries: a missing or doubled increment on any
        // one path fails here regardless of concurrent tests.
        assert_eq!(journal.job_lock_expirations, 0);
        assert_eq!(journal.expire_jobs(10).len(), 1, "soft lock expires");
        assert_eq!(journal.job_lock_expirations, 1, "soft sweep counts once");
        assert!(journal.expire_jobs(10).is_empty(), "nothing left to sweep");
        assert_eq!(
            journal.job_lock_expirations, 1,
            "empty sweep counts nothing"
        );

        let (durable, _) = journal
            .apply_command_at(
                Command::ExpireJobsByDurability {
                    now: 10,
                    durable: true,
                },
                10,
            )
            .unwrap();
        let durable_n = durable
            .iter()
            .filter(|e| matches!(e, Event::JobLockExpired { .. }))
            .count() as u64;
        assert_eq!(durable_n, 2, "both durable leases expire");
        assert_eq!(
            journal.job_lock_expirations, 3,
            "durable apply body counts once each"
        );

        // Re-lease one job, then expire it through `apply_synced`.
        let _ = journal
            .apply_command_at(
                Command::activate_jobs_with_options("demo-work", "leased3", 1, 10, 20, leased),
                20,
            )
            .unwrap();
        let synced = journal
            .apply_synced(Command::ExpireJobsByDurability {
                now: 1_000_000,
                durable: true,
            })
            .unwrap();
        let synced_n = synced
            .iter()
            .filter(|e| matches!(e, Event::JobLockExpired { .. }))
            .count() as u64;
        assert_eq!(synced_n, 1, "apply_synced expiry");
        assert_eq!(journal.job_lock_expirations, 4, "apply_synced counts once");
        let empty = journal
            .apply_synced(Command::ExpireJobsByDurability {
                now: 1_000_000,
                durable: true,
            })
            .unwrap();
        assert!(empty.is_empty());
        assert_eq!(
            journal.job_lock_expirations, 4,
            "empty durable sweep counts nothing"
        );
    }

    /// #1181 regression: an eventless success (an idempotent settlement replay)
    /// must NOT be acknowledged on a bare `Commit::ready()` from a file-backed
    /// journal while the ORIGINAL settlement could still be in the writer's
    /// queue — a crash in between would lose a settlement the worker was told
    /// succeeded. The replay's commit must be a real writer-queue barrier
    /// (`Pending`), which resolves once everything enqueued before it is
    /// durable; an in-memory journal (nothing to fsync) stays `Ready`.
    #[test]
    fn an_eventless_replay_commit_is_a_real_durability_barrier() {
        let dir = std::env::temp_dir().join(format!("nanobpmn-barrier-{}", std::process::id()));
        let path = dir.join("test.journal");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut journal = Journal::open(&path).unwrap();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let activation = journal
            .apply_command_at(
                Command::activate_jobs_with_options(
                    "demo-work",
                    "w1",
                    1,
                    60_000,
                    0,
                    nanobpmn_engine_core::JobActivationOptions {
                        with_lease: true,
                        ..Default::default()
                    },
                ),
                0,
            )
            .unwrap();
        activation.1.blocking_wait();
        let activation = activation.0;
        let (job_key, token) = activation
            .iter()
            .find_map(|e| match e {
                Event::JobActivated {
                    job_key,
                    lease_token: Some(t),
                    ..
                } => Some((*job_key, t.clone())),
                _ => None,
            })
            .unwrap();

        let settle = Command::complete_job(job_key).with_lease_token(Some(token));
        let (events, original) = journal.apply_command_at(settle.clone(), 1).unwrap();
        assert!(!events.is_empty(), "the first settlement really settles");
        assert!(
            matches!(original, Commit(CommitInner::Pending(_))),
            "a real settlement on a file-backed journal is a pending write"
        );
        let replay = journal.apply_command_at(settle, 2).unwrap();
        assert!(
            replay.0.is_empty(),
            "the replay is an eventless idempotent success"
        );
        assert!(
            matches!(replay.1, Commit(CommitInner::Pending(_))),
            "the replay's ack rides the writer queue behind the original, never a bare ready commit"
        );
        // An unrelated eventless no-op (not a settlement) keeps a ready commit:
        // no barrier, no fsync, no commit statistics.
        let noop = journal
            .apply_command_at(Command::ExpireJobs { now: 3 }, 3)
            .unwrap();
        assert!(noop.0.is_empty());
        assert!(
            matches!(noop.1, Commit(CommitInner::Ready)),
            "a non-settlement no-op must not take a writer barrier"
        );
        // Both resolve once the writer drains (no deadlock).
        block_on(original.wait());
        block_on(replay.1.wait());

        // The in-memory journal has no writer: its barrier is already durable.
        let mut memory = Journal::in_memory();
        let _ = memory.apply_synced(Command::DeployProcess(demo())).unwrap();
        let _ = memory
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let activation = memory
            .apply_command_at(
                Command::activate_jobs_with_options(
                    "demo-work",
                    "w1",
                    1,
                    60_000,
                    0,
                    nanobpmn_engine_core::JobActivationOptions {
                        with_lease: true,
                        ..Default::default()
                    },
                ),
                0,
            )
            .unwrap()
            .0;
        let (job_key, token) = activation
            .iter()
            .find_map(|e| match e {
                Event::JobActivated {
                    job_key,
                    lease_token: Some(t),
                    ..
                } => Some((*job_key, t.clone())),
                _ => None,
            })
            .unwrap();
        let settle = Command::complete_job(job_key).with_lease_token(Some(token));
        let _ = memory.apply_command_at(settle.clone(), 1).unwrap();
        let replay = memory.apply_command_at(settle, 2).unwrap();
        assert!(replay.0.is_empty());
        assert!(
            matches!(replay.1, Commit(CommitInner::Ready)),
            "an in-memory journal is already durable"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1497 regression: a deduplicated routed redelivery is eventless, but it
    /// restates the ORIGINAL delivery, whose write may still be queued. Its ack
    /// must ride a writer barrier, never a bare ready commit — otherwise a
    /// crash loses the instance + ledger entry the sender was told landed.
    #[test]
    fn a_deduplicated_routed_redelivery_commit_is_a_durability_barrier() {
        let dir =
            std::env::temp_dir().join(format!("nanobpmn-routed-barrier-{}", std::process::id()));
        let path = dir.join("test.journal");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut journal = Journal::open(&path).unwrap();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let dispatch = Command::DispatchStartInstance {
            process_id: "demo".into(),
            start_element_id: "start".into(),
            variables: std::collections::BTreeMap::new(),
            tags: Vec::new(),
            business_id: None,
            message_start: None,
            delivery_key: 777,
            source_definition_key: 0,
            ack_protocol: false,
        };
        let (events, original) = journal.apply_command_at(dispatch.clone(), 1).unwrap();
        assert!(!events.is_empty(), "the first delivery really applies");
        let (events, redelivery) = journal.apply_command_at(dispatch, 2).unwrap();
        assert!(events.is_empty(), "the redelivery is deduplicated");
        assert!(
            matches!(redelivery, Commit(CommitInner::Pending(_))),
            "a deduplicated redelivery's ack must wait on the writer barrier"
        );
        block_on(original.wait());
        block_on(redelivery.wait());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1954 regression: a retried per-partition `DeleteResource` copy that
    /// finds its tombstone already applied is eventless, but it restates the
    /// ORIGINAL deletion, whose write may still await fsync. Its ack must ride
    /// a writer barrier, never a bare ready commit.
    #[test]
    fn a_retried_distributed_deletion_commit_is_a_durability_barrier() {
        let dir =
            std::env::temp_dir().join(format!("nanobpmn-delete-barrier-{}", std::process::id()));
        let path = dir.join("test.journal");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut journal = Journal::open(&path).unwrap();
        let deployed = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let resource_key = deployed
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .expect("deploy mints a definition key");
        let copy = Command::DeleteResource {
            resource_key,
            distributed: Some(nanobpmn_engine_core::DeletedResourceKind::Process),
            attempt: 0,
            delete_history: false,
            drain: true,
        };
        let (events, original) = journal.apply_command_at(copy.clone(), 1).unwrap();
        assert!(!events.is_empty(), "the first copy really deletes");
        // The original is still pending in the writer queue here.
        let (events, retry) = journal.apply_command_at(copy, 2).unwrap();
        assert!(events.is_empty(), "the retry finds the tombstone");
        assert!(
            matches!(retry, Commit(CommitInner::Pending(_))),
            "a retried deletion copy's ack must wait on the writer barrier"
        );
        block_on(original.wait());
        block_on(retry.wait());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reopening_a_journal_replays_persisted_state() {
        // given a journal file in a temp dir with a deploy + an instance
        let dir = std::env::temp_dir().join(format!("nanobpmn-journal-{}", std::process::id()));
        let path = dir.join("test.journal");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let instance_key = {
            let mut journal = Journal::open(&path).unwrap();
            assert!(journal.is_fresh());
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            events.iter().find_map(|e| e.instance_key()).unwrap()
        };

        // when a fresh journal is opened over the same file
        let reopened = Journal::open(&path).unwrap();

        // then it is not fresh and the instance is recovered
        assert!(!reopened.is_fresh());
        assert!(reopened.instance(instance_key).is_some());
        // and the demo process is deployed exactly once (still version 1)
        assert_eq!(reopened.state().processes.len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn cold_journal() -> Journal {
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        // Watermarks are irrelevant: tests drive spill via force_cold_spill_all.
        journal.set_cold_spill(store, 1, 0);
        journal
    }

    fn deploy_and_create(journal: &mut Journal) -> Key {
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let events = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        events.iter().find_map(|e| e.instance_key()).unwrap()
    }

    /// #1856 review: a cold call-activity intermediate must not hide resident
    /// soft jobs from proposal-time deadline stamping — neither the leaf below
    /// it (descent from a cancelled top) nor the top above it (ascent from a
    /// completed leaf job).
    #[test]
    fn cascade_deadline_stamping_walks_through_a_cold_intermediate() {
        let leaf = ProcessBuilder::new("cold_leaf")
            .start_event("ls")
            .service_task("lt", "leaf_work")
            .end_event("le")
            .connect("ls", "lt")
            .connect("lt", "le")
            .build()
            .unwrap();
        let mid = ProcessBuilder::new("cold_mid")
            .start_event("ms")
            .call_activity("mcall", "cold_leaf")
            .end_event("me")
            .connect("ms", "mcall")
            .connect("mcall", "me")
            .build()
            .unwrap();
        let top = ProcessBuilder::new("cold_top")
            .start_event("ts")
            .parallel_gateway("fork")
            .call_activity("tcall", "cold_mid")
            .service_task("tt", "top_work")
            .terminate_end_event("term")
            .end_event("te")
            .connect("ts", "fork")
            .connect("fork", "tcall")
            .connect("fork", "tt")
            .connect("tcall", "term")
            .connect("tt", "te")
            .build()
            .unwrap();
        let mut journal = cold_journal();
        for p in [leaf, mid, top] {
            let _ = journal.apply_synced(Command::DeployProcess(p)).unwrap();
        }
        let _ = journal
            .apply_synced(Command::create_instance("cold_top"))
            .unwrap();
        let key_of = |j: &Journal, id: &str| {
            j.engine()
                .state()
                .instances
                .values()
                .find(|i| i.process_id == id)
                .unwrap()
                .key
        };
        let top_key = key_of(&journal, "cold_top");
        let mid_key = key_of(&journal, "cold_mid");
        let top_job = journal.activate_jobs("top_work", "w", 1, 7_000, 100)[0].key;
        let leaf_job = journal.activate_jobs("leaf_work", "w", 1, 3_000, 100)[0].key;
        // `mid` is dormant but pinned by its live leaf (#2087), so nothing
        // spills; build the legacy (pre-pin) shape the walk must still handle
        // by spilling `mid` under the leaf at the engine level.
        assert_eq!(journal.force_cold_spill_all(), 0);
        let leaf_key = key_of(&journal, "cold_leaf");
        let leaf_snapshot = journal.engine.snapshot_instance(leaf_key).unwrap();
        let mid_snapshot = journal.engine.snapshot_instance(mid_key).unwrap();
        journal.engine.rehydrate_instance(leaf_snapshot);
        let cold = journal.cold.as_mut().unwrap();
        cold.store.put_cold(mid_key, &mid_snapshot).unwrap();
        cold.index.insert(&mid_snapshot);
        assert!(journal.instance(mid_key).is_none(), "mid is cold");

        let cancel_top = Command::cancel_instance(top_key);
        let down = journal.resolve_cascade_terminal_deadlines(&cancel_top);
        assert_eq!(down.get(&leaf_job), Some(&3_100));
        assert_eq!(down.get(&top_job), Some(&7_100));
        let up = journal.resolve_cascade_terminal_deadlines(&Command::complete_job(leaf_job));
        assert_eq!(up.get(&top_job), Some(&7_100));
    }

    /// #2087: a call-activity parent parked on its (still-working) child is
    /// dormant from its own point of view, so the cold-spill sweep used to lift
    /// it out of hot state. When the child then completed, the engine's
    /// resident-only parent lookup found nothing and the parent's call activity
    /// was silently never released — the parent wedged ACTIVE forever with no
    /// job, incident or subscription. Exercised across a mid-flight redeploy of
    /// both definitions (the reported trigger window) and both residency
    /// shapes of the child (hot with a locked job, and cold itself).
    #[test]
    fn child_completion_releases_a_parent_across_cold_spill_and_redeploy() {
        fn child(job: &str) -> nanobpmn_engine_core::ProcessDefinition {
            ProcessBuilder::new("ic")
                .start_event("s")
                .service_task("work", job)
                .exclusive_gateway("gw")
                .service_task("esc", "esc-job")
                .end_event("ic_end")
                .connect("s", "work")
                .connect("work", "gw")
                .connect_default("gw", "esc")
                .connect_when("gw", "ic_end", "=true")
                .connect("esc", "ic_end")
                .build()
                .unwrap()
        }
        let parent = ProcessBuilder::new("feature")
            .start_event("start")
            .call_activity_with_propagation("implement", "ic", true, false)
            .service_task("after", "after-job")
            .end_event("end")
            .connect("start", "implement")
            .connect("implement", "after")
            .connect("after", "end")
            .build()
            .unwrap();
        for lock_child_job in [true, false] {
            let mut journal = cold_journal();
            let _ = journal
                .apply_synced(Command::DeployProcess(child("work")))
                .unwrap();
            let _ = journal
                .apply_synced(Command::DeployProcess(parent.clone()))
                .unwrap();
            let _ = journal
                .apply_synced(Command::create_instance("feature"))
                .unwrap();
            let job_key = if lock_child_job {
                Some(journal.activate_jobs("work", "w", 1, 60_000, 0)[0].key)
            } else {
                None
            };
            // Redeploy both definitions while the child is in flight.
            let _ = journal
                .apply_synced(Command::DeployProcess(child("work")))
                .unwrap();
            let _ = journal
                .apply_synced(Command::DeployProcess(parent.clone()))
                .unwrap();
            let _ = journal.force_cold_spill_all();
            let job_key = match job_key {
                Some(k) => k,
                None => journal.activate_jobs("work", "w", 1, 60_000, 0)[0].key,
            };
            let _ = journal
                .apply_synced(Command::complete_job(job_key))
                .unwrap();
            let after = journal.activate_jobs("after-job", "w", 1, 60_000, 0);
            assert_eq!(
                after.len(),
                1,
                "parent must resume after its child completes (child job locked: {lock_child_job})"
            );
        }
    }

    /// #2087 safety net: a journal recovered from a history whose child
    /// completion cascade was cut short after the child's terminal record
    /// (the parent's call activity never released) is repaired by the
    /// startup scan, and the scan then rate-limits itself.
    #[test]
    fn stranded_completion_net_releases_a_wedged_parent_on_startup() {
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .service_task("work", "work")
            .end_event("ic_end")
            .connect("s", "work")
            .connect("work", "ic_end")
            .build()
            .unwrap();
        let parent = ProcessBuilder::new("feature")
            .start_event("start")
            .call_activity_with_propagation("implement", "ic", true, false)
            .service_task("after", "after-job")
            .end_event("end")
            .connect("start", "implement")
            .connect("implement", "after")
            .connect("after", "end")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        log.extend(engine.apply_command(Command::DeployProcess(child)).unwrap());
        log.extend(
            engine
                .apply_command(Command::DeployProcess(parent))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::create_instance("feature"))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state()
            .jobs
            .values()
            .find(|j| j.job_type == "work")
            .unwrap()
            .key;
        let tail = engine.apply_command(Command::complete_job(job)).unwrap();
        let cut = tail
            .iter()
            .position(|e| matches!(e, Event::ProcessInstanceCompleted { .. }))
            .unwrap();
        log.extend(tail.into_iter().take(cut + 1));

        let mut journal = Journal::in_memory_from_events(0, log);
        assert!(
            journal
                .activate_jobs("after-job", "w", 1, 60_000, 0)
                .is_empty()
        );
        let (events, commit) = journal
            .recover_stranded_completions(1_000)
            .expect("the startup scan replays the lost release");
        commit.blocking_wait();
        assert!(!events.is_empty());
        assert_eq!(
            journal.activate_jobs("after-job", "w", 1, 60_000, 0).len(),
            1
        );
        // Rate-limited until the interval elapses, and nothing is left.
        assert!(journal.stranded_completions_due(2_000).is_none());
        assert!(
            journal
                .stranded_completions_due(1_000 + STRANDED_SWEEP_INTERVAL_MS)
                .is_none()
        );
    }

    /// #2104: a three-level call-activity chain `tp -> md -> lf`, where `lf`
    /// works a `work` job and `tp` continues to `after-job` once `md` ends.
    fn three_level_chain() -> [nanobpmn_engine_core::ProcessDefinition; 3] {
        let leaf = ProcessBuilder::new("lf")
            .start_event("s")
            .service_task("work", "work")
            .end_event("lf_end")
            .connect("s", "work")
            .connect("work", "lf_end")
            .build()
            .unwrap();
        let mid = ProcessBuilder::new("md")
            .start_event("s")
            .call_activity_with_propagation("call_lf", "lf", true, false)
            .end_event("md_end")
            .connect("s", "call_lf")
            .connect("call_lf", "md_end")
            .build()
            .unwrap();
        let top = ProcessBuilder::new("tp")
            .start_event("s")
            .call_activity_with_propagation("call_md", "md", true, false)
            .service_task("after", "after-job")
            .end_event("tp_end")
            .connect("s", "call_md")
            .connect("call_md", "after")
            .connect("after", "tp_end")
            .build()
            .unwrap();
        [leaf, mid, top]
    }

    /// Builds the legacy (pre-#2087-pin) residency shape: each instance of
    /// `chain` (leaf first) whose `cold` flag is set is moved to the cold
    /// tier, the rest stay resident. Instances that cannot be snapshotted (a
    /// completed leaf) stay resident.
    fn force_mixed_residency(journal: &mut Journal, chain: &[Key], cold: &[bool]) {
        let snapshots: Vec<_> = chain
            .iter()
            .map(|k| journal.engine.snapshot_instance_unpinned(*k))
            .collect();
        for (snapshot, is_cold) in snapshots.into_iter().zip(cold) {
            let Some(snapshot) = snapshot else { continue };
            if *is_cold {
                let key = snapshot.instance.key;
                let cold = journal.cold.as_mut().unwrap();
                cold.store.put_cold(key, &snapshot).unwrap();
                cold.index.insert(&snapshot);
            } else {
                journal.engine.rehydrate_instance(snapshot);
            }
        }
        for (key, is_cold) in chain.iter().zip(cold) {
            if *is_cold {
                assert!(journal.instance(*key).is_none(), "{key} is cold");
            }
        }
    }

    /// #2104: completing the leaf's job releases every ancestor on a
    /// three-level chain under EVERY residency mix of (leaf, mid, top) — a
    /// resident level above a cold one included — and every mix journals the
    /// same events as the all-resident replica.
    #[test]
    fn leaf_completion_releases_every_ancestor_under_each_residency_mix() {
        let mut reference: Option<Vec<Event>> = None;
        for mask in 0u8..8 {
            let cold = [mask & 1 != 0, mask & 2 != 0, mask & 4 != 0];
            let mut journal = cold_journal();
            for def in three_level_chain() {
                let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
            }
            let top = journal
                .apply_synced(Command::create_instance("tp"))
                .unwrap()
                .iter()
                .find_map(|e| e.instance_key())
                .unwrap();
            let job = journal.activate_jobs("work", "w", 1, 60_000, 0).remove(0);
            let leaf = job.instance_key;
            let mid = journal
                .instance(leaf)
                .unwrap()
                .parent_process_instance_key
                .unwrap();
            assert_eq!(
                journal.instance(mid).unwrap().parent_process_instance_key,
                Some(top)
            );
            force_mixed_residency(&mut journal, &[leaf, mid, top], &cold);
            let events = journal
                .apply_synced(Command::complete_job(job.key))
                .unwrap()
                .to_vec();
            assert_eq!(
                journal.activate_jobs("after-job", "w", 1, 60_000, 0).len(),
                1,
                "mix {cold:?}: the release must reach the top"
            );
            match &reference {
                None => reference = Some(events),
                Some(r) => assert_eq!(&events, r, "mix {cold:?} diverges from all-resident"),
            }
        }
    }

    /// #2104 (adversarial review): a RESIDENT leaf completed by a trigger-routed
    /// command — a due timer, a name-routed message, a broadcast signal — under
    /// each residency mix of (leaf, mid, top) releases every ancestor and
    /// journals the all-resident replica's events. The trigger never names the
    /// leaf by key, so the key-targeted chain walk alone cannot reach it.
    #[test]
    fn trigger_completed_leaf_releases_every_ancestor_under_each_residency_mix() {
        type Leaf = fn(ProcessBuilder) -> ProcessBuilder;
        let cases: [(&str, Leaf, Command); 3] = [
            (
                "timer",
                |b| b.timer_intermediate_catch_event("wait", 5),
                Command::TriggerTimers { now: u64::MAX / 2 },
            ),
            (
                "message",
                |b| b.message_intermediate_catch_event("wait", "go", "ck"),
                Command::correlate_message("go", "k1"),
            ),
            (
                "signal",
                |b| b.signal_intermediate_catch_event("wait", "sig"),
                Command::BroadcastSignal {
                    signal_key: None,
                    signal_name: "sig".into(),
                    variables: Default::default(),
                },
            ),
        ];
        for (name, wait, trigger) in cases {
            let mut reference: Option<Vec<Event>> = None;
            for mask in 0u8..8 {
                let cold = [mask & 1 != 0, mask & 2 != 0, mask & 4 != 0];
                let [_, mid_def, top_def] = three_level_chain();
                let leaf_def = wait(ProcessBuilder::new("lf").start_event("s"))
                    .end_event("lf_end")
                    .connect("s", "wait")
                    .connect("wait", "lf_end")
                    .build()
                    .unwrap();
                let mut journal = cold_journal();
                for def in [leaf_def, mid_def, top_def] {
                    let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
                }
                let mut vars = std::collections::BTreeMap::new();
                vars.insert("ck".to_string(), Value::Str("k1".into()));
                let top = journal
                    .apply_synced(Command::create_instance_with("tp", vars))
                    .unwrap()
                    .iter()
                    .find_map(|e| e.instance_key())
                    .unwrap();
                let instances = &journal.engine.state().instances;
                let mid = *instances
                    .iter()
                    .find(|(_, i)| i.parent_process_instance_key == Some(top))
                    .unwrap()
                    .0;
                let leaf = *instances
                    .iter()
                    .find(|(_, i)| i.parent_process_instance_key == Some(mid))
                    .unwrap()
                    .0;
                force_mixed_residency(&mut journal, &[leaf, mid, top], &cold);
                let events = journal.apply_synced(trigger.clone()).unwrap().to_vec();
                assert_eq!(
                    journal.activate_jobs("after-job", "w", 1, 60_000, 0).len(),
                    1,
                    "{name} mix {cold:?}: the release must reach the top"
                );
                match &reference {
                    None => reference = Some(events),
                    Some(r) => {
                        assert_eq!(&events, r, "{name} mix {cold:?} diverges from all-resident")
                    }
                }
            }
        }
    }

    /// #2135: a stale subscription (already correlated) and a retry against a
    /// job already in a terminal state resolve as before — without a cold-tree
    /// read — even when the instance's cold ancestor row is unreadable, and
    /// that unreadable row blocks neither an unrelated publication nor an
    /// unrelated settlement. A LIVE settlement under the same unreadable
    /// ancestor still fails closed (#2104).
    #[test]
    fn stale_subscriptions_and_terminal_job_retries_skip_tree_preparation() {
        // The job's owner resident, then COLD (#2135 review: a cold owner
        // must be eligibility-gated before its ancestors are read).
        stale_and_terminal_retries_skip_tree_preparation(false);
        stale_and_terminal_retries_skip_tree_preparation(true);
    }

    fn stale_and_terminal_retries_skip_tree_preparation(leaf_cold: bool) {
        let path = restart_store_path(if leaf_cold {
            "stale-2135-cold"
        } else {
            "stale-2135"
        });
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        let [_, mid_def, top_def] = three_level_chain();
        let leaf_def = ProcessBuilder::new("lf")
            .start_event("s")
            .service_task("first", "first")
            .message_intermediate_catch_event("wait", "go", "ck")
            .service_task("work", "work")
            .end_event("lf_end")
            .connect("s", "first")
            .connect("first", "wait")
            .connect("wait", "work")
            .connect("work", "lf_end")
            .build()
            .unwrap();
        for def in [leaf_def, mid_def, top_def, demo()] {
            let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        }
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("ck".to_string(), Value::Str("k1".into()));
        let top = journal
            .apply_synced(Command::create_instance_with("tp", vars))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let first = journal.activate_jobs("first", "w", 1, 60_000, 0).remove(0);
        let leaf = first.instance_key;
        let mid = journal
            .instance(leaf)
            .unwrap()
            .parent_process_instance_key
            .unwrap();
        let _ = journal
            .apply_synced(Command::complete_job(first.key))
            .unwrap();
        let _ = journal
            .apply_synced(Command::correlate_message("go", "k1"))
            .unwrap();
        let work = journal.activate_jobs("work", "w", 1, 60_000, 0).remove(0);
        let other = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let other_job = journal
            .activate_jobs("demo-work", "w", 1, 60_000, 0)
            .remove(0);
        assert_eq!(other_job.instance_key, other);

        force_mixed_residency(&mut journal, &[leaf, mid, top], &[leaf_cold, false, true]);
        corrupt_row(&path, "cold", "snapshot", top);
        let unavailable = Some(EngineError::InstanceUnavailable { instance_key: top });

        // A retry of the already-completed job resolves as it always did.
        assert_ne!(
            journal
                .apply_command(Command::complete_job(first.key))
                .err(),
            unavailable,
            "terminal-job retry must not read the cold tree"
        );
        // A republished message only matches the stale (correlated)
        // subscription: it is published, not failed by the cold ancestor.
        let _ = journal
            .apply_command(Command::correlate_message("go", "k1"))
            .expect("stale subscription must not block the publication");
        // An unrelated settlement is unaffected.
        let _ = journal
            .apply_command(Command::complete_job(other_job.key))
            .expect("unrelated settlement must succeed");
        // The live settlement under the unreadable ancestor still fails closed.
        assert_eq!(
            journal.apply_command(Command::complete_job(work.key)).err(),
            unavailable
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// #2104 review: a variable write (`SetVariables`) that satisfies a
    /// RESIDENT leaf's conditional catch completes it, so the leaf's ancestor
    /// chain must be paged in under every residency mix of (mid, top), and
    /// every mix journals the all-resident replica's events.
    #[test]
    fn set_variables_completed_leaf_releases_every_ancestor_under_each_residency_mix() {
        let mut reference: Option<Vec<Event>> = None;
        for mask in 0u8..4 {
            let cold = [false, mask & 1 != 0, mask & 2 != 0];
            let [_, mid_def, top_def] = three_level_chain();
            let leaf_def = ProcessBuilder::new("lf")
                .start_event("s")
                .conditional_intermediate_catch_event("wait", "=go = true")
                .end_event("lf_end")
                .connect("s", "wait")
                .connect("wait", "lf_end")
                .build()
                .unwrap();
            let mut journal = cold_journal();
            for def in [leaf_def, mid_def, top_def] {
                let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
            }
            let top = journal
                .apply_synced(Command::create_instance("tp"))
                .unwrap()
                .iter()
                .find_map(|e| e.instance_key())
                .unwrap();
            let instances = &journal.engine.state().instances;
            let mid = *instances
                .iter()
                .find(|(_, i)| i.parent_process_instance_key == Some(top))
                .unwrap()
                .0;
            let leaf = *instances
                .iter()
                .find(|(_, i)| i.parent_process_instance_key == Some(mid))
                .unwrap()
                .0;
            force_mixed_residency(&mut journal, &[leaf, mid, top], &cold);
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("go".to_string(), Value::Bool(true));
            let events = journal
                .apply_synced(Command::set_variables(leaf, vars))
                .unwrap()
                .to_vec();
            assert_eq!(
                journal.activate_jobs("after-job", "w", 1, 60_000, 0).len(),
                1,
                "mix {cold:?}: the release must reach the top"
            );
            match &reference {
                None => reference = Some(events),
                Some(r) => assert_eq!(&events, r, "mix {cold:?} diverges from all-resident"),
            }
        }
    }

    /// #2104 review: an ORDINARY job completion that drives the parent to a
    /// terminate end event must terminate a COLD sibling call-activity child
    /// exactly as it terminates a resident one — same events on every
    /// replica, and no cold child outliving its ended parent.
    #[test]
    fn job_completion_terminating_parent_reaches_cold_sibling_child() {
        let worker = ProcessBuilder::new("wk")
            .start_event("s")
            .service_task("work", "work")
            .end_event("e")
            .connect("s", "work")
            .connect("work", "e")
            .build()
            .unwrap();
        let idle = ProcessBuilder::new("idle")
            .start_event("s")
            .timer_intermediate_catch_event("wait", 1_000_000_000)
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .unwrap();
        let top = ProcessBuilder::new("tp")
            .start_event("s")
            .parallel_gateway("fork")
            .call_activity("call_wk", "wk")
            .call_activity("call_idle", "idle")
            .terminate_end_event("kill")
            .end_event("e")
            .connect("s", "fork")
            .connect("fork", "call_wk")
            .connect("fork", "call_idle")
            .connect("call_wk", "kill")
            .connect("call_idle", "e")
            .build()
            .unwrap();
        let mut reference: Option<Vec<Event>> = None;
        // The idle sibling resident vs cold. (The parent cannot be lifted
        // while its worker child is resident — #2087 pins it.)
        for cold_sibling in [false, true] {
            let cold = [cold_sibling];
            let mut journal = cold_journal();
            for def in [worker.clone(), idle.clone(), top.clone()] {
                let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
            }
            let top_key = journal
                .apply_synced(Command::create_instance("tp"))
                .unwrap()
                .iter()
                .find_map(|e| e.instance_key())
                .unwrap();
            let idle_key = *journal
                .engine
                .state()
                .instances
                .iter()
                .find(|(_, i)| {
                    i.parent_process_instance_key == Some(top_key) && i.process_id == "idle"
                })
                .unwrap()
                .0;
            let job = journal.activate_jobs("work", "w", 1, 60_000, 0)[0].clone();
            force_mixed_residency(&mut journal, &[idle_key], &cold);
            let events = journal
                .apply_synced(Command::complete_job(job.key))
                .unwrap()
                .to_vec();
            assert!(
                !journal.cold.as_ref().unwrap().index.contains(idle_key),
                "mix {cold:?}: the cold sibling must be paged in and terminated"
            );
            assert!(
                journal.instance(idle_key).is_none_or(|i| matches!(
                    i.state,
                    ProcessInstanceState::Terminated | ProcessInstanceState::Completed
                )),
                "mix {cold:?}: the sibling must not outlive its terminated parent"
            );
            match &reference {
                None => reference = Some(events),
                Some(r) => assert_eq!(&events, r, "mix {cold:?} diverges from all-resident"),
            }
        }
    }

    /// #2104 review: a TOP-LEVEL timer that drives its instance to a
    /// terminate end event must terminate a cold call-activity child exactly
    /// as a resident one — through the applied `TriggerTimers` command AND
    /// the `Journal::trigger_timers` convenience API.
    #[test]
    fn top_level_timer_termination_reaches_cold_child() {
        let idle = ProcessBuilder::new("idle")
            .start_event("s")
            .timer_intermediate_catch_event("wait", 1_000_000_000)
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .unwrap();
        let top = ProcessBuilder::new("tp")
            .start_event("s")
            .parallel_gateway("fork")
            .timer_intermediate_catch_event("soon", 5)
            .call_activity("call_idle", "idle")
            .terminate_end_event("kill")
            .end_event("e")
            .connect("s", "fork")
            .connect("fork", "soon")
            .connect("fork", "call_idle")
            .connect("soon", "kill")
            .connect("call_idle", "e")
            .build()
            .unwrap();
        for via_api in [false, true] {
            let mut reference: Option<Vec<Event>> = None;
            for cold_child in [false, true] {
                let cold = [cold_child];
                let mut journal = cold_journal();
                for def in [idle.clone(), top.clone()] {
                    let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
                }
                let top_key = journal
                    .apply_synced(Command::create_instance("tp"))
                    .unwrap()
                    .iter()
                    .find_map(|e| e.instance_key())
                    .unwrap();
                let idle_key = *journal
                    .engine
                    .state()
                    .instances
                    .iter()
                    .find(|(_, i)| i.parent_process_instance_key == Some(top_key))
                    .unwrap()
                    .0;
                force_mixed_residency(&mut journal, &[idle_key], &cold);
                let now = 1_000_000;
                let events = if via_api {
                    journal.trigger_timers(now).unwrap().0.to_vec()
                } else {
                    journal
                        .apply_synced(Command::TriggerTimers { now })
                        .unwrap()
                        .to_vec()
                };
                assert!(
                    !journal.cold.as_ref().unwrap().index.contains(idle_key),
                    "api={via_api} mix {cold:?}: the cold child must be paged in"
                );
                assert!(
                    journal.instance(idle_key).is_none_or(|i| matches!(
                        i.state,
                        ProcessInstanceState::Terminated | ProcessInstanceState::Completed
                    )),
                    "api={via_api} mix {cold:?}: the child must not outlive its parent"
                );
                match &reference {
                    None => reference = Some(events),
                    Some(r) => assert_eq!(&events, r, "api={via_api} mix {cold:?} diverges"),
                }
            }
        }
    }

    /// #2104 review: `ActivateAdHocActivities` (which can complete its
    /// container with `cancel_remaining`) resolves to its owning instance so
    /// the shared ancestor/tree preparation runs.
    #[test]
    fn adhoc_activation_addresses_its_owning_instance() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        let cmd = Command::ActivateAdHocActivities {
            ad_hoc_instance_key: key,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        };
        assert_eq!(journal.resident_command_instance(&cmd), Some(key));
    }

    /// #2104 review: migration can complete the instance (a recreated
    /// message catch consuming a buffered message), so it must resolve to
    /// its instance for ancestor/tree preparation.
    #[test]
    fn migration_addresses_its_instance() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        let cmd = Command::MigrateInstance {
            instance_key: key,
            target_process_definition_key: key,
            mapping_instructions: Vec::new(),
        };
        assert_eq!(journal.resident_command_instance(&cmd), Some(key));
    }

    /// #2104 review: only `Open` signal subscriptions are delivered to, so a
    /// still-active instance whose subscription was already consumed must
    /// not be selected (its cold tree could otherwise block the broadcast).
    #[test]
    fn trigger_preflight_skips_non_open_signal_subscriptions() {
        let def = ProcessBuilder::new("sg")
            .start_event("s")
            .signal_intermediate_catch_event("sig", "go")
            .timer_intermediate_catch_event("wait", 5)
            .end_event("e")
            .connect("s", "sig")
            .connect("sig", "wait")
            .connect("wait", "e")
            .build()
            .unwrap();
        let mut journal = cold_journal();
        let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        let _ = journal
            .apply_synced(Command::create_instance("sg"))
            .unwrap();
        let cast = Command::BroadcastSignal {
            signal_key: None,
            signal_name: "go".into(),
            variables: BTreeMap::new(),
        };
        assert_eq!(journal.resident_trigger_instances(&cast).len(), 1);
        let _ = journal.apply_synced(cast.clone()).unwrap();
        assert!(
            journal.resident_trigger_instances(&cast).is_empty(),
            "a consumed signal subscription must not select its active instance"
        );
    }

    /// #2104 review: triggered / canceled timers are retained, so the
    /// trigger preflight must not select their (completed) instances — an
    /// unneeded ancestor read there could reject the whole tick.
    #[test]
    fn trigger_preflight_skips_fired_timers_and_terminal_instances() {
        let [_, mid_def, top_def] = three_level_chain();
        let leaf_def = ProcessBuilder::new("lf")
            .start_event("s")
            .timer_intermediate_catch_event("wait", 5)
            .end_event("lf_end")
            .connect("s", "wait")
            .connect("wait", "lf_end")
            .build()
            .unwrap();
        let mut journal = cold_journal();
        for def in [leaf_def, mid_def, top_def] {
            let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        }
        let _ = journal
            .apply_synced(Command::create_instance("tp"))
            .unwrap();
        let tick = Command::TriggerTimers { now: u64::MAX / 2 };
        assert_eq!(journal.resident_trigger_instances(&tick).len(), 1);
        let _ = journal.apply_synced(tick.clone()).unwrap();
        assert!(
            journal.resident_trigger_instances(&tick).is_empty(),
            "a fired timer's completed instance needs no ancestor preparation"
        );
    }

    /// #2104 review fixture: a file-backed cold journal holding one
    /// `impaired` recipient — a call activity whose child is cold with a
    /// CORRUPT row, plus a due timer and an open message subscription — and
    /// two healthy recipients with the same timer and subscription. The
    /// impaired one is suspended first when `suspend` is set.
    fn impaired_recipient_fixture(
        tag: &str,
        suspend: bool,
    ) -> (Journal, std::path::PathBuf, Key, Vec<Key>) {
        let work = ProcessBuilder::new("wk")
            .start_event("s")
            .service_task("w", "w")
            .end_event("e")
            .connect("s", "w")
            .connect("w", "e")
            .build()
            .unwrap();
        let with_triggers = |id: &str, call: bool| {
            let mut b = ProcessBuilder::new(id)
                .start_event("s")
                .parallel_gateway("f")
                .timer_intermediate_catch_event("t", 5)
                .message_intermediate_catch_event("m", "go", "ck")
                .end_event("e1")
                .end_event("e2")
                .connect("s", "f")
                .connect("f", "t")
                .connect("t", "e1")
                .connect("f", "m")
                .connect("m", "e2");
            if call {
                b = b
                    .call_activity("c", "wk")
                    .end_event("e3")
                    .connect("f", "c")
                    .connect("c", "e3");
            }
            b.build().unwrap()
        };
        let path = restart_store_path(tag);
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        for def in [work, with_triggers("imp", true), with_triggers("ok", false)] {
            let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        }
        let create = |journal: &mut Journal, id: &str| {
            let mut vars = BTreeMap::new();
            vars.insert("ck".to_string(), Value::Str("k".into()));
            let events = journal
                .apply_synced(Command::create_instance_with(id, vars))
                .unwrap();
            events.iter().find_map(|e| e.instance_key()).unwrap()
        };
        let impaired = create(&mut journal, "imp");
        let healthy = vec![create(&mut journal, "ok"), create(&mut journal, "ok")];
        if suspend {
            let _ = journal
                .apply_synced(Command::suspend_instance(impaired))
                .unwrap();
        }
        let child = *journal
            .engine
            .state()
            .instances
            .iter()
            .find(|(_, i)| i.parent_process_instance_key == Some(impaired))
            .unwrap()
            .0;
        force_mixed_residency(&mut journal, &[child], &[true]);
        corrupt_row(&path, "cold", "snapshot", child);
        (journal, path, impaired, healthy)
    }

    /// #2104 review: commands that cannot advance a token (keyed
    /// activation, timeout update) and a leased settlement REPLAY of an
    /// already-completed job must not be rejected because a cold sibling
    /// call-activity child is unreadable — they never cascade.
    #[test]
    fn non_cascading_commands_ignore_an_unreadable_cold_sibling() {
        let work = ProcessBuilder::new("wk")
            .start_event("s")
            .service_task("w", "w")
            .end_event("e")
            .connect("s", "w")
            .connect("w", "e")
            .build()
            .unwrap();
        let top = ProcessBuilder::new("tp")
            .start_event("s")
            .parallel_gateway("f")
            .service_task("a", "mine")
            .service_task("b", "mine")
            .call_activity("c", "wk")
            .end_event("e1")
            .end_event("e2")
            .end_event("e3")
            .connect("s", "f")
            .connect("f", "a")
            .connect("f", "b")
            .connect("f", "c")
            .connect("a", "e1")
            .connect("b", "e2")
            .connect("c", "e3")
            .build()
            .unwrap();
        let path = restart_store_path("non-cascading-sibling");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        for def in [work, top] {
            let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        }
        let top_key = journal
            .apply_synced(Command::create_instance("tp"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let activation = journal
            .apply_synced(Command::activate_jobs_with_options(
                "mine",
                "w1",
                1,
                60_000,
                0,
                nanobpmn_engine_core::JobActivationOptions {
                    with_lease: true,
                    ..Default::default()
                },
            ))
            .unwrap()
            .to_vec();
        let (settled, token) = activation
            .iter()
            .find_map(|e| match e {
                Event::JobActivated {
                    job_key,
                    lease_token: Some(t),
                    ..
                } => Some((*job_key, t.clone())),
                _ => None,
            })
            .unwrap();
        let settle = Command::complete_job(settled).with_lease_token(Some(token));
        let _ = journal.apply_synced(settle.clone()).unwrap();
        let other = *journal
            .engine
            .state()
            .jobs
            .iter()
            .find(|(k, j)| j.job_type == "mine" && **k != settled)
            .unwrap()
            .0;
        let child = *journal
            .engine
            .state()
            .instances
            .iter()
            .find(|(_, i)| i.parent_process_instance_key == Some(top_key))
            .unwrap()
            .0;
        force_mixed_residency(&mut journal, &[child], &[true]);
        corrupt_row(&path, "cold", "snapshot", child);

        let replay = journal.apply_synced(settle);
        assert!(
            replay.as_ref().is_ok_and(|events| events.is_empty()),
            "a leased settlement replay is an idempotent success: {replay:?}"
        );
        let keyed = journal.apply_synced(Command::activate_jobs_by_key(
            vec![other],
            "w2",
            60_000,
            0,
            nanobpmn_engine_core::JobActivationOptions::default(),
        ));
        assert!(keyed.is_ok(), "keyed activation: {keyed:?}");
        let timeout = journal.apply_synced(Command::update_job_timeout(other, 120_000));
        assert!(timeout.is_ok(), "timeout update: {timeout:?}");
        // A live completion CAN cascade, so it still fails closed.
        assert!(matches!(
            journal.apply_synced(Command::complete_job(other)),
            Err(EngineError::InstanceUnavailable { .. })
        ));
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    fn armed_timers_of(journal: &Journal, key: Key) -> usize {
        journal
            .engine
            .state()
            .timers
            .values()
            .filter(|t| t.instance_key == key && t.state == TimerState::Created)
            .count()
    }

    /// #2104 review (failure isolation): a SUSPENDED recipient whose cold
    /// descendant is unreadable must not block the timer tick or a message
    /// publication for healthy recipients — the engine never drives a
    /// suspended instance, so it needs no preparation at all.
    #[test]
    fn suspended_recipient_with_unreadable_descendant_does_not_block_others() {
        for via_api in [false, true] {
            let (mut journal, path, impaired, healthy) =
                impaired_recipient_fixture(&format!("iso-suspended-{via_api}"), true);
            let now = u64::MAX / 2;
            if via_api {
                let _ = journal.trigger_timers(now);
            } else {
                journal
                    .apply_synced(Command::TriggerTimers { now })
                    .expect("tick must not fail for healthy recipients");
            }
            for &key in &healthy {
                assert_eq!(
                    armed_timers_of(&journal, key),
                    0,
                    "api={via_api}: healthy timer fired"
                );
            }
            assert_eq!(
                armed_timers_of(&journal, impaired),
                1,
                "suspended timer stays armed"
            );
            let events = journal
                .apply_synced(Command::correlate_message("go", "k"))
                .expect("publication must not fail for healthy recipients");
            let correlated: BTreeSet<Key> = events
                .iter()
                .filter_map(|e| match e {
                    Event::MessageCorrelated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                })
                .collect();
            assert!(!events.is_empty());
            for &key in &healthy {
                assert!(
                    correlated.contains(&key),
                    "api={via_api}: healthy recipient got the message"
                );
            }
            assert!(!correlated.contains(&impaired));
            drop(journal);
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }
    }

    /// #2104 review (failure isolation): an ACTIVE recipient whose cold
    /// descendant is unreadable is held — its timer stays armed for a later
    /// tick — while every healthy recipient's timer fires locally.
    #[test]
    fn impaired_active_recipient_is_held_while_healthy_timers_fire() {
        for via_api in [false, true] {
            let (mut journal, path, impaired, healthy) =
                impaired_recipient_fixture(&format!("iso-active-{via_api}"), false);
            let now = u64::MAX / 2;
            if via_api {
                let _ = journal.trigger_timers(now);
            } else {
                journal
                    .apply_synced(Command::TriggerTimers { now })
                    .expect("tick must not fail for healthy recipients");
            }
            for &key in &healthy {
                assert_eq!(
                    armed_timers_of(&journal, key),
                    0,
                    "api={via_api}: healthy timer fired"
                );
            }
            assert_eq!(
                armed_timers_of(&journal, impaired),
                1,
                "api={via_api}: the impaired recipient's timer is held, not fired"
            );
            // The hold is per-tick: it never leaks into a later command.
            assert!(journal.offheap_read_failures() >= 1);
            drop(journal);
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }
    }

    /// #1470 still holds under Raft apply: a replica-local read failure must
    /// not change the fired set, so the impaired tick fails closed.
    #[test]
    fn replicated_tick_fails_closed_on_impaired_resident_recipient() {
        let (mut journal, path, _impaired, healthy) = impaired_recipient_fixture("iso-raft", false);
        journal.set_replicated_apply(true);
        assert!(matches!(
            journal
                .apply_command(Command::TriggerTimers { now: u64::MAX / 2 })
                .err(),
            Some(EngineError::InstanceUnavailable { .. })
        ));
        for &key in &healthy {
            assert_eq!(armed_timers_of(&journal, key), 1, "nothing fired");
        }
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// #2104: the stranded-completion replay of a completed leaf whose
    /// release was lost walks every ancestor under each residency mix of
    /// (mid, top), and every mix journals the all-resident replica's events.
    #[test]
    fn stranded_recovery_walks_every_ancestor_under_each_residency_mix() {
        let mut engine = Engine::new();
        let mut log = Vec::new();
        for def in three_level_chain() {
            log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
        }
        log.extend(
            engine
                .apply_command(Command::create_instance("tp"))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state()
            .jobs
            .values()
            .find(|j| j.job_type == "work")
            .unwrap()
            .clone();
        let leaf = job.instance_key;
        let mid = engine.state().instances[&leaf]
            .parent_process_instance_key
            .unwrap();
        let top = engine.state().instances[&mid]
            .parent_process_instance_key
            .unwrap();
        let tail = engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
        let cut = tail
            .iter()
            .position(|e| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == leaf))
            .unwrap();
        log.extend(tail.into_iter().take(cut + 1));
        // A pre-#2118 journal: no retained release record, so the completed
        // leaf's shell is the release's only evidence (the pin under test).
        log.retain(|e| !matches!(e, Event::CallReleaseOutputsRetained { .. }));

        // #2145: the LEADER decides once, from its own all-resident state;
        // every replica below applies that one logged entry.
        let command = Journal::in_memory_from_events(0, log.clone())
            .engine
            .stranded_completion_command()
            .expect("the leader sees the lost release");
        let mut reference: Option<(Vec<Event>, Vec<u8>)> = None;
        // Bit 0/1: `mid`/`top` cold-spilled by a pre-pin binary. Bit 2: the
        // completed `leaf` evicted by a pre-pin binary (the release evidence
        // is gone on that replica), so its own scan would find nothing.
        for mask in 0u8..8 {
            let cold = [false, mask & 1 != 0, mask & 2 != 0];
            let leaf_evicted = mask & 4 != 0;
            let mut journal = Journal::in_memory_from_events(0, log.clone());
            if leaf_evicted {
                assert!(journal.engine.evict_instance_unpinned(leaf));
                assert!(journal.engine.stranded_completion_command().is_none());
            }
            let store =
                Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
            journal.set_cold_spill(store, 1, 0);
            force_mixed_residency(&mut journal, &[leaf, mid, top], &cold);
            // #2145 review: the post-adoption completed sweep runs before the
            // recovery scan rehydrates a cold parent; it must keep the leaf.
            journal.evict_completed();
            assert_eq!(
                journal.instance(leaf).is_some(),
                !leaf_evicted,
                "mix {cold:?}: leaf evicted"
            );
            let events = journal.apply_synced(command.clone()).unwrap().to_vec();
            assert!(!events.is_empty(), "mix {cold:?}: the release is replayed");
            assert_eq!(
                journal.activate_jobs("after-job", "w", 1, 60_000, 0).len(),
                1,
                "mix {cold:?}: the release must reach the top"
            );
            // Byte-identical durable state once every layout is settled the
            // same way (cold paged back, completed history evicted).
            assert_eq!(journal.rehydrate_all_cold().1, 0, "mix {cold:?}");
            journal.evict_completed();
            let state = serde_json::to_vec(&journal.engine.snapshot()).unwrap();
            match &reference {
                None => reference = Some((events, state)),
                Some((r_events, r_state)) => {
                    assert_eq!(&events, r_events, "mix {mask:#b} events diverge");
                    assert!(&state == r_state, "mix {mask:#b} state diverges");
                }
            }
        }
    }

    /// #2104 review: when the stranded-completion replay advances a parent to a
    /// terminate end event, a COLD sibling call-activity child must be paged in
    /// and terminated with the rest of the tree — otherwise it keeps running
    /// under an ended parent, and a replica holding it resident would journal
    /// different (termination) events for the same command.
    #[test]
    fn stranded_recovery_terminates_a_cold_sibling_child() {
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .service_task("work", "work")
            .end_event("ic_end")
            .connect("s", "work")
            .connect("work", "ic_end")
            .build()
            .unwrap();
        let sibling = ProcessBuilder::new("sib")
            .start_event("s")
            .service_task("wait", "sib-work")
            .end_event("sib_end")
            .connect("s", "wait")
            .connect("wait", "sib_end")
            .build()
            .unwrap();
        let parent = ProcessBuilder::new("feature")
            .start_event("start")
            .parallel_gateway("fork")
            .call_activity_with_propagation("implement", "ic", true, false)
            .call_activity("other", "sib")
            .terminate_end_event("tend")
            .end_event("oend")
            .connect("start", "fork")
            .connect("fork", "implement")
            .connect("fork", "other")
            .connect("implement", "tend")
            .connect("other", "oend")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        for def in [child, sibling, parent] {
            log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
        }
        log.extend(
            engine
                .apply_command(Command::create_instance("feature"))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state()
            .jobs
            .values()
            .find(|j| j.job_type == "work")
            .unwrap()
            .key;
        let ic_key = engine.state().jobs[&job].instance_key;
        let tail = engine.apply_command(Command::complete_job(job)).unwrap();
        let cut = tail
            .iter()
            .position(|e| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == ic_key))
            .unwrap();
        log.extend(tail.into_iter().take(cut + 1));

        let mut journal = Journal::in_memory_from_events(0, log);
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_cold_spill(store, 1, 0);
        assert!(
            journal.force_cold_spill_all() > 0,
            "precondition: something spilled"
        );
        let (_, commit) = journal
            .recover_stranded_completions(1_000)
            .expect("the scan replays the lost release");
        commit.blocking_wait();
        assert!(
            journal
                .activate_jobs("sib-work", "w", 1, 60_000, 0)
                .is_empty(),
            "the cold sibling must be terminated with its ended parent"
        );
    }

    /// #4165: a replica's by-key read must see an instance it cold-spilled.
    /// `instance_any` finds it without rehydrating, answers `None` for an
    /// unknown key, and fails closed on an unreadable cold row.
    #[test]
    fn instance_any_reads_cold_instances_without_rehydrating() {
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .service_task("work", "work")
            .end_event("e")
            .connect("s", "work")
            .connect("work", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
        log.extend(engine.apply_command(Command::create_instance("p")).unwrap());
        let key = *engine.state().instances.keys().next().unwrap();

        let mut journal = Journal::in_memory_from_events(0, log);
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_cold_spill(Arc::clone(&store), 1, 0);
        assert!(journal.instance_any(key).unwrap().is_some(), "resident hit");
        assert!(journal.force_cold_spill_all() > 0, "precondition: spilled");
        assert!(journal.instance(key).is_none(), "precondition: cold");

        let cold = journal
            .instance_any(key)
            .unwrap()
            .expect("cold instance found");
        assert_eq!(cold.key, key);
        assert!(
            journal.instance(key).is_none(),
            "the read did not rehydrate"
        );
        assert!(journal.instance_any(key + 999).unwrap().is_none());

        assert!(store.corrupt_cold_row(key));
        assert!(
            journal.instance_any(key).is_err(),
            "unreadable fails closed"
        );
    }

    /// #2145 (mixed-version rollout): stranded-completion evidence is
    /// retained (the child rests on its end event), a pre-pin binary evicts
    /// the tree to cold (`legacy_spill_unpinned`), and the cluster is then
    /// upgraded before the repair runs. The production sweep alone — no test
    /// paging — must find the cold child, release the parent with the child's
    /// output, and produce identical events and state on every replica.
    #[test]
    fn stranded_repair_after_legacy_cold_eviction_preserves_output_on_every_replica() {
        use std::collections::BTreeMap;

        use nanobpmn_engine_core::Value;
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .service_task("work", "work")
            .end_event("ic_end")
            .connect("s", "work")
            .connect("work", "ic_end")
            .build()
            .unwrap();
        let parent = ProcessBuilder::new("feature")
            .start_event("start")
            .call_activity_with_propagation("implement", "ic", true, true)
            .service_task("after", "after-job")
            .end_event("end")
            .connect("start", "implement")
            .connect("implement", "after")
            .connect("after", "end")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        for def in [child, parent] {
            log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
        }
        log.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "feature",
                    BTreeMap::from([("result".to_string(), Value::Str("legacy".into()))]),
                ))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state()
            .jobs
            .values()
            .find(|j| j.job_type == "work")
            .unwrap()
            .key;
        let ic = engine.state().jobs[&job].instance_key;
        let pk = engine.state().instances[&ic]
            .parent_process_instance_key
            .unwrap();
        let tail = engine
            .apply_command(Command::complete_job_with(
                job,
                BTreeMap::from([("result".to_string(), Value::Int(42))]),
            ))
            .unwrap();
        let cut = tail
            .iter()
            .position(|e| {
                matches!(e, Event::ElementActivated { instance_key, element_id, .. }
                if *instance_key == ic && element_id == "ic_end")
            })
            .unwrap();
        log.extend(tail.into_iter().take(cut + 1));

        let spills: [&[Key]; 4] = [&[], &[ic], &[pk], &[ic, pk]];
        let mut reference: Option<(Vec<Event>, String)> = None;
        for spilled in spills {
            let mut journal = Journal::in_memory_from_events(0, log.clone());
            let store =
                Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
            journal.set_cold_spill(store, 1, 0);
            for &k in spilled {
                assert!(journal.legacy_spill_unpinned(k), "legacy spill {k}");
                assert!(journal.instance(k).is_none(), "{k} still resident");
            }
            let (events, commit) = journal
                .recover_stranded_completions(1_000)
                .unwrap_or_else(|| panic!("{spilled:?}: the sweep missed the cold evidence"));
            commit.blocking_wait();
            let jobs = journal.activate_jobs("after-job", "w", 1, 60_000, 0);
            assert_eq!(jobs.len(), 1, "{spilled:?}: parent not released");
            assert_eq!(jobs[0].instance_key, pk);
            let result = journal
                .instance(pk)
                .and_then(|i| i.variables.get("result").cloned());
            assert_eq!(result, Some(Value::Int(42)), "{spilled:?}: output dropped");
            let state = format!("{:?}", journal.instance(pk).map(|i| &i.variables));
            let run = (events.as_ref().clone(), state);
            match &reference {
                None => reference = Some(run),
                Some(r) => assert_eq!(&run, r, "{spilled:?}: replica diverged"),
            }
        }
    }

    /// #2118 review: a legacy `instance_keys` repair names a completed child
    /// that one replica evicted (its release resolved through the retained
    /// record) while the parent's root variables are spilled. Command
    /// preparation must restore the retained parent's variables, or the
    /// release merges output into the empty spill placeholder and the
    /// replicas diverge.
    #[test]
    fn legacy_repair_of_an_evicted_child_restores_spilled_parent_variables() {
        use std::collections::BTreeMap;

        use nanobpmn_engine_core::Value;
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .service_task("work", "work")
            .end_event("ic_end")
            .connect("s", "work")
            .connect("work", "ic_end")
            .build()
            .unwrap();
        // A parallel side branch parks a job on the parent, which makes its
        // variables spillable while the call activity is still waiting.
        let parent = ProcessBuilder::new("feature")
            .start_event("start")
            .parallel_gateway("fork")
            .call_activity_with_propagation("implement", "ic", true, true)
            .service_task("after", "after-job")
            .end_event("end")
            .service_task("side", "side-job")
            .end_event("side_end")
            .connect("start", "fork")
            .connect("fork", "implement")
            .connect("implement", "after")
            .connect("after", "end")
            .connect("fork", "side")
            .connect("side", "side_end")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        for def in [child, parent] {
            log.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
        }
        log.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "feature",
                    BTreeMap::from([
                        ("result".to_string(), Value::Str("legacy".into())),
                        ("keep".to_string(), Value::Str("parent-only".into())),
                    ]),
                ))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state()
            .jobs
            .values()
            .find(|j| j.job_type == "work")
            .unwrap()
            .key;
        let ic = engine.state().jobs[&job].instance_key;
        let pk = engine.state().instances[&ic]
            .parent_process_instance_key
            .unwrap();
        let tail = engine
            .apply_command(Command::complete_job_with(
                job,
                BTreeMap::from([("result".to_string(), Value::Int(42))]),
            ))
            .unwrap();
        let cut = tail
            .iter()
            .position(|e| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == ic))
            .unwrap();
        log.extend(tail.into_iter().take(cut + 1));

        let mut reference: Option<String> = None;
        for (evict, spill) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut journal = Journal::in_memory_from_events(0, log.clone());
            let store =
                Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
            journal.set_spill(store, 0);
            if evict {
                assert_eq!(journal.evict_instances(&[ic]), 1, "child evicted");
            }
            if spill {
                journal.force_spill_scan();
                assert!(journal.engine.is_variables_spilled(pk), "parent spilled");
            }
            journal
                .apply_command(Command::RecoverStrandedCompletions {
                    instance_keys: vec![ic],
                    call_releases: Vec::new(),
                })
                .expect("legacy repair applies")
                .1
                .blocking_wait();
            let jobs = journal.activate_jobs("after-job", "w", 1, 60_000, 0);
            assert_eq!(jobs.len(), 1, "evict={evict} spill={spill}: not released");
            let vars = journal.instance(pk).map(|i| i.variables.clone()).unwrap();
            assert_eq!(vars.get("result"), Some(&Value::Int(42)));
            assert_eq!(vars.get("keep"), Some(&Value::Str("parent-only".into())));
            let state = format!("{vars:?}");
            match &reference {
                None => reference = Some(state),
                Some(r) => assert_eq!(&state, r, "evict={evict} spill={spill}: diverged"),
            }
        }
    }

    /// #2145 review: a legacy cold-spilled *root* resting on a plain end
    /// event holds the same stranded evidence `stranded_completion::decide`
    /// repairs while resident, but has no parent, descendants or pending work
    /// to page it in. The sweep alone must find it and complete it.
    #[test]
    fn stranded_repair_completes_a_legacy_cold_spilled_root() {
        let root = ProcessBuilder::new("root")
            .start_event("s")
            .service_task("work", "work")
            .end_event("root_end")
            .connect("s", "work")
            .connect("work", "root_end")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        log.extend(engine.apply_command(Command::DeployProcess(root)).unwrap());
        log.extend(
            engine
                .apply_command(Command::create_instance("root"))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine.state().jobs.values().next().unwrap().key;
        let rk = engine.state().jobs[&job].instance_key;
        let tail = engine.apply_command(Command::complete_job(job)).unwrap();
        let cut = tail
            .iter()
            .position(|e| {
                matches!(e, Event::ElementActivated { instance_key, element_id, .. }
                if *instance_key == rk && element_id == "root_end")
            })
            .unwrap();
        log.extend(tail.into_iter().take(cut + 1));

        let mut journal = Journal::in_memory_from_events(0, log);
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_cold_spill(store, 1, 0);
        assert!(journal.legacy_spill_unpinned(rk), "legacy spill root");
        assert!(journal.instance(rk).is_none(), "root still resident");
        let (events, commit) = journal
            .recover_stranded_completions(1_000)
            .expect("the sweep missed the cold-spilled root");
        commit.blocking_wait();
        assert!(events.iter().any(
            |e| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == rk)
        ));
    }

    #[test]
    fn cold_spilled_instance_rehydrates_on_job_activation_and_completes() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);

        // the instance is parked on the "demo-work" job: dormant and spillable
        assert!(journal.instance(key).is_some());
        assert_eq!(journal.force_cold_spill_all(), 1);
        assert_eq!(journal.cold_count(), 1);
        // its whole control state is now off-heap
        assert!(journal.instance(key).is_none());

        // a worker poll rehydrates it from the cold store and hands back the job
        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].instance_key, key);
        assert_eq!(journal.cold_count(), 0);
        assert!(journal.instance(key).is_some());

        // completing the rehydrated job drives the instance to completion
        let events = journal
            .apply_synced(Command::complete_job(jobs[0].key))
            .unwrap();
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == key)));
    }

    /// #1954 review, #3209: `DeleteResource`'s live-instance gate is
    /// residency independent. A replica holding the definition's only live
    /// instance cold-spilled must drain the deletion exactly as one holding
    /// it resident does, never delete it against replica-local spill state.
    #[test]
    fn resource_deletion_drains_a_cold_spilled_live_instance_like_a_resident_one() {
        let mut hot = cold_journal();
        let mut cold = cold_journal();
        let mut definition = 0;
        for journal in [&mut hot, &mut cold] {
            let key = deploy_and_create(journal);
            definition = journal.instance(key).unwrap().process_definition_key;
        }
        assert_eq!(cold.force_cold_spill_all(), 1);
        assert_eq!(cold.cold_count(), 1);

        let delete = || Command::DeleteResource {
            resource_key: definition,
            distributed: None,
            attempt: 0,
            delete_history: false,
            drain: true,
        };
        let hot_events = hot.apply_synced(delete()).unwrap();
        let cold_events = cold.apply_synced(delete()).unwrap();
        assert!(
            matches!(
                hot_events.as_slice(),
                [Event::ResourceDeletionDraining { .. }]
            ),
            "{hot_events:?}"
        );
        assert_eq!(cold_events, hot_events);
        // Hosted: no inline finalize, and the live-gated finalize pages the
        // cold witness in, so it finalizes nothing on either replica.
        let finalize = Command::FinalizeResourceDeletion {
            resource_key: definition,
        };
        assert!(hot.apply_synced(finalize.clone()).unwrap().is_empty());
        assert!(cold.apply_synced(finalize).unwrap().is_empty());
        assert!(cold.engine.state().process_by_key(definition).is_some());
    }

    /// #3209 review: `apply_command` / `apply_synced` bypass the shared
    /// apply body, so they too must never finalize a drained deletion
    /// inline: ending (here: cancelling) the last RESIDENT instance must not delete the
    /// definition while another live instance sits cold.
    #[test]
    fn apply_synced_never_finalizes_inline_with_a_cold_instance_left() {
        let mut journal = cold_journal();
        let cold_key = deploy_and_create(&mut journal);
        let definition = journal.instance(cold_key).unwrap().process_definition_key;
        assert_eq!(journal.force_cold_spill_all(), 1);
        let events = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let hot_key = events.iter().find_map(|e| e.instance_key()).unwrap();
        assert!(journal.instance(hot_key).is_some());
        let drained = journal
            .apply_synced(Command::DeleteResource {
                resource_key: definition,
                distributed: None,
                attempt: 0,
                delete_history: false,
                drain: true,
            })
            .unwrap();
        assert!(
            matches!(drained.as_slice(), [Event::ResourceDeletionDraining { .. }]),
            "{drained:?}"
        );
        let events = journal
            .apply_synced(Command::CancelInstance {
                instance_key: hot_key,
                terminate_suspended: false,
            })
            .unwrap();
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, Event::ResourceDeleted { .. })),
            "finalized inline with a cold instance still live: {events:?}"
        );
        assert!(journal.engine.state().process_by_key(definition).is_some());
    }

    /// #2447 review, #3209: every live-instance-gated command
    /// (`Command::live_instance_gate`) — the deciding deletion, a process
    /// copy and the finalize — decides over a cold-spilled live instance
    /// exactly as over a resident one, and fails closed on a missing cold
    /// row, so hot and cold replicas never journal different records.
    #[test]
    fn every_live_instance_gated_command_is_residency_independent() {
        let gated = |definition| {
            [
                Command::DeleteResource {
                    resource_key: definition,
                    distributed: None,
                    attempt: 0,
                    delete_history: false,
                    drain: true,
                },
                Command::DeleteResource {
                    resource_key: definition,
                    distributed: Some(nanobpmn_engine_core::DeletedResourceKind::Process),
                    attempt: 0,
                    delete_history: false,
                    drain: true,
                },
                Command::FinalizeResourceDeletion {
                    resource_key: definition,
                },
            ]
        };
        for index in 0..3 {
            let mut hot = cold_journal();
            let mut cold = cold_journal();
            let mut lost = cold_journal();
            let mut definition = 0;
            let mut lost_key = 0;
            for journal in [&mut hot, &mut cold, &mut lost] {
                let key = deploy_and_create(journal);
                definition = journal.instance(key).unwrap().process_definition_key;
                lost_key = key;
                // The finalize reads the live count only while draining:
                // decide the deletion while the instance is still resident.
                if index == 2 {
                    journal
                        .apply_synced(Command::DeleteResource {
                            resource_key: definition,
                            distributed: None,
                            attempt: 0,
                            delete_history: false,
                            drain: true,
                        })
                        .unwrap();
                }
            }
            assert_eq!(cold.force_cold_spill_all(), 1);
            assert_eq!(lost.force_cold_spill_all(), 1);
            lost.cold
                .as_ref()
                .expect("cold spill configured")
                .store
                .forget(&[lost_key])
                .unwrap();
            let command = gated(definition)[index].clone();
            let hot_events = hot.apply_synced(command.clone()).unwrap();
            let cold_events = cold.apply_synced(command.clone()).unwrap();
            assert!(
                !hot_events
                    .iter()
                    .any(|e| matches!(e, Event::ResourceDeleted { .. })),
                "{command:?}: {hot_events:?}"
            );
            assert_eq!(cold_events, hot_events, "{command:?}");
            let lost_err = lost.apply_synced(command.clone()).unwrap_err();
            assert!(
                matches!(lost_err, EngineError::InstanceUnavailable { instance_key } if instance_key == lost_key),
                "{command:?}: {lost_err:?}"
            );
        }
    }

    /// #2447 review: a delayed fence copy of an attempt already released is
    /// a no-op whatever is live, so it must not page in a cold witness: an
    /// unreadable witness row would reject the committed no-op (and halt a
    /// replica under Raft apply). It applies cleanly with no events.
    #[test]
    fn stale_fence_never_reads_an_unreadable_cold_witness() {
        let mut lost = cold_journal();
        let key = deploy_and_create(&mut lost);
        let definition = lost.instance(key).unwrap().process_definition_key;
        lost.apply_synced(Command::FenceResourceDeletion {
            resource_key: definition,
            release: true,
            attempt: 1,
            drain: true,
        })
        .unwrap();
        assert_eq!(lost.force_cold_spill_all(), 1);
        lost.cold
            .as_ref()
            .expect("cold spill configured")
            .store
            .forget(&[key])
            .unwrap();
        let events = lost
            .apply_synced(Command::FenceResourceDeletion {
                resource_key: definition,
                release: false,
                attempt: 1,
                drain: true,
            })
            .unwrap();
        assert!(events.is_empty(), "{events:?}");
    }

    /// #2447 review: a delayed deciding `DeleteResource` of an aborted
    /// attempt is rejected before the live count is read, so an instance
    /// created after the abort whose cold row is unreadable must not turn
    /// the deterministic rejection into `InstanceUnavailable`.
    #[test]
    fn aborted_decision_never_reads_an_unreadable_cold_witness() {
        let mut lost = cold_journal();
        let first = deploy_and_create(&mut lost);
        let definition = lost.instance(first).unwrap().process_definition_key;
        lost.apply_synced(Command::FenceResourceDeletion {
            resource_key: definition,
            release: true,
            attempt: 1,
            drain: true,
        })
        .unwrap();
        assert!(lost.force_cold_spill_all() >= 1);
        lost.cold
            .as_ref()
            .expect("cold spill configured")
            .store
            .forget(&[first])
            .unwrap();
        let err = lost
            .apply_synced(Command::DeleteResource {
                resource_key: definition,
                distributed: None,
                attempt: 1,
                delete_history: false,
                drain: true,
            })
            .unwrap_err();
        assert!(
            format!("{err:?}").contains("ResourceDeletionInProgress"),
            "{err:?}"
        );
    }

    /// #2447 review: a `BeginResourceDeletion` of an unknown (never deployed,
    /// not tombstoned) key is rejected with `ResourceNotFound` before the live
    /// count is read, so it must page in no cold witness: for key 0 the cold
    /// index can select a legacy unpinned instance, and an unreadable row
    /// would turn the rejection into `InstanceUnavailable`.
    #[test]
    fn unknown_resource_begin_never_reads_an_unreadable_cold_witness() {
        let mut lost = cold_journal();
        let key = deploy_and_create(&mut lost);
        assert_eq!(lost.force_cold_spill_all(), 1);
        lost.cold
            .as_ref()
            .expect("cold spill configured")
            .store
            .forget(&[key])
            .unwrap();
        for resource_key in [0, 0x7fff_ffff_ffff] {
            let command = Command::BeginResourceDeletion {
                resource_key,
                drain: true,
            };
            assert_eq!(lost.engine.consulted_live_instance_gate(&command), None);
            let err = lost.apply_synced(command).unwrap_err();
            assert!(
                matches!(err, EngineError::ResourceNotFound { .. }),
                "{resource_key}: {err:?}"
            );
        }
    }

    /// #1954 review: a `DeleteResource` witnessed by a live (cold) child must
    /// not request ancestor-chain preparation — the deletion takes no
    /// completion cascade, so an unreadable ancestor must not turn the
    /// deterministic `ResourceHasLiveInstances` rejection into a
    /// replica-local `InstanceUnavailable`.
    #[test]
    fn resource_deletion_snapshot_takes_no_completion_cascade() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        let definition = journal.instance(key).unwrap().process_definition_key;
        let snapshot = journal.engine.snapshot_instance(key).unwrap();
        assert!(!snapshot_can_cascade(
            &Command::DeleteResource {
                resource_key: definition,
                distributed: None,
                attempt: 0,
                delete_history: false,
                drain: true,
            },
            &snapshot
        ));
    }

    /// #1954 (review): a cold live instance whose spill row is MISSING is still
    /// a live instance of the definition until its loss is replicated. The
    /// deletion must fail closed (retryable `InstanceUnavailable`) rather than
    /// treat the lost row as "no live instance" — a replica holding the same
    /// instance resident rejects it, so accepting would diverge replicas.
    #[test]
    fn resource_deletion_fails_closed_on_a_missing_cold_row() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        let definition = journal.instance(key).unwrap().process_definition_key;
        assert_eq!(journal.force_cold_spill_all(), 1);
        journal
            .cold
            .as_ref()
            .expect("cold spill configured")
            .store
            .forget(&[key])
            .unwrap();

        let err = journal
            .apply_synced(Command::DeleteResource {
                resource_key: definition,
                distributed: None,
                attempt: 0,
                delete_history: false,
                drain: true,
            })
            .unwrap_err();
        assert!(
            matches!(err, EngineError::InstanceUnavailable { instance_key } if instance_key == key),
            "{err:?}"
        );
    }

    /// #2380: under replicated apply a job-selection poll that discovers a
    /// MISSING cold row drops its routing entry while the loss is only parked
    /// for a leader-proposed quarantine. Until that replicated resolution
    /// applies, the instance is still live on a replica holding it resident,
    /// so a deletion of its definition must keep failing closed here rather
    /// than find no witness and succeed.
    #[test]
    fn resource_deletion_fails_closed_while_a_polled_cold_loss_awaits_replication() {
        let mut journal = cold_journal();
        journal.set_replicated_apply(true);
        let key = deploy_and_create(&mut journal);
        let definition = journal.instance(key).unwrap().process_definition_key;
        assert_eq!(journal.force_cold_spill_all(), 1);
        journal
            .cold
            .as_ref()
            .expect("cold spill configured")
            .store
            .forget(&[key])
            .unwrap();

        // Job selection discovers the missing row first.
        let _ = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
        assert_eq!(journal.orphan_backlog(), vec![key], "quarantine pending");
        assert_eq!(journal.cold_count(), 0, "routing entry dropped");

        let delete = || Command::DeleteResource {
            resource_key: definition,
            distributed: None,
            attempt: 0,
            delete_history: false,
            drain: true,
        };
        let err = journal.apply_synced(delete()).unwrap_err();
        assert!(
            matches!(err, EngineError::InstanceUnavailable { instance_key } if instance_key == key),
            "{err:?}"
        );

        // Once the replicated resolution settles the report, the gate lifts.
        journal.orphan_proposal_settled(key);
        assert!(
            !matches!(
                journal.apply_synced(delete()),
                Err(EngineError::InstanceUnavailable { .. })
            ),
            "a settled loss no longer blocks the deletion"
        );
    }

    /// #2380 (review), #3209 — a DISTRIBUTED process deletion copy decides
    /// drain-or-delete on the live count, so a pending cold loss fails it
    /// closed exactly like the deciding deletion (a resident replica would
    /// drain, never delete); a copy of a non-process resource reads no live
    /// count and is never gated.
    #[test]
    fn distributed_resource_deletion_is_gated_by_a_pending_cold_loss_only_for_a_process() {
        let mut journal = cold_journal();
        journal.set_replicated_apply(true);
        let key = deploy_and_create(&mut journal);
        let definition = journal.instance(key).unwrap().process_definition_key;
        assert_eq!(journal.force_cold_spill_all(), 1);
        journal
            .cold
            .as_ref()
            .expect("cold spill configured")
            .store
            .forget(&[key])
            .unwrap();
        let _ = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
        assert_eq!(journal.orphan_backlog(), vec![key], "quarantine pending");

        let result = journal.apply_synced(Command::DeleteResource {
            resource_key: definition,
            distributed: Some(nanobpmn_engine_core::DeletedResourceKind::Process),
            attempt: 0,
            delete_history: false,
            drain: true,
        });
        assert!(
            matches!(result, Err(EngineError::InstanceUnavailable { instance_key }) if instance_key == key),
            "{result:?}"
        );
        let result = journal.apply_synced(Command::DeleteResource {
            resource_key: definition,
            distributed: Some(nanobpmn_engine_core::DeletedResourceKind::Form),
            attempt: 0,
            delete_history: false,
            drain: true,
        });
        assert!(
            !matches!(result, Err(EngineError::InstanceUnavailable { .. })),
            "{result:?}"
        );
    }

    /// #4663 — a poll serves the highest priority first even when the jobs were
    /// moved out of memory: a cold high-priority job of a newer instance beats
    /// an older cold one and a resident one.
    #[test]
    fn cold_jobs_are_activated_in_priority_order() {
        let mut journal = cold_journal();
        let instances: Vec<Key> = (0..4).map(|_| deploy_and_create(&mut journal)).collect();
        let priorities = [0, 70, -3, 90];
        for (instance, priority) in instances.iter().zip(priorities) {
            let job_key = *journal.engine().state().jobs_by_instance[instance]
                .iter()
                .next()
                .unwrap();
            let _ = journal
                .apply_synced(Command::UpdateJob {
                    job_key,
                    retries: None,
                    timeout: None,
                    priority: Some(priority),
                    lease_token: None,
                })
                .unwrap();
        }
        assert_eq!(journal.force_cold_spill_all(), 4);
        // A resident job of a middling priority joins the cold ones.
        let resident = deploy_and_create(&mut journal);

        let mut served = Vec::new();
        for _ in 0..5 {
            let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000_000, 0);
            assert_eq!(jobs.len(), 1);
            served.push((jobs[0].instance_key, jobs[0].priority));
            journal.force_cold_spill_all();
        }
        assert_eq!(served[0], (instances[3], 90));
        assert_eq!(served[1], (instances[1], 70));
        assert_eq!(served[2], (instances[0], 0));
        assert_eq!(served[3], (resident, 0));
        assert_eq!(served[4], (instances[2], -3));
    }

    /// Creates an instance of two parallel `demo-work` jobs, returning its key and
    /// its job keys, oldest first.
    fn create_two_job_instance(journal: &mut Journal) -> (Key, Vec<Key>) {
        let model = ProcessBuilder::new("two-jobs")
            .start_event("s")
            .parallel_gateway("fork")
            .service_task("a", "demo-work")
            .service_task("b", "demo-work")
            .end_event("ea")
            .end_event("eb")
            .connect("s", "fork")
            .connect("fork", "a")
            .connect("fork", "b")
            .connect("a", "ea")
            .connect("b", "eb")
            .build()
            .unwrap();
        let _ = journal.apply_synced(Command::DeployProcess(model)).unwrap();
        let events = journal
            .apply_synced(Command::create_instance("two-jobs"))
            .unwrap();
        let instance = events.iter().find_map(|e| e.instance_key()).unwrap();
        let jobs = journal.engine().state().jobs_by_instance[&instance]
            .iter()
            .copied()
            .collect();
        (instance, jobs)
    }

    fn only_job_of(journal: &Journal, instance: Key) -> Key {
        *journal.engine().state().jobs_by_instance[&instance]
            .iter()
            .next()
            .unwrap()
    }

    fn set_priority(journal: &mut Journal, job_key: Key, priority: i32) {
        let _ = journal
            .apply_synced(Command::UpdateJob {
                job_key,
                retries: None,
                timeout: None,
                priority: Some(priority),
                lease_token: None,
            })
            .unwrap();
    }

    /// Fails `job_key` back with a backoff until `now + 60_000`.
    fn defer_job(journal: &mut Journal, job_key: Key, now: u64) {
        let _ = journal
            .apply_command_at(
                Command::activate_jobs_by_key(
                    vec![job_key],
                    "w",
                    1_000,
                    now,
                    nanobpmn_engine_core::JobActivationOptions::default(),
                ),
                now,
            )
            .unwrap();
        let _ = journal
            .apply_command_at(
                Command::fail_job_with_backoff(job_key, 2, "flaky", 60_000),
                now,
            )
            .unwrap();
    }

    /// #4663 (review) — a deferred high-priority job must not lend its place to
    /// a ready low-priority one of the same cold instance: the poll serves the
    /// best READY job across every cold instance.
    #[test]
    fn a_deferred_cold_job_does_not_lend_its_priority_to_a_ready_one() {
        let mut journal = cold_journal();
        let (_, mixed) = create_two_job_instance(&mut journal);
        set_priority(&mut journal, mixed[0], 100);
        set_priority(&mut journal, mixed[1], 0);
        defer_job(&mut journal, mixed[0], 1_000);
        let ready = deploy_and_create(&mut journal);
        let ready_job = only_job_of(&journal, ready);
        set_priority(&mut journal, ready_job, 90);
        assert_eq!(journal.force_cold_spill_all(), 2);

        let served: Vec<Key> = (0..2)
            .flat_map(|_| {
                let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000_000, 2_000);
                journal.force_cold_spill_all();
                jobs.into_iter().map(|j| j.key)
            })
            .collect();
        assert_eq!(served, [ready_job, mixed[1]]);
    }

    /// #4663 (review) — equal priorities are served by job key, also between
    /// cold instances: an older instance whose job is the newer one waits.
    #[test]
    fn equal_priority_cold_jobs_are_activated_by_job_key() {
        let mut journal = cold_journal();
        let model = ProcessBuilder::new("two-steps")
            .start_event("s")
            .service_task("a", "first-work")
            .service_task("b", "demo-work")
            .end_event("e")
            .connect("s", "a")
            .connect("a", "b")
            .connect("b", "e")
            .build()
            .unwrap();
        let _ = journal.apply_synced(Command::DeployProcess(model)).unwrap();
        let events = journal
            .apply_synced(Command::create_instance("two-steps"))
            .unwrap();
        let older = events.iter().find_map(|e| e.instance_key()).unwrap();
        let newer = deploy_and_create(&mut journal);
        let newer_job = only_job_of(&journal, newer);
        // The older instance reaches its `demo-work` task last.
        let first = journal.activate_jobs("first-work", "w", 1, 1_000, 0);
        let _ = journal
            .apply_synced(Command::complete_job(first[0].key))
            .unwrap();
        let state = journal.engine().state();
        let older_job = state.jobs_by_instance[&older]
            .iter()
            .copied()
            .find(|k| state.jobs[k].job_type == "demo-work")
            .unwrap();
        assert!(older < newer && newer_job < older_job);
        assert_eq!(journal.force_cold_spill_all(), 2);

        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000_000, 0);
        assert_eq!(jobs[0].key, newer_job);
    }

    /// #4663 (review) — a cold row is read only when one of its jobs could be
    /// served: a better resident job leaves the backlog on disk.
    #[test]
    fn a_poll_leaves_cold_jobs_that_cannot_win_on_disk() {
        let mut journal = cold_journal();
        for _ in 0..3 {
            deploy_and_create(&mut journal);
        }
        assert_eq!(journal.force_cold_spill_all(), 3);
        let resident = deploy_and_create(&mut journal);
        let job = only_job_of(&journal, resident);
        set_priority(&mut journal, job, 10);
        let cold = journal.cold_count();
        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000_000, 0);
        assert_eq!(jobs[0].key, job);
        assert_eq!(journal.cold_count(), cold);
    }

    /// #933 (review) — cold candidate selection must not let a deferred
    /// (`retryBackOff`) job consume the rehydration limit ahead of an instance
    /// with ready work. With `max_jobs = 1`, restoring a deferred-only cold
    /// instance must not starve a later cold instance whose job is ready.
    #[test]
    fn deferred_cold_job_does_not_consume_the_rehydration_limit() {
        let mut journal = cold_journal();
        // Two parked instances, each holding one `demo-work` job.
        let deferred_inst = deploy_and_create(&mut journal);
        let ready_inst = deploy_and_create(&mut journal);
        assert_eq!(journal.force_cold_spill_all(), 2);
        assert_eq!(journal.cold_count(), 2);

        // Fail the OLDER instance's job back with a backoff, then re-spill it,
        // so its only job is deferred (not eligible at the poll's `now`).
        let deferred_job = {
            let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
            assert_eq!(
                jobs.len(),
                1,
                "the older (deferred) instance rehydrates first"
            );
            jobs[0].key
        };
        let (events, _) = journal
            .apply_command_at(
                Command::fail_job_with_backoff(deferred_job, 2, "flaky", 60_000),
                1_000,
            )
            .unwrap();
        assert!(events.iter().any(|e| matches!(
            e,
            Event::JobFailed {
                retry_backoff_until: Some(_),
                ..
            }
        )));
        // Re-spill the deferred instance so both are cold again, the deferred
        // one carrying a future backoff deadline.
        journal.force_cold_spill_all();
        assert_eq!(journal.cold_count(), 2);

        // A `max_jobs = 1` poll at t=2_000 (backoff until 61_000 not yet
        // elapsed) must reach the READY instance, not be exhausted restoring the
        // deferred one.
        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 2_000);
        assert_eq!(jobs.len(), 1, "the ready cold job is served");
        assert_eq!(jobs[0].instance_key, ready_inst);
        assert_ne!(jobs[0].instance_key, deferred_inst);
    }

    /// #933 (review) — deferred-only cold instances beyond the per-pass read
    /// budget (`max_jobs + ACTIVATION_EXTRA_READS`) must not hide a ready cold
    /// instance: selection keeps paging in bounded passes before giving up.
    #[test]
    fn deferred_cold_backlog_beyond_the_read_budget_does_not_hide_ready_work() {
        let mut journal = cold_journal();
        let deferred_count = ACTIVATION_EXTRA_READS + 4;
        for _ in 0..deferred_count {
            deploy_and_create(&mut journal);
        }
        let jobs = journal.activate_jobs("demo-work", "w", deferred_count, 1_000, 0);
        assert_eq!(jobs.len(), deferred_count);
        for job in &jobs {
            let _ = journal
                .apply_command_at(
                    Command::fail_job_with_backoff(job.key, 2, "flaky", 60_000),
                    1_000,
                )
                .unwrap();
        }
        let ready_inst = deploy_and_create(&mut journal);
        journal.force_cold_spill_all();
        assert_eq!(journal.cold_count(), deferred_count + 1);

        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 2_000);
        assert_eq!(
            jobs.len(),
            1,
            "the ready cold job beyond the budget is served"
        );
        assert_eq!(jobs[0].instance_key, ready_inst);
    }

    /// #933 (review) — a deferred-only cold backlog must not be restored by an
    /// empty poll: the index knows the jobs are not due, so none is read.
    #[test]
    fn deferred_only_cold_backlog_is_not_restored_by_an_empty_poll() {
        let mut journal = cold_journal();
        for _ in 0..3 {
            let instance = deploy_and_create(&mut journal);
            let job = only_job_of(&journal, instance);
            defer_job(&mut journal, job, 1_000);
        }
        assert_eq!(journal.force_cold_spill_all(), 3);
        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 2_000);
        assert!(jobs.is_empty());
        assert_eq!(journal.cold_count(), 3);
    }

    // Copilot on #1418: modification/migration/cancel of a parent must page in
    // its cold-spilled call-activity children, or tearing down the call
    // activity misses the (non-resident) child, which later resumes orphaned.
    #[test]
    fn terminating_a_call_activity_rehydrates_and_terminates_its_cold_child() {
        let mut journal = cold_journal();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let parent = ProcessBuilder::new("caller")
            .start_event("s")
            .call_activity("call", "demo")
            .end_event("e")
            .connect("s", "call")
            .connect("call", "e")
            .build()
            .unwrap();
        let _ = journal
            .apply_synced(Command::DeployProcess(parent))
            .unwrap();
        let events = journal
            .apply_synced(Command::create_instance("caller"))
            .unwrap();
        let parent_key = events.iter().find_map(|e| e.instance_key()).unwrap();
        let child_key = journal
            .state()
            .instances
            .values()
            .find(|i| i.parent_process_instance_key == Some(parent_key))
            .map(|i| i.key)
            .expect("child instance");
        assert_eq!(
            journal.force_cold_spill_all(),
            2,
            "parent and child spilled"
        );

        let events = journal
            .apply_synced(Command::ModifyInstance {
                instance_key: parent_key,
                activate_instructions: vec![],
                terminate_instructions: vec![],
                terminate_element_ids: vec!["call".to_string()],
                move_instructions: vec![],
            })
            .unwrap();
        assert!(
            events.iter().any(|e| matches!(
                e,
                Event::ProcessInstanceTerminated { instance_key, .. } if *instance_key == child_key
            )),
            "cold child is terminated with its call activity"
        );
        assert_eq!(journal.cold_count(), 0, "no cold child left behind");
        // Nothing for a worker to resume.
        assert!(
            journal
                .activate_jobs("demo-work", "w", 1, 1_000, 0)
                .is_empty()
        );
    }

    // Copilot on #1418: the cold-descendant traversal must not re-scan the whole
    // resident instance set per visited descendant (O(N × D) on the partition
    // command path). The resident parent→children index is built once, so the
    // traversal performs zero resident scans — while still walking through
    // resident intermediates to reach a cold grandchild.
    #[test]
    fn cold_descendant_traversal_indexes_resident_children_once() {
        let mut journal = cold_journal();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        for (id, called) in [("top", "mid"), ("mid", "leaf"), ("leaf", "demo")] {
            let process = ProcessBuilder::new(id)
                .start_event("s")
                .call_activity("call", called)
                .end_event("e")
                .connect("s", "call")
                .connect("call", "e")
                .build()
                .unwrap();
            let _ = journal
                .apply_synced(Command::DeployProcess(process))
                .unwrap();
        }
        let events = journal
            .apply_synced(Command::create_instance("top"))
            .unwrap();
        let top_key = events.iter().find_map(|e| e.instance_key()).unwrap();
        let mid_key = journal
            .state()
            .instances
            .values()
            .find(|i| i.parent_process_instance_key == Some(top_key))
            .map(|i| i.key)
            .expect("mid instance");
        let leaf_key = journal
            .state()
            .instances
            .values()
            .find(|i| i.parent_process_instance_key == Some(mid_key))
            .map(|i| i.key)
            .expect("leaf instance");
        // Park the leaf on its demo-work job (activated but never completed), so
        // it stays active and spillable. Spill only it: the mid instance stays
        // resident, so the traversal must reach the cold leaf THROUGH a resident
        // intermediate.
        let leaf_jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
        assert_eq!(leaf_jobs.len(), 1, "leaf parked on its job");
        // The leaf is pinned by its live `demo` child since #2087; lift the
        // child out around the spill to build the shape under test.
        let demo_key = journal
            .state()
            .instances
            .values()
            .find(|i| i.parent_process_instance_key == Some(leaf_key))
            .map(|i| i.key)
            .expect("demo instance");
        let demo_snapshot = journal.engine.snapshot_instance(demo_key).unwrap();
        let leaf_snapshot = journal
            .engine
            .snapshot_instance(leaf_key)
            .expect("leaf is active and spillable");
        journal.engine.rehydrate_instance(demo_snapshot);
        let cold = journal.cold.as_mut().expect("cold spill configured");
        cold.store
            .put_cold(leaf_key, &leaf_snapshot)
            .expect("cold row written");
        cold.index.insert(&leaf_snapshot);
        assert!(journal.instance(leaf_key).is_none(), "leaf is cold");
        assert!(journal.instance(mid_key).is_some(), "mid stays resident");

        let _ = journal
            .apply_synced(Command::ModifyInstance {
                instance_key: top_key,
                activate_instructions: vec![],
                terminate_instructions: vec![],
                terminate_element_ids: vec!["call".to_string()],
                move_instructions: vec![],
            })
            .unwrap();

        assert_eq!(
            journal.resident_child_scans, 0,
            "descendant traversal uses the resident index built once, not a \
             per-descendant scan of every resident instance"
        );
        assert_eq!(
            journal.cold_count(),
            0,
            "the cold leaf was rehydrated through its resident parent"
        );
    }

    #[test]
    fn recover_lease_rehydrates_a_cold_spilled_job_and_keeps_its_worker() {
        // #963: a promoted follower may hold the digest's job only in its cold
        // index; recovery must page it in, not silently miss the lease/worker.
        let mut journal = cold_journal();
        deploy_and_create(&mut journal);
        let job_key = *journal.state().jobs.keys().next().expect("a job");
        assert_eq!(journal.force_cold_spill_all(), 1);
        assert!(!journal.state().jobs.contains_key(&job_key));
        assert!(journal.recover_lease(job_key, 10_000, Some("w-1"), None, 0));
        assert_eq!(journal.cold_count(), 0);
        assert_eq!(
            journal.activated_lease_workers(),
            vec![(job_key, "w-1".to_string())]
        );
    }

    #[test]
    fn recover_lease_does_not_rehydrate_an_expired_cold_lease() {
        // #963: an expired digest entry must be rejected without paging the
        // cold instance in (else every digest tick churns it through disk).
        let mut journal = cold_journal();
        deploy_and_create(&mut journal);
        let job_key = *journal.state().jobs.keys().next().expect("a job");
        assert_eq!(journal.force_cold_spill_all(), 1);
        assert!(!journal.recover_lease(job_key, 100, Some("w-1"), None, 100));
        assert_eq!(journal.cold_count(), 1);
        assert!(!journal.state().jobs.contains_key(&job_key));
    }

    #[test]
    fn durable_activation_rehydrates_cold_jobs() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        assert_eq!(journal.force_cold_spill_all(), 1);
        let (events, _) = journal
            .apply_command_at(
                Command::activate_jobs_with_options(
                    "demo-work",
                    "leased",
                    1,
                    1000,
                    0,
                    nanobpmn_engine_core::JobActivationOptions {
                        with_lease: true,
                        ..Default::default()
                    },
                ),
                0,
            )
            .unwrap();
        assert!(events.iter().any(|event| matches!(event,
            Event::JobActivated { instance_key, lease_token: Some(_), .. } if *instance_key == key)));
    }

    #[test]
    fn set_variables_on_an_element_scope_rehydrates_a_cold_instance() {
        use nanobpmn_engine_core::Value;

        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);

        // the active token scope at the service task — a valid SetVariables target
        // that is NOT the instance root key
        let scope_key = *journal
            .instance(key)
            .unwrap()
            .active
            .keys()
            .find(|k| **k != key)
            .expect("an element-instance scope");

        assert_eq!(journal.force_cold_spill_all(), 1);
        assert!(journal.instance(key).is_none());

        // SetVariables addresses the element scope: ensure_resident_for_command
        // must route it back to the cold instance and page it in (else the engine
        // would raise ScopeNotFound)
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("approved".to_string(), Value::Bool(true));
        let events = journal
            .apply_synced(Command::set_variables(scope_key, vars))
            .unwrap();
        assert_eq!(journal.cold_count(), 0);
        assert!(journal.instance(key).is_some());
        assert!(events.iter().any(
            |e| matches!(e, Event::VariablesUpdated { instance_key, .. } if *instance_key == key)
        ));
    }

    #[test]
    fn command_targeting_a_cold_instance_rehydrates_it_first() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);

        assert_eq!(journal.force_cold_spill_all(), 1);
        assert!(journal.instance(key).is_none());

        // CancelInstance targets a cold instance by key: ensure_resident_for_command
        // must page it back in before the engine applies the command
        let events = journal.apply_synced(Command::cancel_instance(key)).unwrap();
        assert_eq!(journal.cold_count(), 0);
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceTerminated { instance_key, .. } if *instance_key == key)));
    }

    #[test]
    fn collect_live_instance_keys_excludes_resident_terminal_instances() {
        // Regression for the post-bounce "stuck active instances" symptom: a leader
        // (or a node that reclaimed a partition) keeps a completed instance's shell
        // resident until its exporter drives eviction. The read-model orphan
        // reconciler compares its `Active` rows against this live set, so a
        // resident-but-terminal shell must NOT appear here — otherwise an orphaned
        // `Active` read row whose engine instance is already `Completed` would be
        // treated as still live and never retired, pinning the active-backlog gauge.
        let mut journal = Journal::in_memory();
        let completed_key = deploy_and_create(&mut journal);

        // Drive the instance to Completed WITHOUT evicting it (no exporter runs in
        // this unit): activate then complete its only job.
        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
        assert_eq!(jobs.len(), 1);
        let events = journal
            .apply_synced(Command::complete_job(jobs[0].key))
            .unwrap();
        assert!(events.iter().any(|e| matches!(
            e,
            Event::ProcessInstanceCompleted { instance_key } if *instance_key == completed_key
        )));
        // The completed instance is still resident (nothing evicted it)...
        assert!(matches!(
            journal.instance(completed_key).map(|i| i.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Completed)
        ));

        // ...but it is terminal, so it is NOT a live instance.
        let mut live = std::collections::BTreeSet::new();
        journal.collect_live_instance_keys(&mut live);
        assert!(
            !live.contains(&completed_key),
            "a resident-but-Completed instance must not count as live"
        );

        // Sanity: a genuinely Active instance IS collected, and the resident
        // Completed one stays excluded alongside it.
        let events = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let active_key = events.iter().find_map(|e| e.instance_key()).unwrap();
        let mut live2 = std::collections::BTreeSet::new();
        journal.collect_live_instance_keys(&mut live2);
        assert!(
            live2.contains(&active_key),
            "an Active instance must count as live"
        );
        assert!(
            !live2.contains(&completed_key),
            "the resident Completed instance stays excluded"
        );
    }

    /// #1338 (rework of the reverted #1467): a crash between writing a cold row
    /// and the instance's terminal eviction forget — or a row written by an
    /// engine predating self-contained snapshots, whose routing index was never
    /// persisted — leaves a row no live state references. Rows are deliberately
    /// not wiped at boot (#1331) and the in-RAM cold index is not rebuilt at
    /// boot, so nothing will ever `forget` it: an orphan. The post-recovery GC
    /// must reap it while preserving a row that still belongs to a live
    /// instance.
    #[test]
    fn post_recovery_gc_reaps_cold_rows_orphaned_by_a_crash_before_completion() {
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));

        // Two parked instances cold-spilled to the store.
        let mut journal = Journal::in_memory();
        journal.set_cold_spill(Arc::clone(&store), 1, 0);
        let orphan_key = deploy_and_create(&mut journal);
        let live_key = deploy_and_create(&mut journal);
        assert_eq!(journal.force_cold_spill_all(), 2);
        assert!(store.try_get_cold(orphan_key).unwrap().is_some());
        assert!(store.try_get_cold(live_key).unwrap().is_some());

        // --- the crash window: `orphan_key` rehydrates and completes (its
        // terminal event is journaled), but the node dies BEFORE the eviction
        // forget reaches the store. Capture BOTH cold rows BEFORE the
        // rehydration forget drops them, so we can restore exactly the rows a
        // real crash leaves behind.
        let orphan_row = store
            .try_get_cold(orphan_key)
            .unwrap()
            .expect("orphan cold row present before rehydration");
        let live_row = store
            .try_get_cold(live_key)
            .unwrap()
            .expect("live cold row present before rehydration");
        let jobs = journal.activate_jobs("demo-work", "w", 2, 1_000, 0);
        let orphan_job = jobs
            .iter()
            .find(|j| j.instance_key == orphan_key)
            .expect("orphan job activated")
            .key;
        let _ = journal
            .apply_synced(Command::complete_job(orphan_job))
            .unwrap();
        // Crash here: `evict_instances(&[orphan_key])` never runs, so its store
        // forget is lost; `live_key`'s row was dropped by its own rehydration
        // forget but its instance is still live. Re-write both rows the crash
        // left behind.
        store.put_cold(orphan_key, &orphan_row).unwrap();
        store.put_cold(live_key, &live_row).unwrap();
        assert!(store.try_get_cold(orphan_key).unwrap().is_some());
        assert!(store.try_get_cold(live_key).unwrap().is_some());

        // --- the restart: recover the pre-crash engine state into a FRESH
        // journal through the real recovery path (snapshot restore, exactly as
        // `bootstrap_member` / owned-partition boot do) — never by hand-seeding
        // a live set. The recovered engine holds `live_key` (parked, never
        // completed) and no trace of `orphan_key` (its completion was journaled
        // and folded into the snapshot); the in-RAM cold index is empty (never
        // rebuilt at boot). If recovery loses the live instance from the sets
        // supplied to GC, the sweep deletes its row — this test fails, as it
        // must: that is the production data-loss defect it guards.
        let snapshot = journal.engine_snapshot();
        let mut recovered = Journal::in_memory();
        let (tx, _rx) = mpsc::channel();
        recovered.set_exporter(tx, Arc::default());
        recovered.set_cold_spill(Arc::clone(&store), 1, 0);
        recovered
            .restore_engine_from_snapshot(snapshot)
            .expect("restore");
        assert!(
            recovered.instance(live_key).is_some(),
            "recovery restored the live instance"
        );
        assert!(
            recovered.instance(orphan_key).is_none(),
            "recovery carries no trace of the completed orphan"
        );
        assert_eq!(
            recovered.cold_count(),
            0,
            "cold index is not rebuilt at boot"
        );

        // The real GC entry point, driven by the recovered engine's own live
        // set — no augmentation.
        let collected = recovered.gc_offheap_orphans();
        assert!(
            store.try_get_cold(orphan_key).unwrap().is_none(),
            "orphaned cold row is reaped"
        );
        assert!(
            store.try_get_cold(live_key).unwrap().is_some(),
            "the live instance's cold row is preserved"
        );
        assert_eq!(collected, 1, "exactly the orphan row is collected");
        assert!(
            recovered.instance(live_key).is_some(),
            "the surviving instance is still resolvable after the sweep"
        );
    }

    /// #1338: a spill (variable payload) row whose instance reached a terminal
    /// state but whose eviction forget was lost to a crash is an orphan and must
    /// be reaped. A spill row whose instance is still live AND still carries the
    /// `variables_spilled` flag — a legacy snapshot can leave that flag pointing
    /// at the row, the only surviving copy of its variables — must be preserved.
    #[test]
    fn post_recovery_gc_reaps_orphaned_spill_rows_but_preserves_legacy_spilled_flags() {
        use nanobpmn_engine_core::Value;

        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        let mut journal = Journal::in_memory();
        // Budget 0: any variable-carrying instance spills immediately.
        journal.set_spill(Arc::clone(&store), 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();

        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));

        // Two instances, both parked with non-empty variables so both spill.
        let mut keys = Vec::new();
        for _ in 0..2 {
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        let (orphan_key, legacy_key) = (keys[0], keys[1]);
        journal.force_spill_scan();
        assert!(journal.engine.is_variables_spilled(orphan_key));
        assert!(journal.engine.is_variables_spilled(legacy_key));
        assert!(store.try_get(orphan_key).unwrap().is_some());
        assert!(store.try_get(legacy_key).unwrap().is_some());

        // Drive `orphan_key` to a terminal state WITHOUT its eviction forget
        // (the crash window). Capture its spill payload BEFORE the activation
        // rehydration forget drops it, so we can restore exactly the row a real
        // crash leaves behind.
        let orphan_vars = store
            .try_get(orphan_key)
            .unwrap()
            .expect("orphan spill row present before activation");
        // Activate ONLY the orphan's job (max_jobs 1), so `legacy_key` stays
        // parked and still spilled — its row remains referenced by the flag.
        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
        assert_eq!(jobs.len(), 1);
        assert_eq!(
            jobs[0].instance_key, orphan_key,
            "the oldest spilled instance activates first"
        );
        let orphan_job = jobs[0].key;
        let _ = journal
            .apply_synced(Command::complete_job(orphan_job))
            .unwrap();
        // Completing rehydrates the orphan's variables (clearing its spilled
        // flag) but the crash loses the eviction forget: re-write the surviving
        // spill row. `legacy_key` stays parked and still spilled (referenced).
        store.put(orphan_key, &orphan_vars).unwrap();
        assert!(store.try_get(orphan_key).unwrap().is_some());

        // The GC reaps the terminal instance's orphaned spill row and preserves
        // the legacy spilled-flag row.
        let collected = journal.gc_offheap_orphans();
        assert!(
            store.try_get(orphan_key).unwrap().is_none(),
            "terminal instance's orphaned spill row is reaped"
        );
        assert!(
            store.try_get(legacy_key).unwrap().is_some(),
            "legacy spilled-flag row is preserved (still referenced)"
        );
        assert_eq!(collected, 1, "exactly the orphan row is collected");
    }

    /// #1467 finding (reworked in #1338): a resident **Suspended** instance
    /// still carries `variables_spilled` — suspending never rehydrates the
    /// payload — so its spill row is the only surviving copy of its variables.
    /// The GC must treat it as referenced, or resuming the instance after the
    /// sweep finds no variables (data loss).
    #[test]
    fn post_recovery_gc_preserves_a_suspended_instances_spill_row() {
        use nanobpmn_engine_core::Value;

        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        let mut journal = Journal::in_memory();
        journal.set_spill(Arc::clone(&store), 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();

        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let events = journal
            .apply_synced(Command::create_instance_with("demo", vars))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();
        journal.force_spill_scan();
        assert!(journal.engine.is_variables_spilled(key));
        assert!(store.try_get(key).unwrap().is_some());

        // Suspend the parked instance: it stays nonterminal and still spilled.
        let _ = journal
            .apply_synced(Command::suspend_instance(key))
            .unwrap();
        assert!(matches!(
            journal.instance(key).map(|i| i.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Suspended)
        ));
        assert!(journal.engine.is_variables_spilled(key));

        let collected = journal.gc_offheap_orphans();
        assert!(
            store.try_get(key).unwrap().is_some(),
            "a Suspended instance's still-referenced spill row must survive the sweep"
        );
        assert_eq!(collected, 0, "nothing is orphaned here");
    }

    /// #1467 finding (reworked in #1338): a resident **Terminating** instance —
    /// a cancel deferred on a user task's `canceling` listener chain (ADR 0037
    /// §6) — is nonterminal and can still carry `variables_spilled`. Its spill
    /// row must survive the sweep: the canceling listeners (and the terminal
    /// eviction that follows them) still need the payload.
    #[test]
    fn post_recovery_gc_preserves_a_terminating_instances_spill_row() {
        use nanobpmn_engine_core::{ProcessBuilder, TaskListener, TaskListenerEventType, Value};

        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        let mut journal = Journal::in_memory();
        journal.set_spill(Arc::clone(&store), 0);
        // A parallel split: one branch parks on a spillable service-task job,
        // the other on a user task carrying a `canceling` listener. Cancelling
        // then defers on the listener chain, parking the instance in
        // Terminating while its root variables stay spilled.
        let def = ProcessBuilder::new("approval")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("work", "demo-work")
            .user_task("review")
            .parallel_gateway("join")
            .end_event("end")
            .connect("start", "fork")
            .connect("fork", "work")
            .connect("fork", "review")
            .connect("work", "join")
            .connect("review", "join")
            .connect("join", "end")
            .with_task_listeners(
                "review",
                vec![TaskListener {
                    event_type: TaskListenerEventType::Canceling,
                    job_type: "onCancel".to_string(),
                    retries: None,
                }],
            )
            .build()
            .expect("valid listener process");
        let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();

        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let events = journal
            .apply_synced(Command::create_instance_with("approval", vars))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();
        journal.force_spill_scan();
        assert!(
            journal.engine.is_variables_spilled(key),
            "the instance spilled while Active on its service-task job"
        );
        assert!(store.try_get(key).unwrap().is_some());

        // Cancel: the `canceling` listener defers termination, so the instance
        // parks in Terminating — still nonterminal, still spilled (cancel never
        // rehydrates a spilled payload).
        let _ = journal.apply_synced(Command::cancel_instance(key)).unwrap();
        assert!(matches!(
            journal.instance(key).map(|i| i.state),
            Some(nanobpmn_engine_core::ProcessInstanceState::Terminating)
        ));
        assert!(
            journal.engine.is_variables_spilled(key),
            "cancel does not rehydrate a spilled payload"
        );

        let collected = journal.gc_offheap_orphans();
        assert!(
            store.try_get(key).unwrap().is_some(),
            "a Terminating instance's still-referenced spill row must survive the sweep"
        );
        assert_eq!(collected, 0, "nothing is orphaned here");
    }

    /// #1467 finding (reworked in #1338): the live set the GC diffs the store
    /// against must include EVERY nonterminal instance — Active, Suspended and
    /// Terminating — not just Active. A Suspended or Terminating instance keeps
    /// its runtime state (and can retain `variables_spilled`), so excluding it
    /// reaps rows that are still referenced.
    #[test]
    fn collect_live_instance_keys_includes_every_nonterminal_state() {
        use nanobpmn_engine_core::ProcessInstanceState;

        let mut journal = Journal::in_memory();
        let suspended_key = deploy_and_create(&mut journal);
        let active_key = deploy_and_create(&mut journal);
        let _ = journal
            .apply_synced(Command::suspend_instance(suspended_key))
            .unwrap();
        assert!(matches!(
            journal.instance(suspended_key).map(|i| i.state),
            Some(ProcessInstanceState::Suspended)
        ));

        let mut live = std::collections::BTreeSet::new();
        journal.collect_live_instance_keys(&mut live);
        assert!(live.contains(&active_key), "an Active instance is live");
        assert!(
            live.contains(&suspended_key),
            "a Suspended instance is nonterminal and must count as live"
        );
    }

    #[test]
    fn evicting_a_terminal_instance_drops_its_spilled_variable_row() {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        // Budget 0: any dormant, variable-carrying instance spills immediately.
        journal.set_spill(Arc::clone(&store), 0);

        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));

        // Two instances, both parked on the demo-work job with non-empty variables,
        // so maybe_spill sheds both their payloads to the store.
        let mut keys = Vec::new();
        for _ in 0..2 {
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        let (a, b) = (keys[0], keys[1]);
        // The first over-budget command sheds eagerly; subsequent shedding is
        // amortised, so drive the scan deterministically to reach the fully-shed
        // state this test asserts on.
        journal.force_spill_scan();
        assert!(journal.engine.is_variables_spilled(a), "a spilled");
        assert!(journal.engine.is_variables_spilled(b), "b spilled");

        // Evicting the (now terminal) instance a must drop its spill row, while
        // leaving the still-live instance b's payload in the store.
        journal.evict_instances(&[a]);

        assert!(
            store.try_get(a).unwrap().is_none(),
            "evicted instance's spill row is gone"
        );
        assert!(
            store.try_get(b).unwrap().is_some(),
            "a live instance's spill row is untouched"
        );
    }

    #[test]
    fn adaptive_spill_keeps_everything_resident_below_pressure() {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        // Adaptive with an unreachable high-water and the per-command backstop
        // disabled (hard_cap 0): below RAM pressure nothing should ever spill, so
        // the workload runs at full throughput with every payload resident.
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, 0);

        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));

        let mut keys = Vec::new();
        for _ in 0..3 {
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        // Even a forced per-command scan is a no-op: the adaptive trigger only
        // sheds on the RSS sweep (or the hard-cap backstop, here disabled).
        journal.force_spill_scan();
        assert_eq!(
            journal.engine.resident_spillable_count(),
            3,
            "no instance spills below the memory watermark"
        );
        for k in &keys {
            assert!(!journal.engine.is_variables_spilled(*k));
        }
    }

    #[test]
    fn spilled_nested_scope_instance_activates_with_the_merged_view() {
        use nanobpmn_engine_core::{ProcessBuilder, Value};

        // A sub-process with an input mapping is its own variable scope: the
        // mapping creates a scope-local `scoped` (= seed + 1) that a job inside
        // the sub-process sees merged over the root `seed`.
        fn nested() -> nanobpmn_engine_core::ProcessDefinition {
            ProcessBuilder::new("nested")
                .start_event("start")
                .sub_process("sub", "sub_start")
                .with_io(
                    "sub",
                    nanobpmn_engine_core::IoMapping {
                        inputs: vec![nanobpmn_engine_core::Mapping {
                            source: "=seed + 1".to_string(),
                            target: "scoped".to_string(),
                        }],
                        outputs: Vec::new(),
                    },
                )
                .start_event("sub_start")
                .contained_in("sub_start", "sub")
                .service_task("inner", "inner-work")
                .contained_in("inner", "sub")
                .end_event("sub_end")
                .contained_in("sub_end", "sub")
                .end_event("done")
                .connect("start", "sub")
                .connect("sub_start", "inner")
                .connect("inner", "sub_end")
                .connect("sub", "done")
                .build()
                .expect("valid nested process")
        }

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        // Budget 0: the job-parked instance spills its root payload immediately.
        journal.set_spill(Arc::clone(&store), 0);

        let _ = journal
            .apply_synced(Command::DeployProcess(nested()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("seed".to_string(), Value::Int(4));
        let events = journal
            .apply_synced(Command::create_instance_with("nested", vars))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();

        // Shed the root payload; the sub-process scope-local map stays resident.
        journal.force_spill_scan();
        assert!(
            journal.engine.is_variables_spilled(key),
            "the job-parked nested-scope instance spilled its root payload"
        );

        // Activating the inner job rehydrates the root AND recomputes the merged
        // scoped view: the worker must receive BOTH the restored root `seed` and
        // the resident sub-process-local `scoped` — not the root-only payload.
        let activated = journal.activate_jobs("inner-work", "w", 1, 60_000, 0);
        assert_eq!(activated.len(), 1, "the inner job activates");
        let job = &activated[0];
        assert_eq!(
            job.variables.get("seed"),
            Some(&Value::Int(4)),
            "root variable restored from the spill store"
        );
        assert_eq!(
            job.variables.get("scoped"),
            Some(&Value::Int(5)),
            "sub-process scope-local variable folded back into the worker's view"
        );
        assert!(!journal.engine.is_variables_spilled(key), "rehydrated");
    }

    /// #3397: a call activity's output mapping written into a SPILLED parent
    /// root scope must be visible to the parent's next job. The spilled set is
    /// merged with post-spill writes, the newest value winning — never the
    /// stale spilled payload.
    #[test]
    fn call_activity_output_into_spilled_parent_reaches_the_next_job() {
        use nanobpmn_engine_core::{IoMapping, Mapping, ProcessBuilder, Value};

        fn child() -> nanobpmn_engine_core::ProcessDefinition {
            ProcessBuilder::new("child")
                .start_event("c_start")
                .service_task("c_work", "child-work")
                .end_event("c_end")
                .connect("c_start", "c_work")
                .connect("c_work", "c_end")
                .build()
                .expect("valid child")
        }
        fn parent() -> nanobpmn_engine_core::ProcessDefinition {
            ProcessBuilder::new("parent")
                .start_event("start")
                .call_activity_with_propagation("implement", "child", true, false)
                .with_io(
                    "implement",
                    IoMapping {
                        inputs: Vec::new(),
                        outputs: vec![Mapping {
                            source: "=status".to_string(),
                            target: "status".to_string(),
                        }],
                    },
                )
                .service_task("record", "record-work")
                .end_event("done")
                .connect("start", "implement")
                .connect("implement", "record")
                .connect("record", "done")
                .build()
                .expect("valid parent")
        }

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_spill(Arc::clone(&store), 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(child()))
            .unwrap();
        let _ = journal
            .apply_synced(Command::DeployProcess(parent()))
            .unwrap();

        let mut vars = std::collections::BTreeMap::new();
        vars.insert("status".to_string(), Value::Null);
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let events = journal
            .apply_synced(Command::create_instance_with("parent", vars))
            .unwrap();
        let parent_key = events.iter().find_map(|e| e.instance_key()).unwrap();

        // Spill the parent (parked on the call activity) while the child runs.
        // The sweep may not pick a job-less parent; shed it by hand exactly as
        // the sweep would (the production incident had such rows on disk).
        if !journal.engine.is_variables_spilled(parent_key) {
            let payload = journal
                .engine
                .spill_variables(parent_key)
                .expect("spillable");
            store.put(parent_key, &payload).expect("row written");
        }
        assert!(
            journal.engine.is_variables_spilled(parent_key),
            "the call-activity-parked parent spilled its root payload"
        );

        let child_jobs = journal.activate_jobs("child-work", "w", 1, 60_000, 0);
        assert_eq!(child_jobs.len(), 1, "the child job activates");
        let mut out = std::collections::BTreeMap::new();
        out.insert("status".to_string(), Value::Str("opened".to_string()));
        let _ = journal
            .apply_synced(Command::complete_job_with(child_jobs[0].key, out))
            .unwrap();
        // Re-spill whatever went resident, then activate the parent's next job.
        journal.force_spill_scan();

        let jobs = journal.activate_jobs("record-work", "w", 1, 60_000, 0);
        assert_eq!(jobs.len(), 1, "the parent's next job activates");
        assert_eq!(
            jobs[0].variables.get("status"),
            Some(&Value::Str("opened".to_string())),
            "the child's mapped output wins over the stale spilled value"
        );
        assert_eq!(
            jobs[0].variables.get("data"),
            Some(&Value::Str("payload".to_string())),
            "the untouched spilled variable is restored"
        );
    }

    /// Parent `parent` calling `child` (a job `child-work`, or a user task),
    /// propagating `status` back; after the call activity an exclusive
    /// gateway reads the untouched root variable `data` before any job
    /// activates, routing to `record` (job `record-work`) or `wrong`.
    fn spilled_parent_fixture(
        journal: &mut Journal,
        store: &Arc<crate::varspill::VarSpillStore>,
        child_user_task: bool,
    ) -> Key {
        use nanobpmn_engine_core::{IoMapping, Mapping, ProcessBuilder, Value};

        let c = ProcessBuilder::new("child").start_event("c_start");
        let c = if child_user_task {
            c.user_task("c_work")
        } else {
            c.service_task("c_work", "child-work")
        };
        let child = c
            .end_event("c_end")
            .connect("c_start", "c_work")
            .connect("c_work", "c_end")
            .build()
            .expect("valid child");
        let parent = ProcessBuilder::new("parent")
            .start_event("start")
            .call_activity_with_propagation("implement", "child", true, false)
            .with_io(
                "implement",
                IoMapping {
                    inputs: Vec::new(),
                    outputs: vec![Mapping {
                        source: "=status".to_string(),
                        target: "status".to_string(),
                    }],
                },
            )
            .exclusive_gateway("route")
            .service_task("record", "record-work")
            .service_task("wrong", "wrong-work")
            .end_event("done")
            .end_event("wrong_done")
            .connect("start", "implement")
            .connect("implement", "route")
            .connect_when("route", "record", "=data = \"payload\"")
            .connect_when("route", "wrong", "=not(data = \"payload\")")
            .connect("record", "done")
            .connect("wrong", "wrong_done")
            .build()
            .expect("valid parent");
        let _ = journal.apply_synced(Command::DeployProcess(child)).unwrap();
        let _ = journal
            .apply_synced(Command::DeployProcess(parent))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("status".to_string(), Value::Null);
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let events = journal
            .apply_synced(Command::create_instance_with("parent", vars))
            .unwrap();
        let parent_key = events.iter().find_map(|e| e.instance_key()).unwrap();
        if !journal.engine.is_variables_spilled(parent_key) {
            let payload = journal
                .engine
                .spill_variables(parent_key)
                .expect("spillable");
            store.put(parent_key, &payload).expect("row written");
        }
        assert!(journal.engine.is_variables_spilled(parent_key));
        parent_key
    }

    /// #3397 review: the parent's continuation (a gateway reading an
    /// untouched spilled root variable) runs inside the child's completion,
    /// before any job activates, so the activation-time merge cannot mask a
    /// missing eager restore: without it the gateway sees `data` absent and
    /// routes to `wrong`.
    #[test]
    fn spilled_parent_gateway_reads_restored_variables_during_child_completion() {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_spill(Arc::clone(&store), 0);
        let _parent = spilled_parent_fixture(&mut journal, &store, false);

        let child_jobs = journal.activate_jobs("child-work", "w", 1, 60_000, 0);
        assert_eq!(child_jobs.len(), 1);
        let mut out = std::collections::BTreeMap::new();
        out.insert("status".to_string(), Value::Str("opened".to_string()));
        let _ = journal
            .apply_synced(Command::complete_job_with(child_jobs[0].key, out))
            .unwrap();
        assert!(
            journal
                .activate_jobs("wrong-work", "w", 1, 60_000, 0)
                .is_empty(),
            "the gateway must not evaluate against the empty spill placeholder"
        );
        assert_eq!(
            journal
                .activate_jobs("record-work", "w", 1, 60_000, 0)
                .len(),
            1,
            "the gateway read the restored `data`"
        );
    }

    /// #3397 review: a retried settlement of an already-settled job or a
    /// terminal user task resolves without cascading, so an unreadable spill
    /// row on its (now re-spilled) owner's ancestor must not turn the normal
    /// replay/terminal result into `InstanceUnavailable`.
    #[test]
    fn settled_retry_ignores_unreadable_spill_rows_of_its_ancestors() {
        use nanobpmn_engine_core::Value;

        for user_task in [false, true] {
            let path = restart_store_path(if user_task {
                "retry-ut-3397"
            } else {
                "retry-job-3397"
            });
            let mut journal = Journal::in_memory();
            let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
            journal.set_spill(Arc::clone(&store), 0);
            let parent = spilled_parent_fixture(&mut journal, &store, user_task);

            let mut out = std::collections::BTreeMap::new();
            out.insert("status".to_string(), Value::Str("opened".to_string()));
            let settle = if user_task {
                let task_key = *journal
                    .engine
                    .state()
                    .user_tasks
                    .keys()
                    .next()
                    .expect("child user task");
                Command::CompleteUserTask {
                    user_task_key: task_key,
                    variables: out,
                }
            } else {
                let jobs = journal.activate_jobs("child-work", "w", 1, 60_000, 0);
                Command::complete_job_with(jobs[0].key, out)
            };
            let _ = journal.apply_synced(settle.clone()).unwrap();

            // Re-spill the parent, then make its row unreadable.
            if !journal.engine.is_variables_spilled(parent) {
                let payload = journal.engine.spill_variables(parent).expect("spillable");
                store.put(parent, &payload).expect("row written");
            }
            corrupt_row(&path, "spill", "vars", parent);

            if let Err(EngineError::InstanceUnavailable { .. }) = journal.apply_synced(settle) {
                panic!(
                    "a settled retry (user_task={user_task}) must not read its ancestors' spill rows"
                );
            }
        }
    }

    #[test]
    fn migration_of_a_spilled_instance_arms_boundaries_with_restored_variables() {
        use nanobpmn_engine_core::{Event, ProcessBuilder, Value};

        // A job-parked instance whose root variables are spilled is migrated onto
        // a target that adds a message boundary correlated on `=key`. Migration
        // performs no job activation, so the journal must restore the spilled
        // root BEFORE planning, or the new subscription gets an empty key.
        fn def(id: &str, with_boundary: bool) -> nanobpmn_engine_core::ProcessDefinition {
            let mut b = ProcessBuilder::new(id)
                .start_event("start")
                .service_task("task", "work")
                .end_event("end")
                .connect("start", "task")
                .connect("task", "end");
            if with_boundary {
                b = b
                    .message_boundary_event("mb", "task", "cancel", "=key")
                    .end_event("cancelled")
                    .connect("mb", "cancelled");
            }
            b.build().expect("valid")
        }
        let deployed_key = |events: &[Event]| {
            events
                .iter()
                .find_map(|e| match e {
                    Event::ProcessDeployed {
                        process_definition_key,
                        ..
                    } => Some(*process_definition_key),
                    _ => None,
                })
                .expect("deployed")
        };

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_spill(Arc::clone(&store), 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(def("source", false)))
            .unwrap();
        let events = journal
            .apply_synced(Command::DeployProcess(def("target", true)))
            .unwrap();
        let target_key = deployed_key(&events);
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("key".to_string(), Value::Str("k1".into()));
        let events = journal
            .apply_synced(Command::create_instance_with("source", vars))
            .unwrap();
        let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
        journal.force_spill_scan();
        assert!(journal.engine.is_variables_spilled(inst), "spilled");

        let events = journal
            .apply_synced(Command::migrate_instance(
                inst,
                target_key,
                vec![("task".into(), "task".into())],
            ))
            .unwrap();
        let key = events
            .iter()
            .find_map(|e| match e {
                Event::MessageSubscriptionCreated {
                    correlation_key, ..
                } => Some(correlation_key.clone()),
                _ => None,
            })
            .expect("new boundary subscription opened");
        assert_eq!(key, "k1", "correlation key evaluated against restored root");
        assert!(!journal.engine.is_variables_spilled(inst), "rehydrated");
    }

    /// #2126 review: a signal-boundary subscriber whose root variables are
    /// spilled (a snapshot from a build that still spilled signal waiters)
    /// is woken by a broadcast. No job activation happens, so the journal
    /// must restore the spilled root BEFORE the broadcast advances it, or
    /// the downstream gateway routes on missing variables.
    #[test]
    fn broadcast_restores_a_spilled_signal_subscribers_variables_before_advancing() {
        use nanobpmn_engine_core::{Event, ProcessBuilder, Value};

        let def = ProcessBuilder::new("sigroute")
            .start_event("start")
            .service_task("task", "work")
            .signal_boundary_event("sb", "task", "go")
            .exclusive_gateway("gw")
            .end_event("end")
            .end_event("end_a")
            .service_task("after_b", "downstream")
            .end_event("end_b")
            .connect("start", "task")
            .connect("task", "end")
            .connect("sb", "gw")
            .connect_when("gw", "end_a", "=route = \"a\"")
            .connect_when("gw", "after_b", "=route = \"b\"")
            .connect("after_b", "end_b")
            .build()
            .expect("valid");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_spill(Arc::clone(&store), 0);
        let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("route".to_string(), Value::Str("b".into()));
        let inst = journal
            .apply_synced(Command::create_instance_with("sigroute", vars))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        // The spill sweep never sheds a signal waiter any more; shed it by
        // hand exactly as the sweep would, to model a legacy spilled row.
        journal.force_spill_scan();
        assert!(!journal.engine.is_variables_spilled(inst), "guarded");
        let payload = journal.engine.spill_variables(inst).expect("spillable");
        store.put(inst, &payload).expect("row written");
        assert!(journal.engine.is_variables_spilled(inst), "spilled");

        let events = journal
            .apply_synced(Command::BroadcastSignal {
                signal_key: None,
                signal_name: "go".into(),
                variables: Default::default(),
            })
            .unwrap();
        let ended: Vec<String> = events
            .iter()
            .filter_map(|e| match e {
                Event::ElementCompleted { element_id, .. } => Some(element_id.to_string()),
                _ => None,
            })
            .collect();
        assert!(ended.iter().any(|e| e == "gw"), "gateway routed: {ended:?}");
        assert!(!ended.iter().any(|e| e == "end_a"), "{ended:?}");
        // Downstream: the worker on the routed branch sees the restored root.
        let jobs = journal.activate_jobs("downstream", "w", 1, 60_000, 0);
        assert_eq!(jobs.len(), 1, "routed onto the `route = b` branch");
        assert_eq!(
            jobs[0].variables.get("route"),
            Some(&Value::Str("b".into())),
            "variables present on the downstream job"
        );
        assert!(!journal.engine.is_variables_spilled(inst), "rehydrated");
        let inst_state = journal.engine.instance(inst).expect("instance");
        assert_eq!(
            inst_state.variables.get("route"),
            Some(&Value::Str("b".into())),
            "variables present downstream"
        );
    }

    #[test]
    fn parallel_jobs_of_a_spilled_instance_all_carry_restored_variables() {
        use nanobpmn_engine_core::{ProcessBuilder, Value};

        // #1331: when one spilled instance has several jobs activated in the SAME
        // batch (a parallel gateway fan-out), the first restore clears
        // `variables_spilled`; the later jobs for that instance must STILL receive
        // the restored variables, not the empty placeholder projection they were
        // skipped into when the spilled branch short-circuited on the cleared flag.
        fn fork() -> nanobpmn_engine_core::ProcessDefinition {
            ProcessBuilder::new("fork")
                .start_event("start")
                .parallel_gateway("split")
                .service_task("a", "demo-work")
                .service_task("b", "demo-work")
                .parallel_gateway("join")
                .end_event("end")
                .connect("start", "split")
                .connect("split", "a")
                .connect("split", "b")
                .connect("a", "join")
                .connect("b", "join")
                .connect("join", "end")
                .build()
                .expect("valid fork process")
        }

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        // Budget 0: the job-parked instance sheds its root payload immediately.
        journal.set_spill(Arc::clone(&store), 0);

        let _ = journal
            .apply_synced(Command::DeployProcess(fork()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Int(7));
        let events = journal
            .apply_synced(Command::create_instance_with("fork", vars))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();

        // Both parallel tasks are parked on `demo-work`; shed the root payload.
        journal.force_spill_scan();
        assert!(
            journal.engine.is_variables_spilled(key),
            "the job-parked fork instance spilled its root payload"
        );

        // ONE activation batch returns BOTH jobs of the same spilled instance.
        let activated = journal.activate_jobs("demo-work", "w", 2, 60_000, 0);
        assert_eq!(
            activated.len(),
            2,
            "both parallel jobs of the instance activate in one batch"
        );
        assert!(
            activated.iter().all(|j| j.instance_key == key),
            "both jobs belong to the spilled instance"
        );
        for job in &activated {
            assert_eq!(
                job.variables.get("data"),
                Some(&Value::Int(7)),
                "every parallel job must carry the restored root variable, not the \
                 empty placeholder projection"
            );
        }
    }

    #[test]
    fn snapshot_install_clears_stale_cold_routing_index() {
        // Raft-receiver regression (#1331): a self-contained snapshot folds every
        // cold (wholly off-heap) instance back in as resident, so a receiver's own
        // pre-existing cold routing index is entirely stale after the install. If
        // it is not cleared, a later command for a key this node happened to hold
        // cold routes through `rehydrate_cold` and clobbers the freshly installed
        // resident state with the superseded cold row (or resurrects an instance
        // the authoritative snapshot does not even contain).
        let mut receiver = cold_journal();
        let ghost = deploy_and_create(&mut receiver);
        assert_eq!(receiver.force_cold_spill_all(), 1);
        assert_eq!(receiver.cold_count(), 1);
        assert!(
            receiver.instance(ghost).is_none(),
            "the instance is off-heap"
        );

        // A self-contained snapshot from a peer (its own resident instance).
        let captured = {
            let mut src = Journal::in_memory();
            let _ = src.apply_synced(Command::DeployProcess(demo())).unwrap();
            let _ = src.apply_synced(Command::create_instance("demo")).unwrap();
            src.engine_snapshot()
        };

        receiver
            .restore_engine_from_snapshot(captured)
            .expect("restore");

        assert!(!receiver.is_fresh());
        assert_eq!(
            receiver.cold_count(),
            0,
            "a self-contained snapshot install must clear the receiver's stale cold \
             routing index, so no later command can rehydrate_cold a superseded row \
             over the freshly installed resident state"
        );
    }

    #[test]
    fn spill_backstop_scans_stay_rare_over_the_cap() {
        // #2840 ratchet: a create flood far past the per-command spill cap must
        // not re-run the O(N) spillable scan every SPILL_CHECK_INTERVAL creates.
        // Count the precise scans (deterministic, no wall clock): with the
        // low-water hysteresis they run about once per cap/8 creates.
        use nanobpmn_engine_core::Value;

        const CAP: usize = 8192;
        const CREATES: usize = 40_000;
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        for _ in 0..CREATES {
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        let scans = journal.spill_scan_count();
        // Before the fix: ~(CREATES - CAP) / 256 ≈ 124 scans.
        // Now ≈ (CREATES - CAP) / (CAP / 8) ≈ 31.
        let bound = (CREATES / (CAP / 8)) as u64 + CREATES as u64 / CAP as u64 + 2;
        assert!(
            scans <= bound,
            "{scans} spillable scans for {CREATES} creates over a {CAP} cap (bound {bound}): \
             the per-create scan share grows with backlog again"
        );
        assert!(
            journal.engine.resident_spillable_count() <= CAP + super::SPILL_CHECK_INTERVAL as usize,
            "the backstop still bounds resident spill candidates near the cap"
        );
    }

    /// #3188 ratchet: the drain's backstop scan rate must not depend on where
    /// the pre-created backlog happened to stop. A FIFO drain rehydrates one
    /// spilled instance per activation and completes it, so the resident spill
    /// candidate count stays flat for the whole drain. When the create flood
    /// stopped with that count just under the cap, the skip window (the headroom
    /// left under the cap) was tiny, so the drain ran a full O(backlog) scan
    /// every few hundred completions instead of every `cap/8`: at 750k (cap
    /// 262,144) the scan rate jumped ~7x over 600k and drain collapsed ~9x.
    /// Every scan must leave at least the `cap/8` window, whatever the backlog
    /// size, so drain scans stay bounded by completions / (cap/8).
    #[test]
    fn spill_backstop_drain_scan_rate_is_independent_of_backlog_size() {
        use nanobpmn_engine_core::Value;

        const CAP: usize = 4096;
        let window = CAP / 8;
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        // Sweep where the flood stops inside a shed window, including just short
        // of the cap (the 750k cell's shape) and right after a shed (600k's).
        for extra in [0, window / 2, window - 64, window - 8] {
            let backlog = 2 * CAP + extra;
            let mut journal = Journal::in_memory();
            let store =
                Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
            journal.set_var_spill_adaptive(
                Arc::clone(&store),
                u64::MAX,
                u64::MAX,
                u64::MAX,
                0,
                CAP,
            );
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            for _ in 0..backlog {
                let _ = journal
                    .apply_synced(Command::create_instance_with("demo", vars.clone()))
                    .unwrap();
            }
            let scans_before = journal.spill_scan_count();
            let mut completed = 0usize;
            loop {
                let jobs = journal.activate_jobs("demo-work", "w", 32, 600_000, 0);
                if jobs.is_empty() {
                    break;
                }
                for job in jobs {
                    let _ = journal
                        .apply_synced(Command::complete_job(job.key))
                        .unwrap();
                    completed += 1;
                }
            }
            assert_eq!(completed, backlog, "the drain completes the whole backlog");
            let scans = journal.spill_scan_count() - scans_before;
            // A drain job charges the window twice (its activation rehydrates a
            // candidate, its completion touches it), so a full window lasts
            // cap/16 jobs.
            let bound = (2 * completed / window) as u64 + 2;
            assert!(
                scans <= bound,
                "backlog {backlog}: {scans} backstop scans during a {completed}-job drain \
                 (bound {bound}: one per cap/16 completions)"
            );
        }
    }

    #[test]
    fn spill_backstop_sheds_in_bounded_chunks() {
        // #2879 ratchet: the low-water plan sheds cap/8 candidates; no single
        // command may shed more than SPILL_SHED_CHUNK of them synchronously, and
        // the chunked shed must still finish the plan and hold the cap.
        use nanobpmn_engine_core::Value;

        const CAP: usize = 40_000; // cap/8 = 5,000 > SPILL_SHED_CHUNK
        const CREATES: usize = 60_000;
        const _: () = assert!(CAP / 8 > super::SPILL_SHED_CHUNK);
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let mut largest = 0usize;
        let mut full_chunks = 0usize;
        for _ in 0..CREATES {
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
            let shed = journal.spill_last_shed();
            largest = largest.max(shed);
            if shed >= super::SPILL_SHED_CHUNK {
                full_chunks += 1;
            }
        }
        assert!(
            // A resumed chunk also sheds the one create since the last check.
            largest <= super::SPILL_SHED_CHUNK + 1,
            "one command shed {largest} candidates synchronously (chunk {})",
            super::SPILL_SHED_CHUNK
        );
        assert!(
            full_chunks > 0,
            "the shed was never chunked: the ratchet is vacuous"
        );
        // Every chunk bumps the shed-check counter, but only a fresh plan runs a
        // precise scan; more checks than scans proves some chunk resumed the
        // plan without recounting (the continuation path, not a full rescan).
        let checks = journal.spill_shed_check_count();
        let scans = journal.spill_scan_count();
        assert!(
            checks > scans,
            "{checks} shed checks vs {scans} precise scans: no chunk resumed without recounting"
        );
        let resident = journal.engine.resident_spillable_count();
        assert!(
            resident <= CAP,
            "{resident} resident spill candidates over a {CAP} cap after the chunked shed"
        );
    }

    #[test]
    fn spill_backstop_chunk_caps_the_shed_at_the_chunk() {
        let chunk = super::SPILL_SHED_CHUNK;
        assert_eq!(
            super::spill_backstop_chunk(100_000, 90_000, 0),
            (100_000 - chunk, true)
        );
        assert_eq!(
            super::spill_backstop_chunk(90_000 + chunk, 90_000, 0),
            (90_000, false)
        );
        assert_eq!(
            super::spill_backstop_chunk(90_001, 90_000, 0),
            (90_000, false)
        );
        assert_eq!(super::spill_backstop_chunk(10, 90_000, 0), (90_000, false));
        assert_eq!(super::spill_backstop_chunk(0, 0, 0), (0, false));
        // A resumed chunk sheds the window's additions on top (#2879 review).
        assert_eq!(
            super::spill_backstop_chunk(100_000, 0, 5_120),
            (100_000 - chunk - 5_120, true)
        );
        assert_eq!(
            super::spill_backstop_chunk(100_000, 0, usize::MAX),
            (0, false)
        );
    }

    /// #2879 measurement harness (not a CI gate: wall-clock). Floods creates far
    /// past the default 262,144 hard cap and reports per-command apply latency
    /// percentiles, including the commands that run the backstop shed. Run:
    /// `cargo test --release -p nano-server-storage spill_backstop_shed_latency_profile
    /// -- --ignored --nocapture` (`SPILL_PROFILE_BACKLOG` overrides 750,000).
    #[test]
    #[ignore = "perf measurement (#2879); wall-clock, run on demand in --release"]
    fn spill_backstop_shed_latency_profile() {
        use std::time::Instant;

        use nanobpmn_engine_core::Value;

        const CAP: usize = 262_144;
        let backlog: usize = std::env::var("SPILL_PROFILE_BACKLOG")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(750_000);
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let mut all = Vec::with_capacity(backlog);
        let mut shed_cmds = Vec::new();
        for _ in 0..backlog {
            let checks = journal.spill_shed_check_count();
            let started = Instant::now();
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
            let micros = started.elapsed().as_micros() as u64;
            all.push(micros);
            if journal.spill_shed_check_count() > checks {
                shed_cmds.push(micros);
            }
        }
        let pct = |v: &mut Vec<u64>, p: f64| -> u64 {
            if v.is_empty() {
                return 0;
            }
            v.sort_unstable();
            let idx = ((v.len() as f64 * p).ceil() as usize).clamp(1, v.len()) - 1;
            v[idx]
        };
        // Only the over-cap tail: the phase where the backstop runs.
        let mut tail: Vec<u64> = all[CAP.min(all.len())..].to_vec();
        println!(
            "backlog={backlog} cap={CAP} over-cap commands={} p50={}us p99={}us p99.9={}us p99.99={}us max={}us",
            tail.len(),
            pct(&mut tail, 0.50),
            pct(&mut tail, 0.99),
            pct(&mut tail, 0.999),
            pct(&mut tail, 0.9999),
            pct(&mut tail, 1.0),
        );
        println!(
            "shed commands={} p50={}us p99={}us max={}us",
            shed_cmds.len(),
            pct(&mut shed_cmds, 0.50),
            pct(&mut shed_cmds, 0.99),
            pct(&mut shed_cmds, 1.0),
        );
    }

    #[test]
    fn spill_backstop_holds_the_cap_under_raft_batched_creates() {
        // #2866 review: one Raft entry batches many creates but triggers one
        // backstop check, so a skip counted per check (not per command) let
        // resident candidates run far past the cap. Check after every entry.
        use nanobpmn_engine_core::Value;

        const CAP: usize = 1024;
        const BATCH: usize = 64;
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        for index in 1..=200u64 {
            journal.begin_raft_entry();
            for _ in 0..BATCH {
                let _ = journal
                    .apply_command_at(Command::create_instance_with("demo", vars.clone()), 0)
                    .unwrap();
            }
            let _ = journal.commit_raft_entry(index, String::new()).unwrap();
            let resident = journal.engine.resident_spillable_count();
            assert!(
                resident <= CAP + super::SPILL_CHECK_INTERVAL as usize + BATCH,
                "entry {index}: {resident} resident spill candidates over a {CAP} cap"
            );
        }
    }

    #[test]
    fn spill_backstop_chunked_shed_outpaces_large_raft_batches() {
        // #2879 review: a Raft entry runs one backstop check for its whole
        // batch, so an entry adding more candidates than SPILL_SHED_CHUNK must
        // not out-grow a fixed-size resumed chunk and ratchet the resident set
        // upwards without bound.
        use nanobpmn_engine_core::Value;

        // #4754: a debug build spends nearly all of this test applying creates,
        // so its cost is ENTRIES * BATCH; 40 entries ran into nextest's 180 s
        // limit. The smallest cap whose cap/8 window is not below the
        // SPILL_CHECK_INTERVAL floor needs the fewest entries.
        const CAP: usize = 2048;
        const BATCH: usize = super::SPILL_SHED_CHUNK + 1024;
        const ENTRIES: usize = 8;
        const _: () = assert!(CAP / 8 >= super::SPILL_CHECK_INTERVAL as usize);
        // Enough entries to catch the defect: a fixed-size chunk leaves at least
        // BATCH - SPILL_SHED_CHUNK more candidates resident per entry, which
        // must add up to more than the bound asserted below.
        const _: () = assert!(ENTRIES * (BATCH - super::SPILL_SHED_CHUNK) > CAP + BATCH);
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let mut peak = 0usize;
        for index in 1..=ENTRIES as u64 {
            journal.begin_raft_entry();
            for _ in 0..BATCH {
                let _ = journal
                    .apply_command_at(Command::create_instance_with("demo", vars.clone()), 0)
                    .unwrap();
            }
            let _ = journal.commit_raft_entry(index, String::new()).unwrap();
            peak = peak.max(journal.engine.resident_spillable_count());
        }
        assert!(
            peak <= CAP + BATCH,
            "{peak} resident spill candidates over a {CAP} cap plus one {BATCH}-create entry"
        );
        // Only a resumed chunk checks without a precise scan, and only a resumed
        // chunk can ratchet: without one the bound above is vacuous.
        let checks = journal.spill_shed_check_count();
        let scans = journal.spill_scan_count();
        assert!(
            checks > scans,
            "{checks} shed checks vs {scans} precise scans: no chunk was resumed"
        );
    }

    #[test]
    fn spill_backstop_holds_the_cap_under_multi_candidate_creates() {
        // #2866 review: one create can add several spill candidates (a parallel
        // parent parked on a job plus a called child parked on its own job), so
        // a skip window counted in commands alone let candidates run past the
        // cap. The window is also charged by resident-instance growth.
        use nanobpmn_engine_core::Value;

        // #3484: the loop samples the O(resident) reference scan after every
        // create (and in a debug build each backstop scan re-derives the
        // candidate index too), so the test is quadratic in CAP: 8192 timed
        // out at nextest's 180 s debug limit. The smallest cap whose cap/8
        // skip window is not below the SPILL_CHECK_INTERVAL floor keeps the
        // property: an uncharged window of cap/8 two-candidate creates
        // overshoots the cap/8 headroom by cap/8, far over the `+ 2` slack
        // (verified: with the charge check disabled this fails at 2304).
        const CAP: usize = 2048;
        const _: () = assert!(CAP / 8 >= super::SPILL_CHECK_INTERVAL as usize);
        let child = ProcessBuilder::new("mc_child")
            .start_event("cs")
            .service_task("cwork", "child-work")
            .end_event("ce")
            .connect("cs", "cwork")
            .connect("cwork", "ce")
            .build()
            .unwrap();
        let parent = ProcessBuilder::new("mc_parent")
            .start_event("ps")
            .parallel_gateway("fork")
            .service_task("pwork", "parent-work")
            .call_activity_with_propagation("call", "mc_child", true, false)
            .parallel_gateway("join")
            .end_event("pe")
            .connect("ps", "fork")
            .connect("fork", "pwork")
            .connect("fork", "call")
            .connect("pwork", "join")
            .connect("call", "join")
            .connect("join", "pe")
            .build()
            .unwrap();
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal.apply_synced(Command::DeployProcess(child)).unwrap();
        let _ = journal
            .apply_synced(Command::DeployProcess(parent))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        let mut worst = 0;
        for _ in 0..3 * CAP {
            let _ = journal
                .apply_synced(Command::create_instance_with("mc_parent", vars.clone()))
                .unwrap();
            worst = worst.max(journal.engine.resident_spillable_count());
        }
        assert!(
            worst <= CAP + 2,
            "{worst} resident spill candidates over a {CAP} cap under two-candidate creates"
        );
    }

    #[test]
    fn spill_backstop_keeps_the_min_interval_at_zero_headroom() {
        // #2866 review: a cap's worth of candidates followed by empty-variable
        // creates leaves zero headroom and sheds nothing; the growth guard must
        // still wait SPILL_CHECK_INTERVAL creates, not rescan on every create.
        use nanobpmn_engine_core::Value;

        const CAP: usize = 1024;
        const EMPTY: usize = 4096;
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        for _ in 0..CAP {
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        let before = journal.spill_scan_count();
        for _ in 0..EMPTY {
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
        }
        let scans = journal.spill_scan_count() - before;
        let bound = (EMPTY / super::SPILL_CHECK_INTERVAL as usize) as u64 + 1;
        assert!(
            scans <= bound,
            "{scans} scans for {EMPTY} empty creates (bound {bound})"
        );
    }

    #[test]
    fn spill_backstop_charges_rehydrates_against_the_window() {
        // #2866 review: rehydrating spilled payloads (job activation) makes
        // instances resident candidates without growing the instance count, so
        // it must end the skip window like instance growth does.
        use nanobpmn_engine_core::Value;

        const CAP: usize = 8192;
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));
        for _ in 0..2 * CAP {
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        let spilled: Vec<_> = journal
            .engine
            .state()
            .instances
            .iter()
            .filter(|(_, i)| i.variables_spilled)
            .map(|(k, _)| *k)
            .collect();
        assert!(spilled.len() > CAP / 2, "the backstop spilled the backlog");
        let payload = Arc::new(vars.clone());
        let rehydrated = spilled.len();
        for key in spilled {
            journal.rehydrate_variables(key, Arc::clone(&payload));
        }
        // The shed is chunked (#2879): the window ends on the first create and
        // the cap is restored within the chunks the overshoot needs.
        for _ in 0..=rehydrated.div_ceil(super::SPILL_SHED_CHUNK) {
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        let resident = journal.engine.resident_spillable_count();
        assert!(
            resident <= CAP,
            "{resident} resident candidates over a {CAP} cap after rehydrates"
        );
    }

    /// #2866 review: the per-command charge counts distinct touched instances,
    /// not raw events — a released waiter plus the child it creates is two, and
    /// a create emitting hundreds of events for one instance is one.
    #[test]
    fn spill_touched_instances_counts_distinct_instances() {
        let created = |instance_key| Event::ProcessInstanceCompleted { instance_key };
        let one_instance: Vec<Event> = (0..500).map(|_| created(7)).collect();
        assert_eq!(spill_touched_instances(&one_instance), 1);
        let waiter_and_child = vec![created(7), created(8), created(7), created(8)];
        assert_eq!(spill_touched_instances(&waiter_and_child), 2);
        assert_eq!(spill_touched_instances(&[]), 0);
    }

    fn spill_backstop_journal(cap: usize) -> Journal {
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, cap);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        journal
    }

    fn spill_payload() -> std::collections::BTreeMap<String, nanobpmn_engine_core::Value> {
        let mut vars = std::collections::BTreeMap::new();
        vars.insert(
            "data".to_string(),
            nanobpmn_engine_core::Value::Str("payload".to_string()),
        );
        vars
    }

    #[test]
    fn spill_backstop_charges_released_timer_waiters() {
        // #2866 review: a standalone timer tick (`Journal::trigger_timers`)
        // releases waiters into spillable service tasks without instance
        // growth; it must charge the skip window like an applied command.
        const CAP: usize = 1024;
        const WAITERS: usize = 4 * CAP;
        let waiter = ProcessBuilder::new("timer_waiter")
            .start_event("s")
            .timer_intermediate_catch_event("wait", 5)
            .service_task("work", "timer-work")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "work")
            .connect("work", "e")
            .build()
            .unwrap();
        let mut journal = spill_backstop_journal(CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(waiter))
            .unwrap();
        let vars = spill_payload();
        for _ in 0..WAITERS {
            let _ = journal
                .apply_synced(Command::create_instance_with("timer_waiter", vars.clone()))
                .unwrap();
        }
        for _ in 0..2 * CAP {
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        let (fired, _commit) = journal.trigger_timers(u64::MAX / 2).unwrap();
        assert!(!fired.is_empty(), "the tick fired the waiters' timers");
        let _ = journal
            .apply_synced(Command::create_instance_with("demo", vars.clone()))
            .unwrap();
        let resident = journal.engine.resident_spillable_count();
        assert!(
            resident <= CAP,
            "{resident} resident candidates over a {CAP} cap after a timer tick released {WAITERS} waiters"
        );
    }

    #[test]
    fn spill_backstop_charges_released_signal_waiters() {
        // #2866 review: a broadcast releases async waiters into spillable
        // service-task instances without growing the instance count; the event
        // fan-out must end the skip window.
        const CAP: usize = 1024;
        const WAITERS: usize = 4 * CAP;
        let waiter = ProcessBuilder::new("sig_waiter")
            .start_event("s")
            .signal_intermediate_catch_event("wait", "go")
            .service_task("work", "sig-work")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "work")
            .connect("work", "e")
            .build()
            .unwrap();
        let mut journal = spill_backstop_journal(CAP);
        let _ = journal
            .apply_synced(Command::DeployProcess(waiter))
            .unwrap();
        let vars = spill_payload();
        for _ in 0..WAITERS {
            let _ = journal
                .apply_synced(Command::create_instance_with("sig_waiter", vars.clone()))
                .unwrap();
        }
        for _ in 0..2 * CAP {
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        let _ = journal
            .apply_synced(Command::BroadcastSignal {
                signal_name: "go".to_string(),
                variables: Default::default(),
                signal_key: None,
            })
            .unwrap();
        let _ = journal
            .apply_synced(Command::create_instance_with("demo", vars.clone()))
            .unwrap();
        let resident = journal.engine.resident_spillable_count();
        assert!(
            resident <= CAP,
            "{resident} resident candidates over a {CAP} cap after releasing {WAITERS} waiters"
        );
    }

    #[test]
    fn spill_backstop_evictions_do_not_mask_growth() {
        // #2866 review: the window charge must be monotonic. A drop in the
        // resident count (terminal shells evicted) must not offset later growth.
        let mut journal = spill_backstop_journal(1024);
        let resident = journal.engine.resident_instance_count();
        journal.spill_charge = 0;
        // As if 100 shells were evicted since the last charge.
        journal.spill_last_resident = resident + 100;
        journal.charge_spill_window(&[]);
        assert_eq!(journal.spill_charge, 0);
        let _ = journal
            .apply_synced(Command::create_instance_with("demo", spill_payload()))
            .unwrap();
        assert!(
            journal.spill_charge >= 1,
            "growth after an eviction is still charged"
        );
    }

    #[test]
    fn spill_window_charges_cold_restores_directly() {
        // #2866 review: a cold restore adds a resident spill candidate without
        // necessarily emitting an event, and a same-command eviction can hide
        // it from the net growth delta. Each restore is charged on its own.
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        let _ = journal.force_cold_spill_all();
        journal.spill_charge = 0;
        assert_eq!(journal.rehydrate_cold(key), ColdRehydration::Restored);
        assert_eq!(journal.spill_charge, 1, "a cold restore charges the window");
    }

    #[test]
    fn spill_window_is_not_charged_without_a_per_command_cap() {
        // #2866 review: with no per-command spill cap the window is never
        // consumed, so charging it (allocating and sorting event keys) is waste.
        let mut journal = Journal::in_memory();
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let _ = journal
            .apply_synced(Command::create_instance_with("demo", spill_payload()))
            .unwrap();
        assert_eq!(journal.spill_charge, 0);
    }

    #[test]
    fn spill_backstop_window_resets_on_engine_replacement() {
        // #2866 review: restoring or replacing the engine installs fully
        // resident state that was never charged; a long skip armed before must
        // not survive it.
        const CAP: usize = 1024;
        let vars = spill_payload();
        let mut source = Journal::in_memory();
        let _ = source.apply_synced(Command::DeployProcess(demo())).unwrap();
        // No more instances than the target holds, so instance growth alone
        // cannot end the window: only the reset does.
        for _ in 0..2 * CAP {
            let _ = source
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        for replace in [false, true] {
            let mut journal = spill_backstop_journal(CAP);
            for _ in 0..2 * CAP {
                let _ = journal
                    .apply_synced(Command::create_instance_with("demo", vars.clone()))
                    .unwrap();
            }
            assert!(journal.spill_check_skip > 0, "a long skip is armed");
            if replace {
                journal.replace_engine(Engine::from_snapshot(source.engine.snapshot()));
            } else {
                journal
                    .restore_engine_from_snapshot(source.engine.snapshot())
                    .expect("restore");
            }
            let _ = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
            let resident = journal.engine.resident_spillable_count();
            assert!(
                resident <= CAP,
                "replace={replace}: {resident} resident candidates over a {CAP} cap"
            );
        }
    }

    #[test]
    fn spill_backstop_retries_soon_after_a_failed_shed() {
        // #2866 review: the long headroom skip is only earned by a shed that
        // actually reached its target; a shed that came up short (store writes
        // failed and payloads were restored) keeps the short retry interval.
        assert_eq!(
            super::spill_backstop_skip_after(8000, 9000, 1000, 1000),
            1000
        );
        assert_eq!(
            super::spill_backstop_skip_after(8000, 9000, 1000, 0),
            super::SPILL_CHECK_INTERVAL,
            "a failed shed keeps the short retry interval"
        );
        assert_eq!(
            super::spill_backstop_skip_after(8000, 9000, 1000, 999),
            super::SPILL_CHECK_INTERVAL,
            "a partial shed keeps the short retry interval"
        );
        assert_eq!(super::spill_backstop_skip_after(8000, 100, 1000, 0), 1000);
    }

    #[test]
    fn spill_backstop_plan_sheds_to_low_water_with_headroom_skip() {
        assert_eq!(super::spill_backstop_plan(800, 900), (700, 256));
        assert_eq!(super::spill_backstop_plan(8000, 9000), (7000, 1000));
        // Far under the cap the skip is still clamped to cap/8 (#2866 review).
        assert_eq!(super::spill_backstop_plan(8000, 100), (8000, 1000));
        // Under the cap but above low-water still sheds to low-water, so the
        // skip keeps the full cap/8 window (#3188), not the sliver under the cap.
        assert_eq!(super::spill_backstop_plan(8000, 7900), (7000, 1000));
        assert_eq!(super::spill_backstop_plan(8000, 7000), (8000, 1000));
        assert_eq!(super::spill_backstop_plan(1, 3), (1, 256));
        assert_eq!(super::spill_backstop_plan(0, 5), (0, 256));
    }

    #[test]
    fn adaptive_hard_cap_backstop_sheds_down_to_the_cap() {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        // Unreachable high-water (so the RSS sweep never fires in the test), but a
        // hard_cap of 1: the per-command backstop must keep at most 1 resident
        // spill candidate even without RAM pressure — the inter-sweep OOM guard.
        journal.set_var_spill_adaptive(Arc::clone(&store), u64::MAX, u64::MAX, u64::MAX, 0, 1);

        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("payload".to_string()));

        for _ in 0..3 {
            let _events = journal
                .apply_synced(Command::create_instance_with("demo", vars.clone()))
                .unwrap();
        }
        journal.force_spill_scan();
        assert_eq!(
            journal.engine.resident_spillable_count(),
            1,
            "the hard-cap backstop sheds the backlog down to hard_cap"
        );
    }

    /// #3927 review: installing a pre-latch (v0.27.0) leader's snapshot that
    /// holds neither the `subscription-process-id-v1` latch nor any
    /// id-bearing subscription must not clear the requirement this replica
    /// already recorded, or a later snapshot-only restart loses it.
    #[test]
    fn legacy_snapshot_install_keeps_the_subscription_process_id_latch() {
        let mut journal = Journal::in_memory_partition(0);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut latched = journal.engine_snapshot();
        latched.state.subscription_process_id_latched = true;
        journal.restore_engine_from_snapshot(latched).unwrap();
        assert!(journal.engine().state().subscription_process_id_latched);

        let mut legacy = journal.engine_snapshot();
        legacy.state.subscription_process_id_latched = false;
        assert!(legacy.state.message_subscriptions.is_empty());
        journal.restore_engine_from_snapshot(legacy).unwrap();
        assert!(
            journal.engine().state().subscription_process_id_latched,
            "a legacy snapshot install must keep the recorded latch"
        );
        // It survives into the next snapshot (what a restart restores from).
        assert!(
            journal
                .engine_snapshot()
                .state
                .subscription_process_id_latched
        );
    }

    #[test]
    fn restore_engine_from_snapshot_preserves_exporter_and_evicts_completions() {
        // Regression: a Raft snapshot install/restore must NOT drop the journal's
        // read-model exporter wiring. An owned partition reclaiming via a snapshot
        // install relies on the exporter (not self-eviction) to shed its completed
        // instances; if the exporter is torn down the completed backlog piles up
        // unbounded in hot state (the ~830k-per-partition leak on a returning
        // owner). Prove the exporter survives the install and still sees events.

        // A "received" snapshot from a peer: a deployed demo + one still-live
        // instance AND one already-completed instance (the exporter-lag / terminal
        // shell a leader carries at snapshot-build time — `Engine::snapshot` clones
        // the whole state including terminal instances).
        let (captured, completed_key) = {
            let mut src = Journal::in_memory_partition(0);
            let _ = src.apply_synced(Command::DeployProcess(demo())).unwrap();
            // Instance #1: drive it to Completed and leave it resident.
            let ev = src.apply_synced(Command::create_instance("demo")).unwrap();
            let done_key = ev.iter().find_map(|e| e.instance_key()).unwrap();
            let jobs = src.activate_jobs("demo-work", "w", 1, 1_000, 0);
            let _ = src
                .apply_synced(Command::complete_job(jobs[0].key))
                .unwrap();
            assert!(matches!(
                src.instance(done_key).map(|i| i.state),
                Some(nanobpmn_engine_core::ProcessInstanceState::Completed)
            ));
            // Instance #2: parked on its job, still Active.
            let _ = src.apply_synced(Command::create_instance("demo")).unwrap();
            (src.engine_snapshot(), done_key)
        };

        // The local owned journal: exporter wired at boot, then a snapshot lands.
        let (tx, rx) = mpsc::channel::<ExportBatch>();
        let mut journal = Journal::in_memory_partition(0);
        journal.set_exporter(tx, Arc::new(AtomicU64::new(0)));

        journal
            .restore_engine_from_snapshot(captured)
            .expect("restore");

        // The snapshot's terminal shell is shed (it never flows through this node's
        // exporter, so it must not linger in hot state), while the live instance
        // stays resident.
        assert!(!journal.is_fresh());
        assert_eq!(journal.state().processes.len(), 1);
        assert!(
            journal.instance(completed_key).is_none(),
            "an installed snapshot's terminal instance must be evicted from hot state"
        );
        assert_eq!(
            journal.state().instances.len(),
            1,
            "only the in-flight instance remains resident after the install"
        );

        // The exporter is still wired: a subsequent command's events flow to the
        // read-model channel.
        let events = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();
        // #2291 review: the adoption first queues the marker that disables the
        // shard's correlation GC (snapshot-only instances were never projected),
        // AHEAD of every event projected after the adoption.
        let marker = rx
            .try_recv()
            .expect("snapshot adoption must queue the correlation-GC disable marker");
        assert!(marker.disable_correlation_gc && marker.events.is_empty());
        // #2589: the marker carries the adopted state (taken before the
        // terminal-shell eviction) for the read-model reseed.
        let adopted = marker
            .adopted_state
            .as_ref()
            .expect("the adoption marker must carry the adopted state for the reseed");
        assert!(adopted.instances.contains_key(&completed_key));
        let batch = rx
            .try_recv()
            .expect("exporter must still receive events after a snapshot install");
        assert!(!batch.disable_correlation_gc);
        assert!(
            batch.events.iter().any(|e| e.instance_key() == Some(key)),
            "the created instance's events must reach the preserved exporter"
        );
    }

    /// #1608 review (operator decision, option 1 — adoption arm): during a
    /// rolling upgrade a PRE-#1608 leader can send a Raft snapshot with no
    /// `settled_orphan_episodes`, covering a loss episode that was quarantined
    /// AND resolved before the upgrade. The receiver's retained prefix is the
    /// same replicated log, so adoption must backfill the settlement map from
    /// it — otherwise a delayed duplicate's supersede in the tail is recorded
    /// pending and re-raises `VariablesLost` without a new loss.
    #[test]
    fn snapshot_adoption_backfills_settlement_for_a_stripped_legacy_snapshot() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-adopt-backfill-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        // Build the receiver's retained log: a resolved loss episode whose
        // covered prefix is archived cold, plus the delayed duplicate's
        // supersede in the surviving tail.
        let key = {
            let (mut journal, recovery) = Journal::open_segmented(&dir).expect("open segmented");
            let shared = std::sync::Arc::clone(&recovery.shared);
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key = events.iter().find_map(|e| e.instance_key()).unwrap();
            // The original report's stamp, then the retry's fresh stamp.
            let stale = journal
                .engine()
                .orphan_incident_stamp(key, OrphanKind::Resident)
                .expect("stamp the original report");
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let fresh = journal
                .engine()
                .orphan_incident_stamp(key, OrphanKind::Resident)
                .expect("re-stamp the retry");
            let events = journal
                .apply_synced(Command::QuarantineOffheapOrphan {
                    instance_key: key,
                    stamp: Some(fresh),
                })
                .unwrap();
            let incident_key = events
                .iter()
                .find_map(|e| match e {
                    Event::VariablesLostQuarantined { incident_key, .. } => Some(*incident_key),
                    _ => None,
                })
                .expect("the retry quarantines");
            let _ = journal
                .apply_synced(Command::ResolveIncident { incident_key })
                .unwrap();
            // Snapshot+rotate, persist the snapshot (stripped to its pre-#1608
            // shape, as a pre-upgrade leader would have written it), then
            // archive the covered prefix cold — the retained history the
            // adoption backfill folds.
            let (mut snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
            assert!(!snap.state.settled_orphan_episodes.is_empty());
            snap.state.settled_orphan_episodes.clear();
            crate::seglog::write_snapshot(&dir, snap, covered).expect("write snapshot");
            crate::seglog::tests::stamp_pre_settlement_format(&dir);
            assert_eq!(
                crate::seglog::compact(&shared, covered),
                1,
                "prefix archived cold"
            );
            // The delayed duplicate lands in the surviving tail.
            let events = journal
                .apply_synced(Command::QuarantineOffheapOrphan {
                    instance_key: key,
                    stamp: Some(stale),
                })
                .unwrap();
            assert!(
                events
                    .iter()
                    .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
                "the delayed duplicate applies superseded in the tail: {events:?}"
            );
            key
        };

        // Reopen the receiver (same retained log: cold archive + tail) and
        // adopt — through the real Raft path — a snapshot stripped to its
        // pre-#1608 shape, as a pre-upgrade leader would have serialized it.
        let (mut receiver, recovery) = Journal::open_segmented(&dir).expect("reopen receiver");
        let mut stripped = receiver.engine_snapshot();
        stripped.state.settled_orphan_episodes.clear();
        stripped.raft_applied = Some((42, "raft-state".to_string()));
        let permit = recovery
            .shared
            .try_checkpoint_permit()
            .expect("checkpoint gate free");
        receiver
            .adopt_snapshot_as_base(stripped, Some(&permit))
            .expect("adoption publishes the new base");
        drop(permit);

        let state = receiver.engine().state();
        assert!(
            state.pending_orphan_supersedes.is_empty(),
            "the retained prefix settles the resolved episode: no new VariablesLost"
        );
        assert!(
            state.settled_orphan_episodes.contains_key(&key),
            "adoption backfilled the settlement map from the retained prefix"
        );
        assert!(receiver.instance(key).is_some(), "no data loss");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4569: an adoption runs on the partition's engine thread, so its cost
    /// must not grow with the payloads of the retained journal. The backfill
    /// folds only loss-lifecycle events, so only those may be decoded, from
    /// the hot segments and the cold archive alike.
    #[test]
    fn snapshot_adoption_decodes_only_the_loss_lifecycle_history() {
        for archived in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "nanobpmn-adopt-decodes-{archived}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let (mut journal, recovery) = Journal::open_segmented(&dir).expect("open segmented");
            let mut events = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap()
                .to_vec();
            for _ in 0..50 {
                let created = journal
                    .apply_synced(Command::create_instance("demo"))
                    .unwrap();
                events.extend(created.iter().cloned());
            }
            let instance_key = events.iter().find_map(|e| e.instance_key()).unwrap();
            let cancelled = journal
                .apply_synced(Command::CancelInstance {
                    instance_key,
                    terminate_suspended: false,
                })
                .unwrap();
            events.extend(cancelled.iter().cloned());
            if archived {
                let (snap, covered) = journal.snapshot_and_rotate().expect("snapshot+rotate");
                crate::seglog::write_snapshot(&dir, snap, covered).expect("write snapshot");
                assert_eq!(crate::seglog::compact(&recovery.shared, covered), 1);
            }
            let folded = events.iter().filter(|e| e.is_loss_lifecycle()).count() as u64;
            assert!(folded > 0, "the history holds an event to fold");
            assert!(
                events.len() as u64 > folded + 100,
                "a journal worth skipping"
            );

            let mut snapshot = journal.engine_snapshot();
            snapshot.raft_applied = Some((42, "raft-state".to_string()));
            let permit = recovery
                .shared
                .try_checkpoint_permit()
                .expect("checkpoint gate free");
            let decodes = || crate::seglog::FULL_DECODES.with(|n| n.get());
            let before = decodes();
            journal
                .adopt_snapshot_as_base(snapshot, Some(&permit))
                .expect("adoption publishes the new base");
            assert_eq!(decodes() - before, folded, "archived: {archived}");
            drop(permit);
            drop(journal);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #4569 review: a loss event appended between the read-ahead and the
    /// adoption turn is folded exactly once, and the turn decodes nothing else.
    #[test]
    fn a_loss_event_appended_after_the_read_ahead_is_folded_once() {
        let decodes = || crate::seglog::FULL_DECODES.with(|n| n.get());
        let dir = std::env::temp_dir().join(format!("nanobpmn-adopt-gap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (mut journal, recovery) = Journal::open_segmented(&dir).expect("open segmented");
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut history = Vec::new();
        let mut create_and_cancel = |journal: &mut Journal| {
            let created = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
            let cancelled = journal
                .apply_synced(Command::CancelInstance {
                    instance_key,
                    terminate_suspended: false,
                })
                .unwrap();
            let lost = cancelled.iter().filter(|e| e.is_loss_lifecycle()).cloned();
            history.extend(lost);
            history.clone()
        };
        // One in the sealed segment, one in the active segment.
        create_and_cancel(&mut journal);
        let _ = journal.snapshot_and_rotate().expect("snapshot+rotate");
        let ahead_events = create_and_cancel(&mut journal);

        let read_ahead = |journal: &Journal| {
            let permit = recovery.shared.try_checkpoint_permit().expect("gate free");
            let source = journal.loss_history_source().expect("a segmented log");
            crate::seglog::AdoptionHistory::read(source, permit).expect("read ahead")
        };
        // A read-ahead alone holds what was journaled before it.
        let (read, permit) = read_ahead(&journal).into_parts();
        let source = journal.loss_history_source().unwrap();
        assert_eq!(
            crate::seglog::loss_history(&source, Some(read)),
            ahead_events
        );
        drop(permit);

        // The gap: one more loss event lands after the read-ahead.
        let (read, permit) = read_ahead(&journal).into_parts();
        let all = create_and_cancel(&mut journal);
        assert_eq!(all.len(), ahead_events.len() + 1);
        let before = decodes();
        assert_eq!(crate::seglog::loss_history(&source, Some(read)), all);
        assert_eq!(decodes() - before, 1, "only the appended event is decoded");
        // Without a read-ahead the same history is read whole.
        assert_eq!(crate::seglog::loss_history(&source, None), all);
        drop(permit);

        // The adoption entry point continues from the read-ahead too.
        let ahead = read_ahead(&journal);
        create_and_cancel(&mut journal);
        let mut snapshot = journal.engine_snapshot();
        snapshot.raft_applied = Some((42, "raft-state".to_string()));
        let before = decodes();
        journal
            .adopt_snapshot_with_history(snapshot, ahead)
            .expect("adoption publishes the new base");
        assert_eq!(decodes() - before, 1, "the turn decodes the gap only");
        assert!(
            recovery.shared.try_checkpoint_permit().is_some(),
            "the permit is released after publication"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1608 review (adoption ordering): the adopted snapshot's terminal
    /// shells must still be resident when the backfill runs. A completed
    /// target that has also fallen out of the bounded terminal ring is proven
    /// terminal ONLY by its shell, so evicting shells before the backfill let
    /// the receiver's retained supersede be recreated as a pending report the
    /// sender's checkpoint does not hold.
    #[test]
    fn snapshot_adoption_backfills_before_evicting_terminal_shells_after_ring_wrap() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-adopt-evict-order-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let key = {
            let (mut journal, _recovery) = Journal::open_segmented(&dir).expect("open segmented");
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let events = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let key = events.iter().find_map(|e| e.instance_key()).unwrap();
            let stale = journal
                .engine()
                .orphan_incident_stamp(key, OrphanKind::Resident)
                .expect("stamp the original report");
            let _ = journal
                .apply_synced(Command::create_instance("demo"))
                .unwrap();
            let events = journal
                .apply_synced(Command::QuarantineOffheapOrphan {
                    instance_key: key,
                    stamp: Some(stale),
                })
                .unwrap();
            assert!(
                events
                    .iter()
                    .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
                "the stale stamp supersedes in the retained log: {events:?}"
            );
            key
        };
        let (mut receiver, recovery) = Journal::open_segmented(&dir).expect("reopen receiver");
        // Only a journal that projects evicts on adoption (#4517).
        let (tx, _rx) = mpsc::channel();
        receiver.set_exporter(tx, Arc::default());
        // The sender's snapshot: the target completed (a resident terminal
        // shell) and its ring entry wrapped away, so only the shell proves it.
        let mut snap = receiver.engine_snapshot();
        snap.state.pending_orphan_supersedes.clear();
        snap.state.recently_terminated.clear();
        let shell = snap.state.instances.get_mut(&key).expect("resident");
        shell.state = nanobpmn_engine_core::ProcessInstanceState::Completed;
        shell.terminated_epoch = 0;
        snap.raft_applied = Some((42, "raft-state".to_string()));
        let permit = recovery
            .shared
            .try_checkpoint_permit()
            .expect("checkpoint gate free");
        receiver
            .adopt_snapshot_as_base(snap, Some(&permit))
            .expect("adoption publishes the new base");
        drop(permit);
        let state = receiver.engine().state();
        assert!(
            !state.pending_orphan_supersedes.contains_key(&key),
            "no pending report recreated for a completed target"
        );
        assert!(
            !state.instances.contains_key(&key),
            "the terminal shell is still evicted after the backfill"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A receiver's retained log holding a resolved loss episode the leader's
    /// snapshot does not carry (stripped to the pre-#1608 shape, exactly as in
    /// the ordinary-adoption test above). Returns the episode's instance.
    fn diverged_receiver_log(dir: &std::path::Path) -> Key {
        let (mut journal, _recovery) = Journal::open_segmented(dir).expect("open segmented");
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let events = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();
        let fresh = journal
            .engine()
            .orphan_incident_stamp(key, OrphanKind::Resident)
            .expect("stamp the report");
        let events = journal
            .apply_synced(Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(fresh),
            })
            .unwrap();
        let incident_key = events
            .iter()
            .find_map(|e| match e {
                Event::VariablesLostQuarantined { incident_key, .. } => Some(*incident_key),
                _ => None,
            })
            .expect("quarantines");
        let _ = journal
            .apply_synced(Command::ResolveIncident { incident_key })
            .unwrap();
        key
    }

    /// #1608 review (divergence-recovery arm): a recovery-only receiver's
    /// local journal is KNOWN-DIVERGED (#1701), so its retained prefix is not
    /// the verified committed prefix the leader snapshotted. Adoption must
    /// SKIP the receiver-local backfill — importing the diverged journal's
    /// supersedes/settlements into the authoritative snapshot could trigger a
    /// false loss report or suppress a valid one, and then checkpoint the
    /// altered maps as the recovery base.
    #[test]
    fn snapshot_adoption_skips_the_local_backfill_during_divergence_recovery() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-adopt-diverged-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let key = diverged_receiver_log(&dir);

        // Reopen the receiver over the diverged retained log and adopt the
        // leader's authoritative snapshot with divergence-recovery mode set —
        // exactly what `bootstrap_recovery_receiver` arranges (#1701).
        let (mut receiver, recovery) = Journal::open_segmented(&dir).expect("reopen receiver");
        receiver.set_divergence_recovery(true);
        let mut stripped = receiver.engine_snapshot();
        stripped.state.settled_orphan_episodes.clear();
        stripped.raft_applied = Some((42, "raft-state".to_string()));
        let permit = recovery
            .shared
            .try_checkpoint_permit()
            .expect("checkpoint gate free");
        receiver
            .adopt_snapshot_as_base(stripped, Some(&permit))
            .expect("adoption publishes the new base");
        drop(permit);

        let state = receiver.engine().state();
        assert!(
            state.settled_orphan_episodes.is_empty(),
            "the diverged journal's retained prefix is NOT folded into the authoritative snapshot"
        );
        assert!(
            state.pending_orphan_supersedes.is_empty(),
            "no receiver-local supersede is imported either"
        );
        assert!(receiver.instance(key).is_some(), "no data loss");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1608 review: the backfill floor raised at divergence-recovery
    /// adoption keeps the diverged pre-recovery prefix (still in the sealed
    /// segments / cold archive) out of every LATER backfill — an ordinary
    /// adoption after recovery ends, and a restart.
    #[test]
    fn diverged_history_stays_fenced_after_divergence_recovery_ends() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-adopt-diverged-later-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let key = diverged_receiver_log(&dir);

        // Reopen the receiver over the diverged retained log and adopt the
        // leader's authoritative snapshot with divergence-recovery mode set —
        // exactly what `bootstrap_recovery_receiver` arranges (#1701).
        let (mut receiver, recovery) = Journal::open_segmented(&dir).expect("reopen receiver");
        receiver.set_divergence_recovery(true);
        let mut stripped = receiver.engine_snapshot();
        stripped.state.settled_orphan_episodes.clear();
        stripped.raft_applied = Some((42, "raft-state".to_string()));
        let permit = recovery
            .shared
            .try_checkpoint_permit()
            .expect("checkpoint gate free");
        receiver
            .adopt_snapshot_as_base(stripped, Some(&permit))
            .expect("adoption publishes the new base");
        drop(permit);

        let state = receiver.engine().state();
        assert!(
            state.settled_orphan_episodes.is_empty(),
            "the diverged journal's retained prefix is NOT folded into the authoritative snapshot"
        );
        assert!(
            state.pending_orphan_supersedes.is_empty(),
            "no receiver-local supersede is imported either"
        );
        assert!(receiver.instance(key).is_some(), "no data loss");

        // Recovery ends (the Raft layer clears the mode with the marker) and
        // the member applies new entries as a normal replica. The diverged
        // events are still on disk in the sealed segments.
        receiver.set_divergence_recovery(false);
        let _ = receiver
            .apply_synced(Command::create_instance("demo"))
            .unwrap();

        // A LATER ordinary adoption of a pre-#1608 snapshot must still not
        // fold the diverged resolved episode back in.
        let mut stripped = receiver.engine_snapshot();
        stripped.state.settled_orphan_episodes.clear();
        stripped.raft_applied = Some((43, "raft-state".to_string()));
        let permit = recovery
            .shared
            .try_checkpoint_permit()
            .expect("checkpoint gate free");
        receiver
            .adopt_snapshot_as_base(stripped, Some(&permit))
            .expect("ordinary adoption publishes the new base");
        drop(permit);
        let state = receiver.engine().state();
        assert!(
            state.settled_orphan_episodes.is_empty(),
            "a later ordinary adoption never imports the diverged resolved episode"
        );
        assert!(state.pending_orphan_supersedes.is_empty());
        drop(receiver);
        drop(recovery);

        // Nor does a restart's recovery backfill.
        let (reopened, _recovery) = Journal::open_segmented(&dir).expect("restart");
        assert!(
            reopened.engine().state().settled_orphan_episodes.is_empty(),
            "restart recovery never imports the diverged resolved episode"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4500 review: a divergence-recovery adoption killed after its rebase
    /// floor is finished at boot WITH its backfill fence, so the diverged
    /// history is not folded into the adopted state there either.
    #[test]
    fn an_interrupted_divergence_adoption_keeps_the_diverged_history_fenced() {
        for step in [BaseStep::Floor, BaseStep::Varstore, BaseStep::Snapshot] {
            let dir = std::env::temp_dir().join(format!(
                "nanobpmn-adopt-diverged-kill-{step:?}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let key = diverged_receiver_log(&dir);
            {
                let (mut receiver, recovery) =
                    Journal::open_segmented(&dir).expect("reopen receiver");
                receiver.set_divergence_recovery(true);
                let mut stripped = receiver.engine_snapshot();
                stripped.state.settled_orphan_episodes.clear();
                stripped.raft_applied = Some((42, "raft-state".to_string()));
                let permit = recovery
                    .shared
                    .try_checkpoint_permit()
                    .expect("checkpoint gate free");
                FAIL_AFTER_BASE_STEP.with(|f| f.set(Some(step)));
                let res = receiver.adopt_snapshot_as_base(stripped, Some(&permit));
                FAIL_AFTER_BASE_STEP.with(|f| f.set(None));
                assert!(res.is_err(), "{step:?}: injected crash");
            }
            for boot in 1..=2 {
                let (reopened, _recovery) = Journal::open_segmented(&dir).expect("restart");
                let state = reopened.engine().state();
                assert!(reopened.instance(key).is_some(), "{step:?}: boot {boot}");
                assert!(
                    state.settled_orphan_episodes.is_empty(),
                    "{step:?}: boot {boot}: the diverged resolved episode was imported"
                );
                assert!(state.pending_orphan_supersedes.is_empty(), "{step:?}");
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A unique on-disk spill-store path, so a test can close and **reopen** the
    /// store exactly as a process restart does (an in-memory store cannot model
    /// the boot path).
    fn restart_store_path(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-spill-restart-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("var-spill.sqlite")
    }

    /// Spills `n` demo instances' variables (`data = "payload-<i>"`) to a
    /// file-backed store at `path`, returning the journal and the instance keys.
    fn spilled_journal(path: &std::path::Path, n: usize) -> (Journal, Vec<Key>) {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(path)).unwrap());
        journal.set_spill(store, 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut keys = Vec::new();
        for i in 0..n {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("data".to_string(), Value::Str(format!("payload-{i}")));
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        journal.force_spill_scan();
        for key in &keys {
            assert!(
                journal.engine.is_variables_spilled(*key),
                "precondition: spilled"
            );
        }
        (journal, keys)
    }

    /// [`spilled_journal`] over a DURABLE journal at `journal_path` (#1608
    /// restart regressions): every command's events are fsynced before its
    /// commit resolves, so dropping the journal and reopening `journal_path`
    /// replays exactly the surviving durable history — the real crash window.
    fn spilled_durable_journal(
        journal_path: &std::path::Path,
        spill_path: &std::path::Path,
        n: usize,
    ) -> (Journal, Vec<Key>) {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::open(journal_path).unwrap();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(spill_path)).unwrap());
        journal.set_spill(store, 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut keys = Vec::new();
        for i in 0..n {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("data".to_string(), Value::Str(format!("payload-{i}")));
            let (events, commit) = journal
                .apply_command(Command::create_instance_with("demo", vars))
                .unwrap();
            commit.blocking_wait();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        journal.force_spill_scan();
        for key in &keys {
            assert!(
                journal.engine.is_variables_spilled(*key),
                "precondition: spilled"
            );
        }
        (journal, keys)
    }

    /// Boots a fresh journal over a **reopened** store at `path` and restores
    /// `snapshot` into it — the snapshot-recovery boot path (#1331).
    fn reboot_from(
        path: &std::path::Path,
        snapshot: nanobpmn_engine_core::EngineSnapshot,
    ) -> Journal {
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(path)).unwrap());
        journal.set_spill(store, usize::MAX);
        journal
            .restore_engine_from_snapshot(snapshot)
            .expect("restore");
        journal
    }

    fn assert_jobs_carry_payloads(journal: &mut Journal, n: usize) {
        use nanobpmn_engine_core::Value;

        let activated = journal.activate_jobs("demo-work", "w", n, 60_000, 0);
        assert_eq!(activated.len(), n, "every recovered job activates");
        let mut seen: Vec<String> = activated
            .iter()
            .map(|job| match job.variables.get("data") {
                Some(Value::Str(s)) => s.clone(),
                other => panic!(
                    "job {} activated without its spilled variables (got {other:?}) — #1331",
                    job.key
                ),
            })
            .collect();
        seen.sort();
        let mut want: Vec<String> = (0..n).map(|i| format!("payload-{i}")).collect();
        want.sort();
        assert_eq!(seen, want);
    }

    // #1331: a classic (full-variable) snapshot cut while instances are spilled
    // must be self-contained — it carries the real payloads, not the empty
    // placeholders — so a restart recovers every variable.
    #[test]
    fn classic_snapshot_of_spilled_instances_survives_restart() {
        let path = restart_store_path("snapshot");
        let (journal, keys) = spilled_journal(&path, 3);

        let snapshot = journal.engine_snapshot();
        for key in &keys {
            let inst = snapshot
                .state
                .instances
                .get(key)
                .expect("instance in snapshot");
            assert!(
                !inst.variables_spilled && inst.variables.contains_key("data"),
                "snapshot must carry the spilled payload, not a placeholder"
            );
        }
        // Spilled-ness is a live-memory artefact: capturing a snapshot must not
        // rehydrate (or consume the row of) the live instance.
        for key in &keys {
            assert!(
                journal.engine.is_variables_spilled(*key),
                "live state untouched"
            );
        }
        drop(journal);

        let mut rebooted = reboot_from(&path, snapshot);
        assert_jobs_carry_payloads(&mut rebooted, 3);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1331: a snapshot written by an older engine (placeholders + spilled flag)
    // must still recover: booting must not destroy the spill rows that recovered
    // state references.
    #[test]
    fn legacy_placeholder_snapshot_recovers_from_spill_rows_after_restart() {
        let path = restart_store_path("legacy");
        let (journal, _keys) = spilled_journal(&path, 2);
        // The pre-fix capture: a raw state clone with placeholders.
        let legacy = journal.engine.snapshot();
        drop(journal);

        let mut rebooted = reboot_from(&path, legacy);
        assert_jobs_carry_payloads(&mut rebooted, 2);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1331: a cold-spilled (wholly off-heap) instance must be in the snapshot,
    // or it silently vanishes on restart.
    #[test]
    fn classic_snapshot_includes_cold_spilled_instances() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        assert!(
            journal.force_cold_spill_all() >= 1,
            "precondition: went cold"
        );
        assert!(journal.instance(key).is_none(), "precondition: off-heap");

        let snapshot = journal.engine_snapshot();
        assert!(
            snapshot.state.instances.contains_key(&key),
            "cold instance must be folded into the snapshot"
        );
        assert!(
            snapshot.state.jobs.values().any(|j| j.instance_key == key),
            "its jobs too"
        );
        assert_eq!(journal.cold_count(), 1, "live cold state untouched");

        let mut rebooted = Journal::in_memory();
        rebooted
            .restore_engine_from_snapshot(snapshot)
            .expect("restore");
        assert!(rebooted.instance(key).is_some(), "recovered after restart");
        assert_eq!(
            rebooted.activate_jobs("demo-work", "w", 1, 60_000, 0).len(),
            1
        );
    }

    // #1331 defect-class guard: spill is a live-memory artefact and must be
    // invisible to snapshots. Whatever mix of variable spill and cold spill is in
    // effect, `engine_snapshot` must capture the same instances, jobs and
    // variables as an identical journal that never spilled.
    #[test]
    fn snapshot_is_invariant_under_variable_and_cold_spill() {
        use nanobpmn_engine_core::Value;

        // Two batches of two instances; `between` runs after the first batch.
        fn drive(journal: &mut Journal, between: fn(&mut Journal)) -> Vec<Key> {
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let mut keys = Vec::new();
            for i in 0..4 {
                if i == 2 {
                    between(journal);
                }
                let mut vars = std::collections::BTreeMap::new();
                vars.insert("data".to_string(), Value::Str(format!("p{i}")));
                vars.insert("n".to_string(), Value::Int(i));
                let events = journal
                    .apply_synced(Command::create_instance_with("demo", vars))
                    .unwrap();
                keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
            }
            keys
        }
        /// (instance key, sorted (name, value) variables, sorted job keys).
        type InstanceView = (Key, Vec<(String, String)>, Vec<Key>);
        fn view(snap: &nanobpmn_engine_core::EngineSnapshot) -> Vec<InstanceView> {
            let mut out: Vec<_> = snap
                .state
                .instances
                .values()
                .map(|inst| {
                    assert!(!inst.variables_spilled, "no placeholder in a snapshot");
                    let mut vars: Vec<(String, String)> = inst
                        .variables
                        .iter()
                        .map(|(k, v)| (k.clone(), format!("{v:?}")))
                        .collect();
                    vars.sort();
                    let mut jobs: Vec<Key> = snap
                        .state
                        .jobs
                        .values()
                        .filter(|j| j.instance_key == inst.key)
                        .map(|j| j.key)
                        .collect();
                    jobs.sort();
                    (inst.key, vars, jobs)
                })
                .collect();
            out.sort();
            out
        }

        let mut resident = Journal::in_memory();
        let keys = drive(&mut resident, |_| {});
        let expected = view(&resident.engine_snapshot());

        let mut spilled = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        spilled.set_spill(Arc::clone(&store), usize::MAX);
        spilled.set_cold_spill(Arc::clone(&store), u64::MAX, u64::MAX);
        // First batch goes wholly cold; the second has its variables shed.
        let spilled_keys = drive(&mut spilled, |j| {
            assert_eq!(
                j.force_cold_spill_all(),
                2,
                "precondition: first batch cold"
            );
        });
        assert_eq!(spilled_keys, keys);
        spilled.set_spill(store, 0);
        spilled.force_spill_scan();
        assert_eq!(spilled.cold_count(), 2);
        for key in &keys[2..] {
            assert!(
                spilled.engine.is_variables_spilled(*key),
                "second batch spilled"
            );
        }

        assert_eq!(view(&spilled.engine_snapshot()), expected);
    }

    // #1337 defect-class guard: the streaming/sidecar capture must produce the
    // SAME logical snapshot as the folding capture (every instance, every
    // variable) — spill is invisible either way — while never folding the whole
    // cold set into one in-memory `EngineSnapshot`. This drives a journal with a
    // mix of cold-spilled and variable-spilled instances through
    // `write_streaming_snapshot_to`, restores it by streaming, and asserts the
    // rebuilt engine matches a never-spilled twin.
    #[test]
    fn streaming_snapshot_is_invariant_under_variable_and_cold_spill() {
        use nanobpmn_engine_core::Value;

        fn drive(journal: &mut Journal, between: fn(&mut Journal)) -> Vec<Key> {
            let _ = journal
                .apply_synced(Command::DeployProcess(demo()))
                .unwrap();
            let mut keys = Vec::new();
            for i in 0..4 {
                if i == 2 {
                    between(journal);
                }
                let mut vars = std::collections::BTreeMap::new();
                vars.insert("data".to_string(), Value::Str(format!("p{i}")));
                vars.insert("n".to_string(), Value::Int(i));
                let events = journal
                    .apply_synced(Command::create_instance_with("demo", vars))
                    .unwrap();
                keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
            }
            keys
        }
        type InstanceView = (Key, Vec<(String, String)>, Vec<Key>);
        fn view(snap: &nanobpmn_engine_core::EngineSnapshot) -> Vec<InstanceView> {
            let mut out: Vec<_> = snap
                .state
                .instances
                .values()
                .map(|inst| {
                    assert!(!inst.variables_spilled, "no placeholder in a snapshot");
                    let mut vars: Vec<(String, String)> = inst
                        .variables
                        .iter()
                        .map(|(k, v)| (k.clone(), format!("{v:?}")))
                        .collect();
                    vars.sort();
                    let mut jobs: Vec<Key> = snap
                        .state
                        .jobs
                        .values()
                        .filter(|j| j.instance_key == inst.key)
                        .map(|j| j.key)
                        .collect();
                    jobs.sort();
                    (inst.key, vars, jobs)
                })
                .collect();
            out.sort();
            out
        }

        let mut resident = Journal::in_memory();
        let keys = drive(&mut resident, |_| {});
        let expected = view(&resident.engine_snapshot());

        // The spilled twin: first batch wholly cold, second batch variable-spilled.
        let mut spilled = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        spilled.set_spill(Arc::clone(&store), usize::MAX);
        spilled.set_cold_spill(Arc::clone(&store), u64::MAX, u64::MAX);
        let spilled_keys = drive(&mut spilled, |j| {
            assert_eq!(
                j.force_cold_spill_all(),
                2,
                "precondition: first batch cold"
            );
        });
        assert_eq!(spilled_keys, keys);
        spilled.set_spill(store, 0);
        spilled.force_spill_scan();
        assert_eq!(spilled.cold_count(), 2);
        for key in &keys[2..] {
            assert!(
                spilled.engine.is_variables_spilled(*key),
                "second batch spilled"
            );
        }

        // Capture via the streaming sidecar. The cold instances must NOT become
        // resident as a side effect (the whole point of #1337).
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-stream-snap-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("snapshot.stream.bin");
        spilled
            .write_streaming_snapshot_to(&path, "{\"format_version\":3}", 0)
            .expect("streaming capture succeeds");
        assert_eq!(
            spilled.cold_count(),
            2,
            "cold instances stayed off-heap through the streaming capture"
        );

        // Restore by streaming, rebuilding a full EngineSnapshot one instance at
        // a time, and confirm it is logically identical to the never-spilled twin.
        let mut control: Option<nanobpmn_engine_core::EngineSnapshot> = None;
        let mut restored = Vec::new();
        crate::snapstream::read_streaming_snapshot(
            &path,
            |c, _| control = Some(c),
            |snap| restored.push(snap),
        )
        .expect("streaming restore");
        let mut snap = control.expect("control frame present");
        for is in restored {
            nanobpmn_engine_core::restore_instance_snapshot(&mut snap.state, is);
        }
        assert_eq!(view(&snap), expected);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Drains `rx` until a projection fence arrives, returning how many events
    /// the exporter channel carried ahead of it (#2395).
    fn events_ahead_of_fence(rx: &Receiver<ExportBatch>) -> usize {
        let mut ahead = 0;
        loop {
            let batch = rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the fence reaches the exporter channel");
            if let Some(fence) = batch.fence {
                assert!(batch.events.is_empty(), "a fence carries no events");
                let _ = fence.send(());
                return ahead;
            }
            ahead += batch.events.len();
        }
    }

    /// Polls a fence until it settles (bounded): `Ok` once released, `Err`
    /// once its sender was dropped. Panics if it never settles.
    fn fence_outcome(mut fence: oneshot::Receiver<()>) -> Result<(), ()> {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            match fence.try_recv() {
                Ok(()) => return Ok(()),
                Err(oneshot::error::TryRecvError::Closed) => return Err(()),
                Err(oneshot::error::TryRecvError::Empty) => {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        panic!("the fence never settled");
    }

    /// #2395: a projection fence trails every event the journal persisted
    /// before it on the exporter channel (in-memory / non-shared path), and
    /// its receiver resolves once the exporter releases it.
    #[test]
    fn projection_fence_trails_persisted_events_in_memory() {
        let mut j = Journal::in_memory();
        assert!(
            j.projection_fence().is_none(),
            "no exporter wired: nothing to wait for"
        );
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        j.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        let events = j.apply_synced(Command::DeployProcess(demo())).unwrap();
        let fence = j.projection_fence().expect("an exporter is wired");
        assert_eq!(events_ahead_of_fence(&rx), events.len());
        assert_eq!(
            fence_outcome(fence),
            Ok(()),
            "the exporter released the fence"
        );
    }

    /// #4706 review: a hard-paused exporter holds every marker until resume,
    /// so a fence taken during the pause is refused, never enqueued: repeated
    /// callers would otherwise grow the held suffix without any new write.
    #[test]
    fn projection_fence_is_refused_and_not_enqueued_while_hard_paused() {
        use nanobpmn_engine_core::ExportingPhase;
        let mut j = Journal::in_memory();
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        j.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        for (revision, phase, enqueued) in [
            (1, ExportingPhase::Paused, false),
            (2, ExportingPhase::SoftPaused, true),
            (3, ExportingPhase::Paused, false),
            (4, ExportingPhase::Exporting, true),
        ] {
            j.apply_synced(Command::SetExportingPhase { phase, revision })
                .unwrap();
            while rx.try_recv().is_ok() {}
            let fence = j.projection_fence().expect("an exporter is wired");
            assert_eq!(rx.try_recv().is_ok(), enqueued, "{phase:?}");
            if !enqueued {
                assert!(fence_outcome(fence).is_err(), "never 'projected'");
            }
        }
    }

    /// Takes `MAX + 10` fences whose waiters give up at once, while the
    /// exporter behind `rx` drains nothing: only `MAX` markers may be queued,
    /// the rest are refused as "not projected", and draining re-admits fences.
    fn assert_fences_are_bounded(j: &Journal, rx: &Receiver<ExportBatch>) {
        const MAX: usize = MAX_OUTSTANDING_PROJECTION_FENCES;
        for _ in 0..MAX {
            drop(j.projection_fence().expect("an exporter is wired"));
        }
        for _ in 0..10 {
            let refused = j.projection_fence().expect("an exporter is wired");
            assert!(fence_outcome(refused).is_err(), "never 'projected'");
        }
        for _ in 0..MAX {
            let batch = rx
                .recv_timeout(Duration::from_secs(10))
                .expect("every admitted fence reaches the exporter");
            assert!(batch.fence.is_some());
        }
        assert!(
            rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "no fence past the cap is queued"
        );
        let fence = j.projection_fence().expect("an exporter is wired");
        assert_eq!(events_ahead_of_fence(rx), 0);
        assert_eq!(fence_outcome(fence), Ok(()), "a drained queue admits again");
    }

    /// #4706 review: an exporter stuck retrying a failing export drains
    /// nothing, so fences whose waiters timed out must not pile up.
    #[test]
    fn projection_fences_are_bounded_while_the_exporter_drains_nothing() {
        let mut j = Journal::in_memory();
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        j.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        assert_fences_are_bounded(&j, &rx);
    }

    /// The same bound where markers ride the shared writer's queue.
    #[test]
    fn projection_fences_are_bounded_on_the_shared_writer() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-journal-4706-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let (writer, recovery) = SharedWriter::open_segmented(&dir, &[0], 1, None).unwrap();
            let mut engines: BTreeMap<u64, nanobpmn_engine_core::Engine> =
                recovery.engines.into_iter().collect();
            let mut j = Journal::from_engine_shared(0, engines.remove(&0).unwrap(), true, &writer);
            let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
            j.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            assert_fences_are_bounded(&j, &rx);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2395: on the shared multi-partition writer the fence rides the
    /// writer queue, so it reaches the exporter only after every write queued
    /// ahead of it was forwarded (in log order). A fence whose exporter is
    /// gone resolves as an error, never as "projected".
    #[test]
    fn projection_fence_trails_writes_on_the_shared_writer() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-journal-2395-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let (writer, recovery) = SharedWriter::open_segmented(&dir, &[0], 1, None).unwrap();
            let mut engines: BTreeMap<u64, nanobpmn_engine_core::Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = Journal::from_engine_shared(0, engines.remove(&0).unwrap(), true, &writer);
            let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
            j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            let events = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            let fence = j0.projection_fence().expect("an exporter is wired");
            assert_eq!(events_ahead_of_fence(&rx), events.len());
            assert_eq!(
                fence_outcome(fence),
                Ok(()),
                "the exporter released the fence"
            );

            let fence = j0.projection_fence().expect("an exporter is wired");
            drop(rx);
            // The writer forwards asynchronously; once it tried, the
            // receiver-less channel dropped the fence.
            assert!(
                fence_outcome(fence).is_err(),
                "a dropped fence is never 'projected'"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2589 review: on the shared multi-partition writer the snapshot
    /// adoption's reconcile marker rides the writer queue like a projection
    /// fence. The writer acks a write BEFORE forwarding its events, so a marker
    /// sent straight to the exporter channel could overtake a pre-adoption
    /// write, and the exporter would then project those older events over the
    /// adopted state. The adoption also leaves a durable "reconcile pending"
    /// marker for a restart before the exporter reconciles.
    #[test]
    fn adoption_marker_trails_pending_writes_on_the_shared_writer() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-journal-2589-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let captured = {
                let mut src = Journal::in_memory_partition(0);
                let _ = src.apply_synced(Command::DeployProcess(demo())).unwrap();
                let _ = src.apply_synced(Command::create_instance("demo")).unwrap();
                src.engine_snapshot()
            };
            let (writer, recovery) = SharedWriter::open_segmented(&dir, &[0], 1, None).unwrap();
            let mut engines: BTreeMap<u64, nanobpmn_engine_core::Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = Journal::from_engine_shared(0, engines.remove(&0).unwrap(), true, &writer);
            let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
            j0.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            // Several pre-adoption writes still in the writer's queue.
            let mut commits = Vec::new();
            for _ in 0..8 {
                let (_, commit) = j0
                    .apply_command(Command::DeployProcess(demo()))
                    .expect("deploy");
                commits.push(commit);
            }
            j0.restore_engine_from_snapshot(captured).expect("restore");
            for commit in commits {
                commit.blocking_wait();
            }
            let mut events_before_marker = 0usize;
            let marker = loop {
                let batch = rx
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect("the adoption marker reaches the exporter");
                if batch.adopted_state.is_some() {
                    break batch;
                }
                events_before_marker += 1;
            };
            assert_eq!(
                events_before_marker, 8,
                "every pre-adoption write must reach the exporter before the marker"
            );
            let pending = marker
                .reseed_pending
                .as_ref()
                .expect("a durable journal persists the reconcile-pending marker");
            assert!(pending.exists());
            assert_eq!(
                crate::seglog::pending_reseeds(&dir, 0).unwrap(),
                vec![pending.clone()]
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1487 RED/GREEN: a lean variable spill taken while a Raft entry is being
    /// applied (before its frame is durable) must not reach the variables
    /// recovery loads. Crash with the frame torn (never written), restart lean:
    /// the recovered variables must be the pre-entry state, so openraft's
    /// re-apply of the entry leaves them equal to a peer that applied it once.
    #[test]
    fn lean_spill_before_raft_entry_is_durable_does_not_double_apply() {
        use nanobpmn_engine_core::Value;

        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-journal-1487-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let varstore = Arc::new(crate::varstore::VarStore::open(None).unwrap());
        let (export_tx, _export_rx) = std::sync::mpsc::channel::<ExportBatch>();
        let counter = |vars: &BTreeMap<String, Value>| match vars.get("counter") {
            Some(Value::Int(n)) => *n,
            other => panic!("counter missing: {other:?}"),
        };

        let key = {
            let (writer, recovery) =
                SharedWriter::open_segmented(&dir, &[0], 1, Some(&varstore)).unwrap();
            let mut engines: BTreeMap<u64, nanobpmn_engine_core::Engine> =
                recovery.engines.into_iter().collect();
            let mut j0 = Journal::from_engine_shared(0, engines.remove(&0).unwrap(), true, &writer);
            j0.set_exporter(export_tx.clone(), Arc::new(AtomicU64::new(0)));
            j0.set_varstore(Arc::clone(&varstore));
            let _ = j0.apply_synced(Command::DeployProcess(demo())).unwrap();
            let mut init = BTreeMap::new();
            init.insert("counter".to_string(), Value::Int(1));
            let (events, commit) = j0
                .apply_command(Command::create_instance_with("demo", init))
                .unwrap();
            commit.blocking_wait();
            let key = events.iter().find_map(|e| e.instance_key()).unwrap();

            // Lean checkpoint (capture + store checkpoint + snapshot publish).
            let (snap, covered, upserts, forgets) = j0.snapshot_and_rotate_lean().unwrap();
            let ups: Vec<(Key, &BTreeMap<String, Value>)> =
                upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
            varstore.checkpoint(0, covered, &ups, &forgets).unwrap();
            crate::seglog::write_multi_snapshot_lean(&dir, vec![(0, covered, snap)], &varstore)
                .unwrap();

            // Apply a Raft entry that increments the counter, and spill the
            // instance mid-apply (as the per-command cap / pressure sweep does).
            j0.begin_raft_entry();
            let mut inc = BTreeMap::new();
            inc.insert("counter".to_string(), Value::Int(2));
            let _ = j0
                .apply_command_at(Command::set_variables(key, inc), 0)
                .unwrap();
            assert_eq!(
                j0.shed_variables(0),
                1,
                "precondition: the instance spilled"
            );
            // Crash before the entry's frame is durable: it is never written
            // (equivalent to a torn frame, which recovery drops whole).
            key
        };

        let recovery = crate::seglog::recover_multi(&dir, &[0], 1, Some(&varstore)).unwrap();
        let engines: BTreeMap<u64, nanobpmn_engine_core::Engine> =
            recovery.engines.into_iter().collect();
        let recovered = counter(&engines[&0].instance(key).unwrap().variables);
        // openraft re-applies the entry (an increment of the recovered value);
        // a peer applied it exactly once: 1 -> 2.
        assert_eq!(
            recovered + 1,
            2,
            "entry double-applied: recovered counter {recovered}"
        );
        assert_eq!(
            varstore.try_get(key).unwrap().map(|v| counter(&v)),
            Some(1),
            "the non-durable spill row was discarded on recovery"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #3579: capture validation reads nothing on the engine actor until a
    /// streaming write signals a key; then it re-peeks only that key. A
    /// signalled row that is present costs one read and quarantines nothing.
    #[test]
    fn capture_repeeks_only_signalled_keys() {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let varstore = Arc::new(crate::varstore::VarStore::open(None).unwrap());
        let spill = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_varstore(Arc::clone(&varstore));
        journal.set_spill(spill, 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut keys = Vec::new();
        for i in 0..3 {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("data".to_string(), Value::Str(format!("p-{i}")));
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        journal.force_spill_scan();
        assert!(journal.instance(keys[0]).unwrap().variables_spilled);

        let before = journal.offheap_validation_reads();
        assert_eq!(journal.validate_offheap_for_streaming(), Some(Vec::new()));
        assert_eq!(
            journal.offheap_validation_reads(),
            before,
            "no signal, no reads"
        );

        journal.offheap_validated.signal.raise(keys[1]);
        assert_eq!(journal.validate_offheap_for_streaming(), Some(Vec::new()));
        assert_eq!(
            journal.offheap_validation_reads() - before,
            1,
            "only the signalled key is re-peeked"
        );
        assert!(journal.quarantined_orphans().is_empty());
        assert!(
            journal.offheap_validated.signal.take().is_empty(),
            "the signal is consumed"
        );
    }

    /// #3579: a signalled key whose row is definitively absent triggers the
    /// full sweep in the same capture, quarantining EVERY lost row (not one
    /// row per tick), including lost rows the writer never reached.
    #[test]
    fn signalled_absent_row_sweeps_and_quarantines_every_lost_row() {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let varstore = Arc::new(crate::varstore::VarStore::open(None).unwrap());
        let spill = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_varstore(Arc::clone(&varstore));
        journal.set_spill(spill, 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut keys = Vec::new();
        for i in 0..3 {
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("data".to_string(), Value::Str(format!("p-{i}")));
            let events = journal
                .apply_synced(Command::create_instance_with("demo", vars))
                .unwrap();
            keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
        }
        journal.force_spill_scan();
        // Lose every pending spill row (none were made durable).
        varstore.discard_pending(&[0]).unwrap();

        // The writer failed on the first key only (it stops at the first).
        journal.offheap_validated.signal.raise(keys[0]);
        let before = journal.offheap_validation_reads();
        assert!(
            journal.validate_offheap_for_streaming().is_some(),
            "a local capture quarantines, it does not abort"
        );
        assert!(
            journal.offheap_validation_reads() - before > 1,
            "the absence escalated to the full sweep"
        );
        for key in &keys {
            assert!(
                journal.quarantined_orphans().contains(key),
                "lost row {key} quarantined in this capture"
            );
            assert!(!journal.instance(*key).unwrap().variables_spilled);
        }
    }

    // #1331 (lean path): a cold-spilled (wholly off-heap) instance must survive a
    // restart from a LEAN checkpoint too. Lean mode and cold spill are configured
    // independently, so they co-occur; `snapshot_control_only` omits the cold
    // instance and nothing rebuilds the cold table at boot, so without folding it
    // into the lean checkpoint it silently vanishes. The fold routes its control
    // state into the snapshot and its variables through the var-store delta.
    #[test]
    fn lean_checkpoint_includes_cold_spilled_instances() {
        use nanobpmn_engine_core::Value;

        let mut journal = Journal::in_memory();
        let varstore = Arc::new(crate::varstore::VarStore::open(None).unwrap());
        let cold_store = Arc::new(crate::varspill::VarSpillStore::open(None).unwrap());
        journal.set_varstore(Arc::clone(&varstore));
        journal.set_cold_spill(cold_store, 1, 0);

        let _ = journal
            .apply_synced(Command::DeployProcess(demo()))
            .unwrap();
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("data".to_string(), Value::Str("cold-payload".to_string()));
        let events = journal
            .apply_synced(Command::create_instance_with("demo", vars))
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();

        // Shed the whole instance to the cold tier.
        assert!(
            journal.force_cold_spill_all() >= 1,
            "precondition: went cold"
        );
        assert!(journal.instance(key).is_none(), "precondition: off-heap");
        assert_eq!(journal.cold_count(), 1);

        // Cut a lean checkpoint: the cold instance's CONTROL state lands in the
        // snapshot (variable-free), its variables in the upsert delta.
        let (snap, cold_upserts, cold_orphans) = journal
            .lean_snapshot_and_cold_upserts()
            .expect("cold fold succeeds");
        assert!(
            cold_orphans.is_empty(),
            "a healthy cold row is not an orphan"
        );
        let inst = snap
            .state
            .instances
            .get(&key)
            .expect("cold instance folded into the lean snapshot");
        assert!(
            inst.variables.is_empty(),
            "lean snapshot stays variable-free"
        );
        assert!(
            snap.state.jobs.values().any(|j| j.instance_key == key),
            "its jobs are folded in too"
        );
        let folded_vars = cold_upserts
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| Arc::clone(v))
            .expect("cold instance variables routed through the upsert delta");
        assert_eq!(
            folded_vars.get("data"),
            Some(&Value::Str("cold-payload".to_string()))
        );

        // Persist the delta to the authoritative store (as the checkpoint loop
        // does), then recover: from_snapshot + install_variables(store).
        let ups: Vec<(Key, &BTreeMap<String, Value>)> =
            cold_upserts.iter().map(|(k, v)| (*k, v.as_ref())).collect();
        varstore.checkpoint(0, 1, &ups, &[]).unwrap();

        let mut rebooted = Journal::in_memory();
        rebooted.set_varstore(Arc::clone(&varstore));
        rebooted
            .restore_engine_from_snapshot(snap)
            .expect("restore");
        if let Some(stored) = varstore.try_get(key).unwrap() {
            rebooted.engine.install_variables(key, stored);
        }

        assert!(
            rebooted.instance(key).is_some(),
            "cold instance recovered after a lean restart"
        );
        let activated = rebooted.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(activated.len(), 1, "recovered job activates");
        assert_eq!(
            activated[0].variables.get("data"),
            Some(&Value::Str("cold-payload".to_string())),
            "job activates with its variables — #1331 lean path"
        );
    }

    // ---- #1388: rehydration must never destroy an unreadable row nor drop an
    // instance / hand out a job with empty variables. ----

    fn raw_row_count(path: &std::path::Path, table: &str, key: Key) -> i64 {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE key = ?1"),
            [key as i64],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn corrupt_row(path: &std::path::Path, table: &str, col: &str, key: Key) {
        let conn = rusqlite::Connection::open(path).unwrap();
        let n = conn
            .execute(
                &format!("UPDATE {table} SET {col} = 'not-json{{' WHERE key = ?1"),
                [key as i64],
            )
            .unwrap();
        assert_eq!(n, 1, "precondition: row to corrupt exists");
    }

    /// A journal whose single demo instance is cold-spilled to a file store.
    fn cold_file_journal(path: &std::path::Path) -> (Journal, Key) {
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        let key = deploy_and_create(&mut journal);
        assert_eq!(journal.force_cold_spill_all(), 1);
        assert!(journal.instance(key).is_none());
        (journal, key)
    }

    #[test]
    fn corrupt_spill_row_withholds_activation_and_keeps_the_row() {
        let path = restart_store_path("corrupt-spill-1388");
        let (mut journal, keys) = spilled_journal(&path, 1);
        corrupt_row(&path, "spill", "vars", keys[0]);

        let jobs = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert!(jobs.is_empty(), "no job handed out with empty variables");
        assert_eq!(raw_row_count(&path, "spill", keys[0]), 1, "row survives");
        assert!(
            journal.engine.is_variables_spilled(keys[0]),
            "still spilled"
        );
        assert!(journal.offheap_read_failures() >= 1, "failure observable");
        assert!(journal.quarantined_orphans().is_empty(), "not an orphan");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn corrupt_spill_row_rejects_migration_as_retryable_and_keeps_the_row() {
        // Migration/modification restore the spilled root before planning (#1374).
        // An UNREADABLE row must fail closed exactly like activation (#1388):
        // reject as retryable, never run against an instance missing its
        // variables, never destroy the row.
        let path = restart_store_path("corrupt-spill-migrate-1374");
        let (mut journal, keys) = spilled_journal(&path, 1);
        corrupt_row(&path, "spill", "vars", keys[0]);

        let result = journal.apply_command(Command::migrate_instance(keys[0], 0, Vec::new()));
        assert!(
            matches!(
                result,
                Err(EngineError::InstanceUnavailable { instance_key }) if instance_key == keys[0]
            ),
            "migration of an unreadable spilled instance is rejected as retryable"
        );
        assert_eq!(raw_row_count(&path, "spill", keys[0]), 1, "row survives");
        assert!(
            journal.engine.is_variables_spilled(keys[0]),
            "still spilled"
        );
        assert!(journal.quarantined_orphans().is_empty(), "not an orphan");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn resident_activated_job_rehydrates_a_respilled_healthy_instance() {
        // `apply_command_at` re-spills right after activation; the worker-facing
        // guard must rehydrate rather than withhold a healthy job (#1388).
        let path = restart_store_path("respill-guard-1388");
        let (mut journal, keys) = spilled_journal(&path, 1);
        let activated = journal.engine.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(activated.len(), 1, "precondition: activated while spilled");
        assert!(journal.engine.is_variables_spilled(keys[0]));
        let job = journal
            .resident_activated_job(activated[0].key)
            .expect("healthy re-spilled job is rehydrated, not withheld");
        assert!(!journal.engine.is_variables_spilled(keys[0]));
        assert!(
            !job.variables.is_empty(),
            "job carries its restored variables"
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn unreadable_spill_store_withholds_activation() {
        let path = restart_store_path("broken-spill-1388");
        let (mut journal, keys) = spilled_journal(&path, 1);
        break_store(&path);

        let jobs = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert!(jobs.is_empty(), "no job handed out with empty variables");
        assert!(journal.engine.is_variables_spilled(keys[0]));
        assert!(journal.offheap_read_failures() >= 1);
        assert!(journal.quarantined_orphans().is_empty());
        // Nothing handed out through the server-facing guard either.
        let job_key = journal
            .engine
            .state()
            .jobs
            .values()
            .find(|j| j.instance_key == keys[0])
            .map(|j| j.key)
            .unwrap();
        assert!(journal.resident_activated_job(job_key).is_none());
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1384 (review): under replicated (Raft) application the same command
    // applied on two replicas whose spill state differs (one still has the row,
    // the other lost it) must produce identical journals — the orphan replica
    // must NOT mint a VariablesLost incident key / wall-clock timestamp there.
    #[test]
    fn replicated_apply_with_differing_spill_state_is_deterministic() {
        let old_path = restart_store_path("replica-determinism-1384-a");
        let (journal, keys) = spilled_journal(&old_path, 1);
        let snapshot = journal.engine.snapshot();
        drop(journal);
        let empty_path = restart_store_path("replica-determinism-1384-b");

        let mut with_row = reboot_from(&old_path, snapshot.clone());
        let mut orphaned = reboot_from(&empty_path, snapshot);
        with_row.set_replicated_apply(true);
        orphaned.set_replicated_apply(true);

        let (ev_a, _) = with_row
            .apply_command_at(Command::activate_jobs("demo-work", "w", 1, 60_000, 7), 7)
            .unwrap();
        let (ev_b, _) = orphaned
            .apply_command_at(Command::activate_jobs("demo-work", "w", 1, 60_000, 7), 7)
            .unwrap();
        assert_eq!(
            orphaned.quarantined_orphans(),
            vec![keys[0]],
            "loss observed"
        );
        assert_eq!(ev_a, ev_b, "identical replicated events");
        assert!(orphaned.incidents().is_empty(), "no replica-local incident");
        assert_eq!(with_row.incidents().len(), orphaned.incidents().len());
        // The next replicated command mints the same keys on both replicas.
        let (next_a, _) = with_row
            .apply_command_at(Command::create_instance("demo"), 8)
            .unwrap();
        let (next_b, _) = orphaned
            .apply_command_at(Command::create_instance("demo"), 8)
            .unwrap();
        assert_eq!(next_a, next_b, "no replica-local key minted");
        drop((with_row, orphaned));
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(empty_path.parent().unwrap());
    }

    /// Test sink capturing every enqueued orphan key (#1447).
    #[derive(Default)]
    struct RecordingSink {
        enqueued: Mutex<Vec<(Key, OrphanKind)>>,
        /// When `true`, `enqueue_orphan` refuses (simulating a closed channel).
        refuse: std::sync::atomic::AtomicBool,
    }

    impl RecordingSink {
        fn keys(&self) -> Vec<Key> {
            self.enqueued
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|(k, _)| *k)
                .collect()
        }
    }

    impl OrphanSink for RecordingSink {
        fn enqueue_orphan(&self, instance_key: Key, kind: OrphanKind) -> bool {
            if self.refuse.load(Ordering::Relaxed) {
                return false;
            }
            self.enqueued
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((instance_key, kind));
            true
        }
    }

    /// The stamped quarantine the leader would propose for `key` (#1447).
    fn stamped_quarantine(journal: &Journal, key: Key, kind: OrphanKind) -> Command {
        Command::QuarantineOffheapOrphan {
            instance_key: key,
            stamp: journal.engine().orphan_incident_stamp(key, kind),
        }
    }

    // #1447: an orphan detected during replicated apply on the LEADER is handed
    // to the propose channel immediately (never raised inline, so the apply
    // stays deterministic) — but stays in the backlog until its stamped
    // quarantine APPLIES (an enqueue is not a delivery).
    #[test]
    fn replicated_orphan_on_leader_is_enqueued_and_kept_until_applied() {
        let path = restart_store_path("orphan-propose-leader-1447");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(
            journal.quarantined_orphans(),
            vec![keys[0]],
            "loss observed"
        );
        assert!(journal.incidents().is_empty(), "no replica-local incident");
        assert_eq!(
            *sink.enqueued.lock().unwrap_or_else(|e| e.into_inner()),
            vec![(keys[0], OrphanKind::Resident)],
            "the leader hands the orphan (and its kind) to the propose channel"
        );
        assert_eq!(
            journal.orphan_backlog(),
            vec![keys[0]],
            "kept until applied"
        );
        // In flight: a repeat drain does not double-enqueue.
        assert_eq!(journal.drain_orphan_backlog(), 0);

        let command = stamped_quarantine(&journal, keys[0], OrphanKind::Resident);
        let (_events, commit) = journal.apply_command_at(command, 42).unwrap();
        commit.blocking_wait();
        assert_eq!(journal.incidents().len(), 1, "replicated incident applied");
        assert!(journal.orphan_backlog().is_empty(), "settled on apply");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1607 review: when intervening key-minting work supersedes a fresh stamp,
    // the apply emits `OrphanStampSuperseded` and the report must STAY in the
    // backlog — settling it would remove the entry, and the queued retry would
    // then get `None` from `orphan_pending_stamp` and be discarded, losing the
    // loss report. The superseded report stays eligible for a fresh stamp.
    #[test]
    fn superseded_orphan_stamp_keeps_retry_eligible_for_stamping() {
        let path = restart_store_path("orphan-supersede-1607");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        // Detect the loss and park the report (leader: enqueued + in flight).
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "parked");

        // The leader stamps the report at the allocator's current position.
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");

        // Intervening key-minting work commits BEFORE the stamped proposal,
        // advancing the shared allocator past the stamped episode.
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();

        // The stamped proposal now applies SUPERSEDED.
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "the stale stamp journals its supersede: {events:?}"
        );
        assert!(
            !journal.engine.has_active_variables_lost(keys[0]),
            "no incident raised by the superseded proposal"
        );

        // The report is NOT settled: it stays in the backlog, so the queued
        // retry still resolves a FRESH stamp (Some) instead of being discarded
        // (None). This is the regression the #1607 review cited.
        assert_eq!(
            journal.orphan_backlog(),
            vec![keys[0]],
            "a superseded stamp does not settle the report"
        );
        assert!(
            journal
                .orphan_pending_stamp(keys[0], OrphanKind::Resident)
                .is_some(),
            "the retry remains eligible for stamping"
        );
        // The supersede re-drains through the GATED backlog drain (#1607
        // review): exactly ONE retry is queued (the original + the reissue),
        // and a later drain does not queue a duplicate for the same key.
        assert_eq!(
            sink.keys(),
            vec![keys[0], keys[0]],
            "one reissue queued on supersede"
        );
        assert_eq!(journal.drain_orphan_backlog(), 0, "no duplicate retry");

        drop(journal);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1607 review: a FOLLOWER applying a superseded stamp must not propose —
    // the reissue goes through the leader-gated backlog drain, never directly
    // into the propose channel.
    #[test]
    fn superseded_orphan_stamp_on_follower_queues_nothing() {
        let path = restart_store_path("orphan-supersede-follower-1607");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(false);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "parked");
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "the stale stamp journals its supersede: {events:?}"
        );
        assert!(
            sink.keys().is_empty(),
            "a follower never proposes a reissue"
        );
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "still parked");

        drop(journal);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608: a pending report whose stamped proposal applied SUPERSEDED must
    // survive a restart — the supersede decision is journaled
    // (`Event::OrphanStampSuperseded`), so replaying the surviving event
    // history must rebuild the pending report instead of losing the loss.
    // Before this fix the backlog was purely in-memory: a crash after the
    // supersede committed but before the re-stamped retry committed left the
    // backlog empty on recovery, and a dormant lost instance is never
    // re-detected (re-detection only fires on access), so `VariablesLost` was
    // never raised.
    #[test]
    fn superseded_orphan_report_is_rebuilt_from_the_surviving_event_history() {
        let path = restart_store_path("orphan-supersede-restart-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        // Detect the loss and park the report (leader: enqueued + in flight).
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "parked");

        // The leader stamps the report; intervening key-minting work then
        // advances the allocator, so the stamped proposal applies SUPERSEDED —
        // the durable journal now holds `OrphanStampSuperseded` and the report
        // lives only in the in-memory backlog.
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "the stale stamp journals its supersede: {events:?}"
        );
        assert!(
            !journal.engine.has_active_variables_lost(keys[0]),
            "no incident raised by the superseded proposal"
        );

        // CRASH WINDOW: the process dies before the re-stamped retry commits.
        // The rebuilt journal replays the surviving durable history — the
        // journaled supersede must re-park the still-pending report.
        // The supersede is durable before the "crash".
        let persisted = Journal::read_events(&journal_path).unwrap();
        assert!(
            persisted
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "the supersede decision is journaled"
        );
        drop(journal);
        let mut rebuilt = Journal::open(&journal_path).unwrap();
        rebuilt.set_spill(
            Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap()),
            0,
        );
        rebuilt.set_replicated_apply(true);
        let resink = Arc::new(RecordingSink::default());
        rebuilt.set_orphan_sink(resink.clone());
        rebuilt.set_orphan_leadership(true);
        assert_eq!(
            rebuilt.orphan_backlog(),
            vec![keys[0]],
            "the journaled supersede rebuilds the still-pending report on recovery"
        );
        assert_eq!(
            resink.keys(),
            vec![keys[0]],
            "the rebuilt report is re-proposed by the new leader"
        );

        // The re-stamped retry now commits: the loss is reported, durably.
        let retry = stamped_quarantine(&rebuilt, keys[0], OrphanKind::Resident);
        let (_events, commit) = rebuilt.apply_command_at(retry, 43).unwrap();
        commit.blocking_wait();
        assert!(
            rebuilt.engine.has_active_variables_lost(keys[0]),
            "VariablesLost is raised for the lost instance after restart"
        );
        assert!(rebuilt.orphan_backlog().is_empty(), "settled on apply");

        drop(rebuilt);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608 (failover half): a replica that adopts a leader's snapshot
    // (promotion after a failover) discards its replica-local pending reports
    // — but a report whose supersede is DURABLE in the surviving tail must be
    // re-parked, or the promoted leader never re-proposes it and
    // `VariablesLost` is never raised for the dormant lost instance.
    #[test]
    fn superseded_orphan_report_survives_snapshot_adoption() {
        let path = restart_store_path("orphan-supersede-adopt-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        // Detect + stamp + supersede, exactly as the restart regression.
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "the stale stamp journals its supersede: {events:?}"
        );
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "still pending");

        // FAILOVER: this replica adopts a leader snapshot taken BEFORE the
        // quarantine ever landed (the leader's snapshot carries no tombstone
        // for the lost instance). The adoption discards the replica-local
        // backlog — but the journaled supersede in the surviving tail must
        // re-park the still-pending report.
        let adopted = journal.engine_snapshot();
        journal
            .restore_engine_from_snapshot(adopted)
            .expect("restore");
        assert_eq!(
            journal.orphan_backlog(),
            vec![keys[0]],
            "a durable supersede survives snapshot adoption (promotion)"
        );

        drop(journal);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608 (adversarial review): a snapshot taken AFTER the supersede
    // committed but BEFORE the retry — so the supersede survives only in the
    // compacted prefix — must still carry the pending report. A tail scan
    // misses it; the replicated `pending_orphan_supersedes` state does not.
    // Adopting it onto a journal with NO surviving tail (a fresh replica, or
    // another partition sharing the segment) re-parks exactly this report.
    #[test]
    fn superseded_orphan_report_survives_a_snapshot_covering_the_supersede() {
        let path = restart_store_path("orphan-supersede-snapshot-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        journal.set_orphan_sink(Arc::new(RecordingSink::default()));
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (_events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        let snap = journal.engine_snapshot();
        drop(journal);

        // A tail-less receiver: nothing but the snapshot survives.
        let mut receiver = Journal::in_memory();
        receiver.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        receiver.set_orphan_sink(sink.clone());
        receiver.set_orphan_leadership(true);
        receiver
            .restore_engine_from_snapshot(snap)
            .expect("restore");
        assert_eq!(
            receiver.orphan_backlog(),
            vec![keys[0]],
            "a supersede compacted into the snapshot is still pending"
        );

        // A partition whose own state holds no pending supersede parks
        // nothing on adoption, whatever other partitions hold.
        let mut other = Journal::in_memory_partition(1);
        other.set_replicated_apply(true);
        other.set_orphan_leadership(true);
        let own = other.engine_snapshot();
        other.restore_engine_from_snapshot(own).expect("restore");
        assert!(other.orphan_backlog().is_empty(), "no cross-partition park");

        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608 review: a healthy snapshot can still carry a pending supersede
    // whose payload has since been RESTORED. Rebuilding the backlog on
    // adoption must revalidate against the recovered stores and not re-park
    // (and later raise a false `VariablesLost` for) an intact instance.
    #[test]
    fn adoption_does_not_repark_a_pending_report_whose_payload_was_restored() {
        let path = restart_store_path("orphan-supersede-restored-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        journal.set_orphan_sink(Arc::new(RecordingSink::default()));
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        let saved = store.try_get(keys[0]).unwrap().expect("spilled payload");
        store.forget(&[keys[0]]).unwrap();
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (_events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "pending");
        let snap = journal.engine_snapshot();
        assert!(
            snap.state.pending_orphan_supersedes.contains_key(&keys[0]),
            "precondition: the snapshot carries the pending supersede"
        );
        // The payload is restored before adoption.
        store.put(keys[0], &saved).unwrap();
        journal.restore_engine_from_snapshot(snap).expect("restore");
        assert!(
            journal.orphan_backlog().is_empty(),
            "a restored payload settles the rebuilt report"
        );
        assert!(
            !journal.engine().has_active_variables_lost(keys[0]),
            "no VariablesLost was raised"
        );

        drop(journal);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608 review: a FOLLOWER applies a supersede into replicated state
    // with no local report parked (it never detected the loss itself). On
    // ordinary promotion — no recovery, no snapshot adoption — the new leader
    // must rebuild its backlog from replicated state, or a leader failure
    // before the retry leaves the dormant loss unreported forever.
    #[test]
    fn promotion_rebuilds_the_orphan_backlog_from_replicated_state() {
        let path = restart_store_path("orphan-supersede-promotion-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(false);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "the stale stamp journals its supersede: {events:?}"
        );
        // Model a follower that never parked the report locally.
        journal.discard_orphan_reports();
        assert!(journal.orphan_backlog().is_empty());

        journal.set_orphan_leadership(true);
        assert_eq!(
            journal.orphan_backlog(),
            vec![keys[0]],
            "promotion re-parks the replicated pending report"
        );

        drop(journal);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608 review: `Journal::open` rebuilds the backlog BEFORE the spill
    // store is wired, so a restored payload reads as absent and the report is
    // parked. Once the store is wired, promotion's rebuild sees the payload
    // and must SETTLE the already-parked report, not merely skip re-parking
    // it — otherwise the drain proposes a false `VariablesLost`.
    #[test]
    fn promotion_settles_a_constructor_parked_report_once_stores_are_wired() {
        let path = restart_store_path("orphan-supersede-ctor-wiring-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        journal.set_orphan_sink(Arc::new(RecordingSink::default()));
        journal.set_orphan_leadership(false);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        let saved = store.try_get(keys[0]).unwrap().expect("spilled row");
        store.forget(&[keys[0]]).unwrap();
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "superseded: {events:?}"
        );
        drop(journal);
        // The payload is restored before the restart.
        store.put(keys[0], &saved).unwrap();

        let mut rebuilt = Journal::open(&journal_path).unwrap();
        assert_eq!(
            rebuilt.orphan_backlog(),
            vec![keys[0]],
            "constructor rebuild runs before the store is wired and parks"
        );
        rebuilt.set_spill(
            Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap()),
            0,
        );
        rebuilt.set_replicated_apply(true);
        let resink = Arc::new(RecordingSink::default());
        rebuilt.set_orphan_sink(resink.clone());
        rebuilt.set_orphan_leadership(true);
        assert!(
            rebuilt.orphan_backlog().is_empty(),
            "promotion settles the parked report once the payload reads back"
        );
        assert!(
            resink.keys().is_empty(),
            "no false VariablesLost proposed for an intact instance"
        );

        drop(rebuilt);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608: the rebuild settles reports the surviving history shows as
    // already resolved — a supersede followed by a committed re-stamped
    // quarantine (its `VariablesLostQuarantined` tombstone) must NOT re-park
    // the report on recovery, or a delayed reissue would raise a spurious
    // duplicate incident.
    #[test]
    fn orphan_report_rebuild_settles_reports_the_history_quarantined() {
        let path = restart_store_path("orphan-supersede-settled-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "superseded: {events:?}"
        );

        // The re-stamped retry commits BEFORE the crash: the loss is durably
        // reported, so recovery must not re-park the report.
        let retry = stamped_quarantine(&journal, keys[0], OrphanKind::Resident);
        let (_events, commit) = journal.apply_command_at(retry, 43).unwrap();
        commit.blocking_wait();
        assert!(journal.engine.has_active_variables_lost(keys[0]));

        drop(journal);
        let mut rebuilt = Journal::open(&journal_path).unwrap();
        rebuilt.set_spill(
            Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap()),
            0,
        );
        rebuilt.set_replicated_apply(true);
        let resink = Arc::new(RecordingSink::default());
        rebuilt.set_orphan_sink(resink.clone());
        rebuilt.set_orphan_leadership(true);
        assert!(
            rebuilt.orphan_backlog().is_empty(),
            "a quarantined report is settled by the surviving history, not re-parked"
        );
        assert!(
            resink.keys().is_empty(),
            "nothing re-proposed for a settled report"
        );

        drop(rebuilt);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1608: the rebuild settles reports whose target the surviving history
    // shows as TERMINAL — a supersede followed by the instance's completion
    // must NOT re-park the report on recovery (the loss no longer matters to
    // any live work, and the terminal instance is evicted on replay, so
    // nothing could re-detect it).
    #[test]
    fn orphan_report_rebuild_settles_reports_whose_target_terminated() {
        let path = restart_store_path("orphan-supersede-terminal-1608");
        let journal_path = path.with_file_name(format!(
            "{}.journal",
            path.file_name().unwrap().to_string_lossy()
        ));
        let (mut journal, keys) = spilled_durable_journal(&journal_path, &path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        let stamp = journal
            .engine()
            .orphan_incident_stamp(keys[0], OrphanKind::Resident)
            .expect("a live orphan stamps");
        let _ = journal
            .apply_synced(Command::create_instance("demo"))
            .unwrap();
        let (events, commit) = journal
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: keys[0],
                    stamp: Some(stamp),
                },
                42,
            )
            .unwrap();
        commit.blocking_wait();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
            "superseded: {events:?}"
        );

        // The lost instance is CANCELLED before the retry commits: the report
        // is moot, and recovery must not re-park it.
        let (_events, commit) = journal
            .apply_command(Command::cancel_instance(keys[0]))
            .unwrap();
        commit.blocking_wait();

        drop(journal);
        let mut rebuilt = Journal::open(&journal_path).unwrap();
        rebuilt.set_spill(
            Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap()),
            0,
        );
        rebuilt.set_replicated_apply(true);
        let resink = Arc::new(RecordingSink::default());
        rebuilt.set_orphan_sink(resink.clone());
        rebuilt.set_orphan_leadership(true);
        assert!(
            rebuilt.orphan_backlog().is_empty(),
            "a report whose target terminated is settled by the surviving history"
        );
        assert!(
            resink.keys().is_empty(),
            "nothing re-proposed for a terminal target"
        );

        drop(rebuilt);
        drop(store);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1447 review: a proposal that FAILS (leadership lost mid-flight) must not
    // lose the report — it stays parked and the next drain re-enqueues it; a
    // leadership change forgets the in-flight set so the new leader re-proposes.
    #[test]
    fn failed_orphan_proposal_is_reenqueued_by_the_next_drain() {
        let path = restart_store_path("orphan-propose-failed-1447");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(sink.keys(), vec![keys[0]]);

        journal.orphan_proposal_failed(keys[0]);
        assert_eq!(
            journal.drain_orphan_backlog(),
            1,
            "re-enqueued after failure"
        );
        assert_eq!(sink.keys(), vec![keys[0], keys[0]]);

        // Leadership flaps: the in-flight proposal of the old term may never
        // land, so the regained leadership re-proposes it.
        journal.set_orphan_leadership(false);
        journal.set_orphan_leadership(true);
        assert_eq!(sink.keys(), vec![keys[0], keys[0], keys[0]]);

        // The leader resolves nothing is left to propose: settled.
        journal.orphan_proposal_settled(keys[0]);
        assert!(journal.orphan_backlog().is_empty());
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1447: a FOLLOWER parks the orphan; a refused enqueue keeps it parked;
    // promotion drains it in key order; an orphan whose incident has since
    // landed is dropped from the backlog instead of being re-proposed.
    #[test]
    fn replicated_orphan_on_follower_parks_then_drains_on_promotion() {
        let path = restart_store_path("orphan-propose-follower-1447");
        let (mut journal, keys) = spilled_journal(&path, 2);
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        journal.set_orphan_leadership(false);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&keys).unwrap();

        let _ = journal.activate_jobs("demo-work", "w", 2, 60_000, 0);
        assert_eq!(journal.orphan_backlog(), keys, "both parked (key order)");
        assert!(sink.keys().is_empty());

        sink.refuse.store(true, Ordering::Relaxed);
        journal.set_orphan_leadership(true);
        assert!(sink.keys().is_empty(), "refused enqueue keeps the backlog");
        assert_eq!(journal.orphan_backlog().len(), 2);

        sink.refuse.store(false, Ordering::Relaxed);
        let command = stamped_quarantine(&journal, keys[0], OrphanKind::Resident);
        let (_events, commit) = journal.apply_command_at(command, 42).unwrap();
        commit.blocking_wait();
        assert_eq!(journal.drain_orphan_backlog(), 1, "one already settled");
        assert_eq!(sink.keys(), vec![keys[1]]);
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1447: without a wired sink the orphan is still parked, and wiring the
    // sink later (with leadership) reports it.
    #[test]
    fn replicated_orphan_without_sink_parks_for_later_drain() {
        let path = restart_store_path("orphan-propose-unsunk-1447");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert!(journal.incidents().is_empty());
        assert_eq!(journal.orphan_backlog(), vec![keys[0]]);

        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_leadership(true);
        journal.set_orphan_sink(sink.clone());
        assert_eq!(
            sink.keys(),
            vec![keys[0]],
            "wiring drains the parked orphan"
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1447 review: under replicated apply the classic rotation captures
    // STRICT and aborts on an absent row — the absence must still be reported
    // before the capture returns `None`.
    #[test]
    fn strict_replicated_rotation_reports_the_orphan_before_aborting() {
        let path = restart_store_path("orphan-strict-rotation-1447");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        assert!(
            journal
                .try_engine_snapshot_quarantining_with_incidents()
                .is_none(),
            "strict capture aborts"
        );
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "but reports it");
        assert!(journal.incidents().is_empty(), "nothing minted locally");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1574 (scope B): the stamped quarantine is replica-deterministic. Applied
    // on a replica where the instance is resident-spilled and on one where it
    // is cold, it yields identical events and incidents, and it leaves every
    // off-heap reference intact (no row forget, no cold-index drop, no spill
    // flag clear) — cold rows are never discarded. Rehydrating the cold
    // replica then yields the same instance state as the resident one.
    #[test]
    fn stamped_quarantine_converges_resident_and_cold_replicas() {
        let resident_path = restart_store_path("orphan-converge-resident-1447");
        let cold_path = restart_store_path("orphan-converge-cold-1447");
        let (mut resident, keys) = spilled_journal(&resident_path, 1);
        // The cold replica applied the SAME commands, then tiered the
        // instance wholly off-heap.
        let mut cold = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&cold_path)).unwrap());
        cold.set_cold_spill(store, 1, 0);
        let _ = cold.apply_synced(Command::DeployProcess(demo())).unwrap();
        let vars = std::collections::BTreeMap::from([(
            "data".to_string(),
            nanobpmn_engine_core::Value::Str("payload-0".into()),
        )]);
        let events = cold
            .apply_synced(Command::create_instance_with("demo", vars))
            .unwrap();
        let cold_key = events.iter().find_map(|e| e.instance_key()).unwrap();
        assert_eq!(keys[0], cold_key, "same deterministic key on both replicas");
        assert_eq!(cold.force_cold_spill_all(), 1);
        resident.set_replicated_apply(true);
        cold.set_replicated_apply(true);

        let command = stamped_quarantine(&resident, keys[0], OrphanKind::Resident);
        let (on_resident, commit) = resident.apply_command_at(command.clone(), 42).unwrap();
        commit.blocking_wait();
        let (on_cold, commit) = cold.apply_command_at(command, 42).unwrap();
        commit.blocking_wait();
        assert_eq!(on_resident, on_cold, "identical events on both replicas");
        let incidents = |j: &Journal| {
            let mut v = j
                .state()
                .incidents
                .values()
                .map(|i| (i.key, i.instance_key, i.created_at, i.reason.clone()))
                .collect::<Vec<_>>();
            v.sort();
            v
        };
        assert_eq!(incidents(&resident).len(), 1);
        assert_eq!(
            resident.state().variables_lost_quarantined,
            cold.state().variables_lost_quarantined,
            "identical tombstones"
        );
        // No replica-local repair: references intact on both replicas.
        assert!(
            resident.engine.is_variables_spilled(keys[0]),
            "resident spill reference kept"
        );
        assert_eq!(raw_row_count(&resident_path, "spill", keys[0]), 1);
        assert_eq!(cold.cold_count(), 1, "cold row never forgotten");

        // Rehydrate both replicas through a command touching the instance:
        // identical post-state and incidents.
        for j in [&mut resident, &mut cold] {
            let _ = j.activate_jobs("demo-work", "w", 1, 60_000, 50);
        }
        assert_eq!(
            incidents(&resident),
            incidents(&cold),
            "identical incidents"
        );
        let view = |j: &Journal| {
            let inst = j.engine().instance(keys[0]).expect("resident");
            (inst.variables.as_ref().clone(), inst.state)
        };
        assert_eq!(view(&resident), view(&cold), "identical instance state");
        drop(resident);
        drop(cold);
        let _ = std::fs::remove_dir_all(resident_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(cold_path.parent().unwrap());
    }

    // #1574 review: a stale off-thread discovery must not quarantine an intact
    // instance. A streaming capture can reference a spill row that a later
    // command rehydrates and deletes before the writer reads it; the writer's
    // miss then describes a legitimately-gone row, not a loss. `park_orphan`
    // revalidates against current routing, so the stale report is dropped.
    #[test]
    fn stale_orphan_report_after_rehydration_is_not_quarantined() {
        let path = restart_store_path("orphan-stale-1574");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let key = keys[0];
        // The capture records the absence into the inbox while the instance is
        // still spilled (as the off-thread writer would on a miss).
        journal.orphans.inbox.record(key, OrphanKind::Resident);
        // Before the drain, a later command rehydrates the instance (its row is
        // consumed and the spill flag clears) — the report is now stale.
        let jobs = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(jobs.len(), 1, "rehydrated for activation");
        assert!(!journal.engine.is_variables_spilled(key), "flag cleared");

        journal.drain_orphan_backlog();
        assert!(
            journal.orphan_backlog().is_empty(),
            "the stale report is not parked"
        );
        assert!(
            journal.incidents().is_empty(),
            "no VariablesLost incident for an intact instance"
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1574 review: a still-spilled instance whose row is only UNREADABLE (not
    // definitively absent) must not be quarantined off a stale report either —
    // fail closed and keep it for a later, accurate detection.
    #[test]
    fn unreadable_orphan_report_is_not_quarantined() {
        let path = restart_store_path("orphan-unreadable-1574");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let key = keys[0];
        corrupt_row(&path, "spill", "vars", key);
        journal.orphans.inbox.record(key, OrphanKind::Resident);

        journal.drain_orphan_backlog();
        assert!(
            journal.orphan_backlog().is_empty(),
            "an unreadable row is not a definitive absence"
        );
        assert!(journal.incidents().is_empty(), "no incident");
        assert!(journal.engine.is_variables_spilled(key), "still spilled");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1574 review: a COLD off-thread (streaming-writer) report that arrives
    // AFTER the instance was rehydrated out of the cold tier must not quarantine
    // it. A successful `rehydrate_cold` removes BOTH the cold index entry and its
    // stored row, so the writer's physical-row miss describes a
    // legitimately-consumed row, not a lost payload. `park_orphan_revalidated`
    // requires the key to still be in the cold index, so the stale report is
    // dropped. Covers capture → cold rehydration → writer miss → drain.
    #[test]
    fn stale_cold_report_after_rehydration_is_not_quarantined() {
        let path = restart_store_path("orphan-stale-cold-1574");
        let (mut journal, key) = cold_file_journal(&path);
        journal.set_replicated_apply(true);
        assert_eq!(journal.cold_count(), 1, "precondition: cold");
        // The off-thread writer records the cold miss into the inbox while the
        // instance is still cold-indexed.
        journal.orphans.inbox.record(key, OrphanKind::Cold);
        // Before the drain, a command rehydrates the instance out of the cold
        // tier: the index entry AND the row are consumed.
        let _ = journal.apply_synced(Command::cancel_instance(key)).unwrap();
        assert_eq!(journal.cold_count(), 0, "rehydrated out of the cold tier");
        assert!(
            journal.instance(key).is_some() || journal.state().instances.contains_key(&key),
            "instance resident again"
        );

        journal.drain_orphan_backlog();
        assert!(
            journal.orphan_backlog().is_empty(),
            "the stale cold report is not parked"
        );
        assert!(
            journal
                .incidents()
                .iter()
                .all(|i| i.kind != nanobpmn_engine_core::IncidentKind::VariablesLost),
            "no VariablesLost incident for a rehydrated instance"
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1447 review: the Raft snapshot builder streams off-thread from the
    // store handles; a definitive absence it hits must reach the orphan
    // backlog (through the shared inbox) while the write still fails closed.
    #[test]
    fn off_thread_streaming_write_reports_definitive_absence() {
        let path = restart_store_path("orphan-offthread-1447");
        let (mut journal, keys) = spilled_journal(&path, 1);
        journal.set_replicated_apply(true);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        let (capture, cold_keys, stores) = journal.streaming_snapshot_parts().unwrap();
        let out = path.with_file_name("raft-snap.stream");
        let result = crate::snapstream::write_streaming_snapshot_from_stores(
            &out, "{}", 0, None, capture, &cold_keys, stores, false,
        );
        assert!(result.is_err(), "fails closed");
        assert!(journal.orphan_backlog().is_empty(), "not yet absorbed");
        journal.drain_orphan_backlog();
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "reported");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #3218: the engine-actor capture only clones; the O(live state)
    // decomposition is deferred to the off-actor writer, and the deferred
    // capture decomposes to exactly what an on-actor decomposition produced.
    #[test]
    fn streaming_capture_defers_decomposition_off_the_actor() {
        let path = restart_store_path("deferred-decompose-3218");
        let (journal, keys) = spilled_journal(&path, 3);
        let (capture, _cold_keys, stores) = journal.streaming_snapshot_parts().unwrap();
        assert!(
            capture.is_deferred(),
            "the actor-side capture must not decompose (#3218)"
        );
        // The spilled rows are still pinned at capture time, from a key scan.
        let pinned = stores.varstore_pin.is_some() || !stores.pins.is_empty();
        assert!(pinned, "spilled instances pinned at capture");
        assert_eq!(
            capture.state().snapshot_format_version(),
            journal.engine.snapshot().state.snapshot_format_version()
        );

        let full = journal.engine.snapshot();
        let (want_state, want_resident) = Engine::decompose_state_for_streaming(full.state);
        let (control, resident) = capture.into_parts();
        assert_eq!(
            serde_json::to_value(&control.state).unwrap(),
            serde_json::to_value(&want_state).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&resident).unwrap(),
            serde_json::to_value(&want_resident).unwrap()
        );
        assert_eq!(resident.len(), keys.len());
        assert_eq!(control.partition_id, full.partition_id);
        assert_eq!(control.next_local, full.next_local);
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn absent_spill_row_on_activation_is_quarantined() {
        let path = restart_store_path("absent-spill-1388");
        let (mut journal, keys) = spilled_journal(&path, 1);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();

        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(journal.quarantined_orphans(), vec![keys[0]]);
        assert!(!journal.engine.is_variables_spilled(keys[0]));
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn corrupt_cold_row_keeps_instance_routable() {
        let path = restart_store_path("corrupt-cold-1388");
        let (mut journal, key) = cold_file_journal(&path);
        corrupt_row(&path, "cold", "snapshot", key);

        assert_eq!(
            journal.apply_command(Command::cancel_instance(key)).err(),
            Some(EngineError::InstanceUnavailable { instance_key: key }),
            "unreadable cold row must fail the command closed, never NotFound"
        );
        assert_eq!(journal.cold_count(), 1, "cold index entry kept");
        assert_eq!(raw_row_count(&path, "cold", key), 1, "cold row kept");
        assert!(journal.offheap_read_failures() >= 1, "failure observable");
        assert!(journal.quarantined_orphans().is_empty());
        let mut live = std::collections::BTreeSet::new();
        journal.collect_live_instance_keys(&mut live);
        assert!(live.contains(&key), "instance not dropped");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn unreadable_oldest_cold_row_does_not_starve_healthy_activation() {
        // max_jobs = 1 with an unreadable OLDEST cold row: the poll must skip it
        // (row + routing kept) and still reach the healthy later instance (#1388).
        let path = restart_store_path("starve-cold-1388");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        let bad = deploy_and_create(&mut journal);
        let good = deploy_and_create(&mut journal);
        assert!(bad < good, "precondition: bad row is the oldest");
        assert_eq!(journal.force_cold_spill_all(), 2);
        corrupt_row(&path, "cold", "snapshot", bad);

        for _ in 0..2 {
            let jobs = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
            if !jobs.is_empty() {
                assert_eq!(jobs[0].instance_key, good);
                assert_eq!(raw_row_count(&path, "cold", bad), 1, "bad row kept");
                drop(journal);
                let _ = std::fs::remove_dir_all(path.parent().unwrap());
                return;
            }
        }
        panic!("healthy cold instance starved behind an unreadable oldest row");
    }

    /// #4663 (review): a high-priority job whose cold row could not be read is
    /// served once the row is readable again, although every poll finds enough
    /// resident jobs.
    #[test]
    fn a_recovered_cold_row_is_served_under_sustained_resident_load() {
        let path = restart_store_path("recovered-cold-4663");
        let (mut journal, urgent) = {
            let mut journal = Journal::in_memory();
            let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
            journal.set_cold_spill(store, 1, 0);
            let urgent = deploy_and_create(&mut journal);
            let job = only_job_of(&journal, urgent);
            set_priority(&mut journal, job, 100);
            assert_eq!(journal.force_cold_spill_all(), 1);
            (journal, urgent)
        };
        let conn = rusqlite::Connection::open(&path).unwrap();
        let row: rusqlite::types::Value = conn
            .query_row(
                "SELECT snapshot FROM cold WHERE key = ?1",
                [urgent as i64],
                |r| r.get(0),
            )
            .unwrap();
        corrupt_row(&path, "cold", "snapshot", urgent);
        let mut poll = |now: u64| {
            deploy_and_create(&mut journal);
            deploy_and_create(&mut journal);
            let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000_000, now);
            assert_eq!(jobs.len(), 1);
            jobs[0].instance_key
        };
        for now in 0..3 {
            assert_ne!(poll(now), urgent, "its row is unreadable");
        }
        conn.execute(
            "UPDATE cold SET snapshot = ?2 WHERE key = ?1",
            rusqlite::params![urgent as i64, row],
        )
        .unwrap();
        assert_eq!(poll(10_000), urgent);
        drop(conn);
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// #933 / #1388: one poll spends at most the overall read budget on rows
    /// that yield nothing. The rows it tried go to the back of the line, so the
    /// next poll reaches the healthy instance behind them.
    #[test]
    fn a_poll_reads_at_most_its_budget_of_unreadable_cold_rows() {
        let path = restart_store_path("cold-read-budget-4663");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        let budget = (1 + ACTIVATION_EXTRA_READS) * ACTIVATION_MAX_PASSES;
        let bad: Vec<Key> = (0..budget)
            .map(|_| deploy_and_create(&mut journal))
            .collect();
        let good = deploy_and_create(&mut journal);
        assert_eq!(journal.force_cold_spill_all(), budget + 1);
        for key in bad {
            corrupt_row(&path, "cold", "snapshot", key);
        }

        let jobs = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert!(
            jobs.is_empty(),
            "the budget is spent before the healthy row"
        );
        let jobs = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(jobs[0].instance_key, good);
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// Two replicas of the same state, both cold-spilled to their own file
    /// store, applying under replicated (Raft) semantics (#1470). `model`
    /// builds the process; returns (healthy, impaired, instance keys, paths).
    fn replica_pair(
        tag: &str,
        model: fn() -> nanobpmn_engine_core::ProcessDefinition,
        n: usize,
    ) -> (Journal, Journal, Vec<Key>, Vec<std::path::PathBuf>) {
        let mut out = Vec::new();
        let mut paths = Vec::new();
        for side in ["healthy", "impaired"] {
            let path = restart_store_path(&format!("{tag}-{side}"));
            let mut journal = Journal::in_memory();
            let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
            journal.set_cold_spill(store, 1, 0);
            let _ = journal
                .apply_synced(Command::DeployProcess(model()))
                .unwrap();
            let mut keys = Vec::new();
            for _ in 0..n {
                let (events, _) = journal
                    .apply_command_at(Command::create_instance(model().id.clone()), 0)
                    .unwrap();
                keys.push(events.iter().find_map(|e| e.instance_key()).unwrap());
            }
            assert_eq!(journal.force_cold_spill_all(), n);
            journal.set_replicated_apply(true);
            out.push((journal, keys));
            paths.push(path);
        }
        let (impaired, keys) = out.pop().unwrap();
        let (healthy, healthy_keys) = out.pop().unwrap();
        assert_eq!(keys, healthy_keys, "replicas mint identical keys");
        (healthy, impaired, keys, paths)
    }

    // #1470: under Raft apply an unreadable cold activation candidate must fail
    // the entry closed instead of activating a different job set than a
    // healthy replica applying the same committed entry.
    #[test]
    fn replicated_activate_jobs_fails_closed_on_unreadable_cold_candidate() {
        let (mut healthy, mut impaired, keys, paths) = replica_pair("raft-act-1470", demo, 2);
        corrupt_row(&paths[1], "cold", "snapshot", keys[0]);
        let cmd = Command::activate_jobs("demo-work", "w", 1, 60_000, 0);

        let events = healthy.apply_synced(cmd.clone()).unwrap();
        assert!(
            !events.is_empty(),
            "healthy replica activates the oldest job"
        );
        assert_eq!(
            impaired.apply_command(cmd).err(),
            Some(EngineError::InstanceUnavailable {
                instance_key: keys[0]
            }),
            "impaired replica must fail closed, not activate a different job"
        );
        assert_eq!(
            impaired.cold_count(),
            2,
            "nothing applied on the impaired replica"
        );
        drop((healthy, impaired));
        for p in paths {
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    // #1470: an unreadable candidate BEYOND the `max_jobs` cutoff must still
    // fail closed — selection order spans every candidate, so stopping early
    // could let replicas with differing residency activate different jobs.
    #[test]
    fn replicated_activate_jobs_fails_closed_on_unreadable_candidate_beyond_cutoff() {
        let (mut healthy, mut impaired, keys, paths) = replica_pair("raft-act-cut-1470", demo, 2);
        corrupt_row(&paths[1], "cold", "snapshot", keys[1]);
        let cmd = Command::activate_jobs("demo-work", "w", 1, 60_000, 0);

        let events = healthy.apply_synced(cmd.clone()).unwrap();
        assert!(!events.is_empty(), "healthy replica activates a job");
        assert_eq!(
            impaired.apply_command(cmd).err(),
            Some(EngineError::InstanceUnavailable {
                instance_key: keys[1]
            }),
            "impaired replica must read past the cutoff and fail closed"
        );
        drop((healthy, impaired));
        for p in paths {
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    fn timed_demo() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("timed")
            .start_event("start")
            .service_task("work", "demo-work")
            .timer_boundary_event("timeout", "work", 10)
            .end_event("end")
            .end_event("timed-out")
            .connect("start", "work")
            .connect("work", "end")
            .connect("timeout", "timed-out")
            .build()
            .expect("valid timed process")
    }

    fn signal_wait_model() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("sigwait")
            .start_event("s")
            .signal_intermediate_catch_event("sig", "go")
            .end_event("e")
            .connect("s", "sig")
            .connect("sig", "e")
            .build()
            .expect("valid signal process")
    }

    // #2578 review: a `ContinueFanout` signal chunk prepares only the
    // subscribers left in its saved window. An unreadable cold subscriber
    // created AFTER the broadcast cannot receive it, so it must not reject the
    // chunk (under Raft apply that would halt the state machine).
    #[test]
    fn signal_chunk_ignores_an_unreadable_post_watermark_subscriber() {
        let (_, mut journal, mut keys, paths) =
            replica_pair("fanout-window-2578", signal_wait_model, 3);
        journal.set_fanout_cap(1);
        let events = journal
            .apply_synced(Command::BroadcastSignal {
                signal_name: "go".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            })
            .unwrap();
        assert!(!events.is_empty());
        let fanout = journal.engine.pending_fanout_keys()[0];
        let (late_events, _) = journal
            .apply_command_at(Command::create_instance("sigwait"), 0)
            .unwrap();
        let late = late_events.iter().find_map(|e| e.instance_key()).unwrap();
        keys.push(late);
        journal.force_cold_spill_all();
        corrupt_row(&paths[1], "cold", "snapshot", late);
        let mut chunks = 0;
        while let Some(key) = journal.engine.pending_fanout_keys().first().copied() {
            assert_eq!(key, fanout);
            journal
                .apply_synced(Command::ContinueFanout { key })
                .expect("the late subscriber is outside the chunk's window");
            chunks += 1;
        }
        assert_eq!(chunks, 2, "the two remaining snapshot recipients");
    }

    // Two cancel records per instance (a job, cancelled first, and a signal
    // subscription), so a cap-1 cancel is chunked with the subscription open.
    fn signal_and_task_model() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("sigtask")
            .start_event("s")
            .parallel_gateway("fork")
            .signal_intermediate_catch_event("sig", "go")
            .service_task("wait", "sigtask-work")
            .end_event("e1")
            .end_event("e2")
            .connect("s", "fork")
            .connect("fork", "sig")
            .connect("fork", "wait")
            .connect("sig", "e1")
            .connect("wait", "e2")
            .build()
            .expect("valid signal-and-task process")
    }

    // #2578 review: a recipient that enters a chunked cancel between
    // broadcast chunks is skipped by the chunk, so an unreadable cold row in
    // its tree must not reject the continuation either.
    #[test]
    fn signal_chunk_does_not_prepare_a_pending_cancel_recipient() {
        let (_, mut journal, keys, paths) =
            replica_pair("fanout-cancel-2578", signal_and_task_model, 3);
        journal.set_fanout_cap(1);
        journal
            .apply_synced(Command::BroadcastSignal {
                signal_name: "go".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            })
            .unwrap();
        let fanout = journal.engine.pending_fanout_keys()[0];
        journal
            .apply_synced(Command::cancel_instance(keys[2]))
            .unwrap();
        assert!(
            journal.engine.cancel_is_pending(keys[2]),
            "the cancel is chunked"
        );
        // The cancelling instance stays resident, so guard the selector that
        // decides whose trees (and cold call-activity rows) get prepared.
        journal.fanout_signal_window = journal.engine.fanout_signal_window(fanout);
        let prepared = journal.resident_trigger_instances(&Command::BroadcastSignal {
            signal_name: "go".into(),
            variables: BTreeMap::new(),
            signal_key: None,
        });
        journal.fanout_signal_window = None;
        assert!(prepared.contains(&keys[1]), "a live recipient is prepared");
        assert!(
            !prepared.contains(&keys[2]),
            "the pending-cancel recipient is skipped by the chunk, so not prepared"
        );
        journal
            .apply_synced(Command::ContinueFanout { key: fanout })
            .expect("the chunk applies");
        drop(journal);
        for p in paths {
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    // #2578 review: between cancel chunks, a command the pending cancel
    // rejects (or a repeated cancel) reads no instance tree, so an unreadable
    // cold call-activity descendant must not turn its deterministic outcome
    // into `InstanceUnavailable` (which halts Raft apply).
    #[test]
    fn pending_cancel_rejection_skips_cold_descendant_preparation() {
        let child = ProcessBuilder::new("pcchild")
            .start_event("s")
            .user_task("wait")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .unwrap();
        let top = ProcessBuilder::new("pctop")
            .start_event("s")
            .parallel_gateway("fork")
            .call_activity("c", "pcchild")
            .service_task("w1", "pc-work")
            .service_task("w2", "pc-work")
            .end_event("e1")
            .end_event("e2")
            .end_event("e3")
            .connect("s", "fork")
            .connect("fork", "c")
            .connect("fork", "w1")
            .connect("fork", "w2")
            .connect("c", "e1")
            .connect("w1", "e2")
            .connect("w2", "e3")
            .build()
            .unwrap();
        let path = restart_store_path("pending-cancel-cold-child-2578");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        for def in [child, top] {
            let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        }
        let top_key = journal
            .apply_synced(Command::create_instance("pctop"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let child_key = *journal
            .engine
            .state()
            .instances
            .iter()
            .find(|(_, i)| i.parent_process_instance_key == Some(top_key))
            .unwrap()
            .0;
        journal.set_fanout_cap(1);
        journal
            .apply_synced(Command::cancel_instance(top_key))
            .unwrap();
        assert!(
            journal.engine.cancel_is_pending(top_key),
            "the cancel is chunked"
        );
        let job_key = *journal
            .engine
            .state()
            .jobs
            .iter()
            .find(|(_, j)| j.instance_key == top_key)
            .expect("precondition: a job of the cancelling instance is left")
            .0;
        assert!(
            journal.instance(child_key).is_some(),
            "precondition: the child outlives the first chunk"
        );
        force_mixed_residency(&mut journal, &[child_key], &[true]);
        corrupt_row(&path, "cold", "snapshot", child_key);
        journal.set_replicated_apply(true);
        assert_eq!(
            journal.apply_command(Command::complete_job(job_key)).err(),
            Some(EngineError::JobNotFound { job_key }),
            "a rejected command must not prepare the cold descendant"
        );
        // A routed correlation for the halted instance never advances its
        // token, so it must not prepare the cold descendant either.
        journal
            .apply_synced(Command::CorrelateMessageSubscription {
                subscription_key: 999_999,
                message_key: 999_998,
                instance_key: top_key,
                element_instance_key: top_key,
                element_id: "c".into(),
                kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
                variables: BTreeMap::new(),
                delivery_key: 0,
                ack_partition: None,
            })
            .expect("a halted correlation is not InstanceUnavailable");
        journal
            .apply_synced(Command::cancel_instance(top_key))
            .expect("a repeated cancel is a no-op, not InstanceUnavailable");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #2578 review: a capped `ActivateJobsByKey` applies only its prefix,
    // so residency preparation must not read a discarded key's cold row: an
    // unreadable one would reject the entry and halt Raft apply.
    #[test]
    fn capped_keyed_activation_skips_a_discarded_unreadable_job() {
        let def = ProcessBuilder::new("capact")
            .start_event("s")
            .service_task("w", "capact-work")
            .end_event("e")
            .connect("s", "w")
            .connect("w", "e")
            .build()
            .unwrap();
        let path = restart_store_path("capped-activation-2578");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        journal.apply_synced(Command::DeployProcess(def)).unwrap();
        let mut instances = Vec::new();
        for _ in 0..2 {
            instances.push(
                journal
                    .apply_synced(Command::create_instance("capact"))
                    .unwrap()
                    .iter()
                    .find_map(|e| e.instance_key())
                    .unwrap(),
            );
        }
        let job_of = |journal: &Journal, instance: Key| {
            *journal
                .engine
                .state()
                .jobs
                .iter()
                .find(|(_, j)| j.instance_key == instance)
                .unwrap()
                .0
        };
        let job_keys = vec![
            job_of(&journal, instances[0]),
            job_of(&journal, instances[1]),
        ];
        force_mixed_residency(&mut journal, &instances, &[true, true]);
        corrupt_row(&path, "cold", "snapshot", instances[1]);
        // Replicated apply resets the cap to the (unmarked) entry default, so
        // mark this entry's cap after switching to it.
        journal.set_replicated_apply(true);
        journal.set_fanout_cap(1);
        let events = journal
            .apply_synced(Command::ActivateJobsByKey {
                job_keys: job_keys.clone(),
                worker: "w".into(),
                timeout: 1_000,
                now: 0,
                fetch_variables: Vec::new(),
                with_lease: false,
            })
            .expect("the discarded key is not prepared");
        assert!(
            events.iter().any(
                |e| matches!(e, Event::JobActivated { job_key, .. } if *job_key == job_keys[0])
            ),
            "the capped prefix activates"
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #2578 review: a cancel continuation's proxy IS the pending
    // `CancelInstance`, so the pending-cancel shortcut must not skip its
    // preparation: a call-activity child spilled cold between chunks has to
    // be paged in and cancelled by the cascade, not left alive.
    #[test]
    fn cancel_continuation_prepares_child_spilled_between_chunks() {
        let child = ProcessBuilder::new("ccchild")
            .start_event("s")
            .user_task("wait")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .unwrap();
        let top = ProcessBuilder::new("cctop")
            .start_event("s")
            .parallel_gateway("fork")
            .call_activity("c", "ccchild")
            .service_task("w1", "cc-work")
            .service_task("w2", "cc-work")
            .end_event("e1")
            .end_event("e2")
            .end_event("e3")
            .connect("s", "fork")
            .connect("fork", "c")
            .connect("fork", "w1")
            .connect("fork", "w2")
            .connect("c", "e1")
            .connect("w1", "e2")
            .connect("w2", "e3")
            .build()
            .unwrap();
        let path = restart_store_path("cancel-continuation-cold-child-2578");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        for def in [child, top] {
            let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        }
        let top_key = journal
            .apply_synced(Command::create_instance("cctop"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let child_key = *journal
            .engine
            .state()
            .instances
            .iter()
            .find(|(_, i)| i.parent_process_instance_key == Some(top_key))
            .unwrap()
            .0;
        journal.set_fanout_cap(1);
        journal
            .apply_synced(Command::cancel_instance(top_key))
            .unwrap();
        assert!(
            journal.engine.cancel_is_pending(top_key),
            "the cancel is chunked"
        );
        assert!(
            journal.instance(child_key).is_some(),
            "precondition: the child outlives the first chunk"
        );
        force_mixed_residency(&mut journal, &[child_key], &[true]);
        let mut child_events = 0usize;
        while let Some(key) = journal.engine.pending_fanout_keys().first().copied() {
            let events = journal
                .apply_synced(Command::ContinueFanout { key })
                .expect("a cancel chunk pages its cold descendant in");
            child_events += events
                .iter()
                .filter(|e| e.instance_key() == Some(child_key))
                .count();
        }
        assert!(
            !journal.engine.cancel_is_pending(top_key),
            "the cancel completed"
        );
        assert!(
            child_events > 0,
            "the cascade terminates the child paged in from cold"
        );
        assert!(
            journal
                .instance(child_key)
                .is_none_or(|i| i.state != nanobpmn_engine_core::ProcessInstanceState::Active),
            "the child is not left alive"
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // Timer, message and job waits in parallel, so a cap-1 cancel is chunked
    // with the timer and the message subscription still open.
    fn timer_message_task_model() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("tmtask")
            .start_event("s")
            .parallel_gateway("fork")
            .service_task("wait", "tmtask-work")
            .timer_intermediate_catch_event("t", 1_000)
            .message_intermediate_catch_event("m", "ping", "=\"k\"")
            .end_event("e1")
            .end_event("e2")
            .end_event("e3")
            .connect("s", "fork")
            .connect("fork", "wait")
            .connect("fork", "t")
            .connect("fork", "m")
            .connect("wait", "e1")
            .connect("t", "e2")
            .connect("m", "e3")
            .build()
            .expect("valid timer-message-task process")
    }

    // #2578 review: timer ticks and message publications skip a recipient
    // under a chunked cancel, so residency preparation must skip it too.
    #[test]
    fn timer_and_message_do_not_prepare_a_pending_cancel_recipient() {
        let (_, mut journal, keys, paths) =
            replica_pair("tm-cancel-2578", timer_message_task_model, 3);
        // replica_pair spills every instance cold; a fresh one stays resident
        // as the live control recipient.
        let (live_events, _) = journal
            .apply_command_at(Command::create_instance("tmtask"), 0)
            .unwrap();
        let live = live_events.iter().find_map(|e| e.instance_key()).unwrap();
        journal.set_fanout_cap(1);
        journal
            .apply_synced(Command::cancel_instance(keys[2]))
            .unwrap();
        assert!(
            journal.engine.cancel_is_pending(keys[2]),
            "the cancel is chunked"
        );
        for command in [
            Command::TriggerTimers { now: u64::MAX },
            Command::correlate_message("ping", "k"),
        ] {
            let prepared = journal.resident_trigger_instances(&command);
            assert!(
                prepared.contains(&live),
                "a live recipient is prepared for {command:?}"
            );
            assert!(
                !prepared.contains(&keys[2]),
                "the pending-cancel recipient is not prepared for {command:?}"
            );
        }
        drop(journal);
        for p in paths {
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    fn persistent_signal_model() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("sigpersist")
            .start_event("s")
            .user_task("wait")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .event_sub_process(
                "esp",
                "esp_start",
                nanobpmn_engine_core::EventSubProcessTrigger::Signal {
                    signal_name: "go".into(),
                },
                false,
            )
            .start_event("esp_start")
            .end_event("esp_end")
            .connect("esp_start", "esp_end")
            .contained_in("esp_start", "esp")
            .contained_in("esp_end", "esp")
            .build()
            .expect("valid persistent-signal process")
    }

    // #2578 review: a non-interrupting signal event sub-process keeps its
    // subscription OPEN after delivery. Once delivered (subscription key at or
    // below the chunk's cursor) it is outside the remaining window, so an
    // unreadable cold row for it must not reject a later chunk either — the
    // cold index must window on the SUBSCRIPTION key, not the instance key.
    #[test]
    fn signal_chunk_ignores_an_unreadable_already_delivered_persistent_subscriber() {
        let (_, mut journal, keys, paths) =
            replica_pair("fanout-delivered-2578", persistent_signal_model, 3);
        journal.set_fanout_cap(1);
        journal
            .apply_synced(Command::BroadcastSignal {
                signal_name: "go".into(),
                variables: BTreeMap::new(),
                signal_key: None,
            })
            .unwrap();
        let fanout = journal.engine.pending_fanout_keys()[0];
        // The first recipient was delivered and still holds its open
        // subscription; spill it again and make its row unreadable.
        journal.force_cold_spill_all();
        corrupt_row(&paths[1], "cold", "snapshot", keys[0]);
        let mut chunks = 0;
        while let Some(key) = journal.engine.pending_fanout_keys().first().copied() {
            assert_eq!(key, fanout);
            journal
                .apply_synced(Command::ContinueFanout { key })
                .expect("the delivered subscriber is outside the chunk's window");
            chunks += 1;
        }
        assert_eq!(chunks, 2, "the two remaining recipients");
    }

    // #2578 review: a capped buffered-message expiry sweep can leave a backlog
    // after the final timer fired; the Raft tick gate must keep proposing
    // `TriggerTimers` until it is swept.
    #[test]
    fn has_due_timers_covers_expired_buffered_messages() {
        let mut journal = Journal::in_memory();
        journal.set_fanout_cap(1);
        // The cap is raised to the tick's source count (#2662): five
        // expired messages leave one after the first sweep.
        for i in 0..5 {
            journal
                .apply_synced(Command::CorrelateMessage {
                    synchronous_correlation: false,
                    message_name: format!("nobody-{i}"),
                    correlation_key: "c".into(),
                    variables: BTreeMap::new(),
                    business_id: None,
                    message_key: None,
                    time_to_live: Some(10),
                    message_id: None,
                    deadline: None,
                })
                .unwrap();
        }
        let now = u64::MAX / 2;
        assert!(
            journal.has_due_timers(now),
            "expired messages await a sweep"
        );
        journal
            .apply_synced(Command::TriggerTimers { now })
            .unwrap();
        assert!(journal.has_due_timers(now), "the capped sweep left one");
        journal
            .apply_synced(Command::TriggerTimers { now })
            .unwrap();
        assert!(!journal.has_due_timers(now), "backlog swept");
    }

    // #2578 review: process-level start timers are capped per tick too; the
    // tick gate must see a due start-timer backlog with no ordinary timer.
    // A cap below the tick's source count is raised to it (#2662), so one
    // more start timer than that leaves a backlog after the first tick.
    #[test]
    fn has_due_timers_covers_due_start_timers() {
        use nanobpmn_engine_core::ProcessBuilder;
        let mut journal = Journal::in_memory();
        journal.set_fanout_cap(1);
        for i in 0..5 {
            let def = ProcessBuilder::new(format!("delayed-{i}"))
                .timer_start_event_once("start", 10)
                .end_event("end")
                .connect("start", "end")
                .build()
                .unwrap();
            journal.apply_synced(Command::DeployProcess(def)).unwrap();
        }
        let now = u64::MAX / 2;
        assert!(journal.has_due_timers(now), "due start timers await a tick");
        journal
            .apply_synced(Command::TriggerTimers { now })
            .unwrap();
        assert!(journal.has_due_timers(now), "the capped tick left one");
        journal
            .apply_synced(Command::TriggerTimers { now })
            .unwrap();
        assert!(!journal.has_due_timers(now), "backlog fired");
    }

    // #1470: the same shape for a due cold timer under Raft apply.
    #[test]
    fn replicated_trigger_timers_fails_closed_on_unreadable_due_cold_timer() {
        let (mut healthy, mut impaired, keys, paths) =
            replica_pair("raft-timer-1470", timed_demo, 1);
        corrupt_row(&paths[1], "cold", "snapshot", keys[0]);
        let cmd = Command::TriggerTimers { now: 1_000 };

        let events = healthy.apply_synced(cmd.clone()).unwrap();
        assert!(!events.is_empty(), "healthy replica fires the due timer");
        assert_eq!(
            impaired.apply_command(cmd).err(),
            Some(EngineError::InstanceUnavailable {
                instance_key: keys[0]
            }),
            "impaired replica must fail closed, not skip the due timer"
        );
        assert_eq!(impaired.cold_count(), 1, "timer stays cold and armed");
        drop((healthy, impaired));
        for p in paths {
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    // #1483: the Raft tick pre-check gates proposing `TriggerTimers` on "is
    // anything due". Gating on HOT timers alone never proposes the command when
    // every due timer is cold-spilled, and `TriggerTimers` is the only path that
    // rehydrates them — the timers never fire. `Journal::has_due_timers` is the
    // hot ∪ cold probe that gate must use.
    #[test]
    fn has_due_timers_covers_cold_spilled_instances() {
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        journal.set_cold_spill(store, 1, 0);
        let _ = journal
            .apply_synced(Command::DeployProcess(timed_demo()))
            .unwrap();
        let (events, _) = journal
            .apply_command_at(Command::create_instance("timed"), 0)
            .unwrap();
        let key = events.iter().find_map(|e| e.instance_key()).unwrap();

        // Hot: the timer (due at 10) is resident and visible to the probe.
        assert!(journal.instance(key).is_some(), "instance is hot");
        assert!(!journal.has_due_timers(9), "not yet due");
        assert!(journal.has_due_timers(10), "hot timer due at boundary");

        // Cold: the probe must still see the due timer through the routing
        // index, and proposing the command must rehydrate the instance and
        // fire the timer.
        assert_eq!(journal.force_cold_spill_all(), 1, "instance spills cold");
        assert!(journal.instance(key).is_none(), "instance is cold");
        assert!(
            journal.has_due_timers(10),
            "cold timer still visible to the tick pre-check"
        );
        let (events, _) = journal
            .apply_command_at(Command::TriggerTimers { now: 10 }, 10)
            .unwrap();
        assert!(!events.is_empty(), "the cold timer fires once triggered");
        assert!(journal.instance(key).is_some(), "firing rehydrated it");
        // The fired timer is retained (never re-fires); the probe must no
        // longer see anything due — no hot timer and no cold index entry.
        assert!(!journal.has_due_timers(u64::MAX), "no armed timer remains");
    }

    #[test]
    fn unreadable_cold_store_keeps_instance_routable() {
        let path = restart_store_path("broken-cold-1388");
        let (mut journal, key) = cold_file_journal(&path);
        break_store(&path);

        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(
            journal.apply_command(Command::cancel_instance(key)).err(),
            Some(EngineError::InstanceUnavailable { instance_key: key }),
            "unreadable store fails the command closed, never NotFound"
        );
        assert_eq!(journal.cold_count(), 1, "cold index entry kept");
        assert!(journal.offheap_read_failures() >= 2);
        assert!(journal.quarantined_orphans().is_empty());
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn rehydrated_cold_row_is_forgotten_only_after_restore() {
        let path = restart_store_path("ok-cold-1388");
        let (mut journal, key) = cold_file_journal(&path);
        let jobs = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(jobs.len(), 1);
        assert!(journal.instance(key).is_some());
        assert_eq!(raw_row_count(&path, "cold", key), 0, "row forgotten");
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn absent_cold_row_is_quarantined() {
        let path = restart_store_path("absent-cold-1388");
        let (mut journal, key) = cold_file_journal(&path);
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[key]).unwrap();

        let _ = journal.apply_synced(Command::cancel_instance(key));
        assert_eq!(journal.cold_count(), 0);
        assert_eq!(journal.quarantined_orphans(), vec![key]);
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// Breaks the store at `path` so every read errors (drops both tables) —
    /// the *unreadable* (transient-class) failure, as opposed to an absent row.
    fn break_store(path: &std::path::Path) {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch("DROP TABLE spill; DROP TABLE cold;")
            .unwrap();
    }

    // #1383: a spilled instance whose variable row is DEFINITIVELY absent (the
    // store reads fine, the row is gone) must not block snapshots forever — its
    // variables are already lost, and failing closed only stalled compaction for
    // every other instance (23 days, 5.5 GiB on the engine host). The fold quarantines
    // it: snapshotted resident with an empty variable set; every other spilled
    // instance keeps its payload.
    #[test]
    fn try_engine_snapshot_quarantines_missing_spill_row() {
        use nanobpmn_engine_core::Value;

        let path = restart_store_path("orphan-spill");
        let (journal, keys) = spilled_journal(&path, 2);
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        store.forget(&[keys[0]]).unwrap();

        assert!(
            journal.try_engine_snapshot().is_none(),
            "the strict (Raft) capture must not publish a replica-local orphan"
        );
        assert!(journal.quarantined_orphans().is_empty());
        let snap = journal
            .try_engine_snapshot_quarantining()
            .expect("a definitive orphan must not block the local rotation");
        let orphan = &snap.state.instances[&keys[0]];
        assert!(
            !orphan.variables_spilled,
            "orphan no longer flagged spilled"
        );
        assert!(
            orphan.variables.is_empty(),
            "orphan's lost variables stay empty"
        );
        let healthy = &snap.state.instances[&keys[1]];
        assert_eq!(
            healthy.variables.get("data"),
            Some(&Value::Str("payload-1".to_string()))
        );
        assert_eq!(journal.quarantined_orphans(), vec![keys[0]]);
        // Repeated ticks keep succeeding (no retry-forever).
        assert!(journal.try_engine_snapshot_quarantining().is_some());

        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // Copilot review #1332 / #1383: an UNREADABLE spill store (SQLite error —
    // possibly transient) must still fail closed so the rotation aborts before
    // the seal and the next tick retries; only a definitive absence is
    // quarantined.
    #[test]
    fn try_engine_snapshot_fails_closed_on_unreadable_spill_store() {
        let path = restart_store_path("fail-closed-spill");
        let (journal, _keys) = spilled_journal(&path, 2);
        break_store(&path);

        assert!(
            journal.try_engine_snapshot().is_none(),
            "snapshot rotation must abort when a spilled payload cannot be read"
        );
        assert!(journal.quarantined_orphans().is_empty());
        let _ = journal.engine_snapshot();

        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1385: the #1383 failure mode (an unreadable payload fail-closing every
    // snapshot) must NAME the blocking instance key for /health, log the
    // blocker once rather than every tick, and clear once the store reads again
    // — proven across a store outage and its repair, deterministically.
    #[test]
    fn unreadable_spill_store_names_blocker_dedupes_logs_and_clears_on_recovery() {
        let path = restart_store_path("blocker-spill");
        let (journal, keys) = spilled_journal(&path, 2);
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("ALTER TABLE spill RENAME TO spill_offline;")
            .unwrap();

        for _ in 0..3 {
            assert!(journal.try_engine_snapshot_quarantining().is_none());
        }
        let blockers = journal.snapshot_blockers();
        assert_eq!(blockers.len(), 1, "the fold aborts at the first blocker");
        assert!(
            keys.contains(&blockers[0]),
            "{blockers:?} names a real instance"
        );
        assert_eq!(
            journal.snapshot_blocker_logs_suppressed(),
            2,
            "the same blocker is logged once, then only counted"
        );
        assert!(
            journal.quarantined_orphans().is_empty(),
            "unreadable != orphan"
        );

        conn.execute_batch("ALTER TABLE spill_offline RENAME TO spill;")
            .unwrap();
        assert!(journal.try_engine_snapshot_quarantining().is_some());
        assert!(journal.snapshot_blockers().is_empty(), "cleared on success");

        // A recurrence after recovery is a NEW incident and logs again.
        conn.execute_batch("ALTER TABLE spill RENAME TO spill_offline;")
            .unwrap();
        assert!(journal.try_engine_snapshot_quarantining().is_none());
        assert_eq!(journal.snapshot_blocker_logs_suppressed(), 2);

        drop(conn);
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1383 regression: a snapshot carried over from a pre-#1331 binary holds an
    // instance with `variables_spilled = true` and its empty placeholder, while
    // the spill store was wiped. Recovery must (a) reconcile it at boot —
    // quarantining it with a cleared flag — and (b) snapshot successfully, both
    // before and after reconciliation.
    #[test]
    fn recovered_spilled_orphan_is_reconciled_and_does_not_block_snapshots() {
        let old_path = restart_store_path("orphan-boot-old");
        let (journal, keys) = spilled_journal(&old_path, 2);
        // The raw (unfolded) engine snapshot is what a pre-#1331 build persisted.
        let legacy = journal.engine.snapshot();
        assert!(legacy.state.instances[&keys[0]].variables_spilled);
        drop(journal);

        // Boot over a fresh, empty spill store (pre-#1331 wiped it at boot).
        let new_path = restart_store_path("orphan-boot-new");
        let mut rebooted = reboot_from(&new_path, legacy);
        assert!(
            rebooted.try_engine_snapshot_quarantining().is_some(),
            "orphans must not block the snapshot even before reconciliation"
        );

        let mut orphans = rebooted.reconcile_offheap_orphans();
        orphans.sort_unstable();
        let mut expected = keys.clone();
        expected.sort_unstable();
        assert_eq!(orphans, expected, "every spilled orphan is quarantined");
        for key in &keys {
            assert!(!rebooted.engine.is_variables_spilled(*key));
        }
        assert_eq!(rebooted.quarantined_orphans(), expected);
        assert!(
            rebooted.reconcile_offheap_orphans().is_empty(),
            "reconciliation is idempotent"
        );
        assert!(rebooted.try_engine_snapshot().is_some());

        drop(rebooted);
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
    }

    // #1384: a quarantined off-heap orphan must carry a durable, replicated
    // incident ("variables lost: spill row missing") — the loss is today only
    // logged, never recorded on the instance, so an operator cannot see it via
    // the incidents API. The incident must survive snapshot+recovery (it is
    // journaled engine state, not a host-side note).
    #[test]
    fn quarantined_orphan_carries_a_durable_incident() {
        let old_path = restart_store_path("orphan-incident-old");
        let (journal, keys) = spilled_journal(&old_path, 2);
        let legacy = journal.engine.snapshot();
        drop(journal);

        let new_path = restart_store_path("orphan-incident-new");
        let mut rebooted = reboot_from(&new_path, legacy);
        let mut orphans = rebooted.reconcile_offheap_orphans();
        orphans.sort_unstable();
        let mut expected = keys.clone();
        expected.sort_unstable();
        assert_eq!(orphans, expected, "every spilled orphan is quarantined");

        // Every quarantined orphan carries an active VariablesLost incident.
        let active = rebooted.engine.active_incidents();
        let mut incidented: Vec<Key> = active
            .iter()
            .filter(|i| i.kind == nanobpmn_engine_core::IncidentKind::VariablesLost)
            .map(|i| i.instance_key)
            .collect();
        incidented.sort_unstable();
        assert_eq!(
            incidented, expected,
            "each quarantined orphan must carry an active VariablesLost incident"
        );
        for key in &expected {
            let incident = active
                .iter()
                .find(|i| i.instance_key == *key)
                .expect("orphan incident present");
            assert_eq!(incident.state, nanobpmn_engine_core::IncidentState::Active);
            assert!(
                incident.reason.contains("spill row missing"),
                "incident reason names the loss, got: {}",
                incident.reason
            );
        }

        // The incident is durable journaled state: it survives a snapshot+recovery
        // round-trip (crash/restart), still active, still pinned to the instance.
        let snap = rebooted
            .try_engine_snapshot()
            .expect("snapshot succeeds after quarantine");
        let restart_path = restart_store_path("orphan-incident-restart");
        let restarted = reboot_from(&restart_path, snap);
        let active_after = restarted.engine.active_incidents();
        let mut incidented_after: Vec<Key> = active_after
            .iter()
            .filter(|i| i.kind == nanobpmn_engine_core::IncidentKind::VariablesLost)
            .map(|i| i.instance_key)
            .collect();
        incidented_after.sort_unstable();
        assert_eq!(
            incidented_after, expected,
            "the VariablesLost incident survives snapshot+recovery"
        );

        drop(rebooted);
        drop(restarted);
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(restart_path.parent().unwrap());
    }

    // #1384 durability: the `VariablesLost` incident is *journaled* (persisted to
    // the event log by `apply_command_at` → `persist`), not just held in memory.
    // After the boot reconcile raises it on a file-backed journal, the persisted
    // journal contains the `IncidentRaised` frame, and replaying that frame into a
    // fresh engine reconstructs the identical incident (the follower-replay /
    // crash-recovery contract the issue requires).
    #[test]
    fn quarantine_incident_is_journaled_and_replays() {
        // Build a legacy snapshot holding a spilled orphan (variables_spilled=true
        // over a store whose row is then wiped).
        let old_path = restart_store_path("orphan-journal-old");
        let (journal, keys) = spilled_journal(&old_path, 1);
        let legacy = journal.engine.snapshot();
        let key = keys[0];
        drop(journal);

        // Restore the orphan into a FILE-BACKED journal and reconcile: the
        // incident must be raised AND persisted to the journal on disk.
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-orphan-incident-journal-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let journal_path = dir.join("test.journal");
        let new_path = restart_store_path("orphan-journal-new");
        {
            let mut journal = Journal::open(&journal_path).unwrap();
            let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&new_path)).unwrap());
            journal.set_spill(store, usize::MAX);
            journal
                .restore_engine_from_snapshot(legacy)
                .expect("restore");
            assert!(
                journal.engine.is_variables_spilled(key),
                "precondition: orphan"
            );
            assert_eq!(journal.reconcile_offheap_orphans(), vec![key]);
            // The reconcile persists synchronously through the writer; drop to
            // flush+close before reading the file back.
        }

        // The durable journal on disk contains the IncidentRaised frame.
        let persisted = Journal::read_events(&journal_path).unwrap();
        let raised: Vec<_> = persisted
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    Event::IncidentRaised {
                        kind: nanobpmn_engine_core::IncidentKind::VariablesLost,
                        instance_key,
                        ..
                    } if *instance_key == key
                )
            })
            .collect();
        assert_eq!(
            raised.len(),
            1,
            "the VariablesLost IncidentRaised is persisted to the journal"
        );

        // Replaying the persisted journal reconstructs the incident on a fresh
        // engine (follower replay / crash recovery), identical to the leader's.
        let replayed = nanobpmn_engine_core::Engine::replay(persisted);
        let active = replayed.active_incidents();
        assert_eq!(active.len(), 1);
        assert_eq!(
            active[0].kind,
            nanobpmn_engine_core::IncidentKind::VariablesLost
        );
        assert_eq!(active[0].instance_key, key);
        assert!(active[0].reason.contains("spill row missing"));

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
    }

    // #1383: reconciliation leaves a spilled instance whose row EXISTS alone.
    #[test]
    fn reconcile_keeps_healthy_spilled_instances() {
        let path = restart_store_path("reconcile-healthy");
        let (mut journal, keys) = spilled_journal(&path, 2);
        assert!(journal.reconcile_offheap_orphans().is_empty());
        for key in &keys {
            assert!(journal.engine.is_variables_spilled(*key));
        }
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1383 (cold tier): a cold instance whose row is definitively absent is
    // quarantined (omitted) rather than blocking every classic and lean
    // snapshot forever.
    #[test]
    fn snapshot_quarantines_missing_cold_row() {
        let mut journal = cold_journal();
        let key = deploy_and_create(&mut journal);
        assert!(
            journal.force_cold_spill_all() >= 1,
            "precondition: went cold"
        );
        journal
            .cold
            .as_ref()
            .expect("cold spill configured")
            .store
            .forget(&[key])
            .unwrap();

        assert!(
            journal.try_engine_snapshot().is_none(),
            "the strict (Raft) capture must not omit a replica-local cold orphan"
        );
        let snap = journal
            .try_engine_snapshot_quarantining()
            .expect("classic snapshot proceeds past a definitive cold orphan");
        assert!(!snap.state.instances.contains_key(&key));
        assert!(
            journal.lean_snapshot_and_cold_upserts().is_some(),
            "lean checkpoint proceeds past a definitive cold orphan"
        );
        assert_eq!(journal.quarantined_orphans(), vec![key]);
    }

    // Copilot review #1332 / #1383 (cold tier): an UNREADABLE cold store still
    // aborts both the classic fold and the lean checkpoint fold.
    #[test]
    fn try_engine_snapshot_fails_closed_on_unreadable_cold_store() {
        let path = restart_store_path("fail-closed-cold");
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&path)).unwrap());
        journal.set_cold_spill(store, 1, 0);
        let _key = deploy_and_create(&mut journal);
        assert!(
            journal.force_cold_spill_all() >= 1,
            "precondition: went cold"
        );
        break_store(&path);

        assert!(
            journal.try_engine_snapshot().is_none(),
            "classic snapshot must abort when a cold instance cannot be read"
        );
        assert!(
            journal.lean_snapshot_and_cold_upserts().is_none(),
            "lean checkpoint must abort when a cold instance cannot be read"
        );
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // Copilot review on #1387: a legacy spilled instance whose resident map
    // already holds journal-tail variable updates must KEEP them when the
    // orphan is quarantined — both in the rotation fold and at boot.
    #[test]
    fn quarantine_preserves_surviving_resident_variables() {
        use nanobpmn_engine_core::Value;

        let old_path = restart_store_path("orphan-tail-old");
        let (journal, keys) = spilled_journal(&old_path, 1);
        let mut legacy = journal.engine.snapshot();
        drop(journal);
        let key = keys[0];
        let inst = legacy.state.instances.get_mut(&key).unwrap();
        assert!(inst.variables_spilled);
        let mut tail = BTreeMap::new();
        tail.insert("late".to_string(), Value::Str("tail-update".to_string()));
        inst.variables = Arc::new(tail);

        let new_path = restart_store_path("orphan-tail-new");
        let mut rebooted = reboot_from(&new_path, legacy);
        let snap = rebooted.try_engine_snapshot_quarantining().unwrap();
        assert_eq!(
            snap.state.instances[&key].variables.get("late"),
            Some(&Value::Str("tail-update".to_string())),
            "rotation fold keeps surviving resident variables"
        );
        assert_eq!(rebooted.reconcile_offheap_orphans(), vec![key]);
        assert_eq!(
            rebooted.engine.state().instances[&key]
                .variables
                .get("late"),
            Some(&Value::Str("tail-update".to_string())),
            "boot reconciliation keeps surviving resident variables"
        );

        drop(rebooted);
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
    }

    // #1384 review: a HEALTHY spilled instance (row present) also has its
    // snapshot-copy flag cleared by the fold; it must not be mistaken for an
    // orphan and must not raise a VariablesLost incident.
    #[test]
    fn healthy_spill_snapshot_raises_no_incident() {
        let path = restart_store_path("healthy-snap-1384");
        let (mut journal, keys) = spilled_journal(&path, 1);
        assert!(journal.engine.is_variables_spilled(keys[0]));
        let snap = journal
            .try_engine_snapshot_quarantining_with_incidents()
            .expect("capture succeeds");
        assert!(!snap.state.instances[&keys[0]].variables.is_empty());
        assert!(
            journal.engine.active_incidents().is_empty(),
            "no false loss"
        );
        assert!(journal.quarantined_orphans().is_empty());
        drop(journal);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1384 review (Copilot on #1442): raising the quarantine incident must NOT
    // run the per-command spill housekeeping (`maybe_spill`). The orphan's
    // surviving resident variables were just restored for the outer consumer
    // (here: a job activation); a due spill check with an exhausted budget must
    // not re-spill the orphan before that consumer reads them (which would
    // withhold the job / fail the outer command with `InstanceUnavailable`).
    #[test]
    fn orphan_quarantine_does_not_respill_restored_variables() {
        let old_path = restart_store_path("orphan-respill-1384-old");
        let (journal, keys) = spilled_journal(&old_path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let key = keys[0];

        // Reboot over a store whose row was wiped (orphan), with the spill
        // budget EXHAUSTED (cap 0): any `maybe_spill` re-sheds every resident
        // spill candidate — including a freshly restored orphan.
        let new_path = restart_store_path("orphan-respill-1384-new");
        let mut orphan_journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(Some(&new_path)).unwrap());
        orphan_journal.set_spill(store, 0);
        orphan_journal
            .restore_engine_from_snapshot(legacy)
            .expect("restore");
        assert!(orphan_journal.engine.is_variables_spilled(key));

        // Activation discovers the orphan, quarantines it and raises the
        // incident. The incident raise must not re-spill the restored orphan:
        // the job is handed out with the surviving resident variables.
        let activated = orphan_journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(activated.len(), 1, "the orphan's job is not withheld");
        assert!(
            !orphan_journal.engine.is_variables_spilled(key),
            "the restored orphan is not re-spilled by the incident raise"
        );
        assert_eq!(orphan_journal.engine.active_incidents().len(), 1);

        // Housekeeping is deferred, not lost: a later ordinary command runs
        // its `maybe_spill` and re-sheds the orphan once it is spillable again
        // (it holds only its empty surviving map until a SetVariables repopulates
        // it, so here we give it a payload first).
        let mut vars = std::collections::BTreeMap::new();
        vars.insert(
            "data".to_string(),
            nanobpmn_engine_core::Value::Str("surviving".to_string()),
        );
        let _ = orphan_journal
            .apply_synced(Command::set_variables(key, vars))
            .unwrap();
        orphan_journal.force_spill_scan();
        assert!(
            orphan_journal.engine.is_variables_spilled(key),
            "the next command's housekeeping re-sheds the orphan"
        );

        drop(orphan_journal);
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
    }

    // #1384 review: snapshot-first quarantine must clear the LIVE spilled flag,
    // so resolving the incident does not re-raise it on the next snapshot.
    #[test]
    fn snapshot_quarantine_then_resolve_does_not_reraise() {
        let old_path = restart_store_path("snap-resolve-1384-old");
        let (journal, keys) = spilled_journal(&old_path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let new_path = restart_store_path("snap-resolve-1384-new");
        let mut rebooted = reboot_from(&new_path, legacy);
        rebooted
            .try_engine_snapshot_quarantining_with_incidents()
            .expect("capture");
        assert!(
            !rebooted.engine.is_variables_spilled(keys[0]),
            "live flag cleared"
        );
        let incident = rebooted.engine.active_incidents()[0].key;
        let _ = rebooted
            .apply_command_at(Command::resolve_incident(incident), 9)
            .unwrap();
        assert!(rebooted.engine.active_incidents().is_empty());
        rebooted
            .try_engine_snapshot_quarantining_with_incidents()
            .expect("capture");
        assert!(
            rebooted.engine.active_incidents().is_empty(),
            "resolved loss is not re-raised"
        );
        drop(rebooted);
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
    }

    // #1384 review: under replicated apply the rotation capture is strict — it
    // must neither mint a replica-local incident nor mutate live state.
    #[test]
    fn replicated_snapshot_rotation_is_strict_on_orphan() {
        let old_path = restart_store_path("raft-snap-1384-old");
        let (journal, keys) = spilled_journal(&old_path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let new_path = restart_store_path("raft-snap-1384-new");
        let mut orphaned = reboot_from(&new_path, legacy.clone());
        let mut with_row = reboot_from(&old_path, legacy);
        orphaned.set_replicated_apply(true);
        with_row.set_replicated_apply(true);
        assert!(
            orphaned
                .try_engine_snapshot_quarantining_with_incidents()
                .is_none()
        );
        assert!(
            with_row
                .try_engine_snapshot_quarantining_with_incidents()
                .is_some()
        );
        assert!(orphaned.engine.active_incidents().is_empty());
        assert!(
            orphaned.engine.is_variables_spilled(keys[0]),
            "live state untouched"
        );
        let (a, _) = with_row
            .apply_command_at(Command::create_instance("demo"), 8)
            .unwrap();
        let (b, _) = orphaned
            .apply_command_at(Command::create_instance("demo"), 8)
            .unwrap();
        assert_eq!(a, b, "no replica-local key minted");
        drop((orphaned, with_row));
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
    }

    // #1384 review: a snapshot-first discovery must raise the durable
    // `VariablesLost` incident BEFORE the snapshot seals. Previously the rotation
    // fold only recorded the orphan locally and cleared its spilled flag in the
    // sealed snapshot, so a restart restored the cleared flag with no incident and
    // boot reconciliation never reported the loss. The capture-and-incident path
    // (`try_engine_snapshot_quarantining_with_incidents`) closes that gap.
    #[test]
    fn snapshot_first_discovery_raises_a_durable_incident() {
        let old_path = restart_store_path("orphan-snapfirst-old");
        let (journal, keys) = spilled_journal(&old_path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let key = keys[0];

        // Reboot over a store whose row was wiped, then take the QUARANTINING
        // capture directly (snapshot discovers the loss before any boot
        // reconciliation runs).
        let new_path = restart_store_path("orphan-snapfirst-new");
        let mut rebooted = reboot_from(&new_path, legacy);
        assert!(
            rebooted.engine.is_variables_spilled(key),
            "precondition: orphan still spilled in live state"
        );

        let snap = rebooted
            .try_engine_snapshot_quarantining_with_incidents()
            .expect("quarantining capture succeeds");

        // The snapshot sealed the orphan with its spilled flag cleared...
        assert!(
            !snap.state.instances[&key].variables_spilled,
            "snapshot clears the lost spill flag"
        );
        // ...AND the live engine now carries the durable incident.
        let active = rebooted.engine.active_incidents();
        let incident = active
            .iter()
            .find(|i| {
                i.instance_key == key && i.kind == nanobpmn_engine_core::IncidentKind::VariablesLost
            })
            .expect("snapshot-first discovery raises the VariablesLost incident");
        assert_eq!(incident.state, nanobpmn_engine_core::IncidentState::Active);
        assert!(incident.reason.contains("spill row missing"));

        // The captured snapshot ALSO carries the incident, so a restart from it
        // restores the report (no dependence on a second reconciliation pass).
        let restart_path = restart_store_path("orphan-snapfirst-restart");
        let restarted = reboot_from(&restart_path, snap);
        let active_after = restarted.engine.active_incidents();
        assert!(
            active_after.iter().any(|i| {
                i.instance_key == key && i.kind == nanobpmn_engine_core::IncidentKind::VariablesLost
            }),
            "the incident survives the snapshot it was raised into"
        );

        drop(rebooted);
        drop(restarted);
        let _ = std::fs::remove_dir_all(old_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(new_path.parent().unwrap());
        let _ = std::fs::remove_dir_all(restart_path.parent().unwrap());
    }

    // Copilot review on #1387: with NO spill store wired, absence cannot be
    // proven — neither the fold nor boot reconciliation may quarantine.
    #[test]
    fn unwired_spill_store_is_not_proof_of_absence() {
        let path = restart_store_path("orphan-unwired");
        let (journal, keys) = spilled_journal(&path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let mut rebooted = Journal::in_memory();
        rebooted
            .restore_engine_from_snapshot(legacy)
            .expect("restore");

        assert!(rebooted.try_engine_snapshot_quarantining().is_none());
        assert!(rebooted.reconcile_offheap_orphans().is_empty());
        assert!(rebooted.engine.is_variables_spilled(keys[0]));
        assert!(rebooted.quarantined_orphans().is_empty());

        drop(rebooted);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // Copilot review on #1418: with NO spill store wired the restore is a
    // no-op, so modify/migrate would evaluate against the empty placeholder.
    // Both must fail closed as retryable instead.
    #[test]
    fn unwired_spill_store_rejects_modify_and_migrate_as_retryable() {
        let path = restart_store_path("unwired-modify-migrate-1418");
        let (journal, keys) = spilled_journal(&path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let mut rebooted = Journal::in_memory();
        rebooted
            .restore_engine_from_snapshot(legacy)
            .expect("restore");

        for command in [
            Command::migrate_instance(keys[0], 0, Vec::new()),
            Command::modify_instance(keys[0], Vec::new(), Vec::new()),
        ] {
            let result = rebooted.apply_command(command);
            assert!(
                matches!(
                    result,
                    Err(EngineError::InstanceUnavailable { instance_key }) if instance_key == keys[0]
                ),
                "unwired spill store must reject as retryable, got {:?}",
                result.as_ref().err()
            );
            assert!(
                rebooted.engine.is_variables_spilled(keys[0]),
                "still spilled"
            );
        }

        drop(rebooted);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // Copilot review on #1387: lean mode enabled over a legacy spilled
    // snapshot — the new var store misses but the legacy spill row survives.
    // That is not an orphan: fail closed, never clear the flag.
    #[test]
    fn lean_over_legacy_spill_row_is_not_quarantined() {
        let path = restart_store_path("orphan-lean-legacy");
        let (journal, keys) = spilled_journal(&path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let vpath = restart_store_path("orphan-lean-legacy-vs");
        let mut rebooted = reboot_from(&path, legacy);
        let varstore = Arc::new(crate::varstore::VarStore::open(Some(&vpath)).unwrap());
        rebooted.set_varstore(varstore);

        assert!(rebooted.try_engine_snapshot_quarantining().is_none());
        assert!(rebooted.reconcile_offheap_orphans().is_empty());
        assert!(rebooted.engine.is_variables_spilled(keys[0]));

        drop(rebooted);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
        let _ = std::fs::remove_dir_all(vpath.parent().unwrap());
    }

    // Copilot review on #1387: lean mode over a legacy placeholder snapshot
    // with the legacy tier unwired — an empty var store proves nothing.
    #[test]
    fn lean_with_unwired_legacy_tier_is_not_quarantined() {
        let path = restart_store_path("orphan-lean-unwired");
        let (journal, keys) = spilled_journal(&path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        let vpath = restart_store_path("orphan-lean-unwired-vs");
        let mut rebooted = Journal::in_memory();
        rebooted
            .restore_engine_from_snapshot(legacy)
            .expect("restore");
        let varstore = Arc::new(crate::varstore::VarStore::open(Some(&vpath)).unwrap());
        rebooted.set_varstore(varstore);

        assert!(rebooted.try_engine_snapshot_quarantining().is_none());
        assert!(rebooted.reconcile_offheap_orphans().is_empty());
        assert!(rebooted.engine.is_variables_spilled(keys[0]));
        assert!(rebooted.quarantined_orphans().is_empty());

        drop(rebooted);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
        let _ = std::fs::remove_dir_all(vpath.parent().unwrap());
    }

    // #1574 review: a lean var-store miss whose payload survives ONLY in the
    // legacy tier's whole-instance COLD row (not its spill row) is not a loss.
    // Both the inbox revalidation and the strict reconcile must consult both
    // legacy tables (`try_has_legacy_payload`) before declaring `Ok(None)`.
    #[test]
    fn lean_over_legacy_cold_row_report_is_not_parked() {
        let path = restart_store_path("orphan-lean-legacy-cold");
        let (journal, keys) = spilled_journal(&path, 1);
        let legacy = journal.engine.snapshot();
        drop(journal);
        // Borrow any cold row and store it under the spilled key, then drop
        // the spill row: only the legacy COLD table holds a payload now.
        let cold_path = restart_store_path("orphan-lean-legacy-cold-src");
        let (cold_journal, cold_key) = cold_file_journal(&cold_path);
        let cold_store = crate::varspill::VarSpillStore::open(Some(&cold_path)).unwrap();
        let row = cold_store.try_get_cold(cold_key).unwrap().unwrap();
        drop((cold_journal, cold_store));
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();
        store.put_cold(keys[0], &row).unwrap();
        assert!(store.try_get(keys[0]).unwrap().is_none());

        let vpath = restart_store_path("orphan-lean-legacy-cold-vs");
        let mut rebooted = reboot_from(&path, legacy);
        let varstore = Arc::new(crate::varstore::VarStore::open(Some(&vpath)).unwrap());
        rebooted.set_varstore(varstore);
        rebooted.set_replicated_apply(true);

        assert!(
            rebooted.peek_spilled_variables(keys[0]).is_err(),
            "not lost"
        );
        rebooted.orphans.inbox.record(keys[0], OrphanKind::Resident);
        rebooted.drain_orphan_backlog();
        assert!(rebooted.orphan_backlog().is_empty(), "stale report dropped");
        assert!(rebooted.reconcile_offheap_orphans().is_empty());
        assert!(rebooted.incidents().is_empty());

        drop((rebooted, store));
        for p in [&path, &cold_path, &vpath] {
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    // #1574 review: a report parked against the superseded engine must not
    // survive a healthy snapshot install — neither in the backlog (drained on
    // promotion) nor as an already-queued proposal (stamped by the leader).
    #[test]
    fn orphan_reports_are_discarded_on_engine_adoption() {
        let path = restart_store_path("orphan-adopt-1574");
        let (mut journal, keys) = spilled_journal(&path, 1);
        let healthy = journal.engine.snapshot();
        journal.set_replicated_apply(true);
        let sink = Arc::new(RecordingSink::default());
        journal.set_orphan_sink(sink.clone());
        let store = crate::varspill::VarSpillStore::open(Some(&path)).unwrap();
        store.forget(&[keys[0]]).unwrap();
        // Follower detects the loss and parks it; an off-thread miss also waits
        // in the inbox.
        let _ = journal.activate_jobs("demo-work", "w", 1, 60_000, 0);
        assert_eq!(journal.orphan_backlog(), vec![keys[0]], "parked");
        journal
            .orphans
            .inbox
            .record(keys[0] + 1, OrphanKind::Resident);
        assert!(
            journal
                .orphan_pending_stamp(keys[0], OrphanKind::Resident)
                .is_some(),
            "pending before adoption"
        );

        // A healthy, self-contained snapshot is installed.
        journal
            .restore_engine_from_snapshot(healthy)
            .expect("restore");
        assert!(journal.orphan_backlog().is_empty(), "backlog discarded");
        assert!(
            !journal.orphans.inbox.contains(keys[0] + 1),
            "inbox discarded"
        );
        assert!(
            journal
                .orphan_pending_stamp(keys[0], OrphanKind::Resident)
                .is_none(),
            "a queued stale proposal is not stamped"
        );

        // Promotion proposes nothing.
        journal.set_orphan_leadership(true);
        assert!(sink.keys().is_empty(), "nothing proposed after promotion");
        assert!(journal.incidents().is_empty());
        drop((journal, store));
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // ---- #1556: disk-backed operationReference persistence ----

    /// Every record in `dir`'s journal segments, in log order (the active `journal.jsonl`
    /// plus any `journal.seg.<start>.jsonl`; zero-padded starts sort in log order).
    fn segment_records_1556(dir: &std::path::Path) -> Vec<nanobpmn_engine_core::Record> {
        let mut segs: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("journal") && n.ends_with(".jsonl"))
            })
            .collect();
        segs.sort();
        assert!(!segs.is_empty(), "no journal segments written in {dir:?}");
        segs.iter()
            .flat_map(|p| crate::seglog::read_segment_records(p).unwrap())
            .collect()
    }

    fn temp_dir_1556(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-journal-1556-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Asserts every record of `events` (a contiguous run inside `records`,
    /// matched by position from `start`) carries exactly `reference`.
    fn assert_run_refs(
        records: &[nanobpmn_engine_core::Record],
        start: usize,
        events: &[Event],
        reference: Option<i64>,
    ) {
        for (i, event) in events.iter().enumerate() {
            let record = &records[start + i];
            assert_eq!(&record.event, event, "record {} out of order", start + i);
            assert_eq!(
                record.operation_reference,
                reference,
                "record {} ({event:?}) carries the wrong reference",
                start + i
            );
        }
    }

    /// #1657: cluster variables are replicated engine state — a restart over
    /// snapshot + journal tail recovers exactly the pre-restart set, kinds and
    /// metadata included, with no host handle to re-link.
    #[test]
    fn cluster_variables_survive_snapshot_and_tail_recovery() {
        use nanobpmn_engine_core::ClusterVariableKind;
        let create = |name: &str, kind| Command::CreateClusterVariable {
            tenant_id: None,
            name: name.to_string(),
            value: Value::Str("camunda.secrets.TOKEN".to_string()),
            kind,
            metadata: Default::default(),
            distributed: false,
            revision: 0,
        };
        let dir = temp_dir_1556("cluster-vars");
        let before = {
            let (mut j, _) = Journal::open_segmented(&dir).unwrap();
            let (_, c) = j
                .apply_command_ref_at(
                    create("inSnapshot", ClusterVariableKind::SecretReference),
                    1,
                    None,
                )
                .unwrap();
            c.blocking_wait();
            let (snap, covered) = j.snapshot_and_rotate().unwrap();
            crate::seglog::write_snapshot(&dir, snap, covered).unwrap();
            // The tail: one more create and an update, after the snapshot.
            let (_, c) = j
                .apply_command_ref_at(create("inTail", ClusterVariableKind::Json), 2, None)
                .unwrap();
            c.blocking_wait();
            let (_, c) = j
                .apply_command_ref_at(
                    Command::UpdateClusterVariable {
                        tenant_id: None,
                        name: "inSnapshot".to_string(),
                        value: Value::Int(2),
                        metadata: Default::default(),
                    },
                    3,
                    None,
                )
                .unwrap();
            c.blocking_wait();
            j.engine().cluster_variables().clone()
        };
        assert_eq!(
            before.get(None, "inSnapshot").map(|v| v.kind),
            Some(ClusterVariableKind::SecretReference)
        );

        let (j, _) = Journal::open_segmented(&dir).unwrap();
        assert_eq!(j.engine().cluster_variables(), &before);
        drop(j);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2578 review: the standalone tick routes each chunk's cross-partition
    /// follow-ups under the originating command's `operationReference`, so
    /// `continue_fanout` must report it for EVERY chunk — including the final
    /// one, which clears the continuation the reference is recorded on.
    #[test]
    fn continue_fanout_reports_the_originating_reference_for_every_chunk() {
        let mut journal = Journal::in_memory();
        journal.set_fanout_cap(1);
        let (_, c) = journal
            .apply_command_at(
                Command::DeployProcess(
                    ProcessBuilder::new("sigwait")
                        .start_event("s")
                        .signal_intermediate_catch_event("sig", "go")
                        .end_event("e")
                        .connect("s", "sig")
                        .connect("sig", "e")
                        .build()
                        .unwrap(),
                ),
                1,
            )
            .unwrap();
        c.detach();
        for t in 0..3 {
            let (_, c) = journal
                .apply_command_at(Command::create_instance("sigwait"), 2 + t)
                .unwrap();
            c.detach();
        }
        let (_, c) = journal
            .apply_command_ref_at(
                Command::BroadcastSignal {
                    signal_name: "go".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                },
                10,
                Some(42),
            )
            .unwrap();
        c.detach();
        let mut chunks = 0;
        while let Some(key) = journal.pending_fanout_keys().first().copied() {
            let (events, reference) = journal.continue_fanout(key, 11);
            assert!(!events.is_empty(), "each chunk delivers");
            assert_eq!(reference, Some(42), "chunk {chunks} keeps the reference");
            chunks += 1;
        }
        assert_eq!(chunks, 2, "the two recipients left after chunk 1");
        assert_eq!(journal.continue_fanout(1, 12).1, None, "nothing pending");
    }

    /// #2578 review: a tick-proposed `ContinueFanout` chunk carries no caller
    /// reference, yet its persisted records must carry the originating
    /// command's — in both the standalone and the Raft-buffered path.
    #[test]
    fn continuation_chunks_persist_the_originating_operation_reference() {
        for raft in [false, true] {
            let dir = temp_dir_1556(if raft {
                "fanout-ref-raft"
            } else {
                "fanout-ref"
            });
            {
                let (mut j, _) = Journal::open_segmented(&dir).unwrap();
                j.set_fanout_cap(1);
                let model = ProcessBuilder::new("sigwait")
                    .start_event("s")
                    .signal_intermediate_catch_event("sig", "go")
                    .end_event("e")
                    .connect("s", "sig")
                    .connect("sig", "e")
                    .build()
                    .unwrap();
                let (_, c) = j
                    .apply_command_ref_at(Command::DeployProcess(model), 1, None)
                    .unwrap();
                c.blocking_wait();
                for t in 0..3 {
                    let (_, c) = j
                        .apply_command_ref_at(Command::create_instance("sigwait"), 2 + t, None)
                        .unwrap();
                    c.blocking_wait();
                }
                let (_, c) = j
                    .apply_command_ref_at(
                        Command::BroadcastSignal {
                            signal_name: "go".into(),
                            variables: BTreeMap::new(),
                            signal_key: None,
                        },
                        10,
                        Some(77),
                    )
                    .unwrap();
                c.blocking_wait();
                let mut chunk_events = 0;
                let mut index = 100;
                while let Some(key) = j.engine.pending_fanout_keys().first().copied() {
                    if raft {
                        j.begin_raft_entry();
                    }
                    let (events, c) = j
                        .apply_command_ref_at(Command::ContinueFanout { key }, 11, None)
                        .unwrap();
                    chunk_events += events.len();
                    let c = if raft {
                        index += 1;
                        j.commit_raft_entry(index, format!("s{index}")).unwrap().1
                    } else {
                        c
                    };
                    c.blocking_wait();
                }
                assert!(chunk_events > 0, "the broadcast must have been chunked");
            }
            let records = segment_records_1556(&dir);
            let signal_at = records
                .iter()
                .position(|r| r.operation_reference == Some(77))
                .expect("the broadcast is stamped");
            let tail: Vec<_> = records[signal_at..]
                .iter()
                .filter(|r| !matches!(r.event, Event::RaftEntryApplied { .. }))
                .collect();
            assert!(
                tail.iter().all(|r| r.operation_reference == Some(77)),
                "every continuation record carries the originating reference: {tail:?}"
            );
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #2447 review: a non-Raft multi-event command batch is ONE atomic frame on
    /// the segmented log, so a torn tail drops it whole — recovery never keeps
    /// a decision while losing the records that follow it in the same batch.
    #[test]
    fn non_raft_multi_event_batch_is_dropped_whole_when_torn() {
        let dir = temp_dir_1556("torn-batch");
        let deployed = {
            let (mut j, _) = Journal::open_segmented(&dir).unwrap();
            let (deploy, c) = j
                .apply_command_ref_at(Command::DeployProcess(demo()), 1, None)
                .unwrap();
            c.blocking_wait();
            let (created, c) = j
                .apply_command_ref_at(Command::create_instance("demo"), 2, None)
                .unwrap();
            c.blocking_wait();
            assert!(created.len() > 1, "need a multi-event batch");
            deploy.len()
        };
        let active = dir.join(crate::seglog::ACTIVE_NAME);
        let bytes = std::fs::read(&active).unwrap();
        // Tear the last few bytes off the final (multi-event) batch.
        std::fs::write(&active, &bytes[..bytes.len() - 3]).unwrap();
        let records = segment_records_1556(&dir);
        assert_eq!(
            records.len(),
            deployed,
            "a torn batch must be dropped whole, not kept as a prefix"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2447 review: the legacy single-file journal
    /// (`NANOBPMN_JOURNAL_SEGMENTED=0`) frames a multi-event batch atomically
    /// too, so a torn tail drops it whole there as well.
    #[test]
    fn legacy_non_raft_multi_event_batch_is_dropped_whole_when_torn() {
        let dir = temp_dir_1556("torn-batch-legacy");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("journal.log");
        let deployed = {
            let mut j = Journal::open(&path).unwrap();
            let (deploy, c) = j
                .apply_command_ref_at(Command::DeployProcess(demo()), 1, None)
                .unwrap();
            c.blocking_wait();
            let (created, c) = j
                .apply_command_ref_at(Command::create_instance("demo"), 2, None)
                .unwrap();
            c.blocking_wait();
            assert!(created.len() > 1, "need a multi-event batch");
            deploy.len()
        };
        let bytes = std::fs::read(&path).unwrap();
        std::fs::write(&path, &bytes[..bytes.len() - 3]).unwrap();
        assert_eq!(
            Journal::read_events(&path).unwrap().len(),
            deployed,
            "a torn legacy batch must be dropped whole, not kept as a prefix"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2509: the deletion-fence state a recovered journal holds — the fence,
    /// its attempt, the released high-water mark and the tombstones.
    fn fence_state_2509(j: &Journal) -> String {
        let s = j.engine().state();
        format!(
            "fenced={:?} attempts={:?} released={:?} outbox={:?} deleted={:?}",
            s.deletion_fenced_resources,
            s.deletion_fence_attempt,
            s.deletion_fence_released,
            s.deletion_release_outbox,
            s.deleted_resources
        )
    }

    /// #2509: replays the deletion-attempt lifecycle on the deployment
    /// partition (begin -> abort -> begin -> decide) through a non-Raft
    /// segmented journal, writing every step as its own durable batch.
    /// Returns the step commands, built against the deployed definition.
    fn fence_steps_2509(dir: &std::path::Path) -> (Vec<Command>, Vec<String>, Vec<u64>) {
        let (mut j, _) = Journal::open_segmented(dir).unwrap();
        // Several partitions, so the abort and the decision each queue fence
        // releases for the other partitions and emit a MULTI-event batch —
        // persisted as one atomic frame (`persist_with`), not plaintext lines.
        j.set_num_partitions(3);
        let (deployed, c) = j
            .apply_command_ref_at(Command::DeployProcess(demo()), 1, None)
            .unwrap();
        c.blocking_wait();
        let key = deployed
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .expect("deployed a definition");
        let active = dir.join(crate::seglog::ACTIVE_NAME);
        let len = || std::fs::metadata(&active).unwrap().len();
        let mut states = vec![fence_state_2509(&j)];
        let mut lens = vec![len()];
        let mut steps = Vec::new();
        let mut attempt = 0;
        for (i, step) in ["begin", "abort", "begin", "decide"].iter().enumerate() {
            let command = match *step {
                "begin" => Command::BeginResourceDeletion {
                    resource_key: key,
                    drain: true,
                },
                "abort" => Command::FenceResourceDeletion {
                    resource_key: key,
                    release: true,
                    attempt,
                    drain: true,
                },
                _ => Command::DeleteResource {
                    resource_key: key,
                    distributed: None,
                    attempt,
                    delete_history: false,
                    drain: true,
                },
            };
            let (events, c) = j
                .apply_command_ref_at(command.clone(), 2 + i as u64, None)
                .unwrap();
            c.blocking_wait();
            assert!(!events.is_empty(), "step {step} emitted nothing");
            if *step != "begin" {
                assert!(
                    events.len() > 1,
                    "step {step} must be a multi-event (framed) batch: {events:?}"
                );
            }
            if *step == "begin" {
                attempt = j
                    .engine()
                    .state()
                    .deletion_fence_held_attempt(key)
                    .expect("attempt opened");
            }
            steps.push(command);
            states.push(fence_state_2509(&j));
            lens.push(len());
        }
        assert!(
            states.last().unwrap().contains(": Process"),
            "the lifecycle ends tombstoned: {}",
            states.last().unwrap()
        );
        (steps, states, lens)
    }

    /// #2509: a fenced deletion batch torn ANYWHERE inside its frame (a torn
    /// tail at every byte cut) recovers to exactly the state before that
    /// batch — never a prefix of it — and the whole frame recovers to the
    /// state after it. Covered for every step of the attempt lifecycle, so
    /// recovery never holds a fence without its attempt, releases a fence
    /// without its abort, or tombstones without lifting the fence.
    #[test]
    #[ignore = "nightly: RF=3 cluster, too heavy for the PR runner"]
    fn torn_tail_inside_a_fenced_deletion_batch_recovers_all_or_nothing() {
        let dir = temp_dir_1556("torn-fence-tail");
        let (_, states, lens) = fence_steps_2509(&dir);
        let active = dir.join(crate::seglog::ACTIVE_NAME);
        let full = std::fs::read(&active).unwrap();
        let scratch = temp_dir_1556("torn-fence-tail-scratch");
        for step in 1..lens.len() {
            let (start, end) = (lens[step - 1] as usize, lens[step] as usize);
            assert!(end > start + 1, "step {step} wrote a frame");
            for cut in start..=end {
                let _ = std::fs::remove_dir_all(&scratch);
                std::fs::create_dir_all(&scratch).unwrap();
                std::fs::write(scratch.join(crate::seglog::ACTIVE_NAME), &full[..cut]).unwrap();
                let (j, _) = Journal::open_segmented(&scratch).unwrap();
                let want = if cut == end {
                    &states[step]
                } else {
                    &states[step - 1]
                };
                assert_eq!(
                    &fence_state_2509(&j),
                    want,
                    "step {step}, cut at {cut} of [{start}, {end}]"
                );
            }
        }
        let _ = std::fs::remove_dir_all(&scratch);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2509: a torn WRITE inside the last fenced deletion batch (bytes of the
    /// atomic frame overwritten, the length intact) either is detected and the
    /// frame dropped whole — recovery lands on the state before that batch —
    /// or, for a damaged frame header, fails closed; never a partially applied
    /// fence transition.
    #[test]
    #[ignore = "nightly: RF=3 cluster, too heavy for the PR runner"]
    fn torn_write_inside_a_fenced_deletion_batch_recovers_all_or_nothing() {
        let dir = temp_dir_1556("torn-fence-write");
        let (_, states, lens) = fence_steps_2509(&dir);
        let active = dir.join(crate::seglog::ACTIVE_NAME);
        let full = std::fs::read(&active).unwrap();
        let scratch = temp_dir_1556("torn-fence-write-scratch");
        let step = lens.len() - 1;
        let (start, end) = (lens[step - 1] as usize, lens[step] as usize);
        // Classify every offset by the shared frame layout (#2509 review):
        // the per-offset contract, not aggregate counters, is what is checked.
        assert_eq!(
            full[start],
            crate::seglog::FRAME_MAGIC,
            "the last fenced batch is written as one atomic frame"
        );
        assert!(
            crate::seglog::codec_has_crc(full[start + 1]),
            "this build writes checksummed frames only"
        );
        let header_end = start + crate::seglog::FRAME_HEADER_LEN;
        let (mut payload_checked, mut header_failed_closed) = (0usize, 0usize);
        for at in start..end {
            let mut torn = full.clone();
            torn[at] ^= 0xFF;
            let _ = std::fs::remove_dir_all(&scratch);
            std::fs::create_dir_all(&scratch).unwrap();
            std::fs::write(scratch.join(crate::seglog::ACTIVE_NAME), &torn).unwrap();
            let opened = Journal::open_segmented(&scratch);
            if at >= header_end {
                // Checksum or payload damage: the CRC detects it and the frame
                // is dropped whole — recovery MUST succeed, on the state
                // before the batch.
                let (j, _) = opened.unwrap_or_else(|e| {
                    panic!("checksum/payload byte {at} of [{start}, {end}] torn must recover: {e}")
                });
                assert_eq!(
                    &fence_state_2509(&j),
                    &states[step - 1],
                    "checksum/payload byte {at} of [{start}, {end}] torn"
                );
                payload_checked += 1;
            } else {
                // Header damage (magic, codec, lengths) may be unrecoverable
                // and fail closed; if it opens, it must still be pre-batch —
                // never a partially applied fence transition.
                match opened {
                    Ok((j, _)) => assert_eq!(
                        &fence_state_2509(&j),
                        &states[step - 1],
                        "header byte {at} of [{start}, {end}] torn"
                    ),
                    Err(_) => header_failed_closed += 1,
                }
            }
        }
        assert_eq!(payload_checked, end - header_end, "every payload byte torn");
        assert!(
            header_failed_closed > 0,
            "header damage that fails closed was exercised"
        );
        let _ = std::fs::remove_dir_all(&scratch);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2447 review: an oversized non-Raft batch is refused (fail closed) and
    /// must NOT be projected into the read model — framing happens before the
    /// non-shared exporter send, mirroring `commit_raft_entry`.
    #[test]
    fn refused_oversized_batch_is_not_exported() {
        let dir = temp_dir_1556("refused-batch");
        let (mut j, _) = Journal::open_segmented(&dir).unwrap();
        let (deploy, c) = j
            .apply_command_ref_at(Command::DeployProcess(demo()), 1, None)
            .unwrap();
        c.blocking_wait();
        let (tx, rx) = std::sync::mpsc::channel::<ExportBatch>();
        j.set_exporter(tx, Arc::new(AtomicU64::new(0)));
        crate::seglog::TEST_FRAME_CAP.with(|cap| cap.set(Some(1)));
        let result = j.apply_command_ref_at(Command::create_instance("demo"), 2, None);
        crate::seglog::TEST_FRAME_CAP.with(|cap| cap.set(None));
        // The refusal surfaces as an apply ERROR, so a caller that only
        // `wait()`s its commit can never report success or run side effects
        // for the never-journaled batch (#2447 review).
        assert!(
            matches!(result, Err(EngineError::PartitionFenced { .. })),
            "an oversized batch must fail the command closed"
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert!(
            rx.try_recv().is_err(),
            "a refused write must not reach the read-model exporter"
        );
        // The refusal fences the journal: no later command, barrier or eventless
        // write may report durability over the never-logged batch (#2447 review).
        assert!(j.is_fenced(), "a refused batch must fence the journal");
        assert!(
            !rt.block_on(j.barrier().wait_durable()),
            "a barrier after a refused batch must not report durable"
        );
        assert!(
            j.apply_command_ref_at(Command::create_instance("demo"), 3, None)
                .is_err(),
            "a retry after a refused batch must be rejected"
        );
        // The non-Raft timer tick's internal expiry is rejected too, so its
        // caller must handle the error rather than `expect` it (#2447 review).
        assert!(
            j.apply_command_at(
                Command::ExpireJobsByDurability {
                    now: 4,
                    durable: true
                },
                4
            )
            .is_err(),
            "a fenced journal must reject the timer-driven expiry too"
        );
        assert!(
            matches!(
                j.persist(&Arc::new(Vec::new())),
                Err(EngineError::PartitionFenced { .. })
            ),
            "an eventless write after a refused batch must be refused"
        );
        assert!(rx.try_recv().is_err(), "nothing exported after the fence");
        assert!(!deploy.is_empty());
        drop(j);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A segmented journal fenced by a refused oversized batch (#2447), with
    /// `demo` deployed and one instance parked at its service task.
    fn fenced_segmented_journal(name: &str) -> (Journal, std::path::PathBuf) {
        let dir = temp_dir_1556(name);
        let (mut j, _) = Journal::open_segmented(&dir).unwrap();
        j.apply_command_ref_at(Command::DeployProcess(demo()), 1, None)
            .unwrap()
            .1
            .blocking_wait();
        j.apply_command_ref_at(Command::create_instance("demo"), 2, None)
            .unwrap()
            .1
            .blocking_wait();
        crate::seglog::TEST_FRAME_CAP.with(|cap| cap.set(Some(1)));
        let refused = j.apply_command_ref_at(Command::create_instance("demo"), 3, None);
        crate::seglog::TEST_FRAME_CAP.with(|cap| cap.set(None));
        assert!(matches!(refused, Err(EngineError::PartitionFenced { .. })));
        assert!(j.is_fenced());
        (j, dir)
    }

    /// #2447 (human decision A): once fenced, the partition is OUT OF SERVICE
    /// — EVERY mutation entry point is refused through the one `admit_write`
    /// choke point with the typed `PartitionFenced`, and none of them touches
    /// the engine (its full snapshot is unchanged).
    #[test]
    fn fenced_journal_refuses_every_mutation_entry_point() {
        let (mut j, dir) = fenced_segmented_journal("fenced-entry-points");
        let fingerprint = |j: &Journal| format!("{:?}", j.engine_snapshot());
        let before = fingerprint(&j);
        let other = ProcessBuilder::new("other")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let deployed = Journal::in_memory()
            .apply_synced(Command::DeployProcess(other))
            .unwrap()
            .to_vec();
        let fenced = |r: Result<(), EngineError>, what: &str| {
            assert!(
                matches!(r, Err(EngineError::PartitionFenced { .. })),
                "{what} must be refused as PartitionFenced, got {r:?}"
            );
        };
        fenced(
            j.apply_command(Command::create_instance("demo"))
                .map(|_| ()),
            "apply_command",
        );
        fenced(
            j.apply_command_at(Command::create_instance("demo"), 4)
                .map(|_| ()),
            "apply_command_at",
        );
        fenced(
            j.apply_command_stamped_at(
                Command::ExpireJobsByDurability {
                    now: 4,
                    durable: true,
                },
                4,
                None,
                &BTreeMap::new(),
            )
            .map(|_| ()),
            "apply_command_stamped_at",
        );
        fenced(j.trigger_timers(5).map(|_| ()), "trigger_timers");
        fenced(j.install_deployment(&deployed), "install_deployment");
        fenced(
            j.install_deployment_if_newer(&deployed),
            "install_deployment_if_newer",
        );
        fenced(
            j.install_deployment_durable(&deployed).map(|_| ()),
            "install_deployment_durable",
        );
        fenced(
            j.install_deployment_durable_ref(&deployed, Some(7))
                .map(|_| ()),
            "install_deployment_durable_ref",
        );
        assert!(j.expire_jobs(u64::MAX).is_empty(), "expire_jobs");
        assert!(
            !j.recover_lease(1, u64::MAX, "w".into(), None, 5),
            "recover_lease"
        );
        assert!(
            j.activate_jobs_with_fetch("demo-work", "w", 10, 1_000, 5, Vec::new())
                .is_empty(),
            "activate_jobs_with_fetch"
        );
        assert!(
            j.select_activatable_job_keys("demo-work", 10, 5, true)
                .is_empty(),
            "select_activatable_job_keys"
        );
        assert_eq!(
            fingerprint(&j),
            before,
            "a refused mutation changed the engine"
        );
        drop(j);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #2447 review: a timer tick whose OWN write exceeds the frame cap fences
    /// the journal and fails the tick as an error, so the caller never routes
    /// the fired events (which were never journaled) to other partitions.
    #[test]
    fn timer_tick_over_the_frame_cap_fails_the_tick() {
        let dir = temp_dir_1556("timer-frame-cap");
        let (mut j, _) = Journal::open_segmented(&dir).unwrap();
        let def = ProcessBuilder::new("t")
            .start_event("s")
            .timer_intermediate_catch_event("wait", 5)
            .service_task("work", "t-work")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "work")
            .connect("work", "e")
            .build()
            .unwrap();
        j.apply_command_ref_at(Command::DeployProcess(def), 1, None)
            .unwrap()
            .1
            .blocking_wait();
        j.apply_command_ref_at(Command::create_instance("t"), 2, None)
            .unwrap()
            .1
            .blocking_wait();
        crate::seglog::TEST_FRAME_CAP.with(|cap| cap.set(Some(1)));
        let tick = j.trigger_timers(1_000_000);
        crate::seglog::TEST_FRAME_CAP.with(|cap| cap.set(None));
        assert!(
            matches!(tick, Err(EngineError::PartitionFenced { .. })),
            "a refused timer batch must fail the tick, got {:?}",
            tick.as_ref().map(|(e, _)| e.len())
        );
        assert!(j.is_fenced());
        // Out of service: the next tick is refused before mutating anything.
        assert!(matches!(
            j.trigger_timers(2_000_000),
            Err(EngineError::PartitionFenced { .. })
        ));
        drop(j);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Untagged single-partition segmented log: a referenced direct command,
    /// then a Raft entry batching two distinct references and an unreferenced
    /// command. Every persisted record carries its OWN command's reference; the
    /// `RaftEntryApplied` marker carries none; reopening recovers the same state.
    #[test]
    fn untagged_segmented_journal_persists_per_command_references_and_recovers() {
        let dir = temp_dir_1556("untagged");
        let (key_a, key_b, before) = {
            let (mut j, _) = Journal::open_segmented(&dir).unwrap();
            let (deploy, c) = j
                .apply_command_ref_at(Command::DeployProcess(demo()), 1, None)
                .unwrap();
            c.blocking_wait();
            let (direct, c) = j
                .apply_command_ref_at(Command::create_instance("demo"), 2, Some(11))
                .unwrap();
            c.blocking_wait();
            let key_a = direct.iter().find_map(|e| e.instance_key()).unwrap();

            j.begin_raft_entry();
            let (r1, _) = j
                .apply_command_ref_at(Command::create_instance("demo"), 3, Some(22))
                .unwrap();
            let key_b = r1.iter().find_map(|e| e.instance_key()).unwrap();
            let (r2, _) = j
                .apply_command_ref_at(Command::create_instance("demo"), 4, None)
                .unwrap();
            let (r3, _) = j
                .apply_command_ref_at(Command::cancel_instance(key_a), 5, Some(33))
                .unwrap();
            let (entry, c) = j.commit_raft_entry(7, "state".to_string()).unwrap();
            c.blocking_wait();

            let records = segment_records_1556(&dir);
            let mut at = 0;
            for (events, reference) in [
                (&deploy, None),
                (&direct, Some(11)),
                (&r1, Some(22)),
                (&r2, None),
                (&r3, Some(33)),
            ] {
                assert!(!events.is_empty());
                assert_run_refs(&records, at, events, reference);
                at += events.len();
            }
            let marker = &records[at];
            assert!(
                matches!(marker.event, Event::RaftEntryApplied { index: 7, .. }),
                "expected the Raft marker, got {:?}",
                marker.event
            );
            assert_eq!(
                marker.operation_reference, None,
                "Raft marker must be unreferenced"
            );
            assert_eq!(entry.last(), Some(&marker.event));
            assert_eq!(records.len(), at + 1);
            let before = (
                j.instance(key_a).map(|i| format!("{i:?}")),
                j.instance(key_b).map(|i| format!("{i:?}")),
                j.raft_applied(),
            );
            (key_a, key_b, before)
        };

        let (j, _) = Journal::open_segmented(&dir).unwrap();
        let after = (
            j.instance(key_a).map(|i| format!("{i:?}")),
            j.instance(key_b).map(|i| format!("{i:?}")),
            j.raft_applied(),
        );
        assert_eq!(after, before, "reopen must recover the same engine state");
        assert_eq!(after.2, Some((7, "state".to_string())));
        drop(j);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1600: a clustered peer's durable deployment copy keeps the deploying
    /// request's reference on every persisted deployment envelope; the
    /// unreferenced wrapper stays unreferenced (control).
    #[test]
    fn install_deployment_durable_ref_persists_reference_on_every_record() {
        let src = temp_dir_1556("deploy-src");
        let deployed = {
            let (mut j, _) = Journal::open_segmented(&src).unwrap();
            let (events, c) = j
                .apply_command_ref_at(Command::DeployProcess(demo()), 1, None)
                .unwrap();
            c.blocking_wait();
            events
        };
        let _ = std::fs::remove_dir_all(&src);
        let expected: Vec<Event> = deployed
            .iter()
            .filter(|e| matches!(e, Event::ProcessDeployed { .. }))
            .cloned()
            .collect();
        assert!(!expected.is_empty());

        for (tag, reference) in [("deploy-ref", Some(77)), ("deploy-noref", None)] {
            let dir = temp_dir_1556(tag);
            {
                let (mut j, _) = Journal::open_segmented(&dir).unwrap();
                let c = match reference {
                    Some(_) => j.install_deployment_durable_ref(&deployed, reference),
                    None => j.install_deployment_durable(&deployed),
                };
                c.unwrap().blocking_wait();
                let records = segment_records_1556(&dir);
                assert_eq!(records.len(), expected.len());
                assert_run_refs(&records, 0, &expected, reference);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #1504 review regression: a replicated deployment whose events arrive in
    /// more than one ordered batch must not leave a window where an instance
    /// can reach a deployment-bound user task before its form is installed.
    /// The live broadcast therefore ships the whole deployment as ONE atomic
    /// `InstallDeployment` frame (admission rejects any deployment whose
    /// events sum past the frame budget, so a live deployment is never split).
    /// This test does NOT observe the broadcast's one-frame-per-peer shape
    /// (that is guarded by the aggregate admission test
    /// `many_resources_summing_past_frame_budget_are_rejected` in the server);
    /// it drives the batch boundaries directly to document the failure mode
    /// the atomic install forecloses, and that the split case still recovers:
    /// with the process batch installed
    /// first, an instance created in the gap parks on the form-binding
    /// incident; once the form batch lands, resolving the incident redrives
    /// the activation body and the task is created with the resolved form key.
    #[test]
    fn install_deployment_durable_ref_stages_batches_until_the_whole_deployment_lands() {
        use nanobpmn_engine_core::ProcessBuilder;
        use nanobpmn_engine_core::UserTaskProps;

        // A user task bound to its form by DEPLOYMENT binding: the form must
        // arrive in the same deployment, so a process-only first batch parks
        // the task with a resolvable incident instead of creating it.
        let def = ProcessBuilder::new("staged")
            .start_event("start")
            .user_task_with(
                "review",
                UserTaskProps {
                    form_id: Some("review-form".to_string()),
                    form_binding_type: nanobpmn_engine_core::BindingType::Deployment,
                    ..Default::default()
                },
            )
            .end_event("end")
            .connect("start", "review")
            .connect("review", "end")
            .build()
            .expect("valid process");

        let mut source = Journal::in_memory();
        let process_events = source
            .apply_synced(Command::DeployProcess(def))
            .expect("process deploys");
        let process_definition_key = process_events
            .iter()
            .find_map(|e| match e {
                Event::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .expect("a process definition key is minted");
        // The replicated form event carries the SAME deployment key as the
        // process (one deployment, minted once on the owner): this is what a
        // real `DeployBundle` broadcast ships, split across batches.
        let form_events: Vec<Event> = vec![Event::FormDeployed {
            deployment_key: 1,
            form_key: process_definition_key + 1,
            version: 1,
            form_id: "review-form".to_string(),
            resource_name: "review-form.form".to_string(),
            schema: r#"{"id":"review-form","type":"default","components":[]}"#.to_string(),
            version_tag: None,
        }];
        let form_key = process_definition_key + 1;

        // The peer: batch 1 (the process) lands first; the instance created in
        // the gap parks on the form-binding incident (no task yet).
        let mut peer = Journal::in_memory();
        peer.install_deployment_durable(&process_events)
            .unwrap()
            .blocking_wait();
        let created = peer
            .apply_synced(Command::create_instance("staged"))
            .expect("instance creates");
        assert!(
            created
                .iter()
                .any(|e| matches!(e, Event::IncidentRaised { .. })),
            "the deployment-binding miss raises a resolvable incident"
        );
        assert!(
            !created
                .iter()
                .any(|e| matches!(e, Event::UserTaskCreated { .. })),
            "no task exists before the form batch lands"
        );

        // Batch 2 (the form) lands; resolving the incident redrives the
        // activation body, which now resolves the form key.
        peer.install_deployment_durable(&form_events)
            .unwrap()
            .blocking_wait();
        let incident_key = created
            .iter()
            .find_map(|e| match e {
                Event::IncidentRaised { incident_key, .. } => Some(*incident_key),
                _ => None,
            })
            .expect("an incident key");
        let resolved = peer
            .apply_synced(Command::ResolveIncident { incident_key })
            .expect("the incident resolves");
        let created_task = resolved
            .iter()
            .find_map(|e| match e {
                Event::UserTaskCreated {
                    user_task_key,
                    form_key: Some(k),
                    ..
                } => Some((*user_task_key, *k)),
                _ => None,
            })
            .expect("the redriven activation creates the task with a resolved form");
        assert_eq!(created_task.1, form_key);
    }

    /// Tagged (shared multi-partition writer, `<partition>\t<json>` lines)
    /// variant of the above.
    #[test]
    fn tagged_shared_journal_persists_per_command_references_and_recovers() {
        let dir = temp_dir_1556("tagged");
        let varstore = Arc::new(crate::varstore::VarStore::open(None).unwrap());
        let (key_a, before) = {
            let (writer, recovery) =
                SharedWriter::open_segmented(&dir, &[0], 1, Some(&varstore)).unwrap();
            let mut engines: BTreeMap<u64, nanobpmn_engine_core::Engine> =
                recovery.engines.into_iter().collect();
            let mut j = Journal::from_engine_shared(0, engines.remove(&0).unwrap(), true, &writer);
            let (export_tx, _export_rx) = std::sync::mpsc::channel::<ExportBatch>();
            j.set_exporter(export_tx, Arc::new(AtomicU64::new(0)));
            let (deploy, c) = j
                .apply_command_ref_at(Command::DeployProcess(demo()), 1, Some(5))
                .unwrap();
            c.blocking_wait();
            j.begin_raft_entry();
            let (r1, _) = j
                .apply_command_ref_at(Command::create_instance("demo"), 2, Some(44))
                .unwrap();
            let key_a = r1.iter().find_map(|e| e.instance_key()).unwrap();
            let (r2, _) = j
                .apply_command_ref_at(Command::create_instance("demo"), 3, None)
                .unwrap();
            let (_, c) = j.commit_raft_entry(3, "s3".to_string()).unwrap();
            c.blocking_wait();

            let records = segment_records_1556(&dir);
            let mut at = 0;
            for (events, reference) in [(&deploy, Some(5)), (&r1, Some(44)), (&r2, None)] {
                assert_run_refs(&records, at, events, reference);
                at += events.len();
            }
            assert!(matches!(
                records[at].event,
                Event::RaftEntryApplied { index: 3, .. }
            ));
            assert_eq!(records[at].operation_reference, None);
            (key_a, j.instance(key_a).map(|i| format!("{i:?}")))
        };

        let recovery = crate::seglog::recover_multi(&dir, &[0], 1, Some(&varstore)).unwrap();
        let engines: BTreeMap<u64, nanobpmn_engine_core::Engine> =
            recovery.engines.into_iter().collect();
        assert_eq!(
            engines[&0].instance(key_a).map(|i| format!("{i:?}")),
            before,
            "reopen must recover the same engine state"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Applies `command` to both replicas, asserting they journal identical
    /// events (the per-entry input of the Raft chain digest, ADR 0066 #1664).
    fn apply_on_both(leader: &mut Journal, follower: &mut Journal, command: Command) -> Vec<Event> {
        let on_leader = leader
            .apply_command(command.clone())
            .map(|(events, _)| events.to_vec());
        let on_follower = follower
            .apply_command(command.clone())
            .map(|(events, _)| events.to_vec());
        assert_eq!(
            on_leader.as_ref().map_err(|e| e.to_string()),
            on_follower.as_ref().map_err(|e| e.to_string()),
            "replicas diverged applying {command:?}"
        );
        on_leader.unwrap_or_default()
    }

    fn records_a_capability_latch(events: &[Event]) -> bool {
        events.iter().any(|e| {
            matches!(
                e,
                Event::RemoteBufferedDeliveryActivated { .. }
                    | Event::MessageCorrelationAckV2Activated { .. }
                    | Event::CapabilitiesActivated { .. }
            )
        })
    }

    /// #2054: a Raft replica's mid-bootstrap tick armed the capability
    /// envelopes and applied a local command OUTSIDE any Raft entry, so the
    /// restarted leader journaled both activation latches locally. At the next
    /// replicated entry it then emitted no latch while its followers did —
    /// a chain-digest divergence that fail-stopped every follower. On a
    /// replicated-apply journal the envelopes are Raft-entry decisions only:
    /// arming them outside an entry is refused.
    #[test]
    fn replicated_journal_never_records_a_capability_latch_outside_a_raft_entry() {
        let mut journal = Journal::in_memory();
        journal.set_replicated_apply(true);
        let _ = journal
            .apply_command(Command::DeployProcess(demo()))
            .expect("deploy");
        journal.set_remote_buffered_delivery(true);
        journal.set_message_correlation_ack_v2(true);
        let (events, _) = journal
            .apply_command(Command::create_instance("demo"))
            .expect("create");
        assert!(
            !records_a_capability_latch(&events),
            "a replicated journal recorded a capability latch outside a Raft entry: {events:?}"
        );
        // The same arming INSIDE a Raft entry records the latch.
        journal.begin_raft_entry();
        journal.set_remote_buffered_delivery(true);
        journal.set_message_correlation_ack_v2(true);
        let (events, _) = journal
            .apply_command(Command::create_instance("demo"))
            .expect("create");
        assert!(records_a_capability_latch(&events));
        let _ = journal.commit_raft_entry(1, String::new()).expect("commit");
    }

    /// #4441: a standalone (non-Raft) journal restored from a pre-ledger
    /// snapshot has no Raft log to carry the `usage-metrics-v1` activation
    /// latch, so the local apply records it: the next command journals
    /// `CapabilitiesActivated` at its instant and the ledger gets a
    /// bucket-aligned coverage start, so new windows are complete again.
    #[test]
    fn a_standalone_journal_bounds_usage_coverage_after_a_pre_ledger_restore() {
        use nanobpmn_engine_core::{COVERAGE_UNKNOWN, USAGE_BUCKET_MS, USAGE_METRICS_CAPABILITY};
        let m = USAGE_BUCKET_MS;
        let mut journal = Journal::in_memory();
        let _ = journal
            .apply_command_at(Command::DeployProcess(demo()), 3 * m)
            .expect("deploy");
        let _ = journal
            .apply_command_at(Command::create_instance("demo"), 3 * m + 1)
            .expect("create");
        // A fresh ledger knows its coverage: no latch, so the snapshot stays
        // restartable by the previous release.
        assert!(!journal.capability_activated(USAGE_METRICS_CAPABILITY));
        // The snapshot a pre-ledger release wrote: no ledger, no latches.
        let mut snapshot = journal.engine().snapshot();
        let mut state = serde_json::to_value(&snapshot.state).expect("state encodes");
        let obj = state.as_object_mut().expect("state is an object");
        obj.remove("usage");
        obj.remove("activated_capabilities");
        snapshot.state = serde_json::from_value(state).expect("state decodes");
        journal
            .restore_engine_from_snapshot(snapshot)
            .expect("restore");
        assert_eq!(
            journal.engine().state().usage.coverage_starts_at,
            COVERAGE_UNKNOWN
        );
        assert!(!journal.capability_activated(USAGE_METRICS_CAPABILITY));

        // An untimed apply runs on the restored snapshot's clock, so it must
        // not latch: coverage would start before writes the ledger missed.
        let (events, _) = journal
            .apply_command(Command::create_instance("demo"))
            .expect("untimed create");
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, Event::CapabilitiesActivated { .. })),
            "an untimed apply never latches: {events:?}"
        );
        assert!(!journal.capability_activated(USAGE_METRICS_CAPABILITY));

        // A REJECTED timed apply arms the latch but never lands it; the
        // envelope must not survive into a later untimed apply (review of
        // #4642), which would latch on the stale snapshot clock.
        assert!(
            journal
                .apply_command_at(Command::create_instance("no-such-process"), 4 * m)
                .is_err()
        );
        let (events, _) = journal
            .apply_command(Command::create_instance("demo"))
            .expect("untimed create after a rejection");
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, Event::CapabilitiesActivated { .. })),
            "a rejected timed apply lends no latch to a later untimed one: {events:?}"
        );
        assert!(!journal.capability_activated(USAGE_METRICS_CAPABILITY));

        let (events, _) = journal
            .apply_command_at(Command::create_instance("demo"), 7 * m + 5)
            .expect("create");
        assert!(
            events.iter().any(|e| matches!(
                e,
                Event::CapabilitiesActivated { features, activated_at: Some(at), .. }
                    if *at == 7 * m + 5 && features.iter().any(|f| f == USAGE_METRICS_CAPABILITY)
            )),
            "the local apply journals the usage latch: {events:?}"
        );
        let ledger = &journal.engine().state().usage;
        assert_eq!(ledger.coverage_starts_at, 8 * m, "bucket-aligned start");
        assert!(ledger.totals(0, u64::MAX - 1).incomplete);
        assert!(!ledger.totals(8 * m, u64::MAX - 1).incomplete);
        // One-way: later commands never journal it again.
        let (events, _) = journal
            .apply_command_at(Command::create_instance("demo"), 9 * m)
            .expect("create");
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, Event::CapabilitiesActivated { .. }))
        );
    }

    /// #2054 (defect class): the envelopes are scoped to the Raft entry that
    /// armed them. An entry whose command was REJECTED records no latch; a
    /// later local (leader-local / tick) command must not inherit the armed
    /// envelope and record the latch outside the log.
    #[test]
    fn capability_envelopes_do_not_outlive_their_raft_entry() {
        let mut journal = Journal::in_memory();
        journal.set_replicated_apply(true);
        let _ = journal
            .apply_command(Command::DeployProcess(demo()))
            .expect("deploy");
        journal.begin_raft_entry();
        journal.set_remote_buffered_delivery(true);
        journal.set_message_correlation_ack_v2(true);
        journal.set_capability_activation_envelope(vec!["terminal-deadlines-v1".to_string()]);
        assert!(
            journal
                .apply_command(Command::create_instance("no-such-process"))
                .is_err()
        );
        let _ = journal.commit_raft_entry(1, String::new()).expect("commit");
        let (events, _) = journal
            .apply_command(Command::create_instance("demo"))
            .expect("create");
        assert!(
            !records_a_capability_latch(&events),
            "an envelope leaked past its Raft entry: {events:?}"
        );
    }

    fn gateway_race() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("evt")
            .start_event("start")
            .event_based_gateway("gw")
            .message_intermediate_catch_event("onM1", "M1", "=key")
            .message_intermediate_catch_event("onM2", "M2", "=key")
            .end_event("end1")
            .end_event("end2")
            .connect("start", "gw")
            .connect("gw", "onM1")
            .connect("gw", "onM2")
            .connect("onM1", "end1")
            .connect("onM2", "end2")
            .build()
            .expect("valid gateway race")
    }

    fn create_race() -> Command {
        Command::create_instance_with(
            "evt",
            std::collections::BTreeMap::from([(
                "key".to_string(),
                nanobpmn_engine_core::Value::Str("k".into()),
            )]),
        )
    }

    fn latches_gateway_runtime(events: &[Event]) -> bool {
        events
            .iter()
            .any(|e| matches!(e, Event::EventGatewayRuntimeActivated { .. }))
    }

    /// #2047 review: the `event-gateway-runtime-v1` envelope bit is scoped to
    /// the command that carries it. An entry whose command sets the bit but
    /// does not latch (no gateway activates) must not leak it into the next
    /// command, which carries no bit and activates a gateway before the latch.
    #[test]
    fn event_gateway_envelope_bit_does_not_leak_to_the_next_command() {
        let mut journal = Journal::in_memory();
        journal.set_replicated_apply(true);
        // Entry 1: bit set, but the command activates no gateway.
        journal.begin_raft_entry();
        journal.set_event_gateway_runtime(true);
        let (events, _) = journal
            .apply_command(Command::DeployProcess(gateway_race()))
            .expect("deploy");
        assert!(!latches_gateway_runtime(&events));
        let _ = journal.commit_raft_entry(1, String::new()).expect("commit");
        // A local command outside any entry inherits nothing.
        let (events, _) = journal.apply_command(create_race()).expect("create");
        assert!(
            !latches_gateway_runtime(&events),
            "the envelope bit leaked past its Raft entry: {events:?}"
        );
        // Entry 2: a later item in the same entry without the bit.
        journal.begin_raft_entry();
        journal.set_event_gateway_runtime(true);
        let _ = journal
            .apply_command(Command::DeployProcess(demo()))
            .expect("deploy demo");
        journal.set_event_gateway_runtime(false);
        let (events, _) = journal.apply_command(create_race()).expect("create");
        assert!(
            !latches_gateway_runtime(&events),
            "the envelope bit leaked to the next item: {events:?}"
        );
        let _ = journal.commit_raft_entry(2, String::new()).expect("commit");
        assert!(!journal.engine().event_gateway_runtime_latched());
    }

    /// #2047 review: a fresh engine defaults the gateway envelope ON (the
    /// single-node behaviour). On a replicated journal, a swapped-in engine
    /// (snapshot install, recovery) must not apply a local command under that
    /// default outside a Raft entry.
    #[test]
    fn replicated_journal_disarms_the_gateway_envelope_of_a_swapped_engine() {
        let mut journal = Journal::in_memory();
        journal.set_replicated_apply(true);
        let _ = journal
            .apply_command(Command::DeployProcess(gateway_race()))
            .expect("deploy");
        let snapshot = journal.engine().snapshot();
        journal
            .restore_engine_from_snapshot(snapshot)
            .expect("restore");
        let (events, _) = journal.apply_command(create_race()).expect("create");
        assert!(!latches_gateway_runtime(&events), "{events:?}");
        journal.replace_engine(nanobpmn_engine_core::Engine::new());
        let _ = journal
            .apply_command(Command::DeployProcess(gateway_race()))
            .expect("deploy");
        let (events, _) = journal.apply_command(create_race()).expect("create");
        assert!(!latches_gateway_runtime(&events), "{events:?}");
    }

    /// A non-replicated (single-node / non-Raft) journal keeps arming the
    /// envelopes from its local tick, exactly as before.
    #[test]
    fn non_replicated_journal_still_arms_capability_envelopes_locally() {
        let mut journal = Journal::in_memory();
        let _ = journal
            .apply_command(Command::DeployProcess(demo()))
            .expect("deploy");
        journal.set_remote_buffered_delivery(true);
        journal.set_message_correlation_ack_v2(true);
        let (events, _) = journal
            .apply_command(Command::create_instance("demo"))
            .expect("create");
        assert!(records_a_capability_latch(&events));
    }

    /// #1908 red/green: the leader's out-of-band retirement broadcast (the
    /// per-key digest and the low-water watermark) reaches a follower that is
    /// still BEHIND it in the log. The leader already applied the completion;
    /// the follower has not. Reaping the instance there made the follower
    /// reject the completion (`JobNotFound`, no events) the leader had applied
    /// (`JobCompleted`, …) — a chain-digest divergence and a fail-stop.
    #[test]
    fn retirement_reaching_a_lagging_follower_never_reaps_a_live_instance() {
        let mut leader = Journal::in_memory();
        let mut follower = Journal::in_memory();
        apply_on_both(
            &mut leader,
            &mut follower,
            Command::SetLenientCompletion { lenient: true },
        );
        apply_on_both(&mut leader, &mut follower, Command::DeployProcess(demo()));
        let key = apply_on_both(&mut leader, &mut follower, Command::create_instance("demo"))
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let job = leader
            .engine()
            .state()
            .jobs
            .values()
            .find(|j| j.instance_key == key)
            .unwrap()
            .key;
        // The leader applies the completion; the follower lags one entry.
        let _ = leader
            .apply_command(Command::complete_job(job))
            .expect("leader completes");
        // The leader's broadcast lands on the lagging follower.
        follower.retire_instances(&[key]);
        follower.retire_instances_owned(vec![key]);
        follower.retire_below(leader.retirement_low_water(), 100);
        assert!(
            follower.instance(key).is_some(),
            "a follower must never reap an instance that is live in its applied state"
        );
        // The follower then applies the same entry: same events as the leader.
        let mut reference = Journal::in_memory();
        let _ = reference
            .apply_command(Command::SetLenientCompletion { lenient: true })
            .unwrap();
        let _ = deploy_and_create(&mut reference);
        let expected = reference
            .apply_command(Command::complete_job(job))
            .map(|(e, _)| e.to_vec())
            .expect("reference completes");
        let got = follower
            .apply_command(Command::complete_job(job))
            .map(|(e, _)| e.to_vec())
            .expect("the lagging follower applies the completion the leader applied");
        assert_eq!(got, expected);
    }

    /// #1908: a digest that races AHEAD of the instance's create on a lagging
    /// follower must not tombstone the key and reap the instance the moment
    /// the create applies (it is live there until the completion applies).
    #[test]
    fn retirement_racing_ahead_of_the_create_never_reaps_it_on_arrival() {
        let mut leader = Journal::in_memory();
        let mut follower = Journal::in_memory();
        apply_on_both(
            &mut leader,
            &mut follower,
            Command::SetLenientCompletion { lenient: true },
        );
        apply_on_both(&mut leader, &mut follower, Command::DeployProcess(demo()));
        let key = leader
            .apply_command(Command::create_instance("demo"))
            .unwrap()
            .0
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let job = leader
            .engine()
            .state()
            .jobs
            .values()
            .find(|j| j.instance_key == key)
            .unwrap()
            .key;
        let completed = leader
            .apply_command(Command::complete_job(job))
            .unwrap()
            .0
            .to_vec();
        // Digest + watermark arrive before the follower applied the create.
        follower.retire_instances(&[key]);
        follower.retire_below(leader.retirement_low_water(), 100);
        let _ = follower
            .apply_command(Command::create_instance("demo"))
            .unwrap();
        assert!(follower.instance(key).is_some(), "the create is not reaped");
        let got = follower
            .apply_command(Command::complete_job(job))
            .map(|(e, _)| e.to_vec())
            .expect("the follower applies the completion");
        assert_eq!(got, completed);
    }

    /// Runs `command` on `journal` as the Raft entry at `index`.
    fn apply_raft_entry(journal: &mut Journal, index: u64, command: Command) -> Vec<Event> {
        journal.begin_raft_entry();
        let _ = journal.apply_command_at(command, 0).expect("applies");
        let (events, _) = journal
            .commit_raft_entry(index, String::new())
            .expect("the entry commits");
        events.to_vec()
    }

    /// Applies entries 1..=4 (deploy, create, cancel, create) and returns the
    /// ended instance.
    fn ended_at_entry_three(journal: &mut Journal) -> Key {
        apply_raft_entry(journal, 1, Command::DeployProcess(demo()));
        let key = apply_raft_entry(journal, 2, Command::create_instance("demo"))
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        apply_raft_entry(journal, 3, Command::cancel_instance(key));
        apply_raft_entry(journal, 4, Command::create_instance("demo"));
        key
    }

    /// #4517: a replica keeps an ended instance until the projecting member
    /// projected the entry that ended it, whatever the low-water mark says.
    #[test]
    fn a_replica_keeps_an_ended_instance_until_it_is_projected() {
        let mut owner = Journal::in_memory();
        let mut replica = Journal::in_memory();
        let key = ended_at_entry_three(&mut owner);
        assert_eq!(ended_at_entry_three(&mut replica), key);
        let low_water = owner.retirement_low_water();
        assert!(low_water > key, "the mark alone would cover it");

        assert_eq!(owner.projected_through(), Some(2));
        for projected in [None, owner.projected_through()] {
            assert_eq!(replica.retire_projected(projected, low_water, 100), 0);
            assert!(replica.instance(key).is_some(), "not projected yet");
        }

        // The owner's exporter projected it.
        assert_eq!(owner.evict_instances(&[key]), 1);
        assert_eq!(owner.projected_through(), Some(4));
        let projected = owner.projected_through();
        assert_eq!(replica.retire_projected(projected, low_water, 100), 1);
        assert!(replica.instance(key).is_none());
        assert_eq!(
            replica.engine().state().instances.len(),
            1,
            "the live one stays"
        );
    }

    /// #4517 review: a member that starts projecting after instances ended
    /// backfills them; acknowledging that backfill unpins its projected mark.
    #[test]
    fn acknowledging_a_backfill_unpins_the_projected_mark() {
        let mut member = Journal::in_memory();
        let key = ended_at_entry_three(&mut member);
        assert_eq!(member.projected_through(), Some(2), "the end is pending");
        member.acknowledge_backfill();
        assert!(
            member.instance(key).is_some(),
            "the shell stays: an in-memory shard is rebuilt from this engine"
        );
        assert_eq!(member.projected_through(), Some(4));
    }

    /// #4517 review: adopting a snapshot or replacing the engine leaves no
    /// ledger until the next Raft entry. A backfill acknowledged before that
    /// still counts: the retained shell is not seeded as pending afterwards.
    #[test]
    fn acknowledging_a_backfill_counts_before_the_ledger_exists() {
        let mut leader = Journal::in_memory();
        let key = ended_at_entry_three(&mut leader);
        let mut adopted = Journal::in_memory();
        adopted
            .restore_engine_from_snapshot(leader.engine_snapshot())
            .expect("adopts");
        let mut rebuilt = Journal::in_memory();
        rebuilt.replace_engine(Engine::from_snapshot(leader.engine_snapshot()));
        for (case, mut member) in [("adopted", adopted), ("rebuilt", rebuilt)] {
            member.acknowledge_backfill();
            assert!(member.instance(key).is_some(), "{case}: the shell stays");
            assert_eq!(member.projected_through(), Some(4), "{case}");
            // A later end is still pending.
            let next = apply_raft_entry(&mut member, 5, Command::create_instance("demo"))
                .iter()
                .find_map(|e| e.instance_key())
                .unwrap();
            apply_raft_entry(&mut member, 6, Command::cancel_instance(next));
            assert_eq!(member.projected_through(), Some(5), "{case}");
        }
    }

    /// #4517 review: a member that projects the partition ignores every
    /// out-of-band reap (digest, mark, low-water sweep). Its backfilled shells
    /// rebuild an in-memory shard after a restart, and no ledger entry protects
    /// them. Once it stops projecting it reaps like any other replica.
    #[test]
    fn out_of_band_reaping_skips_a_projecting_member() {
        type Reap = fn(&mut Journal, Key) -> usize;
        let paths: [(&str, Reap); 5] = [
            ("rejected mark", |j, _| {
                j.retire_projected(None, Key::MAX, 100)
            }),
            ("accepted mark", |j, _| {
                j.retire_projected(Some(4), Key::MAX, 100)
            }),
            ("low-water sweep", |j, _| j.retire_below(Key::MAX, 100)),
            ("digest", |j, key| j.retire_instances(&[key])),
            ("owned digest", |j, key| j.retire_instances_owned(vec![key])),
        ];
        for (path, reap) in paths {
            let mut member = Journal::in_memory();
            let key = ended_at_entry_three(&mut member);
            member.acknowledge_backfill();
            let (tx, _rx) = std::sync::mpsc::channel();
            member.set_exporter(tx, Arc::new(AtomicU64::new(0)));
            assert_eq!(reap(&mut member, key), 0, "{path}");

            // A snapshot and a restart still hold the history.
            let restarted = Engine::from_snapshot(member.engine_snapshot());
            assert!(
                restarted.state().instances.contains_key(&key),
                "{path}: the shell survives the restart"
            );

            member.clear_exporter();
            assert!(!member.has_exporter());
            assert_eq!(reap(&mut member, key), 1, "{path}: a plain replica again");
        }
    }

    /// #4517 review: a mark ahead of the replica's own apply comes from a log
    /// it cannot place its entries in, so it reaps nothing it covers.
    #[test]
    fn a_mark_ahead_of_the_replica_apply_is_ignored() {
        let mut replica = Journal::in_memory();
        let key = ended_at_entry_three(&mut replica);
        assert_eq!(replica.retire_projected(Some(5), 0, 100), 0);
        assert!(replica.instance(key).is_some());
        assert_eq!(replica.retire_projected(Some(4), 0, 100), 1);
        assert!(replica.instance(key).is_none());
    }

    /// #4517: adopting a leader's snapshot keeps its ended instances on a
    /// replica that projects nothing, under the same retirement rule.
    #[test]
    fn an_adopted_snapshot_keeps_ended_instances_until_they_are_projected() {
        let mut leader = Journal::in_memory();
        let key = ended_at_entry_three(&mut leader);
        let mut replica = Journal::in_memory();
        replica
            .restore_engine_from_snapshot(leader.engine_snapshot())
            .expect("adopts");
        assert!(replica.instance(key).is_some());
        let low_water = leader.retirement_low_water();
        assert_eq!(replica.retire_projected(Some(3), low_water, 100), 0);
        assert!(replica.instance(key).is_some(), "its end is at or below 4");
        assert_eq!(replica.retire_projected(Some(4), low_water, 100), 1);
    }

    /// #1908: a cold-spilled instance is dormant, not terminal — the owner's
    /// low-water mark (computed over RESIDENT instances only) can pass it. A
    /// follower must never reap it: the backlog's jobs are still to activate.
    #[test]
    fn the_watermark_never_reaps_a_cold_live_instance() {
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        let mut journal = Journal::in_memory();
        journal.set_cold_spill(Arc::clone(&store), 1, 0);
        let key = deploy_and_create(&mut journal);
        assert_eq!(journal.force_cold_spill_all(), 1);
        assert_eq!(journal.retire_below(key + 1, 100), 0);
        journal.retire_instances(&[key]);
        assert_eq!(journal.cold_count(), 1, "the live cold instance is kept");
        assert!(store.try_get_cold(key).unwrap().is_some());
        let jobs = journal.activate_jobs("demo-work", "w", 1, 1_000, 0);
        assert_eq!(jobs.len(), 1, "its job is still activatable");
    }

    /// #1908 DEFECT-CLASS GUARD: follower housekeeping that runs OUTSIDE the
    /// replicated log (retirement digest, watermark, cold spill) is invisible
    /// to the log's applied output. A follower that runs every such operation,
    /// with every key it could ever be told about, between every pair of
    /// entries journals exactly the events a replica that never ran them does.
    #[test]
    fn out_of_band_follower_housekeeping_never_changes_applied_events() {
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("in-memory store"));
        let mut leader = Journal::in_memory();
        let mut follower = Journal::in_memory();
        follower.set_cold_spill(Arc::clone(&store), 1, 0);
        let mut known: Vec<Key> = Vec::new();
        let housekeep = |follower: &mut Journal, known: &[Key]| {
            let mut every = known.to_vec();
            // Keys not yet minted here (a digest racing ahead of creates).
            let next = known.iter().copied().max().unwrap_or(0);
            every.extend((1..=64).map(|d| next + d));
            follower.retire_instances(&every);
            follower.retire_instances_owned(every.clone());
            follower.retire_below(Key::MAX, usize::MAX);
            follower.force_cold_spill_all();
        };
        let step = |command: Command,
                    leader: &mut Journal,
                    follower: &mut Journal,
                    known: &mut Vec<Key>| {
            housekeep(follower, known);
            let events = apply_on_both(leader, follower, command);
            for e in &events {
                if let Some(k) = e.instance_key() {
                    known.push(k);
                }
                if let Event::JobCreated { job_key, .. } = e {
                    known.push(*job_key);
                }
            }
            events
        };
        step(
            Command::SetLenientCompletion { lenient: true },
            &mut leader,
            &mut follower,
            &mut known,
        );
        step(
            Command::DeployProcess(demo()),
            &mut leader,
            &mut follower,
            &mut known,
        );
        // A pre-created backlog, then activation (durable, by key) and
        // completion load interleaved with more creates.
        for _ in 0..6 {
            step(
                Command::create_instance("demo"),
                &mut leader,
                &mut follower,
                &mut known,
            );
        }
        for round in 0..6u64 {
            let keys = leader.select_activatable_job_keys("demo-work", 2, round, false);
            step(
                Command::ActivateJobsByKey {
                    job_keys: keys.clone(),
                    worker: "w".into(),
                    timeout: 1,
                    now: round,
                    fetch_variables: Vec::new(),
                    with_lease: false,
                },
                &mut leader,
                &mut follower,
                &mut known,
            );
            if let Some(&first) = keys.first() {
                step(
                    Command::complete_job(first),
                    &mut leader,
                    &mut follower,
                    &mut known,
                );
                // A duplicate completion (a worker retry) after the reap.
                step(
                    Command::complete_job(first),
                    &mut leader,
                    &mut follower,
                    &mut known,
                );
            }
            step(
                Command::ExpireJobs { now: round + 5 },
                &mut leader,
                &mut follower,
                &mut known,
            );
            step(
                Command::create_instance("demo"),
                &mut leader,
                &mut follower,
                &mut known,
            );
        }
    }
}

/// #2277: a non-replicated journal stamps its own disk-pressure start
/// admission on the commands that can start an instance on the engine's
/// initiative, and a replicated one only ever applies the envelope's stamp.
#[cfg(test)]
mod start_admission_tests {
    use nanobpmn_engine_core::{Command, Event, ProcessBuilder};

    use super::Journal;
    use crate::disk_pressure::DiskPressure;

    fn deployed() -> Journal {
        let mut journal = Journal::in_memory();
        let def = ProcessBuilder::new("p")
            .message_start_event("ms", "go")
            .end_event("end")
            .connect("ms", "end")
            .build()
            .unwrap();
        journal.apply_synced(Command::DeployProcess(def)).unwrap();
        journal
    }

    fn created(events: &[Event]) -> usize {
        events
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
            .count()
    }

    fn degraded() -> &'static DiskPressure {
        let p: &'static DiskPressure = Box::leak(Box::new(DiskPressure::new()));
        p.set_reserve(1024);
        p.observe(Some(1));
        assert!(p.degraded());
        p
    }

    #[test]
    fn a_local_journal_sheds_message_starts_under_disk_pressure() {
        let mut journal = deployed();
        journal.set_disk_pressure(degraded());
        let events = journal
            .apply_synced(Command::correlate_message("go", "k"))
            .unwrap();
        assert_eq!(created(&events), 0, "{events:?}");

        journal.set_disk_pressure(Box::leak(Box::new(DiskPressure::new())));
        let events = journal
            .apply_synced(Command::correlate_message("go", "k"))
            .unwrap();
        assert_eq!(created(&events), 1, "{events:?}");
    }

    #[test]
    fn a_replicated_journal_ignores_local_pressure_and_applies_the_envelope() {
        let mut journal = deployed();
        journal.set_replicated_apply(true);
        journal.set_disk_pressure(degraded());
        journal.begin_raft_entry();
        let (events, _) = journal
            .apply_command_at(Command::correlate_message("go", "k"), 1)
            .unwrap();
        assert_eq!(
            created(&events),
            1,
            "local pressure never decides a replica's apply: {events:?}"
        );
        journal.set_start_admission_shed(true);
        let (events, _) = journal
            .apply_command_at(Command::correlate_message("go", "j"), 2)
            .unwrap();
        assert_eq!(created(&events), 0, "the envelope stamp sheds: {events:?}");
        journal.abort_raft_entry();
    }

    // #2277: a shed tick holds a due process-level start timer armed. The
    // Raft tick pre-check (`has_due_timers`) must still see it as due, or an
    // idle partition never proposes the tick that fires it once pressure
    // clears.
    #[test]
    fn has_due_timers_covers_held_start_timers() {
        use nanobpmn_engine_core::ProcessBuilder;
        let mut journal = Journal::in_memory();
        let def = ProcessBuilder::new("delayed-start")
            .timer_start_event_once("start", 10)
            .end_event("end")
            .connect("start", "end")
            .build()
            .unwrap();
        let _ = journal
            .apply_command_at(Command::DeployProcess(def), 0)
            .unwrap();
        assert!(!journal.has_due_timers(9), "not yet due");
        assert!(journal.has_due_timers(10), "start timer due");

        journal.set_disk_pressure(degraded());
        let (events, _) = journal
            .apply_command_at(Command::TriggerTimers { now: 10 }, 10)
            .unwrap();
        assert_eq!(created(&events), 0, "shed tick holds it: {events:?}");
        assert!(
            journal.has_due_timers(10),
            "a held start timer stays visible to the tick pre-check"
        );
        assert!(
            !journal.timer_tick_due(10, true),
            "while starts are shed, held start timers alone propose no empty tick"
        );
        assert!(
            journal.timer_tick_due(10, false),
            "once the shed clears, held start timers drive the tick again"
        );

        journal.set_disk_pressure(Box::leak(Box::new(DiskPressure::new())));
        let (events, _) = journal
            .apply_command_at(Command::TriggerTimers { now: 11 }, 11)
            .unwrap();
        assert_eq!(
            created(&events),
            1,
            "fires once pressure clears: {events:?}"
        );
        assert!(!journal.has_due_timers(u64::MAX), "one-shot fired");
    }
}

/// #3707: a running instance whose first parallel branch's embedded
/// sub-process has ended, while a sibling sub-process polls on a timer, must
/// stay in the engine's live set through every spill/rehydrate cycle — the
/// read model retires any `Active` row absent from it as `Completed`.
#[cfg(test)]
mod issue_3707_live_set {
    use std::{collections::BTreeMap, sync::Arc};

    use nanobpmn_engine_core::{Command, Event, Key, Value};

    use super::Journal;

    const XML: &str = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
      <bpmn:process id="p" isExecutable="true">
        <bpmn:startEvent id="s" />
        <bpmn:parallelGateway id="fork" />
        <bpmn:subProcess id="n0">
          <bpmn:startEvent id="n0_s" />
          <bpmn:serviceTask id="n0_work">
            <bpmn:extensionElements><zeebe:taskDefinition type="work" /></bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="n0_end" />
          <bpmn:sequenceFlow id="n0_f1" sourceRef="n0_s" targetRef="n0_work" />
          <bpmn:sequenceFlow id="n0_f2" sourceRef="n0_work" targetRef="n0_end" />
        </bpmn:subProcess>
        <bpmn:subProcess id="n9">
          <bpmn:startEvent id="n9_s" />
          <bpmn:subProcess id="n9_probeLoop">
            <bpmn:startEvent id="n9_ls" />
            <bpmn:exclusiveGateway id="n9_merge" />
            <bpmn:serviceTask id="n9_probe">
              <bpmn:extensionElements><zeebe:taskDefinition type="probe" /></bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:exclusiveGateway id="n9_done" default="n9_again" />
            <bpmn:intermediateCatchEvent id="n9_waitPoll">
              <bpmn:timerEventDefinition><bpmn:timeDuration>PT5M</bpmn:timeDuration></bpmn:timerEventDefinition>
            </bpmn:intermediateCatchEvent>
            <bpmn:endEvent id="n9_lend" />
            <bpmn:sequenceFlow id="n9_l1" sourceRef="n9_ls" targetRef="n9_merge" />
            <bpmn:sequenceFlow id="n9_l2" sourceRef="n9_merge" targetRef="n9_probe" />
            <bpmn:sequenceFlow id="n9_l3" sourceRef="n9_probe" targetRef="n9_done" />
            <bpmn:sequenceFlow id="n9_yes" sourceRef="n9_done" targetRef="n9_lend">
              <bpmn:conditionExpression>=ready = true</bpmn:conditionExpression>
            </bpmn:sequenceFlow>
            <bpmn:sequenceFlow id="n9_again" sourceRef="n9_done" targetRef="n9_waitPoll" />
            <bpmn:sequenceFlow id="n9_l4" sourceRef="n9_waitPoll" targetRef="n9_merge" />
          </bpmn:subProcess>
          <bpmn:endEvent id="n9_end" />
          <bpmn:sequenceFlow id="n9_f1" sourceRef="n9_s" targetRef="n9_probeLoop" />
          <bpmn:sequenceFlow id="n9_f2" sourceRef="n9_probeLoop" targetRef="n9_end" />
        </bpmn:subProcess>
        <bpmn:parallelGateway id="join" />
        <bpmn:endEvent id="e" />
        <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="fork" />
        <bpmn:sequenceFlow id="f2" sourceRef="fork" targetRef="n0" />
        <bpmn:sequenceFlow id="f3" sourceRef="fork" targetRef="n9" />
        <bpmn:sequenceFlow id="f4" sourceRef="n0" targetRef="join" />
        <bpmn:sequenceFlow id="f5" sourceRef="n9" targetRef="join" />
        <bpmn:sequenceFlow id="f6" sourceRef="join" targetRef="e" />
      </bpmn:process>
    </bpmn:definitions>"#;

    fn assert_live(journal: &Journal, inst: Key, at: &str) {
        let mut live = std::collections::BTreeSet::new();
        journal.collect_live_instance_keys(&mut live);
        assert!(
            live.contains(&inst),
            "{at}: running instance missing from the live set"
        );
    }

    #[test]
    fn running_instance_stays_live_across_spill_cycles() {
        let mut journal = Journal::in_memory();
        let store = Arc::new(crate::varspill::VarSpillStore::open(None).expect("store"));
        journal.set_cold_spill(store, 1, 0);
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(XML)
            .unwrap()
            .remove(0);
        let _ = journal.apply_synced(Command::DeployProcess(def)).unwrap();
        let events = journal.apply_synced(Command::create_instance("p")).unwrap();
        let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
        let mut now = 0u64;
        for round in 0..4 {
            for ty in ["work", "probe"] {
                journal.force_cold_spill_all();
                assert_live(&journal, inst, &format!("round {round} before {ty}"));
                let evs = journal
                    .apply_synced(Command::activate_jobs(ty, "w", 10, 600_000, 1))
                    .unwrap();
                let keys: Vec<Key> = evs
                    .iter()
                    .filter_map(|e| match e {
                        Event::JobActivated { job_key, .. } => Some(*job_key),
                        _ => None,
                    })
                    .collect();
                for k in keys {
                    journal.force_cold_spill_all();
                    let mut vars = BTreeMap::new();
                    vars.insert("ready".to_string(), Value::Bool(false));
                    let evs = journal
                        .apply_synced(Command::complete_job_with(k, vars))
                        .unwrap();
                    assert!(
                        !evs.iter()
                            .any(|e| matches!(e, Event::ProcessInstanceCompleted { .. })),
                        "round {round} {ty}: engine completed the instance"
                    );
                    assert_live(&journal, inst, &format!("round {round} after {ty}"));
                    journal.force_cold_spill_all();
                    assert_live(&journal, inst, &format!("round {round} after {ty} spill"));
                }
            }
            now += 301_000;
            journal.force_cold_spill_all();
            let _ = journal.trigger_timers(now).unwrap();
            assert_live(&journal, inst, &format!("round {round} after timer"));
        }
    }
}
