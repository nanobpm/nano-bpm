//! A disk-backed store for spilled process-instance variables.
//!
//! The dominant cost of a large *active* backlog (instances created and parked
//! on a job, waiting for a worker) is the 50 KB-class `variables` payload each
//! one holds in hot RAM. [`crate::Journal`] moves the variables of such cold
//! instances here, out of the engine, and rehydrates them at job-activation
//! time. This bounds resident memory the way Zeebe's RocksDB-backed state does,
//! while keeping in-memory speed for the working set.
//!
//! The backing store is a single SQLite table. SQLite's page cache (plus the OS
//! page cache underneath it) gives the tiering for free: a working set that fits
//! the cache is served at memory speed, and only a genuinely large spill touches
//! the disk — exactly the "memory/fs fusion" the spill is after, with no manual
//! eviction logic. `synchronous=NORMAL` is safe here because, in the steady
//! state, the spill store is a *derived* cache: a self-contained snapshot
//! (#1331) folds every spilled/cold payload back into the engine state it
//! persists, so the variables are durable in the journal and a lost spill page
//! is reconstructable from it.
//!
//! The one exception is **legacy recovery**: a snapshot written by an engine
//! predating self-contained snapshots records a spilled instance as an empty
//! placeholder, so after log compaction the spill row here is the *only*
//! surviving copy of that instance's variables. Boot therefore never wipes these
//! rows (see [`VarSpillStore::open`]), and a placeholder snapshot rehydrates
//! from them on restart. Until every pre-#1331 snapshot has aged out, treat this
//! store as authoritative for those rows — do not wipe or weaken it.
//!
//! ## Returning freed space to the OS
//!
//! Destructive reads ([`VarSpillStore::take`]) and terminal eviction
//! ([`VarSpillStore::forget`]) keep the *live* row set bounded to the still-cold
//! backlog — but SQLite never returns freed pages to the OS on its own, so the
//! *file* would otherwise plateau at the high-water mark of the largest backlog
//! ever seen (a single spike parks ~payload × peak-backlog on disk for the life of
//! the process — e.g. 100+ GB after one bad soak). The store therefore runs in
//! `INCREMENTAL` auto-vacuum mode so freed pages land on a reclaimable freelist.
//!
//! Reclaiming that freelist is fsync-heavy (`wal_checkpoint(TRUNCATE)` +
//! `incremental_vacuum` copy-back). Doing it inline on the eviction path was a
//! throughput regression: on a shared disk those fsyncs contend with the engine's
//! raft-log fsync and repeatedly trip its ADR-0020 saturation guard, so creates get
//! shed under sustained load. Instead a **background reclaim thread** drains the
//! freelist only while the store is *quiescent* — which is exactly the post-spike
//! moment the reclaim targets (the huge backlog has drained; nothing is spilling or
//! rehydrating). Under steady load the store is never idle, so the thread never
//! fires and adds zero fsync pressure; the file simply tracks the live working set.
//! The drain runs in bounded passes, releasing the connection lock between them, so
//! resuming load preempts it immediately.
//!
//! `NANOBPMN_VARSPILL_RECLAIM_MB` sets the freelist gate (0 disables reclaim
//! entirely, and skips the thread). `NANOBPMN_VARSPILL_RECLAIM_IDLE_MS` sets how
//! long the store must be quiet before a drain begins.
//!
//! `NANOBPMN_VARSPILL_WAL_LIMIT_MB` (default 2048) is the `-wal` size at which
//! the store resets its WAL (#4047). The reset briefly excludes the engine's
//! spill reads and writes, so a lower limit trades drain throughput for disk;
//! 0 disables it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(test)]
use std::sync::mpsc::Receiver;
use std::sync::mpsc::{Sender, SyncSender, TrySendError, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use nanobpmn_engine_core::{InstanceSnapshot, Key, Value};
use rusqlite::{Connection, OptionalExtension, params};

use crate::reclaim_pace;
use crate::sqlite_space::{
    enable_incremental_auto_vacuum, freelist_bytes, page_stats, reclaim_freelist_step,
};

/// Freelist bytes that must accumulate before the background reclaim thread spends
/// an `incremental_vacuum` + `wal_checkpoint(TRUNCATE)` to return them to the OS.
/// Default 64 MiB — high enough that steady-state churn (bounded live backlog)
/// never crosses it, low enough to cap a drained file near `live + 64 MiB` rather
/// than the historical peak. `NANOBPMN_VARSPILL_RECLAIM_MB` overrides; 0 disables
/// reclaim entirely (pre-fix high-water behaviour, and skips the thread).
fn reclaim_threshold_bytes() -> u64 {
    std::env::var("NANOBPMN_VARSPILL_RECLAIM_MB")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(64)
        * 1024
        * 1024
}

/// How long the store must be free of mutations before the background thread starts
/// draining the freelist, in milliseconds. Keeps reclaim off active-load windows so
/// its fsyncs never contend with the engine's raft-log fsync. Default 2000 ms.
fn reclaim_idle_ms() -> u64 {
    std::env::var("NANOBPMN_VARSPILL_RECLAIM_IDLE_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(2000)
}

/// Keys the forget worker forgets between its own `wal_checkpoint(TRUNCATE)`
/// backstop passes (each key can delete up to two rows — a `spill` row and a
/// `cold` row). With `wal_autocheckpoint=0` the WAL only truncates off the
/// hot path; this bounds WAL growth under sustained retirement (when the idle
/// reclaim thread never runs) without checkpointing so often that its fsync
/// contends with live raft-log fsync. Tunable via NANOBPMN_VARSPILL_WAL_CKPT_KEYS.
/// Runs `wal_checkpoint(TRUNCATE)` without waiting on readers. A reader on
/// another connection (a base copy pins the spill store for the whole copy,
/// #4329) would otherwise make the checkpoint sleep through the busy timeout
/// while holding the shared connection mutex, stalling foreground spills and
/// rehydration. With the timeout at zero a blocked checkpoint returns at once
/// (busy) and the next one retries; the previous timeout is restored.
pub(crate) fn checkpoint_truncate_fail_fast(conn: &Connection) -> rusqlite::Result<()> {
    let prev: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
    conn.busy_timeout(Duration::ZERO)?;
    let result = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    let restore = conn.busy_timeout(Duration::from_millis(u64::try_from(prev).unwrap_or(0)));
    result.and(restore)
}

fn wal_checkpoint_keys() -> u64 {
    std::env::var("NANOBPMN_VARSPILL_WAL_CKPT_KEYS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(262_144)
}

/// Bytes of spill/cold payload written between write-driven WAL checkpoints
/// (#3188). Forget-driven checkpoints never run while a backlog is only being
/// created, so without this the WAL grows with every spilled payload and each
/// spill read pays an O(WAL) frame search. The checkpoint is a non-blocking
/// `PASSIVE` one on the forget worker, off the engine actor. Tunable via
/// NANOBPMN_VARSPILL_WAL_CKPT_BYTES.
fn wal_checkpoint_write_bytes() -> u64 {
    std::env::var("NANOBPMN_VARSPILL_WAL_CKPT_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(64 * 1024 * 1024)
}

/// The `-wal` size at which the store resets its WAL with a `TRUNCATE`
/// checkpoint (#4047). The reset briefly excludes the engine's spill reads
/// and writes, so a tighter limit costs drain throughput; the default only
/// stops runaway growth. Tunable via NANOBPMN_VARSPILL_WAL_LIMIT_MB; 0
/// disables the reset.
fn wal_limit_bytes() -> u64 {
    wal_limit_from_mb(
        std::env::var("NANOBPMN_VARSPILL_WAL_LIMIT_MB")
            .ok()
            .as_deref(),
    )
}

/// The WAL limit for a `NANOBPMN_VARSPILL_WAL_LIMIT_MB` value: unset or
/// unparsable gives the default, 0 disables the reset (`u64::MAX`).
fn wal_limit_from_mb(value: Option<&str>) -> u64 {
    match value.and_then(|v| v.trim().parse::<u64>().ok()) {
        Some(0) => u64::MAX,
        Some(mb) => mb.saturating_mul(1024 * 1024),
        None => DEFAULT_WAL_LIMIT_MB * 1024 * 1024,
    }
}

/// The default WAL limit (#4047): loose, so the reset only stops runaway
/// growth and costs the drain little.
const DEFAULT_WAL_LIMIT_MB: u64 = 2048;

/// Maximum number of pending forget batches the background worker will hold
/// before [`VarSpillStore::forget_async`] falls back to a synchronous delete. Bounds
/// the queue's memory so a sustained producer > consumer imbalance degrades
/// predictably (backpressure onto the enqueuing follower actor) instead of growing
/// without bound. Tunable via NANOBPMN_VARSPILL_FORGET_QUEUE.
fn forget_queue_cap() -> usize {
    std::env::var("NANOBPMN_VARSPILL_FORGET_QUEUE")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(256)
}

/// Pages reclaimed per bounded background pass (~32 MiB at a 4 KiB page). Small
/// enough that a pass holds the connection lock only briefly (so resuming load
/// preempts a drain). Throughput is bounded by [`crate::reclaim_pace`], which rests
/// the thread between passes so reclaim never takes more than a fixed share of a
/// core and backs off when a pass makes no progress (#4048).
const RECLAIM_CHUNK_PAGES: u32 = 8_192;

/// Keys deleted per background-forget transaction. Small enough that the
/// forget worker holds the connection lock only briefly per commit, so it
/// interleaves with the engine actor's own spill/rehydrate access instead of
/// stalling it with one huge multi-hundred-thousand-row transaction.
const FORGET_CHUNK: usize = 4_096;

/// The off-heap tables [`VarSpillStore::gc_orphans`] sweeps, selecting the
/// enumeration query for each.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum GcTable {
    /// Variable payloads (`spill`): kept while their instance is live OR still
    /// carries a spilled-flag reference.
    Spill,
    /// Whole-instance snapshots (`cold`): kept while their instance is live.
    Cold,
}

/// Background thread that applies follower **retirement** `forget` deletes off the
/// engine actor. The follower retirement backstop can reap up to 100k cold
/// victims per tick; running that DELETE inline on the single-writer replica actor
/// holds the actor in SQLite work every retirement tick and (before
/// `wal_autocheckpoint` was disabled) tripped WAL checkpoints whose fsyncs
/// contended with live raft-log fsync — stalling replication and roughly halving
/// 50 KB-payload throughput. Offloading the deletes here keeps the actor free
/// while still reclaiming the rows, and the worker checkpoints only on its own
/// bounded, infrequent cadence (keys are unique and never reused, so a queued
/// forget can never clobber a later re-spill).
///
/// Steady-state exporter-driven **eviction** ([`crate::journal::Journal::evict_instances`])
/// deliberately stays synchronous ([`VarSpillStore::forget`]): it runs on the owner
/// (not a hot replica), one instance at a time, where immediate deletion keeps the
/// durable store consistent with the read model.
struct ForgetWorker {
    /// `None` after [`Drop`] has closed the channel. The queue is bounded
    /// ([`forget_queue_cap`]); [`VarSpillStore::forget_async`] uses a non-blocking
    /// `try_send` and falls back to a synchronous delete when it is full, so a
    /// slow consumer applies backpressure instead of growing memory unbounded.
    /// The worker drains and deletes in [`FORGET_CHUNK`]s.
    tx: Option<SyncSender<ForgetMsg>>,
    /// `Some` while the worker is running; taken by
    /// [`VarSpillStore::await_forget_worker`] (graceful shutdown / tests) to
    /// observe worker completion, or by [`Drop`] to join the thread.
    handle: Option<JoinHandle<()>>,
}

/// Work item for the [`ForgetWorker`]: a batch of keys to delete, or a flush
/// barrier that acks once every batch queued before it has been applied (used by
/// tests and graceful shutdown to observe the async deletes deterministically).
enum ForgetMsg {
    Keys(Vec<Key>),
    Flush(Sender<()>),
    /// Run a `PASSIVE` WAL checkpoint (#3188): requested by spill writes once
    /// they have written `ckpt_write_bytes` since the last request. Past the
    /// WAL limit the worker also resets the WAL (#4047).
    Checkpoint,
}

impl Drop for ForgetWorker {
    fn drop(&mut self) {
        // Closing the channel lets the worker drain any queued batches (so no
        // forget is lost on shutdown) and then exit its `recv` loop; join it.
        // If `await_forget_worker` already closed + joined, both are `None`.
        drop(self.tx.take());
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Background thread that drains the SQLite freelist while the store is quiescent.
struct ReclaimWorker {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for ReclaimWorker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// The reclaim decision and its state, without the clock: [`ReclaimWorker`]'s
/// thread calls [`tick`](Self::tick) once per poll interval. "Idle" is a count of
/// ticks without store activity, so a test can drive the ticks itself and does not
/// depend on how the OS schedules its threads (#4786).
struct Reclaimer {
    conn: Arc<Mutex<Connection>>,
    activity: Arc<AtomicU64>,
    /// Freelist bytes below which a pass is not worth its copy-back.
    threshold_bytes: u64,
    /// Consecutive ticks without activity that make the store idle.
    idle_ticks: u32,
    pace: reclaim_pace::PaceConfig,
    /// The activity count seen by the previous tick.
    last_seen: u64,
    /// Consecutive ticks without activity so far.
    quiet: u32,
    /// Consecutive unproductive passes, for [`reclaim_pace::after_pass`].
    unproductive: u32,
}

impl Reclaimer {
    fn new(
        conn: Arc<Mutex<Connection>>,
        activity: Arc<AtomicU64>,
        threshold_bytes: u64,
        idle_ticks: u32,
        pace: reclaim_pace::PaceConfig,
    ) -> Self {
        let last_seen = activity.load(Ordering::Relaxed);
        Self {
            conn,
            activity,
            threshold_bytes,
            idle_ticks,
            pace,
            last_seen,
            quiet: 0,
            unproductive: 0,
        }
    }

    /// Runs one bounded reclaim pass if the store is idle and the freelist is
    /// worth it. Returns how long to rest before the next tick, or `None` when no
    /// pass ran.
    fn tick(&mut self) -> Option<Duration> {
        let now = self.activity.load(Ordering::Relaxed);
        if now != self.last_seen {
            self.last_seen = now;
            self.quiet = 0;
            return None;
        }
        self.quiet = self.quiet.saturating_add(1);
        if self.quiet < self.idle_ticks {
            return None;
        }
        // Quiescent: drain one bounded pass. Skip cheaply if there is
        // nothing worth a copy-back. Any activity during/after the
        // pass resets the idle counter above on the next tick.
        // Recover a poisoned lock (another thread panicked
        // mid-mutation; the connection is still usable because every
        // op is atomic under the lock) rather than exiting the
        // worker — matching `delete_keys` and the forget worker. A
        // silent exit here would stop freelist reclaim while
        // foreground writes continue (#1366).
        let started = Instant::now();
        let freed = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            if freelist_bytes(&conn) < self.threshold_bytes {
                return None;
            }
            reclaim_freelist_step(&conn, RECLAIM_CHUNK_PAGES).unwrap_or(0)
        };
        // Pace the drain (#4048): rest long enough to bound the duty
        // cycle, and back off when a pass freed nothing or cost too
        // much per MiB, so a huge freelist never pins a core.
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let decision = reclaim_pace::after_pass(self.pace, elapsed_ms, freed, self.unproductive);
        self.unproductive = decision.unproductive;
        Some(decision.rest())
    }
}

/// Observable record of a fatal forget/delete failure (#1366). Set exactly once
/// (the first error wins — later faults are almost always the same condition) by
/// the background forget worker or by the synchronous [`VarSpillStore::forget`]
/// fallback, and never cleared: a store that has lost deletes stays faulted for
/// its lifetime so the failure can never be silently forgotten.
///
/// `record()` also **closes producer admission** (sets `closed` under the
/// `admission` mutex). `forget_async*` performs its closed-check **and** the
/// `try_send` under that same mutex, and the worker's failure path closes
/// admission under it *before* draining the queue — so a producer either
/// completes its enqueue before the close (and is retained by that drain) or
/// observes the closed flag and takes the synchronous fallback. The check and
/// the send are one atomic step under the lock, so a batch can never be accepted
/// into a queue the faulting worker's drain has already passed, and no batch
/// enqueued after the close is left stranded. The worker then stops on the fault
/// (rather than dropping or retrying the batch), so a `Some` error here also
/// means the worker is gone and every batch still queued at that point was
/// drained into [`Self::retained_keys`] — no pending delete is ever dropped
/// silently. Once faulted, later `forget_async*` calls fall back to synchronous
/// deletes, which either succeed (disk healthy again) or latch the same fault
/// and retain their batch here.
#[derive(Debug, Default)]
pub struct ForgetFaults {
    /// The first fatal error (delete or checkpoint), as a display string.
    error: Mutex<Option<String>>,
    /// Keys whose deletes were not applied: the failed batch, every batch
    /// drained from the queue on the worker's way out, and every batch whose
    /// synchronous fallback delete failed afterwards.
    retained_keys: Mutex<Vec<Key>>,
    /// Producer admission state. `forget_async*` holds this mutex across its
    /// closed-check **and** the `try_send`, and the worker's failure path holds
    /// it to set the flag before draining — serializing the admission check with
    /// the enqueue against the worker's close transition (a bare atomic would
    /// let a producer pass the check, then enqueue after the drain closed).
    admission: Mutex<bool>,
}

impl ForgetFaults {
    /// Latches `err` (first fault wins), closes producer admission, and appends
    /// `retained` to the retained key set. Lock poisons are recovered: a
    /// poisoned latch must never mask the fault it records.
    ///
    /// The close runs under the `admission` mutex (see [`close_admission`])
    /// *before* the retained keys are appended, so a producer that observes the
    /// closed flag and falls back to a failing synchronous delete appends its own
    /// batch after the worker's drain — never into a gap the drain already passed.
    fn record(&self, err: &rusqlite::Error, retained: Vec<Key>) {
        self.close_admission();
        let mut slot = self.error.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(err.to_string());
        }
        drop(slot);
        self.retain(retained);
    }

    /// Closes producer admission under the `admission` mutex. `forget_async*`
    /// holds that mutex across its closed-check + `try_send`, so once this
    /// returns, no producer is mid-enqueue and every later producer sees the
    /// closed flag — the worker's failure path calls this *before* draining the
    /// queue, which is what makes "enqueued before the close ⇒ retained by the
    /// drain" hold.
    fn close_admission(&self) {
        *self.admission.lock().unwrap_or_else(|e| e.into_inner()) = true;
    }

    /// Appends `retained` keys whose deletes were not applied (a drained queue
    /// batch, or a synchronous-fallback batch whose delete failed). Separate
    /// from [`record`](Self::record) so the worker can close admission and latch
    /// the error first, then append the drained keys.
    fn retain(&self, retained: Vec<Key>) {
        if !retained.is_empty() {
            self.retained_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(retained);
        }
    }

    /// The first latched fault, if any.
    pub fn error(&self) -> Option<String> {
        self.error.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Keys whose deletes were retained (not applied): the failed batch, the
    /// drained queue, and any later synchronous-fallback failures.
    pub fn retained_keys(&self) -> Vec<Key> {
        self.retained_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Test-only fault-injection seam (#1366): lets a unit test force the forget
/// worker's next delete batch or WAL-truncate checkpoint to fail with a real
/// [`rusqlite::Error`], so the fault-latch path is covered deterministically
/// without the process-global env knobs (which race parallel tests). Compiled
/// out of production builds entirely.
///
/// `gate` additionally lets a test hold the worker at a deterministic point —
/// after it has received a batch, just before the delete runs — so the test can
/// queue the rest of the scenario (more batches, a flush barrier) *before* the
/// failure is allowed to happen, instead of relying on thread scheduling.
#[cfg(test)]
#[derive(Default)]
struct ForgetFaultInjection {
    fail_next_delete: AtomicBool,
    fail_next_checkpoint: AtomicBool,
    /// Gate state: the worker signals `parked_tx` (cloned out at the gate) and
    /// then blocks on `release_rx` until the test lets it proceed.
    gate_parked: Mutex<Option<Sender<()>>>,
    gate_release: Mutex<Option<Receiver<()>>>,
    /// Signalled after each write-driven `PASSIVE` pass and before the
    /// tail catch-up, so a test can commit an overlapping write there (#3188).
    after_passive: Mutex<Option<Sender<()>>>,
    /// Largest uncheckpointed gap the locked catch-up pass was left to copy.
    max_locked_gap: std::sync::atomic::AtomicI64,
}

#[cfg(test)]
impl ForgetFaultInjection {
    /// The injected delete error for this batch, if armed (disarms on take).
    fn take_delete_error(&self) -> Option<rusqlite::Error> {
        if self.fail_next_delete.swap(false, Ordering::Relaxed) {
            Some(rusqlite::Error::InvalidQuery)
        } else {
            None
        }
    }

    /// The injected checkpoint error, if armed (disarms on take).
    fn take_checkpoint_error(&self) -> Option<rusqlite::Error> {
        if self.fail_next_checkpoint.swap(false, Ordering::Relaxed) {
            Some(rusqlite::Error::InvalidQuery)
        } else {
            None
        }
    }

    /// Parks the worker at the gate on its next batch, without failing it,
    /// until the returned releaser is signalled (a worker that has fallen
    /// behind, #4047). The returned receiver fires once it is parked.
    fn arm_gate(&self) -> (Receiver<()>, Sender<()>) {
        let (parked_tx, parked_rx) = channel();
        let (release_tx, release_rx) = channel();
        *self.gate_parked.lock().unwrap_or_else(|e| e.into_inner()) = Some(parked_tx);
        *self.gate_release.lock().unwrap_or_else(|e| e.into_inner()) = Some(release_rx);
        (parked_rx, release_tx)
    }

    /// Arms the worker to fail its next delete, but only after blocking at a
    /// gate until the returned releaser is signalled. The returned receiver
    /// fires once the worker is parked at the gate, so the test can queue the
    /// remaining batches and the flush barrier while the failure is held —
    /// making the queued-work retention assertions deterministic.
    fn arm_gated_delete_failure(&self) -> (Receiver<()>, Sender<()>) {
        let (parked_tx, parked_rx) = channel();
        let (release_tx, release_rx) = channel();
        *self.gate_parked.lock().unwrap_or_else(|e| e.into_inner()) = Some(parked_tx);
        *self.gate_release.lock().unwrap_or_else(|e| e.into_inner()) = Some(release_rx);
        self.fail_next_delete.store(true, Ordering::Relaxed);
        (parked_rx, release_tx)
    }

    /// If a gate is armed, parks the worker (signalling `parked`) until the
    /// test releases it. Runs just before the delete, after the batch is
    /// received, so everything the test queued while the worker was parked is
    /// behind the failed batch in the channel.
    fn wait_at_gate(&self) {
        let parked = self
            .gate_parked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let release = self
            .gate_release
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let (Some(parked_tx), Some(release_rx)) = (parked, release) {
            let _ = parked_tx.send(());
            let _ = release_rx.recv();
        }
    }
}

/// A SQLite-backed key → variables map for spilled instance payloads.
/// Decodes a stored JSON row, surfacing a malformed row as a typed error (an
/// *unreadable* row, not an absent one — #1383).
pub(crate) fn decode<T: serde::de::DeserializeOwned>(json: &str) -> rusqlite::Result<T> {
    serde_json::from_str(json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })
}

pub struct VarSpillStore {
    conn: Arc<Mutex<Connection>>,
    /// A read-only connection to the same file, used only by snapshot-capture
    /// reads ([`RowPin`]) (#3807). The off-actor snapshot writer reads every
    /// captured row; on `conn` it serialised with the engine actor's spills and
    /// rehydrations, starving the actor for the whole capture. In WAL mode a
    /// reader never blocks the writer connection. `None` for an in-memory store
    /// (a second connection cannot see it), which reads through `conn`.
    reader: Option<Arc<Mutex<Connection>>>,
    /// Mutation counter shared by [`put`](Self::put) / [`take`](Self::take) /
    /// `forget` / the background forget worker; the reclaim thread treats a stable
    /// count as "idle" and holds off its fsync-heavy vacuum while the store churns.
    activity: Arc<AtomicU64>,
    /// Present iff reclaim is enabled (file-backed store with a non-zero gate).
    /// Held only to keep the background reclaim thread alive; its [`Drop`] stops
    /// and joins the thread.
    #[allow(dead_code)]
    reclaim: Option<ReclaimWorker>,
    /// Present iff file-backed: applies follower *retirement* forgets off the actor
    /// (exporter-driven *eviction* stays on the synchronous `forget` path). Absent
    /// for in-memory stores (tests), where `forget_async` runs inline so assertions
    /// observe the delete synchronously.
    forget: Option<ForgetWorker>,
    /// Latched forget/delete failure state, shared with the forget worker (see
    /// [`ForgetFaults`]). Always present; empty until the first fatal fault.
    faults: Arc<ForgetFaults>,
    /// Snapshot-capture row pins (#1880): while any [`RowPin`] is alive, row
    /// deletes are deferred so an in-flight streaming snapshot can still read
    /// every row its capture referenced.
    pins: Arc<Mutex<RowPins>>,
    /// Checkpoint budget for deferred drains (#1880): keys drained since the
    /// last drain-triggered `wal_checkpoint(TRUNCATE)`, and the threshold
    /// (`wal_checkpoint_keys`). Mirrors the forget worker's `since_ckpt`, so
    /// retirements routed through pin releases still bound WAL growth.
    drained_since_ckpt: std::sync::atomic::AtomicU64,
    ckpt_keys: u64,
    /// Payload bytes written by `put`/`put_cold` since the last write-driven
    /// checkpoint request, and the budget (`wal_checkpoint_write_bytes`) (#3188).
    written_since_ckpt: AtomicU64,
    ckpt_write_bytes: u64,
    /// The `-wal` file of a file-backed store, stat'ed lock-free by the
    /// writer-side WAL bound (#4047).
    wal_path: Option<std::path::PathBuf>,
    /// The `-wal` size that triggers a reset (#4047), shared with the forget
    /// worker; `u64::MAX` disables it. See [`wal_limit_bytes`].
    wal_limit: Arc<AtomicU64>,
    /// The forget worker's checkpointing connection, shared so the
    /// writer-side WAL bound resets on it (#4047): one connection checkpoints,
    /// so a reset never loses SQLite's checkpoint lock to the worker.
    checkpointer: Option<Arc<Mutex<Connection>>>,
    /// Test-only count of writer-side WAL resets that came back busy (#4047).
    #[cfg(test)]
    wal_reset_busy: AtomicU64,
    /// Test-only fault-injection seam shared with the forget worker.
    #[cfg(test)]
    fault_injection: Arc<ForgetFaultInjection>,
    /// Test-only seam (#3807): runs in [`RowPin::captured_row`] between the
    /// live read and the preserved-copy check, with the row's key, so a test
    /// can land an overwrite in that window.
    #[cfg(test)]
    after_live_read: Mutex<Option<AfterLiveRead>>,
}

#[cfg(test)]
type AfterLiveRead = Box<dyn Fn(Key) + Send>;

/// The live pins, by generation, plus the deletes deferred while any pin was
/// alive (#1880).
///
/// Every pin gets a generation (`next_gen` at the time it was taken), and every
/// deferred delete records the generation of the next pin to come. A delete
/// only has to wait for the pins that already existed when it was deferred:
/// a capture taken later never references a row that was already forgotten.
/// So a deferred delete drains once every live pin is at least as new as it.
/// On a store shared across partitions, overlapping captures therefore never
/// hold back reclamation indefinitely; no moment without any pin is needed.
#[derive(Default)]
struct RowPins {
    /// Generation assigned to the next pin.
    next_gen: u64,
    /// Live pin count per generation (a clone shares its original's).
    live: BTreeMap<u64, usize>,
    /// Deferred deletes of `spill` rows.
    spill: DeferredSet,
    /// Deferred deletes of `cold` rows.
    cold: DeferredSet,
    /// The capture-bound row views of every live [`RowPin`] (#1885), by pin id.
    /// Copies of a pin share its view.
    views: Vec<(u64, Arc<Mutex<CapturedView>>)>,
    /// Next [`RowPin`] id.
    next_id: u64,
}

/// Deferred deletes of one table, each tagged with the generation it waits
/// behind (a delete tagged `g` waits for every live pin older than `g`).
#[derive(Default, Clone)]
struct DeferredSet {
    by_key: BTreeMap<Key, u64>,
    by_gen: BTreeSet<(u64, Key)>,
}

impl DeferredSet {
    fn insert(&mut self, key: Key, generation: u64) {
        // Keep an existing (older) tag: the row has not been rewritten since
        // (a rewrite undefers it), so the earlier tag already covers it.
        if let std::collections::btree_map::Entry::Vacant(e) = self.by_key.entry(key) {
            e.insert(generation);
            self.by_gen.insert((generation, key));
        }
    }

    fn remove(&mut self, key: Key) -> bool {
        match self.by_key.remove(&key) {
            Some(generation) => self.by_gen.remove(&(generation, key)),
            None => false,
        }
    }

    /// Removes `key` only if its delete is drainable at `horizon`.
    fn remove_drainable(&mut self, key: Key, horizon: u64) -> bool {
        match self.by_key.get(&key) {
            Some(&generation) if generation <= horizon => self.remove(key),
            _ => false,
        }
    }

    /// Pops the oldest-tagged key whose delete is drainable at `horizon`.
    fn pop_drainable(&mut self, horizon: u64) -> Option<Key> {
        let &(generation, key) = self.by_gen.first()?;
        if generation > horizon {
            return None;
        }
        self.remove(key);
        Some(key)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }
}

/// A pin's copy-on-write side table (#1885): the row (raw JSON, or `None` when
/// absent) each `(table, key)` held **at capture**, recorded the first time a
/// `put`/`put_cold` overwrites it while the pin is alive. A key with no entry
/// is unchanged since capture, so the live row is still the captured one.
type CapturedRows = BTreeMap<(GcTable, Key), Option<String>>;

/// A capture's scope plus its copy-on-write side table (#1885).
///
/// **Memory bound.** A pre-image is recorded only for a key in `scope` — the
/// keys the capture actually references (its cold routing keys and its
/// variable-spilled instances) — and at most once per `(table, key)`. So a
/// view retains at most two rows (spill + cold) per captured key, never a row
/// the capture does not read, whatever else is rewritten on the shared store.
/// The view is freed when the last [`RowPin`] copy on it drops.
#[derive(Default)]
struct CapturedView {
    scope: BTreeSet<Key>,
    rows: CapturedRows,
}

impl RowPins {
    /// Drops a deferred delete of `key` after a fresh write of its row, so the
    /// pin's release never deletes a row newer than the one it deferred.
    fn undefer(&mut self, table: GcTable, key: Key) {
        match table {
            GcTable::Spill => self.spill.remove(key),
            GcTable::Cold => self.cold.remove(key),
        };
    }

    fn any_live(&self) -> bool {
        !self.live.is_empty()
    }

    /// Defers deletes of `keys` from `table` behind every pin alive now.
    fn defer(&mut self, table: GcTable, keys: impl IntoIterator<Item = Key>) {
        let generation = self.next_gen;
        let set = match table {
            GcTable::Spill => &mut self.spill,
            GcTable::Cold => &mut self.cold,
        };
        for key in keys {
            set.insert(key, generation);
        }
    }

    /// The newest deferral generation that may drain now: one waits only for
    /// pins older than its tag, so it drains when its tag is at most the
    /// oldest live pin's generation (or when no pin is alive).
    fn horizon(&self) -> u64 {
        self.live.keys().next().copied().unwrap_or(u64::MAX)
    }

    fn take_pin(&mut self) -> u64 {
        let generation = self.next_gen;
        self.next_gen += 1;
        self.add_pin(generation);
        generation
    }

    fn add_pin(&mut self, generation: u64) {
        *self.live.entry(generation).or_default() += 1;
    }

    fn release_pin(&mut self, generation: u64) {
        if let std::collections::btree_map::Entry::Occupied(mut e) = self.live.entry(generation) {
            *e.get_mut() -= 1;
            if *e.get() == 0 {
                e.remove();
            }
        }
    }

    /// Registers a pin on `view` and returns its id.
    fn register(&mut self, view: Arc<Mutex<CapturedView>>) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.views.push((id, view));
        id
    }

    /// Copy-on-write (#1885): before `table`'s row for `key` is overwritten,
    /// records its current value in every live pin's view whose capture
    /// references `key` and that has not yet recorded it (see
    /// [`CapturedView`] for the resulting memory bound), so each capture keeps reading the row as it was when the
    /// capture was taken. Must run under the pins lock with `conn` locked, so
    /// the read and the overwrite are atomic with respect to pins and readers.
    fn preserve_before_overwrite(
        &self,
        conn: &Connection,
        table: GcTable,
        key: Key,
    ) -> rusqlite::Result<()> {
        if self.views.is_empty() {
            return Ok(());
        }
        let mut current: Option<Option<String>> = None;
        for (_, view) in &self.views {
            let mut view = view.lock().unwrap_or_else(|e| e.into_inner());
            if !view.scope.contains(&key) || view.rows.contains_key(&(table, key)) {
                continue;
            }
            let row = match &current {
                Some(row) => row.clone(),
                None => {
                    let row = VarSpillStore::try_select(conn, table.select_row_sql(), key)?;
                    current = Some(row.clone());
                    row
                }
            };
            view.rows.insert((table, key), row);
        }
        Ok(())
    }
}

impl GcTable {
    /// The single-row payload query for this table.
    fn select_row_sql(self) -> &'static str {
        match self {
            GcTable::Spill => "SELECT vars FROM spill WHERE key = ?1",
            GcTable::Cold => "SELECT snapshot FROM cold WHERE key = ?1",
        }
    }
}

/// Holds a [`VarSpillStore`]'s rows stable for a snapshot capture (#1880).
///
/// A streaming snapshot captures the cold routing keys and the spilled flags on
/// the engine thread, then reads the matching rows off-thread. Commands keep
/// applying meanwhile, and a cold rehydration or variable restore deletes its
/// row. Without the pin, the snapshot writer then found no row for a key its
/// capture still referenced. That failed the Raft snapshot build, which is
/// fatal to the Raft core. It also reported a false orphan, so the leader
/// proposed a `VariablesLost` quarantine for a healthy instance.
///
/// While a pin is alive, [`VarSpillStore::forget`] and
/// [`VarSpillStore::forget_async`] only record their keys. The last pin to drop
/// applies them. A row that is rewritten meanwhile ([`VarSpillStore::put`] /
/// [`VarSpillStore::put_cold`]) is taken back off the deferred set, so the
/// delayed delete never removes a newer row.
///
/// A pin is also a **consistent read view** (#1885): a row that is rewritten
/// (`put` / `put_cold`, e.g. a captured instance rehydrated, mutated and
/// re-spilled) while the pin is alive has its captured version copied into the
/// pin's side table first, so [`RowPin::try_get`] / [`RowPin::try_get_cold`]
/// return the row as of the capture, never a newer one that would pair newer
/// instance data with the capture's older applied index.
#[must_use = "the pin defers deletes only while it is held"]
pub struct RowPin {
    store: Arc<VarSpillStore>,
    generation: u64,
    id: u64,
    view: Arc<Mutex<CapturedView>>,
}

impl Clone for RowPin {
    /// A clone is a second pin of the same generation on the SAME capture:
    /// everything the original protects stays deferred until every copy drops,
    /// and it reads the same captured rows.
    fn clone(&self) -> Self {
        let mut pins = self.store.pins.lock().unwrap_or_else(|e| e.into_inner());
        pins.add_pin(self.generation);
        let id = pins.register(Arc::clone(&self.view));
        drop(pins);
        RowPin {
            store: Arc::clone(&self.store),
            generation: self.generation,
            id,
            view: Arc::clone(&self.view),
        }
    }
}

impl Drop for RowPin {
    fn drop(&mut self) {
        let mut pins = self.store.pins.lock().unwrap_or_else(|e| e.into_inner());
        pins.release_pin(self.generation);
        pins.views.retain(|(id, _)| *id != self.id);
        drop(pins);
        self.store.drain_deferred();
    }
}

impl RowPin {
    /// Whether this pin was taken on `store`.
    pub fn pins(&self, store: &VarSpillStore) -> bool {
        std::ptr::eq(&*self.store, store)
    }

    /// The row of `table` for `key` as of this pin's capture (#1885): the
    /// preserved copy if it was overwritten since, else the live row.
    ///
    /// Takes neither `pins` nor `conn` (#3807): the live row is read on the
    /// store's read-only connection, and only then are the preserved copies
    /// checked. That order makes it safe without a lock spanning both reads:
    /// an overwrite records its pre-image in the view (under the view's mutex)
    /// *before* its INSERT commits, so if the live read saw a newer row, the
    /// later check finds the pre-image and returns it. A delete of a captured
    /// row is deferred while the pin lives, so the live read cannot miss it.
    fn captured_row(&self, table: GcTable, key: Key) -> rusqlite::Result<Option<String>> {
        // A pre-image, once recorded, stays for the life of the view.
        if let Some(row) = self.preserved(table, key) {
            return Ok(row);
        }
        let live = self.store.read_live(table, key)?;
        #[cfg(test)]
        if let Some(hook) = self
            .store
            .after_live_read
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            hook(key);
        }
        Ok(self.preserved(table, key).unwrap_or(live))
    }

    /// The pre-image of `table`'s row for `key` recorded for this capture, if
    /// it was overwritten since the capture.
    fn preserved(&self, table: GcTable, key: Key) -> Option<Option<String>> {
        self.view
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .rows
            .get(&(table, key))
            .cloned()
    }

    /// [`VarSpillStore::try_get`] as of this pin's capture (#1885).
    pub fn try_get(&self, key: Key) -> rusqlite::Result<Option<BTreeMap<String, Value>>> {
        self.captured_row(GcTable::Spill, key)?
            .map(|j| decode(&j))
            .transpose()
    }

    /// [`VarSpillStore::try_get_cold`] as of this pin's capture (#1885).
    pub fn try_get_cold(&self, key: Key) -> rusqlite::Result<Option<InstanceSnapshot>> {
        self.captured_row(GcTable::Cold, key)?
            .map(|j| decode(&j))
            .transpose()
    }

    /// [`VarSpillStore::try_has_legacy_payload`] as of this pin's capture.
    pub fn try_has_legacy_payload(&self, key: Key) -> rusqlite::Result<bool> {
        Ok(self.captured_row(GcTable::Spill, key)?.is_some()
            || self.captured_row(GcTable::Cold, key)?.is_some())
    }
}

/// One bounded slice of the deferred-delete backlog (#1880), split by the
/// table(s) each key's delete still applies to.
#[derive(Default)]
struct DeferredBatch {
    /// Deferred in both tables: an ordinary forget.
    both: Vec<Key>,
    /// Deferred in `spill` only (its `cold` row was rewritten, or GC deferred
    /// a spill-only orphan).
    spill: Vec<Key>,
    /// Deferred in `cold` only.
    cold: Vec<Key>,
}

impl RowPins {
    /// Takes up to `max` keys whose deletes may drain now (see
    /// [`horizon`](Self::horizon)) off the deferred sets, or `None` when none.
    fn take_batch(&mut self, max: usize) -> Option<DeferredBatch> {
        let horizon = self.horizon();
        let mut batch = DeferredBatch::default();
        let mut taken = 0;
        while taken < max {
            if let Some(key) = self.spill.pop_drainable(horizon) {
                if self.cold.remove_drainable(key, horizon) {
                    batch.both.push(key);
                } else {
                    batch.spill.push(key);
                }
            } else if let Some(key) = self.cold.pop_drainable(horizon) {
                batch.cold.push(key);
            } else {
                break;
            }
            taken += 1;
        }
        (taken > 0).then_some(batch)
    }
}

impl VarSpillStore {
    /// Opens (creating if absent) the spill store at `path`, or an in-memory
    /// store when `path` is `None` (tests / ephemeral runs).
    pub fn open(path: Option<&Path>) -> rusqlite::Result<Self> {
        Self::open_with_reclaim_threshold(path, reclaim_threshold_bytes())
    }

    /// [`open`](Self::open) with an explicit freelist reclaim gate, so tests can
    /// force reclaim without racing the process-global `NANOBPMN_VARSPILL_RECLAIM_MB`.
    fn open_with_reclaim_threshold(
        path: Option<&Path>,
        reclaim_threshold_bytes: u64,
    ) -> rusqlite::Result<Self> {
        Self::open_with_params(path, reclaim_threshold_bytes, reclaim_idle_ms())
    }

    /// Full-control constructor (gate + idle window), used by tests to drive the
    /// background reclaimer deterministically without touching process-global env.
    fn open_with_params(
        path: Option<&Path>,
        reclaim_threshold_bytes: u64,
        idle_ms: u64,
    ) -> rusqlite::Result<Self> {
        let conn = match path {
            Some(p) => Connection::open(p)?,
            None => Connection::open_in_memory()?,
        };
        conn.execute_batch(
            // wal_autocheckpoint=0 disables SQLite's implicit 1000-page checkpoint.
            // Under sustained retirement the forget worker deletes at a high rate;
            // an auto-checkpoint fires an fsync-heavy `wal_checkpoint` on that
            // thread, and because the spill file shares the physical disk with the
            // raft log, that checkpoint I/O inflates live raft-log fsync latency
            // ~7x (measured), halving create throughput. With auto-checkpoint off,
            // deletes are cheap WAL appends (synchronous=NORMAL never fsyncs a
            // commit); the WAL is truncated off the hot path — by the idle-gated
            // reclaim thread, and by the forget worker's own size-gated backstop
            // (see spawn_forget_worker) so it can never grow without bound.
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA wal_autocheckpoint=0;
             CREATE TABLE IF NOT EXISTS spill (key INTEGER PRIMARY KEY, vars TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS cold (key INTEGER PRIMARY KEY, snapshot TEXT NOT NULL);",
        )?;
        // Rows are deliberately NOT wiped at boot (#1331). A snapshot written by
        // an engine predating self-contained snapshots records spilled instances
        // as empty placeholders, so these rows are the only surviving copy of
        // their variables; wiping them destroyed that data on every restart. A
        // leftover row is inert: a spill row is only read for an instance whose
        // live `variables_spilled` flag is set, and a cold row only through the
        // live routing index — both of which a fresh spill re-writes (`put` /
        // `put_cold` replace). Rows for instances that reach a terminal state are
        // dropped by `forget` at eviction, so the store stays bounded by the
        // live set.
        //
        // That bound is restored after a crash by the post-recovery GC (#1338):
        // a crash between writing a cold/spill row and the instance's terminal
        // eviction `forget` (or a row written by an engine predating
        // self-contained snapshots, whose routing index was never persisted)
        // leaves an orphan that `forget` never reaches, because the in-RAM cold
        // index is not rebuilt at boot. [`gc_orphans`](Self::gc_orphans) deletes
        // every row no longer referenced by the recovered live state — while
        // preserving rows still referenced by a legacy spilled flag — and runs
        // once at boot, after recovery completes for the whole node (Raft
        // replicas included) and before serving (see
        // [`crate::journal::Journal::gc_offheap_orphans`]).
        //
        // Convert to INCREMENTAL auto-vacuum so freed pages can later be handed
        // back to the OS instead of plateauing at the high-water mark (a one-time
        // VACUUM on a store that predates the conversion).
        enable_incremental_auto_vacuum(&conn)?;
        // Opened after the schema and WAL mode are in place (#3807).
        let reader = match path {
            Some(p) => Some(Arc::new(Mutex::new(Connection::open_with_flags(
                p,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?))),
            None => None,
        };
        let conn = Arc::new(Mutex::new(conn));
        let activity = Arc::new(AtomicU64::new(0));
        let faults = Arc::new(ForgetFaults::default());
        #[cfg(test)]
        let fault_injection = Arc::new(ForgetFaultInjection::default());

        // Spawn the background reclaim thread only when it can do useful work: an
        // in-memory store has no file to shrink, and a zero gate disables reclaim.
        let reclaim = if path.is_some() && reclaim_threshold_bytes > 0 {
            Some(Self::spawn_reclaim_worker(
                Arc::clone(&conn),
                Arc::clone(&activity),
                reclaim_threshold_bytes,
                idle_ms,
                reclaim_pace::DEFAULT_PACE,
            ))
        } else {
            None
        };
        // Offload follower retirement forgets off the actor for file-backed stores
        // (eviction stays synchronous on `forget`). In-memory stores forget inline
        // (see `forget_async`) so tests stay deterministic and there is no
        // cross-actor contention to relieve.
        let mut shared_checkpointer = None;
        let wal_limit = Arc::new(AtomicU64::new(wal_limit_bytes()));
        let forget = if let Some(p) = path {
            match wal_limit.load(Ordering::Relaxed) {
                u64::MAX => tracing::info!("var-spill WAL limit disabled"),
                limit => tracing::info!(
                    wal_limit_mib = limit / (1024 * 1024),
                    "var-spill WAL limit (NANOBPMN_VARSPILL_WAL_LIMIT_MB)"
                ),
            }
            // A dedicated writable connection for write-driven PASSIVE
            // checkpoints (#3188), so they never hold `conn`, which the actor
            // takes to spill and rehydrate. Auto-checkpoint is per connection,
            // so disable it here too.
            let checkpointer = Connection::open(p)?;
            checkpointer.execute_batch("PRAGMA wal_autocheckpoint=0;")?;
            // Bounds how long a WAL reset (#4047) waits for readers while it
            // holds `conn`; a reset that times out is retried later.
            checkpointer.busy_timeout(WAL_RESET_BUSY_TIMEOUT)?;
            let checkpointer = Arc::new(Mutex::new(checkpointer));
            shared_checkpointer = Some(Arc::clone(&checkpointer));
            Some(Self::spawn_forget_worker(
                Arc::clone(&conn),
                reader.clone(),
                checkpointer,
                Arc::clone(&wal_limit),
                Arc::clone(&activity),
                Arc::clone(&faults),
                #[cfg(test)]
                Arc::clone(&fault_injection),
            ))
        } else {
            None
        };
        Ok(Self {
            conn,
            reader,
            activity,
            reclaim,
            forget,
            faults,
            pins: Arc::default(),
            drained_since_ckpt: std::sync::atomic::AtomicU64::new(0),
            ckpt_keys: wal_checkpoint_keys(),
            written_since_ckpt: AtomicU64::new(0),
            ckpt_write_bytes: wal_checkpoint_write_bytes(),
            checkpointer: shared_checkpointer,
            wal_limit,
            wal_path: path.map(|p| {
                let mut wal = p.as_os_str().to_owned();
                wal.push("-wal");
                std::path::PathBuf::from(wal)
            }),
            #[cfg(test)]
            fault_injection,
            #[cfg(test)]
            wal_reset_busy: AtomicU64::new(0),
            #[cfg(test)]
            after_live_read: Mutex::new(None),
        })
    }

    /// Starts the idle-gated background freelist drainer: a thread that runs
    /// [`Reclaimer::tick`] on a poll interval. It polls activity; once the
    /// store has been quiet for `idle_ms` and the freelist exceeds `threshold_bytes`,
    /// it reclaims in [`RECLAIM_CHUNK_PAGES`]-sized passes, re-checking for resumed
    /// activity between passes so live load preempts the drain.
    // expect_used: spawning the reclaim thread fails only on OS resource
    // exhaustion (thread spawn); there is no recoverable fallback for a missing
    // maintenance thread at open, so abort startup loudly.
    #[allow(
        clippy::expect_used,
        reason = "thread spawn failure is a fatal OS resource error at store open"
    )]
    fn spawn_reclaim_worker(
        conn: Arc<Mutex<Connection>>,
        activity: Arc<AtomicU64>,
        threshold_bytes: u64,
        idle_ms: u64,
        pace: reclaim_pace::PaceConfig,
    ) -> ReclaimWorker {
        let stop = Arc::new(AtomicBool::new(false));
        let poll = Duration::from_millis((idle_ms / 2).clamp(100, 1000));
        let idle_ticks = (idle_ms as f64 / poll.as_millis() as f64).ceil().max(1.0) as u32;

        let handle = {
            let mut reclaimer = Reclaimer::new(conn, activity, threshold_bytes, idle_ticks, pace);
            let stop = Arc::clone(&stop);
            std::thread::Builder::new()
                .name("varspill-reclaim".into())
                .spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        std::thread::sleep(poll);
                        let Some(rest) = reclaimer.tick() else {
                            continue;
                        };
                        let rest_start = Instant::now();
                        while !stop.load(Ordering::Relaxed) && rest_start.elapsed() < rest {
                            std::thread::sleep(poll.min(rest.saturating_sub(rest_start.elapsed())));
                        }
                    }
                })
                .expect("spawn varspill-reclaim thread")
        };
        ReclaimWorker {
            stop,
            handle: Some(handle),
        }
    }

    /// Records foreground access (a mutation OR a read) so the background
    /// reclaimer holds off while the store is active. Cheap (a relaxed increment).
    /// Reads count (#2842): a post-spike drain only rehydrates (reads) here, and a
    /// reclaimer that ignored reads ran copy-back passes back to back under the
    /// connection lock, stalling every rehydrate and capping the drain at ~150/s.
    #[inline]
    fn note_activity(&self) {
        self.activity.fetch_add(1, Ordering::Relaxed);
    }

    /// Starts the background forget worker: receives batches of keys and deletes
    /// their spill/cold rows off the engine actor, in [`FORGET_CHUNK`]-sized
    /// transactions so each commit holds the connection lock only briefly.
    ///
    /// A genuine SQLite delete/checkpoint failure is **not** panicked on (#1366):
    /// under the server's unwind profile a panic would silently kill only this
    /// thread, dropping every queued batch and the WAL-growth backstop while
    /// foreground writes continued. Instead the worker latches the error into
    /// `faults` (observable via [`VarSpillStore::forget_faults`]), retains the
    /// failed batch plus every still-queued batch in the latch (no pending delete
    /// is dropped silently), acks any pending flush barrier so a concurrent
    /// `flush_forgets` cannot hang, and exits — which disconnects the channel, so
    /// later `forget_async*` calls fall back to synchronous deletes and
    /// `flush_forgets` reports `false`. A poisoned connection lock is NOT fatal:
    /// every op is atomic under the lock, so the guard is recovered (matching
    /// `delete_keys` and the reclaim worker) — a poison must never silently stop
    /// a maintenance worker while foreground writes continue.
    // expect_used: thread spawn failure is a fatal OS resource error at store
    // open; there is no recoverable fallback for a missing maintenance thread.
    #[allow(
        clippy::expect_used,
        reason = "thread spawn failure is a fatal OS resource error at store open"
    )]
    fn spawn_forget_worker(
        conn: Arc<Mutex<Connection>>,
        reader: Option<Arc<Mutex<Connection>>>,
        shared_checkpointer: Arc<Mutex<Connection>>,
        wal_limit: Arc<AtomicU64>,
        activity: Arc<AtomicU64>,
        faults: Arc<ForgetFaults>,
        #[cfg(test)] injection: Arc<ForgetFaultInjection>,
    ) -> ForgetWorker {
        let (tx, rx) = sync_channel::<ForgetMsg>(forget_queue_cap());
        let handle = std::thread::Builder::new()
            .name("varspill-forget".into())
            .spawn(move || {
                // With wal_autocheckpoint disabled, the WAL only truncates off the
                // hot path. The idle-gated reclaim thread handles the post-load
                // drain, but under *sustained* retirement (never idle) the WAL would
                // grow unbounded, so the worker itself truncates once it has forgotten
                // WAL_CKPT_KEYS keys since the last checkpoint. That bound is large
                // and the checkpoint infrequent, so its fsync barely perturbs raft
                // fsync (unlike the per-1000-page auto-checkpoint it replaces), while
                // still capping WAL disk growth and keeping cold reads fast.
                let ckpt_keys = wal_checkpoint_keys();
                let mut since_ckpt: u64 = 0;
                // Exits when the channel closes (every sender dropped), after
                // draining any batches still queued — so no forget is lost.
                'drain: while let Ok(msg) = rx.recv() {
                    match msg {
                        ForgetMsg::Keys(keys) => {
                            let n = keys.len() as u64;
                            // Test-only seam: force this batch's delete to fail.
                            #[cfg(test)]
                            let delete_result = {
                                injection.wait_at_gate();
                                match injection.take_delete_error() {
                                    Some(err) => Err(err),
                                    None => Self::delete_keys(&conn, &activity, &keys),
                                }
                            };
                            #[cfg(not(test))]
                            let delete_result = Self::delete_keys(&conn, &activity, &keys);
                            // delete_keys bumps `activity` per chunk, so even a long
                            // multi-chunk batch keeps the store non-idle for its whole
                            // duration and the reclaim worker won't start a pass while
                            // deletes are in-flight.
                            if let Err(err) = delete_result {
                                Self::fail_worker(&faults, &rx, &err, keys);
                                break 'drain;
                            }
                            since_ckpt = since_ckpt.saturating_add(n);
                            if since_ckpt >= ckpt_keys {
                                since_ckpt = 0;
                                // A WAL-truncate checkpoint can itself be a long,
                                // fsync-heavy operation; bump activity so the reclaim
                                // worker won't classify the store as idle and start a
                                // vacuum pass during/around this maintenance I/O.
                                activity.fetch_add(1, Ordering::Relaxed);
                                // A poisoned lock means another thread panicked
                                // mid-mutation; the connection is still usable
                                // (every op is atomic under the lock), so recover
                                // the guard rather than kill the worker — matching
                                // `delete_keys` and the reclaim worker, so a poison
                                // never silently stops a maintenance worker while
                                // foreground writes continue (#1366). A genuine
                                // checkpoint I/O failure takes the same observable
                                // fault-latch path as a delete failure (see the
                                // fn-level docs): silently swallowing it would let
                                // the WAL grow without bound under sustained
                                // retirement — the failure this backstop prevents.
                                let checkpoint_result = {
                                    let _ckpt = shared_checkpointer
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner());
                                    let guard = conn.lock().unwrap_or_else(|e| e.into_inner());
                                    checkpoint_truncate_fail_fast(&guard)
                                };
                                #[cfg(test)]
                                let checkpoint_result = checkpoint_result.and_then(|()| {
                                    match injection.take_checkpoint_error() {
                                        Some(err) => Err(err),
                                        None => Ok(()),
                                    }
                                });
                                if let Err(err) = checkpoint_result {
                                    // Nothing failed to delete here — the batch was
                                    // already applied — so there are no keys to
                                    // retain beyond what is still queued.
                                    Self::fail_worker(&faults, &rx, &err, Vec::new());
                                    break 'drain;
                                }
                            }
                            // #4047: in a drain only forgets append to the WAL
                            // (PR 4345 run: 839 MiB against a 512 MiB bound
                            // that only writes checked), so they hold the
                            // limit too. The size is read on the checkpointing
                            // connection, so this serialises with the writer
                            // side's reset.
                            let checkpointer = shared_checkpointer
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            if wal_reset_due(
                                wal_file_bytes(&checkpointer),
                                wal_limit.load(Ordering::Relaxed),
                            ) {
                                activity.fetch_add(1, Ordering::Relaxed);
                                let reset =
                                    Self::reset_wal(&checkpointer, &conn, reader.as_deref());
                                if let Err(err) = reset {
                                    drop(checkpointer);
                                    Self::fail_worker(&faults, &rx, &err, Vec::new());
                                    break 'drain;
                                }
                            }
                        }
                        ForgetMsg::Flush(ack) => {
                            let _ = ack.send(());
                        }
                        ForgetMsg::Checkpoint => {
                            // One checkpointing connection (#4047): the
                            // writer-side WAL bound resets on it too, so the two
                            // never contend for SQLite's checkpoint lock.
                            // Lock order: checkpointer, conn, reader.
                            let checkpointer = shared_checkpointer
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            // PASSIVE never waits on the actor's writes or a
                            // capture's reads; frames it cannot copy yet are
                            // copied by the next one. A failure takes the same
                            // fault-latch path as the TRUNCATE backstop. It runs on
                            // the worker's own connection, never under `conn`, so
                            // foreground spills and rehydrations do not wait on
                            // its page copy and fsync.
                            //
                            // A write that began before PASSIVE finished and
                            // committed after it leaves an uncheckpointed tail,
                            // and SQLite only restarts the WAL when it is fully
                            // backfilled. Overlaps on every pass would grow the
                            // WAL without bound, so copy that tail with the
                            // in-process writers excluded: holding `conn` makes
                            // the backfill complete and lets the next write
                            // restart the WAL. A bulk gap (a reader still
                            // pinning it) is deferred to the next checkpoint
                            // instead of being copied under `conn`.
                            //
                            // The gap is measured before `conn` is taken, so a
                            // large write can commit in between. `data_version`
                            // is sampled before the last unlocked pass and again
                            // under the lock: if any other connection committed,
                            // the measured gap is stale, so the lock is released
                            // and the unlocked passes rerun (bounded), keeping
                            // bulk copies off `conn`.
                            let result = (|| -> rusqlite::Result<()> {
                                let mut attempt = 0;
                                loop {
                                    let version = Self::data_version(&checkpointer)?;
                                    let (frames, done) = Self::unlocked_passive(&checkpointer)?;
                                    let measured = wal_index_header(&checkpointer);
                                    #[cfg(test)]
                                    if let Some(tx) = injection
                                        .after_passive
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .as_ref()
                                    {
                                        let _ = tx.send(());
                                    }
                                    if !locked_catch_up_allowed(frames, done) {
                                        return Ok(());
                                    }
                                    let guard = conn.lock().unwrap_or_else(|e| e.into_inner());
                                    if Self::data_version(&checkpointer)? != version
                                        && !short_tail_since(
                                            measured,
                                            wal_index_header(&checkpointer),
                                            done,
                                        )
                                    {
                                        drop(guard);
                                        attempt += 1;
                                        if attempt >= LOCKED_CATCH_UP_ATTEMPTS {
                                            return Ok(());
                                        }
                                        continue;
                                    }
                                    let (after_frames, _) =
                                        Self::passive_checkpoint(&checkpointer)?;
                                    drop(guard);
                                    #[cfg(test)]
                                    injection.max_locked_gap.fetch_max(
                                        after_frames.saturating_sub(done),
                                        Ordering::Relaxed,
                                    );
                                    #[cfg(not(test))]
                                    let _ = after_frames;
                                    return Ok(());
                                }
                            })();
                            if let Err(err) = result {
                                Self::fail_worker(&faults, &rx, &err, Vec::new());
                                break 'drain;
                            }
                            // #4047: PASSIVE only lets SQLite restart the WAL
                            // on a write that finds no reader holding a read
                            // mark. Readers that are almost always mid-read
                            // (captures, rehydrations in a drain) starve that
                            // restart, and the WAL grew to 11.2 GiB with every
                            // frame backfilled. Bound it on its measured size:
                            // past the WAL limit, reset it (see `reset_wal`).
                            if wal_reset_due(
                                wal_file_bytes(&checkpointer),
                                wal_limit.load(Ordering::Relaxed),
                            ) {
                                activity.fetch_add(1, Ordering::Relaxed);
                                let reset =
                                    Self::reset_wal(&checkpointer, &conn, reader.as_deref());
                                if let Err(err) = reset {
                                    Self::fail_worker(&faults, &rx, &err, Vec::new());
                                    break 'drain;
                                }
                            }
                        }
                    }
                }
            })
            .expect("spawn varspill-forget thread");
        ForgetWorker {
            tx: Some(tx),
            handle: Some(handle),
        }
    }

    /// `PASSIVE` passes on `checkpointer` without `conn`, rerun while a pass
    /// makes progress (a snapshot reader on another connection can cap a pass
    /// and finish moments later), up to [`UNLOCKED_PASSIVE_PASSES`].
    /// Resets the WAL with a `TRUNCATE` checkpoint on the single
    /// checkpointing connection, with the in-process writers (`conn`) and the
    /// capture reader excluded (#4047): every in-process read is one statement
    /// under one of those mutexes, so none holds a read mark and the reset
    /// cannot be starved. The busy handler only covers other processes.
    /// Returns SQLite's busy flag. The caller holds `checkpointer`'s mutex;
    /// lock order is checkpointer, conn, reader.
    fn reset_wal(
        checkpointer: &Connection,
        conn: &Mutex<Connection>,
        reader: Option<&Mutex<Connection>>,
    ) -> rusqlite::Result<i64> {
        let guard = conn.lock().unwrap_or_else(|e| e.into_inner());
        let reader_guard = reader.map(|r| r.lock().unwrap_or_else(|e| e.into_inner()));
        let busy = checkpointer.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            r.get::<_, i64>(0)
        });
        drop(reader_guard);
        drop(guard);
        busy
    }

    fn unlocked_passive(checkpointer: &Connection) -> rusqlite::Result<(i64, i64)> {
        let (mut frames, mut done) = Self::passive_checkpoint(checkpointer)?;
        let mut passes = 1;
        while passes < UNLOCKED_PASSIVE_PASSES && done < frames {
            let (f, d) = Self::passive_checkpoint(checkpointer)?;
            passes += 1;
            let progressed = d > done;
            frames = f;
            done = d;
            if !progressed {
                break;
            }
        }
        Ok((frames, done))
    }

    /// `PRAGMA data_version` on `checkpointer`: changes whenever another
    /// connection commits (#3188).
    fn data_version(checkpointer: &Connection) -> rusqlite::Result<i64> {
        checkpointer.query_row("PRAGMA data_version", [], |r| r.get(0))
    }

    /// One `PASSIVE` checkpoint on `checkpointer`, returning the WAL's frame
    /// count and how many of them are checkpointed (#3188).
    fn passive_checkpoint(checkpointer: &Connection) -> rusqlite::Result<(i64, i64)> {
        checkpointer.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
            Ok((r.get(1)?, r.get(2)?))
        })
    }

    /// The worker's fatal-failure path (#1366): record the fault (which **closes
    /// producer admission** under the `admission` mutex — see
    /// [`ForgetFaults::record`]) *before* draining, so a `forget_async*` racing
    /// this shutdown either completed its enqueue before the close (and is
    /// retained by the drain below) or observes the closed flag and takes the
    /// synchronous fallback — no batch is ever accepted into the queue after the
    /// drain has passed it, and none is left stranded. Then drain every
    /// still-queued batch into the latch's retained set (acking any flush barrier
    /// so a concurrent `flush_forgets` never hangs) and return so the thread
    /// exits.
    ///
    /// Exiting drops `rx`, disconnecting the channel — which makes
    /// `flush_forgets` report `false`. Because `record` runs before the drain, an
    /// observer that sees the latched error knows admission is already closed and
    /// the queue already drained.
    fn fail_worker(
        faults: &ForgetFaults,
        rx: &std::sync::mpsc::Receiver<ForgetMsg>,
        err: &rusqlite::Error,
        failed: Vec<Key>,
    ) {
        // Close producer admission FIRST (under the admission mutex): after this,
        // `forget_async*` stops enqueueing and falls back to synchronous deletes,
        // so the drain below observes a quiescing queue.
        faults.record(err, failed);
        let mut retained = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            match msg {
                ForgetMsg::Keys(keys) => retained.extend(keys),
                ForgetMsg::Flush(ack) => {
                    let _ = ack.send(());
                }
                ForgetMsg::Checkpoint => {}
            }
        }
        faults.retain(retained);
    }

    /// Deletes the spill and cold rows for `keys`, chunked into short transactions
    /// so a large batch never holds the connection lock for long (blocking the
    /// engine actor's own spill/rehydrate access). Bumps `activity` once per chunk
    /// so the reclaim worker sees the store as busy for the entire (potentially
    /// long) sweep, not just at its start.
    ///
    /// Returns the typed [`rusqlite::Error`] on any SQLite failure (#1366): a
    /// panicking `expect` here would, under the server's unwind profile, silently
    /// kill only the calling (worker) thread and drop the deletes this path exists
    /// to apply. Each chunk is one atomic transaction, so an `Err` leaves that
    /// chunk (and all later chunks) unapplied and every earlier chunk durably
    /// deleted — the caller decides how to surface and retain the unapplied keys
    /// (the forget worker latches them; the synchronous [`forget`](Self::forget)
    /// path returns the error to its caller).
    fn delete_keys(
        conn: &Mutex<Connection>,
        activity: &AtomicU64,
        keys: &[Key],
    ) -> rusqlite::Result<()> {
        for chunk in keys.chunks(FORGET_CHUNK) {
            activity.fetch_add(1, Ordering::Relaxed);
            // A poisoned lock means another thread panicked mid-mutation; the
            // connection itself is still usable (every op is atomic under the
            // lock), so recover the guard rather than abort the forget path.
            let mut guard = conn.lock().unwrap_or_else(|e| e.into_inner());
            // Propagate any SQLite failure to the caller (see the fn-level docs):
            // silently swallowing a transaction/prepare/execute/commit error would
            // drop deletes mid-batch and reintroduce the orphan cold rows (and
            // unbounded file growth) this path exists to prevent.
            let tx = guard.transaction()?;
            {
                let mut del_spill = tx.prepare_cached("DELETE FROM spill WHERE key = ?1")?;
                let mut del_cold = tx.prepare_cached("DELETE FROM cold WHERE key = ?1")?;
                for &key in chunk {
                    del_spill.execute(params![key as i64])?;
                    del_cold.execute(params![key as i64])?;
                }
            }
            tx.commit()?;
        }
        Ok(())
    }

    /// Single-table variant of [`delete_keys`](Self::delete_keys) for the GC's
    /// per-table passes. The two GC passes protect different sets — `spill`
    /// rows are also kept for `spill_referenced` keys, `cold` rows are not — so
    /// a pass must NOT touch the other table: a key that is spill-referenced
    /// but not live keeps its spill row (the only surviving copy of a legacy
    /// spilled instance's variables) while its orphaned cold row is reaped, and
    /// a live-but-unreferenced key keeps its cold row while its stale spill row
    /// is reaped. Deleting both tables on either pass would take a protected
    /// row with the orphan (the #1479 review finding).
    ///
    /// `partition` bounds the delete to keys that partition MINTED
    /// (`key >> 51 == partition`): each partition's fenced sweep reaps only its
    /// own key range, so a cross-partition row is never deleted by a sweep
    /// whose fence does not cover it — it is reaped when its OWN partition
    /// sweeps under its own single-writer fence.
    fn delete_keys_in_table(
        conn: &Mutex<Connection>,
        activity: &AtomicU64,
        table: GcTable,
        keys: &[Key],
        partition: u64,
    ) -> rusqlite::Result<u64> {
        let sql = match table {
            GcTable::Spill => "DELETE FROM spill WHERE key = ?1",
            GcTable::Cold => "DELETE FROM cold WHERE key = ?1",
        };
        let mut deleted = 0u64;
        for chunk in keys.chunks(FORGET_CHUNK) {
            activity.fetch_add(1, Ordering::Relaxed);
            let mut guard = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = guard.transaction()?;
            {
                let mut del = tx.prepare_cached(sql)?;
                for &key in chunk {
                    if nanobpmn_engine_core::partition_of(key) == partition {
                        deleted += del.execute(params![key as i64])? as u64;
                    }
                }
            }
            tx.commit()?;
        }
        Ok(deleted)
    }

    /// Pins this store's rows for a snapshot capture (#1880): until the
    /// returned [`RowPin`] drops, deletes are deferred, so every row the
    /// capture references stays readable. See [`RowPin`].
    ///
    /// `scope` is every key the capture references (cold routing keys and
    /// variable-spilled instance keys): only those rows get a pre-image when
    /// overwritten, which bounds the pin's memory (see [`CapturedView`]). A
    /// read through the pin of a key outside `scope` sees the live row.
    pub fn pin_rows(self: &Arc<Self>, scope: impl IntoIterator<Item = Key>) -> RowPin {
        let view = Arc::new(Mutex::new(CapturedView {
            scope: scope.into_iter().collect(),
            rows: CapturedRows::new(),
        }));
        let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
        let generation = pins.take_pin();
        let id = pins.register(Arc::clone(&view));
        drop(pins);
        RowPin {
            store: Arc::clone(self),
            generation,
            id,
            view,
        }
    }

    /// The pin in `pins` taken on this store, if any: reads through it see the
    /// rows as of its capture (#1885).
    fn pin_in<'a>(&self, pins: &'a [RowPin]) -> Option<&'a RowPin> {
        pins.iter().find(|pin| pin.pins(self))
    }

    /// [`try_get`](Self::try_get) through this store's pin in `pins` (the
    /// row as of that capture, #1885), or the live row when none is held.
    pub fn try_get_as_of(
        &self,
        key: Key,
        pins: &[RowPin],
    ) -> rusqlite::Result<Option<BTreeMap<String, Value>>> {
        match self.pin_in(pins) {
            Some(pin) => pin.try_get(key),
            None => self.try_get(key),
        }
    }

    /// [`try_get_cold`](Self::try_get_cold) as of this store's pin in `pins`.
    pub fn try_get_cold_as_of(
        &self,
        key: Key,
        pins: &[RowPin],
    ) -> rusqlite::Result<Option<InstanceSnapshot>> {
        match self.pin_in(pins) {
            Some(pin) => pin.try_get_cold(key),
            None => self.try_get_cold(key),
        }
    }

    /// [`try_has_legacy_payload`](Self::try_has_legacy_payload) as of this
    /// store's pin in `pins`.
    pub fn try_has_legacy_payload_as_of(
        &self,
        key: Key,
        pins: &[RowPin],
    ) -> rusqlite::Result<bool> {
        match self.pin_in(pins) {
            Some(pin) => pin.try_has_legacy_payload(key),
            None => self.try_has_legacy_payload(key),
        }
    }

    /// Applies the deferred deletes no live [`RowPin`] still protects (#1880:
    /// those deferred after the oldest live pin was taken), in
    /// [`FORGET_CHUNK`]-sized batches. Each batch is taken **and** deleted
    /// under the pins lock (lock order: `pins` then `conn`), so a concurrent
    /// `put`/`put_cold` — which holds the same lock across its INSERT and
    /// undefer — either undefers its key before the batch is taken or writes
    /// after the batch's delete ran: the drain never deletes a fresh row. The
    /// lock is released between batches, so a large backlog never blocks
    /// spills, retirements or pins for longer than one chunk. A pin taken
    /// mid-drain is newer than every deferral already queued, so it never
    /// holds those back.
    fn drain_deferred(&self) {
        loop {
            let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
            let Some(batch) = pins.take_batch(FORGET_CHUNK) else {
                return;
            };
            // A failure is latched (with its keys) in `forget_faults`, exactly
            // as for an undeferred delete.
            let drained = (batch.both.len() + batch.spill.len() + batch.cold.len()) as u64;
            let _ = self.forget_now(&batch.both);
            self.delete_single_table(GcTable::Spill, batch.spill);
            self.delete_single_table(GcTable::Cold, batch.cold);
            drop(pins);
            self.account_drained(drained);
        }
    }

    /// Counts `n` drained keys toward the WAL checkpoint budget and, once it
    /// reaches `ckpt_keys`, runs `wal_checkpoint(TRUNCATE)` (#1880 review):
    /// with `wal_autocheckpoint=0`, deferred drains would otherwise bypass the
    /// forget worker's backstop and grow the WAL without bound. Runs outside
    /// the pins lock, so it never blocks spills or pins; a failure is latched
    /// in `forget_faults`, like the worker's checkpoint failure.
    fn account_drained(&self, n: u64) {
        let prev = self.drained_since_ckpt.fetch_add(n, Ordering::Relaxed);
        if prev.saturating_add(n) < self.ckpt_keys {
            return;
        }
        self.drained_since_ckpt.store(0, Ordering::Relaxed);
        self.activity.fetch_add(1, Ordering::Relaxed);
        let guard = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(err) = checkpoint_truncate_fail_fast(&guard) {
            drop(guard);
            self.faults.record(&err, Vec::new());
        }
    }

    /// Records `keys` for a deferred delete when a [`RowPin`] is alive.
    /// Returns whether it did (the caller then skips the immediate delete).
    fn defer_if_pinned(&self, keys: &[Key]) -> bool {
        let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
        if !pins.any_live() {
            return false;
        }
        pins.defer(GcTable::Spill, keys.iter().copied());
        pins.defer(GcTable::Cold, keys.iter().copied());
        true
    }

    /// Deletes `keys` from one table only (a pin release whose other table
    /// was rewritten meanwhile). A failure is latched in `forget_faults`.
    fn delete_single_table(&self, table: GcTable, keys: Vec<Key>) {
        let mut by_partition: BTreeMap<u64, Vec<Key>> = BTreeMap::new();
        for key in keys {
            by_partition
                .entry(nanobpmn_engine_core::partition_of(key))
                .or_default()
                .push(key);
        }
        for (partition, keys) in by_partition {
            if let Err(err) =
                Self::delete_keys_in_table(&self.conn, &self.activity, table, &keys, partition)
            {
                self.faults.record(&err, keys);
            }
        }
    }

    /// Persists `vars` under `key`, replacing any prior payload.
    pub fn put(&self, key: Key, vars: &BTreeMap<String, Value>) -> rusqlite::Result<()> {
        let json = serde_json::to_string(vars)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let written = json.len() as u64;
        // Hold the pins lock across the INSERT and the undefer (lock order:
        // `pins` then `conn`) so a concurrent pin release cannot take this
        // key's deferred delete and run it against the fresh row (#1880).
        let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // Copy-on-write for live snapshot captures (#1885).
        pins.preserve_before_overwrite(&conn, GcTable::Spill, key)?;
        conn.execute(
            "INSERT OR REPLACE INTO spill (key, vars) VALUES (?1, ?2)",
            params![key as i64, json],
        )?;
        drop(conn);
        pins.undefer(GcTable::Spill, key);
        drop(pins);
        self.note_activity();
        self.account_written(written);
        Ok(())
    }

    /// Charges a write of `bytes` payload (as the WAL pages it appends, see
    /// [`wal_bytes_charged`]) toward the write-driven checkpoint
    /// budget and, once it is reached, asks the forget worker for a `PASSIVE`
    /// checkpoint (#3188). Never blocks: if the worker's queue is full the
    /// budget stays spent and the next write asks again.
    fn account_written(&self, bytes: u64) {
        let Some(tx) = self.forget.as_ref().and_then(|w| w.tx.as_ref()) else {
            return;
        };
        let bytes = wal_bytes_charged(bytes);
        let prev = self.written_since_ckpt.fetch_add(bytes, Ordering::Relaxed);
        if prev.saturating_add(bytes) < self.ckpt_write_bytes {
            return;
        }
        self.enforce_wal_limit();
        let msg = ForgetMsg::Checkpoint;
        if tx.try_send(msg).is_ok() {
            self.written_since_ckpt.store(0, Ordering::Relaxed);
        }
    }

    /// The writer-side WAL bound (#4047). The forget worker resets the WAL
    /// past the limit, but only as fast as its checkpoint cycle runs: on a
    /// slow disk, fast small writes outran it (CI: 14 MB against a 1 MiB
    /// limit). So a writer that crosses a checkpoint budget with the WAL past
    /// the limit resets it itself, on the same checkpointing connection.
    /// Writers wait only while the worker is behind, which is the
    /// backpressure that makes the bound hold. The size is read before any
    /// lock is taken, so writes under the limit never wait.
    fn enforce_wal_limit(&self) {
        let Some(checkpointer) = &self.checkpointer else {
            return;
        };
        let limit = self.wal_limit.load(Ordering::Relaxed);
        if !wal_reset_due(self.wal_bytes(), limit) {
            return;
        }
        let checkpointer = checkpointer.lock().unwrap_or_else(|e| e.into_inner());
        // The worker may have reset it while this writer waited.
        if !wal_reset_due(wal_file_bytes(&checkpointer), limit) {
            return;
        }
        match Self::reset_wal(&checkpointer, &self.conn, self.reader.as_deref()) {
            Ok(0) => {}
            Ok(_) => {
                // Another process holds a read mark; the next crossing retries.
                #[cfg(test)]
                self.wal_reset_busy.fetch_add(1, Ordering::Relaxed);
                tracing::warn!("var-spill WAL reset was busy");
            }
            // The worker's reset and the next crossing retry; the store stays
            // usable, so log rather than fail the write that already landed.
            Err(err) => tracing::warn!(error = %err, "var-spill WAL reset failed"),
        }
    }

    /// The size of the `-wal` file, read without a lock; 0 when it has none.
    fn wal_bytes(&self) -> u64 {
        self.wal_path
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map_or(0, |m| m.len())
    }

    /// The live row of `table` for `key`, read for a snapshot capture (#3807):
    /// on the read-only connection when file-backed, so it never waits on
    /// `conn`, which the engine actor holds to spill and rehydrate.
    fn read_live(&self, table: GcTable, key: Key) -> rusqlite::Result<Option<String>> {
        self.note_activity();
        match &self.reader {
            Some(reader) => {
                let reader = reader.lock().unwrap_or_else(|e| e.into_inner());
                Self::try_select(&reader, table.select_row_sql(), key)
            }
            None => {
                let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                Self::try_select(&conn, table.select_row_sql(), key)
            }
        }
    }

    /// Returns the payload for `key` **without removing it** (used to fold
    /// spilled payloads into a self-contained snapshot, #1331, and to rehydrate
    /// an activated job's variables before the row is forgotten, #1388). Keeps
    /// the two failure modes apart (#1383): `Ok(None)` is a **definitive absence** (the store read fine
    /// and holds no row for `key`; retrying can never succeed), while `Err` is a
    /// **transient/unreadable** failure (SQLite/IO error or an undecodable row),
    /// where a fail-closed caller must retry rather than proceed.
    pub fn try_get(&self, key: Key) -> rusqlite::Result<Option<BTreeMap<String, Value>>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let json = Self::try_select(&conn, GcTable::Spill.select_row_sql(), key)?;
        drop(conn);
        // A read is foreground load too (#2842): see `note_activity`.
        self.note_activity();
        json.map(|j| decode(&j)).transpose()
    }

    /// The single-column text row for `key` under `sql`: `Ok(None)` when the row
    /// is absent, `Err` when the query itself fails. There is deliberately no
    /// infallible variant (#1388): folding an `Err` into "absent" is how an
    /// unreadable row used to be destroyed or an instance silently dropped.
    fn try_select(conn: &Connection, sql: &str, key: Key) -> rusqlite::Result<Option<String>> {
        conn.query_row(sql, params![key as i64], |r| r.get(0))
            .optional()
    }

    /// Persists a whole-instance cold [`InstanceSnapshot`] under `key`, replacing
    /// any prior snapshot. Shares the connection (and thus the WAL) with the
    /// variable spill above, so the two tiers live in one file and one durability
    /// story — the reason cold spill reuses this store rather than a second DB.
    pub fn put_cold(&self, key: Key, snapshot: &InstanceSnapshot) -> rusqlite::Result<()> {
        let json = serde_json::to_string(snapshot)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let written = json.len() as u64;
        // Hold the pins lock across the INSERT and the undefer (lock order:
        // `pins` then `conn`) so a concurrent pin release cannot take this
        // key's deferred delete and run it against the fresh row (#1880).
        let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        // Copy-on-write for live snapshot captures (#1885).
        pins.preserve_before_overwrite(&conn, GcTable::Cold, key)?;
        conn.execute(
            "INSERT OR REPLACE INTO cold (key, snapshot) VALUES (?1, ?2)",
            params![key as i64, json],
        )?;
        drop(conn);
        pins.undefer(GcTable::Cold, key);
        drop(pins);
        self.note_activity();
        self.account_written(written);
        Ok(())
    }

    /// Returns the cold snapshot for `key` **without removing it**: `Ok(None)`
    /// for a definitive absence, `Err` for an unreadable store/row (see
    /// [`try_get`](Self::try_get), #1383). Rehydration reads with this, restores
    /// the instance into the engine, and only then [`forget`](Self::forget)s the
    /// row (#1388) — the row is never deleted before its contents are safe.
    pub fn try_get_cold(&self, key: Key) -> rusqlite::Result<Option<InstanceSnapshot>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let json = Self::try_select(&conn, GcTable::Cold.select_row_sql(), key)?;
        drop(conn);
        // A read is foreground load too (#2842): see `note_activity`.
        self.note_activity();
        json.map(|j| decode(&j)).transpose()
    }

    /// Whether this LEGACY tier still holds a payload for `key` in EITHER its
    /// variable-spill row or its whole-instance cold row (which carries the
    /// variables inline). The single canonical "does a legacy payload survive?"
    /// check (#1574 review): a lean var-store miss is a definitive loss only
    /// when this is `Ok(false)`. `Err` = unreadable (fail closed).
    pub fn try_has_legacy_payload(&self, key: Key) -> rusqlite::Result<bool> {
        Ok(self.try_get(key)?.is_some() || self.try_get_cold(key)?.is_some())
    }

    /// Test hook: overwrites the cold row for `key` with undecodable bytes so
    /// the next read of it is *unreadable* (not absent). Returns whether a row
    /// was rewritten. Lets cross-crate tests inject the #1405 failure mode.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn corrupt_cold_row(&self, key: Key) -> bool {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE cold SET snapshot = 'not-json{' WHERE key = ?1",
            params![key as i64],
        )
        .map(|n| n == 1)
        .unwrap_or(false)
    }

    /// Drops any spilled variable and cold-snapshot rows for `keys`, in one
    /// transaction. Called when instances reach a terminal state and are evicted
    /// from hot state: their spilled payloads are now dead and would otherwise
    /// accumulate as orphan rows (the store is destructive only on *rehydration*,
    /// and a terminal instance is never rehydrated). Absent keys are no-ops, so
    /// this is safe to call for every evicted instance whether or not it spilled.
    ///
    /// The freed pages land on the freelist; returning them to the OS is left to the
    /// background reclaim thread, which drains only while the store is quiescent — so
    /// this eviction path stays free of the fsync-heavy vacuum/checkpoint that would
    /// otherwise contend with the engine's raft-log fsync under load.
    ///
    /// On a SQLite failure the error is latched into [`Self::forget_faults`] (so the
    /// loss is observable and never silent), the unapplied `keys` are retained in
    /// the same latch (so the pending-delete record survives the failure and no
    /// orphan rows are silently dropped), **and** the typed error is returned to
    /// the caller (#1366) — never panicked: this path runs on the replica actor
    /// thread, where under the server's unwind profile a panic would take the
    /// whole actor down.
    pub fn forget(&self, keys: &[Key]) -> rusqlite::Result<()> {
        if keys.is_empty() || self.defer_if_pinned(keys) {
            return Ok(());
        }
        self.forget_now(keys)
    }

    /// The immediate (never-deferred) delete behind [`forget`](Self::forget);
    /// also run by a [`RowPin`] release while it holds the pins lock.
    fn forget_now(&self, keys: &[Key]) -> rusqlite::Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        // delete_keys bumps activity per chunk, so no separate note_activity is needed.
        Self::delete_keys(&self.conn, &self.activity, keys).inspect_err(|err| {
            // Retain the unapplied keys alongside the fault: the caller owns the
            // batch but (on the fire-and-forget retirement/eviction paths) drops
            // it on error, so recording only the error text would lose the
            // pending-delete record and leave orphan rows (#1366).
            self.faults.record(err, keys.to_vec());
        })
    }

    /// Post-recovery garbage collection of orphaned off-heap rows ([#1338],
    /// reworked after the reverted #1467).
    ///
    /// Deletes every `spill` row whose key is absent from BOTH `live` (the
    /// recovered engine's live instance keys for the sweeping partition) and
    /// `spill_referenced` (live instances whose `variables_spilled` flag is
    /// still set — a legacy snapshot can leave such a flag pointing at its
    /// spill row, so the row is the only surviving copy of that instance's
    /// variables and must be preserved), and every `cold` row whose key is
    /// absent from `live` (a cold row is only reachable through the routing
    /// index of a live instance). Returns the number of orphaned rows deleted.
    ///
    /// **Conservative live-key retention.** Every key in `live` is preserved
    /// from BOTH tables regardless of flags: a live instance's spill row is
    /// kept even if its `variables_spilled` flag has since cleared (the row is
    /// then inert — a fresh spill rewrites it with `INSERT OR REPLACE` — and it
    /// is dropped by the terminal eviction `forget`). Callers must not rely on
    /// this sweep to reclaim live-but-no-longer-spilled rows; it exists to reap
    /// rows NO live state references.
    ///
    /// **Durability/ordering contract.** The recovered engine state (snapshot +
    /// replayed journal) of the sweeping partition is authoritative for
    /// liveness, and the caller runs this through the partition's engine actor
    /// ([`crate::journal::Journal::gc_offheap_orphans_locked`]) so the
    /// single-writer thread is held from the live-set capture to the last
    /// delete: no create/complete can mint or spill a key mid-sweep. The delete
    /// is bounded to keys the sweeping partition MINTED (`partition`), so a
    /// cross-partition row is never reaped by a sweep whose fence does not
    /// cover it — it is reaped when its own partition sweeps under its own
    /// fence. A row for an instance the recovered engine has driven to a
    /// terminal state is dead — its eviction `forget` was lost to the crash —
    /// and is reaped here.
    ///
    /// **Streamed, range-bounded enumeration.** Both tables are scanned by
    /// keyset pagination in [`FORGET_CHUNK`]-key pages (`WHERE key > ?1 AND key
    /// <= ?2 ORDER BY key LIMIT …`), each page is filtered and its orphans
    /// deleted BEFORE the next page is fetched, so memory stays bounded by one
    /// page plus one delete batch — never the whole on-disk backlog (#1467
    /// finding: whole-table materialisation could exhaust startup memory on
    /// constrained deployments). The scan is restricted to the sweeping
    /// partition's own key band: keys embed a 13-bit partition prefix, so
    /// partition `p` mints exactly `[p << 51, (p+1) << 51)`, a contiguous
    /// SIGNED range when persisted as `key as i64` (negative for partitions ≥
    /// 4096 — the band bounds handle the sign flip, where a scan starting at
    /// `-1` would have skipped every high partition's rows permanently, #1479
    /// review finding). Bounding the enumeration keeps a P-partition sweep at
    /// O(own rows) instead of O(P × store) enumeration under each partition's
    /// engine-actor fence (#1479 review finding). Rows are inserted by
    /// monotonically increasing keys, so a row written concurrently behind the
    /// cursor belongs to a live instance (kept by construction); a row written
    /// ahead of the cursor is seen by a later page and filtered against the
    /// same sets.
    ///
    /// A SQLite failure — enumerating OR deleting — propagates as the typed
    /// [`rusqlite::Error`] and is latched into [`Self::forget_faults`] (never
    /// silent, matching [`forget`](Self::forget); an enumeration failure
    /// retains no keys because no delete was attempted). Already-committed
    /// pages stay deleted and the caller retries the remainder on the next
    /// boot.
    ///
    /// `partition` must be the id of the partition whose recovered engine
    /// produced `live`/`spill_referenced`: the delete is bounded to keys that
    /// partition minted, so a fenced sweep only ever reaps rows its own
    /// single-writer fence covers (see
    /// [`gc_orphans_in_table`](Self::gc_orphans_in_table)).
    pub fn gc_orphans(
        &self,
        live: &std::collections::BTreeSet<Key>,
        spill_referenced: &std::collections::BTreeSet<Key>,
        partition: u64,
    ) -> rusqlite::Result<u64> {
        // Each pass deletes from its OWN table only. The two passes protect
        // DIFFERENT sets — `spill` rows are also kept for `spill_referenced`
        // keys, `cold` rows are not — so a shared both-tables delete is wrong
        // in BOTH directions: the cold pass would take a spill-referenced
        // key's payload along with its orphaned cold row (the #1479 review
        // finding), and the spill pass would reap a live-but-unreferenced
        // key's cold row early (a live instance's cold row is protected, not
        // orphaned). `collected` therefore counts orphaned ROWS (a key with an
        // orphan row in each table is reaped twice — once per pass).
        let no_references = std::collections::BTreeSet::new();
        let mut collected = self.gc_orphans_in_table(
            GcTable::Spill,
            live,
            spill_referenced,
            GcTable::Spill,
            partition,
        )?;
        collected += self.gc_orphans_in_table(
            GcTable::Cold,
            live,
            &no_references,
            GcTable::Cold,
            partition,
        )?;
        Ok(collected)
    }

    /// One table's paged sweep for [`gc_orphans`](Self::gc_orphans): enumerate
    /// `table`'s keys in ascending keyset pages, filter each page against
    /// `live`/`referenced`, and delete that page's orphans before fetching the
    /// next page. The read cursor never overlaps its own delete transaction
    /// (each page's query completes — and its statement drops — before the
    /// delete runs), and the connection lock is released between pages so a
    /// large backlog never holds it across live traffic.
    ///
    /// `deletes` selects the table the delete runs against. Each GC pass
    /// deletes from its own table only: the two passes protect different sets
    /// (`spill` rows are also kept for `spill_referenced` keys; `cold` rows are
    /// not), so a both-tables delete would either take a spill-referenced
    /// key's payload with its orphaned cold row (the #1479 review finding) or
    /// reap a live-but-unreferenced key's cold row early.
    ///
    /// **The enumeration itself is bounded to `partition`'s key range** — keys
    /// embed a 13-bit partition prefix, so partition `p` mints exactly
    /// `[p << 51, (p+1) << 51)`, a contiguous SIGNED range when persisted as
    /// `key as i64` (negative for partitions ≥ 4096). Restricting the scan to
    /// that range keeps a P-partition sweep at O(own rows) instead of O(P ×
    /// store) enumeration work — all of it previously done while the sweeping
    /// partition's engine actor was held (#1479 review finding) — and makes the
    /// delete's partition filter a belt-and-suspenders guard rather than the
    /// only thing standing between a sweep and a cross-partition row.
    fn gc_orphans_in_table(
        &self,
        table: GcTable,
        live: &std::collections::BTreeSet<Key>,
        referenced: &std::collections::BTreeSet<Key>,
        deletes: GcTable,
        partition: u64,
    ) -> rusqlite::Result<u64> {
        let sql = match table {
            GcTable::Spill => {
                "SELECT key FROM spill WHERE key > ?1 AND key <= ?2 ORDER BY key LIMIT ?3"
            }
            GcTable::Cold => {
                "SELECT key FROM cold WHERE key > ?1 AND key <= ?2 ORDER BY key LIMIT ?3"
            }
        };
        let mut collected = 0u64;
        // The partition's key band as SIGNED bounds (keys are persisted as
        // `key as i64`). The band starts at `partition << 51` itself — a
        // never-minted key (local counters start at 1) — so the `>` cursor
        // comparison includes the partition's whole range from its first real
        // key. Partitions ≥ 4096 have bands above `i64::MAX`: both bounds are
        // then negative in SQLite's signed ordering and the comparison still
        // holds (#1479 review finding — starting the scan at `-1` had skipped
        // them entirely).
        let band_start: i64 = (partition << nanobpmn_engine_core::LOCAL_BITS) as i64;
        let band_end: i64 = band_start.saturating_add(nanobpmn_engine_core::LOCAL_MASK as i64);
        let mut cursor: i64 = band_start;
        loop {
            // One bounded page. The statement (and its read cursor) is dropped
            // before the delete below, so the two never overlap on the
            // connection. An enumeration failure is latched into
            // `forget_faults` exactly like a delete failure (never silent; no
            // keys are retained because no delete was attempted).
            let page: Vec<Key> = {
                let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
                (|| {
                    let mut stmt = conn.prepare_cached(sql)?;
                    let rows = stmt
                        .query_map(params![cursor, band_end, FORGET_CHUNK as i64], |r| {
                            r.get::<_, i64>(0)
                        })?;
                    let mut page = Vec::with_capacity(FORGET_CHUNK);
                    for key in rows {
                        page.push(key? as Key);
                    }
                    Ok(page)
                })()
                .inspect_err(|err| self.faults.record(err, Vec::new()))?
            };
            if page.is_empty() {
                return Ok(collected);
            }
            cursor = page[page.len() - 1] as i64;
            let orphans: Vec<Key> = page
                .into_iter()
                .filter(|k| !live.contains(k) && !referenced.contains(k))
                .collect();
            if !orphans.is_empty() {
                // Serialized with snapshot pins (#1880): while a capture holds
                // a pin, an orphan's delete is deferred to the pin's release,
                // so the GC never reaps a row an in-flight snapshot still
                // reads (e.g. a captured instance that terminated after the
                // capture). The pins lock is held across the delete so a pin
                // cannot be taken between the check and the delete.
                let mut pins = self.pins.lock().unwrap_or_else(|e| e.into_inner());
                if pins.any_live() {
                    collected += orphans.len() as u64;
                    pins.defer(deletes, orphans);
                    continue;
                }
                // Table- and partition-scoped delete: this pass reaps only its
                // own table's orphan rows that THIS partition minted (see the
                // fn-level docs for why both-tables / cross-partition deletion
                // is wrong). The band-restricted enumeration already yields
                // only this partition's keys; the delete's filter is the
                // defence-in-depth half of the same bound.
                let deleted = Self::delete_keys_in_table(
                    &self.conn,
                    &self.activity,
                    deletes,
                    &orphans,
                    partition,
                )
                .inspect_err(|err| {
                    self.faults.record(err, orphans.clone());
                })?;
                drop(pins);
                collected += deleted;
            }
        }
    }

    /// Like [`forget`](Self::forget), but hands the deletes to the background
    /// [`ForgetWorker`] instead of running them on the caller's thread. Used by the
    /// follower retirement paths ([`crate::journal::Journal::retire_below`] /
    /// `retire_instances`), which run on the single-writer replica actor and would
    /// otherwise stall live raft replication with a large synchronous DELETE
    /// transaction every retirement tick. Falls back to a synchronous
    /// [`forget`](Self::forget) for in-memory stores (no worker) so tests observe
    /// the delete immediately; keys are unique and never reused, so a queued forget
    /// can never clobber a later re-spill of the same key.
    pub fn forget_async(&self, keys: &[Key]) {
        if keys.is_empty() {
            return;
        }
        self.forget_async_owned(keys.to_vec());
    }

    /// Owned variant of [`forget_async`](Self::forget_async) that moves the batch
    /// into the worker queue without cloning. Callers that already own a `Vec<Key>`
    /// (notably [`crate::journal::Journal::retire_below`]'s reaped set, up to 100k
    /// keys per tick) should use this so the single-writer replica actor doesn't pay
    /// a large copy just to hand the deletes off.
    pub fn forget_async_owned(&self, keys: Vec<Key>) {
        if keys.is_empty() || self.defer_if_pinned(&keys) {
            return;
        }
        // Producer admission is serialized with the worker's fault transition
        // (#1366): the closed-check AND the `try_send` run together under the
        // `admission` mutex, and the worker's failure path closes admission under
        // that same mutex *before* draining the queue. So a batch either
        // completes its enqueue before the close (and is retained by the worker's
        // drain) or observes the closed flag and takes the synchronous fallback —
        // never accepted into a queue the exiting worker's drain already passed,
        // and never stranded. The lock is held only across the non-blocking
        // `try_send`; the (potentially slow) synchronous fallback runs *after* it
        // is released, so a failing disk never blocks other producers on the
        // admission lock.
        //
        // Non-blocking handoff. If the bounded queue is full (slow consumer) or
        // the worker has gone away (faulted — see `forget_faults`), recover the
        // batch and delete synchronously so a producer > consumer imbalance
        // applies backpressure here instead of growing the queue's memory
        // without bound. A synchronous fallback failure is latched + retained
        // by `forget`; this fire-and-forget retirement path surfaces it through
        // `forget_faults`.
        let tx = self.forget.as_ref().and_then(|w| w.tx.as_ref());
        let fallback = match tx {
            Some(tx) => {
                // Hold the admission lock across the check + send so the pair is
                // atomic with respect to the worker's close transition.
                let admission = self
                    .faults
                    .admission
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if *admission {
                    Some(keys)
                } else {
                    // Only `Keys` is ever sent on this path, so a
                    // Full/Disconnected error always hands the same batch back
                    // for the synchronous fallback.
                    match tx.try_send(ForgetMsg::Keys(keys)) {
                        Ok(()) => None,
                        Err(TrySendError::Full(ForgetMsg::Keys(k)))
                        | Err(TrySendError::Disconnected(ForgetMsg::Keys(k))) => Some(k),
                        // `try_send` returns the msg on error and it is always
                        // `Keys` here; the arms above are exhaustive for this
                        // path, but cover `Flush`/`Checkpoint` defensively (unreachable).
                        Err(TrySendError::Full(ForgetMsg::Flush(_)))
                        | Err(TrySendError::Disconnected(ForgetMsg::Flush(_)))
                        | Err(TrySendError::Full(ForgetMsg::Checkpoint))
                        | Err(TrySendError::Disconnected(ForgetMsg::Checkpoint)) => None,
                    }
                }
                // `admission` (the guard) drops here, before the fallback.
            }
            None => Some(keys),
        };
        if let Some(k) = fallback {
            let _ = self.forget(&k);
        }
    }

    /// Blocks until every batch queued on the background forget worker before this
    /// call has been applied. A no-op for in-memory stores (forgets run inline).
    /// Used by tests and graceful shutdown to make the async deletes observable.
    ///
    /// Returns `false` when the worker is gone (channel disconnected) instead of
    /// panicking: a false "flushed" signal would mask lost or still-pending
    /// deletes, so callers observe the failure explicitly. A worker that stopped
    /// on a fatal SQLite error (#1366) acks any already-queued barrier before
    /// exiting (so this never hangs), then disconnects the channel — the `false`
    /// comes from the failed send, and [`Self::forget_faults`] carries the error
    /// and the retained (unapplied) keys.
    pub fn flush_forgets(&self) -> bool {
        let Some(tx) = self.forget.as_ref().and_then(|w| w.tx.as_ref()) else {
            return true;
        };
        let (ack_tx, ack_rx) = channel();
        // A live store keeps its worker running until `ForgetWorker::drop` closes
        // the channel, so a failed send or ack-recv here means the worker has
        // exited (faulted). Surface that (as `false`) rather than returning a
        // false "flushed" signal to tests / graceful shutdown (which would mask
        // lost or still-pending deletes — the orphan-row leak this path guards
        // against).
        if tx.send(ForgetMsg::Flush(ack_tx)).is_err() {
            return false;
        }
        ack_rx.recv().is_ok()
    }

    /// Waits for the background forget worker to finish: closes the channel (so
    /// the worker drains any queued batches and exits its `recv` loop) and joins
    /// the thread, returning its result. `true` when the worker exited cleanly
    /// (including a faulted exit — the fault is latched in
    /// [`Self::forget_faults`], not a panic); `false` when the worker **panicked**
    /// (the join returns the panic payload). A no-op (`true`) for in-memory
    /// stores (no worker) or when the worker was already awaited / dropped.
    ///
    /// This is a worker-**completion** barrier, unlike [`flush_forgets`] (a
    /// queued-work barrier) and unlike polling [`ForgetFaults::error`] (which
    /// fires *before* the worker's drain + exit). Tests and graceful shutdown use
    /// it to observe that the faulted worker has actually exited — and every
    /// still-queued batch has been drained into `retained_keys` — before
    /// asserting the final fault state.
    pub fn await_forget_worker(&mut self) -> bool {
        let Some(worker) = self.forget.as_mut() else {
            return true;
        };
        // Close the channel so the worker drains and exits its recv loop.
        drop(worker.tx.take());
        match worker.handle.take() {
            Some(h) => h.join().is_ok(),
            None => true,
        }
    }

    /// The latched forget/delete failure state (#1366): `Some` once the
    /// background forget worker (or a synchronous [`forget`](Self::forget)) hit a
    /// fatal SQLite error, carrying the first error and the keys whose deletes
    /// were retained (not applied) when the worker stopped. Empty while the store
    /// is healthy.
    pub fn forget_faults(&self) -> &ForgetFaults {
        &self.faults
    }

    /// The store's on-disk size as `(file_bytes, live_bytes)` (see
    /// [`crate::sqlite_space::page_stats`]): `file_bytes` is the whole allocated
    /// file (freelist included), `live_bytes` the pages holding actual data. With
    /// incremental auto-vacuum + background reclaim, `file_bytes` settles toward the
    /// live cold backlog once a spike drains, rather than plateauing at the peak.
    pub fn db_page_stats(&self) -> (u64, u64) {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        page_stats(&conn)
    }
}

/// The SQLite page size the store runs with (the default; the store never
/// sets `page_size`).
const WAL_PAGE_BYTES: u64 = 4096;

/// The `-wal` bytes a write of `payload` bytes is charged toward the
/// write-driven checkpoint budget (#4047): its payload rounded up to whole
/// pages, plus a leaf/interior page and a pointer-map page, since WAL frames
/// are whole pages. Charging raw payload let small writes append many times
/// their budget before a checkpoint was asked for. Total (saturating).
fn wal_bytes_charged(payload: u64) -> u64 {
    let pages = payload.div_ceil(WAL_PAGE_BYTES).saturating_add(2);
    pages.saturating_mul(WAL_PAGE_BYTES)
}

/// How long a WAL reset waits for readers while it holds `conn` (#4047).
const WAL_RESET_BUSY_TIMEOUT: Duration = Duration::from_millis(100);

/// Whether a `-wal` file of `wal_bytes` must be reset against the WAL
/// `limit` (#4047). Total: a disabled limit (`u64::MAX`) never resets.
fn wal_reset_due(wal_bytes: u64, limit: u64) -> bool {
    limit != u64::MAX && wal_bytes >= limit
}

/// The size of `checkpointer`'s `-wal` file, or 0 when it has none.
fn wal_file_bytes(checkpointer: &Connection) -> u64 {
    checkpointer
        .path()
        .filter(|p| !p.is_empty())
        .and_then(|p| std::fs::metadata(format!("{p}-wal")).ok())
        .map_or(0, |m| m.len())
}

/// Unlocked `PASSIVE` passes the forget worker runs per checkpoint before the
/// locked tail catch-up (#3188).
const UNLOCKED_PASSIVE_PASSES: u32 = 4;

/// Largest uncheckpointed WAL gap, in frames, the forget worker copies while
/// holding the actor mutex (#3188). A larger gap is bulk work a reader is still
/// pinning, and is left to the next checkpoint's unlocked passes.
const LOCKED_CATCH_UP_MAX_FRAMES: i64 = 256;

/// How many times the locked catch-up retries after another connection
/// committed between measuring the gap and taking `conn` (#3188).
const LOCKED_CATCH_UP_ATTEMPTS: u32 = 3;

/// `(salt, mxFrame)` from the WAL-index header in `checkpointer`'s `-shm`
/// file, or `None` when it cannot be read consistently (#3188). The header
/// lives at offset 0 in two copies; `mxFrame` is the native-endian `u32` at
/// offset 16 and the salt the 8 bytes at offset 32. Reading it copies no
/// pages, so the forget worker can size a tail under `conn` for free.
fn wal_index_header(checkpointer: &Connection) -> Option<(u64, i64)> {
    use std::io::Read;
    let path = checkpointer.path().filter(|p| !p.is_empty())?;
    let mut file = std::fs::File::open(format!("{path}-shm")).ok()?;
    let mut buf = [0u8; 96];
    file.read_exact(&mut buf).ok()?;
    if buf[..48] != buf[48..] {
        return None;
    }
    let mx = u32::from_ne_bytes([buf[16], buf[17], buf[18], buf[19]]);
    let salt = u64::from_ne_bytes([
        buf[32], buf[33], buf[34], buf[35], buf[36], buf[37], buf[38], buf[39],
    ]);
    Some((salt, i64::from(mx)))
}

/// Whether, with `conn` held, the WAL still holds only a short uncopied tail
/// after another commit landed since the gap was measured (#3188): the WAL
/// was not restarted (same salt) and `now`'s last frame is within
/// [`LOCKED_CATCH_UP_MAX_FRAMES`] of `backfilled`. Unknown headers fail
/// closed, so a bulk write is never copied under `conn`; a short write lets
/// the catch-up proceed instead of starving behind steady small writes.
fn short_tail_since(before: Option<(u64, i64)>, now: Option<(u64, i64)>, backfilled: i64) -> bool {
    match (before, now) {
        (Some((salt_before, _)), Some((salt_now, mx))) => {
            salt_before == salt_now && locked_catch_up_allowed(mx, backfilled)
        }
        _ => false,
    }
}

/// Whether the locked catch-up pass may run after unlocked passes left
/// `frames - backfilled` frames uncopied (#3188).
fn locked_catch_up_allowed(frames: i64, backfilled: i64) -> bool {
    frames.saturating_sub(backfilled) <= LOCKED_CATCH_UP_MAX_FRAMES
}

#[cfg(test)]
mod tests {
    /// A reader pinned on another connection (a base copy, #4329) must not
    /// make the truncate checkpoint wait out the busy timeout while it holds
    /// the shared connection mutex.
    #[test]
    fn truncate_checkpoint_does_not_wait_on_a_pinned_reader() {
        let dir = std::env::temp_dir().join(format!("varspill-ckpt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("s.sqlite");
        let writer = rusqlite::Connection::open(&db).unwrap();
        writer
            .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(x); INSERT INTO t VALUES (1);")
            .unwrap();
        writer
            .busy_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let reader = rusqlite::Connection::open(&db).unwrap();
        reader.execute_batch("BEGIN DEFERRED").unwrap();
        reader
            .query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))
            .unwrap();
        writer.execute("INSERT INTO t VALUES (2)", []).unwrap();
        let started = std::time::Instant::now();
        super::checkpoint_truncate_fail_fast(&writer).unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        let restored: i64 = writer
            .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
            .unwrap();
        assert_eq!(restored, 5000);
        drop(reader);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A bulk gap left by a reader that capped the unlocked passes is never
    /// copied under the actor mutex; a short writer tail is (#3188).
    #[test]
    fn a_write_is_charged_whole_pages_plus_its_tree_pages() {
        assert_eq!(wal_bytes_charged(0), 2 * WAL_PAGE_BYTES);
        assert_eq!(wal_bytes_charged(100), 3 * WAL_PAGE_BYTES);
        assert_eq!(wal_bytes_charged(WAL_PAGE_BYTES), 3 * WAL_PAGE_BYTES);
        assert_eq!(wal_bytes_charged(WAL_PAGE_BYTES + 1), 4 * WAL_PAGE_BYTES);
        assert_eq!(wal_bytes_charged(u64::MAX), u64::MAX);
    }

    #[test]
    fn the_wal_limit_defaults_loose_and_zero_disables_it() {
        assert_eq!(super::wal_limit_from_mb(None), 2048 * 1024 * 1024);
        assert_eq!(super::wal_limit_from_mb(Some("junk")), 2048 * 1024 * 1024);
        assert_eq!(super::wal_limit_from_mb(Some(" 512 ")), 512 * 1024 * 1024);
        assert_eq!(super::wal_limit_from_mb(Some("0")), u64::MAX);
        assert_eq!(
            super::wal_limit_from_mb(Some(&u64::MAX.to_string())),
            u64::MAX
        );
    }

    #[test]
    fn wal_reset_due_at_the_limit_and_never_when_disabled() {
        assert!(!super::wal_reset_due(0, 1024));
        assert!(!super::wal_reset_due(1023, 1024));
        assert!(super::wal_reset_due(1024, 1024));
        assert!(!super::wal_reset_due(u64::MAX, u64::MAX));
    }

    #[test]
    fn short_tail_since_fails_closed_on_restart_bulk_or_unknown() {
        assert!(short_tail_since(Some((7, 10)), Some((7, 20)), 10));
        assert!(!short_tail_since(Some((7, 10)), Some((8, 5)), 10));
        assert!(!short_tail_since(
            Some((7, 10)),
            Some((7, 10 + LOCKED_CATCH_UP_MAX_FRAMES + 1)),
            10
        ));
        assert!(!short_tail_since(None, Some((7, 10)), 10));
        assert!(!short_tail_since(Some((7, 10)), None, 10));
    }

    #[test]
    fn locked_catch_up_only_copies_a_short_tail() {
        assert!(locked_catch_up_allowed(0, 0));
        assert!(locked_catch_up_allowed(100, 100));
        assert!(locked_catch_up_allowed(LOCKED_CATCH_UP_MAX_FRAMES + 10, 10));
        assert!(!locked_catch_up_allowed(
            LOCKED_CATCH_UP_MAX_FRAMES + 11,
            10
        ));
        assert!(!locked_catch_up_allowed(100_000, 0));
        assert!(locked_catch_up_allowed(i64::MIN, i64::MAX));
    }

    use super::*;

    fn vars(payload: &str) -> BTreeMap<String, Value> {
        let mut m = BTreeMap::new();
        m.insert("data".to_string(), Value::Str(payload.to_string()));
        m
    }

    #[test]
    fn round_trips_a_payload() {
        let store = VarSpillStore::open(None).unwrap();
        store.put(7, &vars("hello")).unwrap();
        let got = store.try_get(7).unwrap().expect("payload present");
        assert_eq!(got.get("data"), Some(&Value::Str("hello".to_string())));
    }

    /// Drops `store` and checks that this closed its database. A test that cloned
    /// the connection calls this before it removes the file: Windows refuses to
    /// remove an open one, and the cleanup ignores that error.
    fn close_database(store: VarSpillStore) {
        let conn = Arc::downgrade(&store.conn);
        drop(store);
        assert_eq!(conn.strong_count(), 0, "the database is still open");
    }

    /// Epic #1357 failure-injection guard: a poisoned connection mutex must be
    /// RECOVERED (the guard is taken from the poison) on every public path —
    /// never a panic. Poisoning means some thread panicked mid-mutation; the
    /// store stays available because every operation here is atomic under the
    /// lock (a panic between operations leaves the connection usable).
    #[test]
    fn poisoned_connection_lock_is_recovered_not_panicked() {
        let store = VarSpillStore::open(None).unwrap();
        store.put(1, &vars("before-poison")).unwrap();

        // Poison the mutex: panic while holding the guard.
        let conn = Arc::clone(&store.conn);
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = conn.lock().unwrap();
            panic!("deliberate poison for the recovery test");
        }));
        std::panic::set_hook(prev);
        assert!(poisoned.is_err(), "the poisoning panic must propagate");
        assert!(
            store.conn.lock().is_err(),
            "the mutex is now poisoned (test precondition)"
        );

        // Every public path must still work — no panics.
        store.put(2, &vars("after-poison")).unwrap();
        assert_eq!(store.try_get(1).unwrap(), Some(vars("before-poison")));
        assert_eq!(store.try_get(2).unwrap(), Some(vars("after-poison")));
        let snapshot = cold_snapshot(3, "cold");
        store.put_cold(3, &snapshot).unwrap();
        assert_eq!(store.try_get_cold(3).unwrap(), Some(snapshot.clone()));
        assert_eq!(store.try_get_cold(3).unwrap(), Some(snapshot));
        let (file_bytes, live_bytes) = store.db_page_stats();
        assert!(
            live_bytes > 0,
            "stats still read: ({file_bytes}, {live_bytes})"
        );
        store.forget(&[1]).unwrap();
        assert!(store.try_get(1).unwrap().is_none(), "forget still deletes");
    }

    /// Epic #1357 / #1366 failure-injection guard: on a **file-backed** store the
    /// background forget worker holds the connection lock too, and it must RECOVER
    /// a poisoned lock (take the guard from the poison) rather than panic or exit
    /// silently. Under `panic = "unwind"` a worker panic only kills the worker
    /// thread, so a poison that stopped the worker would silently drop queued
    /// retirement deletes (and the WAL-growth checkpoint backstop) while foreground
    /// writes kept running — the failure mode this test guards against. In-memory
    /// stores forget inline and spawn no worker, so this needs a real file.
    #[test]
    fn poisoned_connection_lock_is_recovered_in_file_backed_forget_worker() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-poison-worker-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("var-spill.sqlite");
        let store = VarSpillStore::open(Some(&path)).unwrap();
        store.put(1, &vars("a")).unwrap();
        store.put(2, &vars("b")).unwrap();

        // Poison the shared connection mutex: panic while holding the guard.
        let conn = Arc::clone(&store.conn);
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = conn.lock().unwrap();
            panic!("deliberate poison for the recovery test");
        }));
        std::panic::set_hook(prev);
        assert!(poisoned.is_err(), "the poisoning panic must propagate");
        assert!(
            store.conn.lock().is_err(),
            "the mutex is now poisoned (test precondition)"
        );

        // The background forget worker must recover the poison and still apply the
        // delete — not exit silently or panic. `flush_forgets` returns `false` iff
        // the worker has gone away, so a `true` here proves it survived the poison
        // and drained the queued batch.
        store.forget_async(&[1]);
        assert!(
            store.flush_forgets(),
            "forget worker survived the poison and drained its queue"
        );
        assert!(
            store.try_get(1).unwrap().is_none(),
            "the async forget still deleted key 1 through the recovered lock"
        );

        // Foreground writes keep working through the recovered (still-poisoned)
        // lock, so the store stays available end to end.
        store.put(3, &vars("c")).unwrap();
        assert_eq!(store.try_get(2).unwrap(), Some(vars("b")));
        assert_eq!(store.try_get(3).unwrap(), Some(vars("c")));

        drop(conn);
        close_database(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1366 failure-injection guard (delete path): a genuine SQLite error in the
    /// forget worker's delete must NOT panic the worker (under `panic = "unwind"`
    /// that would silently kill only the worker thread, dropping every queued
    /// batch). The worker latches the error into `forget_faults`, retains the
    /// failed batch plus every still-queued batch, acks a queued flush barrier,
    /// and exits — disconnecting the channel so `flush_forgets` reports `false`
    /// and later `forget_async*` calls fall back to synchronous deletes.
    ///
    /// Deterministic: the failure is gated (see
    /// [`ForgetFaultInjection::arm_gated_delete_failure`]) so the second batch and
    /// the flush barrier are queued *while the worker is parked at the failure
    /// point*, not by racing the scheduler.
    #[test]
    fn forget_worker_delete_error_latches_fault_and_retains_pending_keys() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-delerr-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("var-spill.sqlite");
        let mut store = VarSpillStore::open(Some(&path)).unwrap();
        store.put(1, &vars("a")).unwrap();
        store.put(2, &vars("b")).unwrap();
        store.put(3, &vars("c")).unwrap();

        // Break deletes: dropping the `spill` table makes the worker's
        // `DELETE FROM spill` fail with a real SQLite error on the next batch.
        {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DROP TABLE spill", []).unwrap();
        }

        // Arm the gated failure, then queue the first batch. The worker receives
        // it and parks at the gate just before the (injected) failing delete.
        let (parked, release) = store.fault_injection.arm_gated_delete_failure();
        store.forget_async(&[1]);
        parked
            .recv()
            .expect("the worker parks at the gate before its failing delete");

        // While the worker is parked at the failure point, queue the second
        // batch and the flush barrier behind it — deterministically, with no
        // scheduling race. Then release the worker into the failure.
        store.forget_async(&[2]);
        let (ack_tx, ack_rx) = channel();
        {
            let tx = store.forget.as_ref().and_then(|w| w.tx.as_ref());
            tx.expect("worker alive")
                .send(ForgetMsg::Flush(ack_tx))
                .expect("barrier enqueued while the worker is parked");
        }
        release.send(()).expect("release the gated worker");

        // The worker fails batch [1], closes admission, retains [1]+[2], acks
        // the already-queued barrier (so this recv cannot hang), and exits.
        ack_rx
            .recv()
            .expect("the barrier queued behind the batches is acked by the failing worker");
        // Wait for ACTUAL worker completion (not just the latched error, which
        // `record` sets before the drain): close + join the worker. After this,
        // the worker has exited, the queue is drained into `retained_keys`, and
        // the channel is disconnected — so the retained set is final. `true`
        // (not a panic): the fault is latched in `forget_faults`, not propagated
        // as a panic. (A post-join `flush_forgets` would be vacuous — the channel
        // is already closed — so worker exit is proven by the join itself.)
        assert!(
            store.await_forget_worker(),
            "the forget worker exited cleanly (fault latched, not panicked)"
        );
        assert!(
            store.forget_faults().error().is_some(),
            "the delete failure is latched observably"
        );
        let mut retained = store.forget_faults().retained_keys();
        retained.sort_unstable();
        assert_eq!(
            retained,
            vec![1, 2],
            "the failed batch and the still-queued batch are both retained, not dropped"
        );

        // No silent loss: with the table restored, the synchronous fallback path
        // (the worker is gone, so forget_async falls back) still applies deletes.
        // Reinsert key 3 first — `DROP TABLE spill` already removed it, so
        // without a reinsert the `get(3).is_none()` assertion below would pass
        // vacuously even if the fallback did nothing.
        {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute(
                "CREATE TABLE IF NOT EXISTS spill (key INTEGER PRIMARY KEY, vars TEXT NOT NULL)",
                [],
            )
            .unwrap();
        }
        store.put(3, &vars("c")).unwrap();
        assert_eq!(
            store.try_get(3).unwrap(),
            Some(vars("c")),
            "key 3 reinserted"
        );
        store.forget_async(&[3]);
        assert!(
            store.try_get(3).unwrap().is_none(),
            "post-fault forget_async falls back to a synchronous delete"
        );

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1366 failure-injection guard (checkpoint path): a failing
    /// `wal_checkpoint(TRUNCATE)` takes the same observable fault-latch path as a
    /// delete error — the worker latches the fault and stops rather than
    /// panicking (silently killing the thread under unwind) or swallowing the
    /// error (letting the WAL grow without bound). Uses the cfg(test) injection
    /// seam: a real checkpoint error cannot be forced deterministically on a
    /// healthy connection, and the env knob is process-global (races parallel
    /// tests).
    #[test]
    fn forget_worker_checkpoint_error_latches_fault_and_stops() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-ckpterr-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("var-spill.sqlite");
        let mut store = VarSpillStore::open(Some(&path)).unwrap();

        // Arm the seam: the worker's next checkpoint fails after the batch's
        // deletes have been applied (so there is nothing to retain from it).
        store
            .fault_injection
            .fail_next_checkpoint
            .store(true, Ordering::Relaxed);
        // Queue at least WAL_CKPT_KEYS keys so the checkpoint fires on this batch.
        let n = wal_checkpoint_keys();
        store.forget_async_owned((0..n).collect());

        // Wait for ACTUAL worker completion (not just the latched error, which
        // `record` sets before the drain + exit): close + join the worker. After
        // this the worker has exited and the channel is disconnected — no
        // scheduling race between "worker exiting" and observing the exit. `true`
        // (not a panic): the checkpoint fault is latched, not propagated as a
        // panic. (A post-join `flush_forgets` would be vacuous — the channel is
        // already closed — so worker exit is proven by the join itself.)
        assert!(
            store.await_forget_worker(),
            "the forget worker exited cleanly (checkpoint fault latched, not panicked)"
        );
        assert!(
            store.forget_faults().error().is_some(),
            "the checkpoint failure is latched observably"
        );

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1366: the synchronous `forget` path (replica actor thread) returns the
    /// typed error and latches the same fault — it must never panic, because
    /// under `panic = "unwind"` a panic there would take the whole actor down.
    /// The unapplied keys are retained in the latch so the pending-delete record
    /// survives the failure (no orphan rows dropped silently).
    #[test]
    fn sync_forget_returns_typed_error_and_latches_fault() {
        let store = VarSpillStore::open(None).unwrap();
        store.put(1, &vars("a")).unwrap();
        {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DROP TABLE spill", []).unwrap();
        }

        let err = store
            .forget(&[1])
            .expect_err("a broken delete surfaces as a typed error, not a panic");
        assert!(
            err.to_string().contains("spill"),
            "the typed error names the failed statement's table: {err}"
        );
        assert!(
            store.forget_faults().error().is_some(),
            "the synchronous failure is latched into the same observable fault"
        );
        assert_eq!(
            store.forget_faults().retained_keys(),
            vec![1],
            "the unapplied keys are retained, not dropped"
        );
    }

    /// #1366 regression guard: a failing **synchronous fallback** in
    /// `forget_async_owned` (queue full or worker gone) must retain the batch in
    /// `forget_faults` — the fire-and-forget retirement path drops the owned
    /// batch on error, so without retention the pending-delete record is lost
    /// and the rows orphan silently.
    #[test]
    fn failing_sync_fallback_retains_the_batch() {
        // In-memory store: no forget worker, so `forget_async` always runs the
        // synchronous fallback inline.
        let store = VarSpillStore::open(None).unwrap();
        store.put(7, &vars("x")).unwrap();
        {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DROP TABLE spill", []).unwrap();
        }

        store.forget_async(&[7]);
        assert!(
            store.forget_faults().error().is_some(),
            "the fallback failure is latched observably"
        );
        assert_eq!(
            store.forget_faults().retained_keys(),
            vec![7],
            "the fallback's failed batch is retained, not dropped"
        );
    }

    /// #1366 regression guard for the fault-transition shutdown window: a batch
    /// enqueued concurrently with the worker's failure handling must NEVER be
    /// accepted into the queue after the worker's drain has already passed it
    /// (which would leave it neither retained nor deleted). The admission
    /// closed-check and the `try_send` run together under the `admission` mutex,
    /// and the worker closes admission under that same mutex *before* draining —
    /// so a racing producer either completes its enqueue before the close (and is
    /// retained by the drain) or observes the closed flag and takes the
    /// synchronous fallback. Either way the key is accounted for: deleted, or
    /// present in `retained_keys`.
    #[test]
    fn forget_async_during_fault_transition_is_never_lost() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-race-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("var-spill.sqlite");
        let mut store = VarSpillStore::open(Some(&path)).unwrap();
        store.put(1, &vars("a")).unwrap();
        store.put(9, &vars("z")).unwrap();

        // Break deletes so the worker's next delete fails.
        {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DROP TABLE spill", []).unwrap();
        }

        // Arm the gated failure and queue the failing batch; the worker parks at
        // the gate just before the delete.
        let (parked, release) = store.fault_injection.arm_gated_delete_failure();
        store.forget_async(&[1]);
        parked.recv().expect("worker parked at the gate");

        // While the worker is parked, hammer `forget_async` from another thread
        // so some sends race the fault transition (the close + drain + exit).
        // `std::thread::scope` joins the racer before returning. Use DISTINCT
        // keys (100..150) so the accounting below can verify EVERY submitted
        // batch is retained — a repeated-key `contains` assertion would pass
        // even if some batches were lost in the shutdown window.
        const RACERS: u64 = 50;
        std::thread::scope(|s| {
            s.spawn(|| {
                for k in 0..RACERS {
                    store.forget_async(&[100 + k]);
                }
            });
            // Release the worker into the failure while the racer is mid-stream.
            release.send(()).expect("release the gated worker");
        });

        // Wait for ACTUAL worker completion (not just the producer join, which
        // can finish while the worker is still mid-drain): close + join the
        // worker. After this, every racing batch has been fully accounted for —
        // either applied (impossible here, deletes are broken) or retained by
        // the worker's drain / the synchronous fallback — and the retained set
        // is final. `true` (not a panic): the fault is latched, not panicked.
        assert!(
            store.await_forget_worker(),
            "the forget worker exited cleanly (fault latched, not panicked)"
        );

        // No silent loss: because deletes are broken, EVERY submitted key — the
        // failed batch [1] and all 50 racing batches [100..150) — must be
        // retained. None may be dropped in the shutdown window. This exact
        // accounting (not a `contains` on one repeated key) is what proves no
        // batch was lost.
        assert!(
            store.forget_faults().error().is_some(),
            "the fault is latched"
        );
        let mut retained = store.forget_faults().retained_keys();
        retained.sort_unstable();
        let mut expected: Vec<Key> = vec![1];
        expected.extend((0..RACERS).map(|k| 100 + k));
        assert_eq!(
            retained, expected,
            "every submitted batch (the failed one + all racers) is retained, none lost"
        );

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // #1331: the store's rows must survive a process restart (re-open), because
    // a snapshot written before self-contained snapshots may still reference
    // them; and `get`/`get_cold` must read without consuming.
    #[test]
    fn rows_survive_reopen_and_get_is_non_destructive() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-reopen-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("var-spill.sqlite");
        let mut vars = BTreeMap::new();
        vars.insert("k".to_string(), Value::Int(7));
        {
            let store = VarSpillStore::open(Some(&path)).unwrap();
            store.put(1, &vars).unwrap();
        }
        let store = VarSpillStore::open(Some(&path)).unwrap();
        assert_eq!(
            store.try_get(1).unwrap(),
            Some(vars.clone()),
            "row survives re-open"
        );
        assert_eq!(
            store.try_get(1).unwrap(),
            Some(vars.clone()),
            "get does not consume"
        );
        assert_eq!(store.try_get(1).unwrap(), Some(vars), "still returned");
        store.forget(&[1]).unwrap();
        assert!(store.try_get(1).unwrap().is_none(), "forget removes it");
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reads_are_non_destructive_and_absent_is_ok_none() {
        let store = VarSpillStore::open(None).unwrap();
        store.put(1, &vars("x")).unwrap();
        assert!(store.try_get(1).unwrap().is_some());
        assert!(store.try_get(1).unwrap().is_some(), "a read never consumes");
        assert!(store.try_get(999).unwrap().is_none(), "absent key is None");
    }

    fn cold_snapshot(key: Key, payload: &str) -> InstanceSnapshot {
        use nanobpmn_engine_core::{ProcessInstance, ProcessInstanceState};

        InstanceSnapshot {
            instance: ProcessInstance {
                start_message_key: None,
                key,
                process_id: "order".to_string(),
                process_definition_key: 0,
                state: ProcessInstanceState::Active,
                created_at: 1,
                tags: Vec::new(),
                business_id: None,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
                suspended_at: None,
                ended_at: None,
                terminated_epoch: 0,
                active: BTreeMap::new(),
                scopes: BTreeMap::new(),
                variables: Arc::new(vars(payload)),
                join_counts: BTreeMap::new(),
                join_flow_arrivals: BTreeMap::new(),
                join_instances: BTreeMap::new(),
                parked_joins: Default::default(),
                activating: Default::default(),
                gateway_routes: BTreeMap::new(),
                races: BTreeMap::new(),
                last_root_completed: None,
                gateway_subscriptions: BTreeMap::new(),
                gateway_triggers: BTreeMap::new(),
                latched_activations: Default::default(),
                element_started_at: Default::default(),
                incidents: Vec::new(),
                variables_spilled: false,
                multi_instances: BTreeMap::new(),
                adhoc_instances: BTreeMap::new(),
                scope_parents: BTreeMap::new(),
                scope_variables: BTreeMap::new(),
                esp_held_payloads: BTreeMap::new(),
                compensable: Default::default(),
                compensation_waits: BTreeMap::new(),
                agent_instances: BTreeMap::new(),
                agent_history: BTreeMap::new(),
                migrations: Vec::new(),
            },
            jobs: Vec::new(),
            timers: Vec::new(),
            message_subscriptions: Vec::new(),
            signal_subscriptions: Vec::new(),
            conditional_subscriptions: Vec::new(),
            user_tasks: Vec::new(),
            incidents: Vec::new(),
        }
    }

    // #1880: a snapshot capture pins the rows it references. A rehydration
    // that forgets a row mid-write must not delete it until the pin drops, and
    // a row rewritten meanwhile must survive the deferred delete.
    // #1885: each pin is a read view bound to its capture. A row overwritten
    // after the pin was taken reads back as of the capture through the pin (a
    // clone shares the view; a row absent at capture stays absent), while a
    // LATER pin sees the newer row, and the live store always sees the newest.
    #[test]
    fn row_pin_reads_rows_as_of_its_capture() {
        let data = |v: Option<BTreeMap<String, Value>>| v.and_then(|m| m.get("data").cloned());
        let s = |x: &str| Some(Value::Str(x.to_string()));
        let store = Arc::new(VarSpillStore::open(None).unwrap());
        store.put(1, &vars("v1")).unwrap();
        store.put_cold(2, &cold_snapshot(2, "c1")).unwrap();
        let first = store.pin_rows([1, 2, 3]);
        let first_copy = first.clone();
        store.put(1, &vars("v2")).unwrap();
        store.put_cold(2, &cold_snapshot(2, "c2")).unwrap();
        store.put(3, &vars("born-after")).unwrap();
        let second = store.pin_rows([1, 2, 3]);
        store.put(1, &vars("v3")).unwrap();

        assert_eq!(data(first.try_get(1).unwrap()), s("v1"));
        assert_eq!(data(first_copy.try_get(1).unwrap()), s("v1"));
        assert_eq!(data(second.try_get(1).unwrap()), s("v2"));
        assert_eq!(data(store.try_get(1).unwrap()), s("v3"));
        let cold = first.try_get_cold(2).unwrap().unwrap();
        assert_eq!(cold.instance.variables.get("data").cloned(), s("c1"));
        assert!(first.try_get(3).unwrap().is_none(), "absent at capture");
        assert!(!first.try_has_legacy_payload(3).unwrap());
        assert_eq!(data(second.try_get(3).unwrap()), s("born-after"));
        // `*_as_of` routes through the matching pin, else reads live.
        let pins = [second];
        assert_eq!(data(store.try_get_as_of(1, &pins).unwrap()), s("v2"));
        assert_eq!(data(store.try_get_as_of(1, &[]).unwrap()), s("v3"));

        // Once every pin drops, no side table is left behind.
        drop((first, first_copy, pins));
        assert!(store.pins.lock().unwrap().views.is_empty());
    }

    // #1885 review: the side table is bounded by the capture. Overwriting a
    // row the capture does not reference records no pre-image (the pin reads
    // the live row for it), and releasing the last pin frees the view.
    #[test]
    fn row_pin_preserves_only_captured_rows_and_frees_view_on_release() {
        let data = |v: Option<BTreeMap<String, Value>>| v.and_then(|m| m.get("data").cloned());
        let s = |x: &str| Some(Value::Str(x.to_string()));
        let store = Arc::new(VarSpillStore::open(None).unwrap());
        store.put(1, &vars("captured")).unwrap();
        store.put(9, &vars("outside")).unwrap();
        store.put_cold(9, &cold_snapshot(9, "outside")).unwrap();
        let pin = store.pin_rows([1]);
        store.put(9, &vars("outside-2")).unwrap();
        store.put_cold(9, &cold_snapshot(9, "outside-2")).unwrap();
        store.put(10, &vars("born-after")).unwrap();
        {
            let view = pin.view.lock().unwrap();
            assert!(view.rows.is_empty(), "no pre-image outside the capture");
        }
        store.put(1, &vars("newer")).unwrap();
        store.put(1, &vars("newest")).unwrap();
        {
            let view = pin.view.lock().unwrap();
            assert_eq!(view.rows.len(), 1, "one pre-image per captured row");
        }
        assert_eq!(data(pin.try_get(1).unwrap()), s("captured"));

        let copy = pin.clone();
        let weak = Arc::downgrade(&pin.view);
        drop(pin);
        assert!(weak.upgrade().is_some(), "a live copy keeps the view");
        drop(copy);
        assert!(weak.upgrade().is_none(), "last release frees the view");
        assert!(store.pins.lock().unwrap().views.is_empty());
    }

    #[test]
    fn row_pin_defers_forgets_until_released() {
        let store = Arc::new(VarSpillStore::open(None).unwrap());
        store.put_cold(1, &cold_snapshot(1, "a")).unwrap();
        store.put_cold(2, &cold_snapshot(2, "b")).unwrap();
        store.put(3, &vars("c")).unwrap();
        let pin = store.pin_rows([1, 2, 3]);
        let second = pin.clone();
        store.forget(&[1]).unwrap();
        store.forget_async(&[2, 3]);
        assert!(
            store.try_get_cold(1).unwrap().is_some(),
            "pinned row 1 kept"
        );
        assert!(
            store.try_get_cold(2).unwrap().is_some(),
            "pinned row 2 kept"
        );
        assert!(store.try_get(3).unwrap().is_some(), "pinned row 3 kept");
        // Row 2 is cold-spilled again while pinned: its new row is live.
        store.put_cold(2, &cold_snapshot(2, "b2")).unwrap();
        drop(pin);
        assert!(
            store.try_get_cold(1).unwrap().is_some(),
            "still pinned by the clone"
        );
        drop(second);
        assert!(
            store.try_get_cold(1).unwrap().is_none(),
            "deferred delete applied"
        );
        assert!(
            store.try_get(3).unwrap().is_none(),
            "deferred delete applied"
        );
        assert_eq!(
            store.try_get_cold(2).unwrap(),
            Some(cold_snapshot(2, "b2")),
            "a row rewritten while pinned survives the deferred delete"
        );
        // Unpinned, a forget applies at once.
        store.forget(&[2]).unwrap();
        assert!(store.try_get_cold(2).unwrap().is_none());
    }

    // #1880 race: a pin's last release and a concurrent rewrite of a key it
    // deferred must be serialized — whichever runs first, the fresh row
    // survives (the release never deletes a row written after the forget).
    #[test]
    fn row_pin_release_racing_rewrite_never_deletes_fresh_row() {
        for i in 0..300u64 {
            let store = Arc::new(VarSpillStore::open(None).unwrap());
            let key = i + 1;
            store.put_cold(key, &cold_snapshot(key, "old")).unwrap();
            store.put(key, &vars("old")).unwrap();
            let pin = store.pin_rows([key]);
            store.forget(&[key]).unwrap();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let (s2, b2) = (Arc::clone(&store), Arc::clone(&barrier));
            let writer = std::thread::spawn(move || {
                b2.wait();
                s2.put_cold(key, &cold_snapshot(key, "new")).unwrap();
                s2.put(key, &vars("new")).unwrap();
            });
            barrier.wait();
            drop(pin);
            writer.join().unwrap();
            assert_eq!(
                store.try_get_cold(key).unwrap(),
                Some(cold_snapshot(key, "new")),
                "iteration {i}: fresh cold row deleted by pin release"
            );
            assert_eq!(
                store.try_get(key).unwrap(),
                Some(vars("new")),
                "iteration {i}: fresh spill row deleted by pin release"
            );
        }
    }

    // #1880 review: the orphan GC must honour snapshot pins like `forget`
    // does — a captured row whose instance terminated after the capture is an
    // orphan to the GC but still read by the in-flight snapshot writer.
    #[test]
    fn gc_orphans_defers_deletes_while_a_row_pin_is_held() {
        let store = Arc::new(VarSpillStore::open(None).unwrap());
        store.put_cold(1, &cold_snapshot(1, "a")).unwrap();
        store.put(2, &vars("b")).unwrap();
        let none = BTreeSet::new();
        let pin = store.pin_rows([1, 2, 3]);
        assert_eq!(store.gc_orphans(&none, &none, 0).unwrap(), 2);
        assert!(
            store.try_get_cold(1).unwrap().is_some(),
            "pinned cold row kept"
        );
        assert!(store.try_get(2).unwrap().is_some(), "pinned spill row kept");
        drop(pin);
        assert!(
            store.try_get_cold(1).unwrap().is_none(),
            "deferred GC applied"
        );
        assert!(store.try_get(2).unwrap().is_none(), "deferred GC applied");
    }

    // #1880 review: a GC-deferred single-table orphan is deleted from its own
    // table only, and a row rewritten while pinned survives the deferred GC.
    #[test]
    fn gc_deferred_under_pin_is_table_scoped_and_undone_by_rewrite() {
        let store = Arc::new(VarSpillStore::open(None).unwrap());
        store.put_cold(1, &cold_snapshot(1, "a")).unwrap();
        store.put(1, &vars("a")).unwrap();
        store.put(2, &vars("b")).unwrap();
        let none = BTreeSet::new();
        // Key 1 is spill-referenced (its spill row protected) but not live:
        // only its cold row is an orphan.
        let referenced = BTreeSet::from([1]);
        let pin = store.pin_rows([1, 2, 3]);
        store.gc_orphans(&none, &referenced, 0).unwrap();
        store.put(2, &vars("b2")).unwrap();
        drop(pin);
        assert!(
            store.try_get_cold(1).unwrap().is_none(),
            "cold orphan reaped"
        );
        assert_eq!(
            store.try_get(1).unwrap(),
            Some(vars("a")),
            "referenced spill row kept"
        );
        assert_eq!(
            store.try_get(2).unwrap(),
            Some(vars("b2")),
            "rewrite survives"
        );
    }

    // #1880 review: the release drains a backlog larger than one chunk in
    // bounded batches.
    #[test]
    fn row_pin_release_drains_multi_chunk_backlog() {
        let store = Arc::new(VarSpillStore::open(None).unwrap());
        let n = (FORGET_CHUNK * 2 + 7) as u64;
        for key in 1..=n {
            store.put(key, &vars("v")).unwrap();
        }
        let pin = store.pin_rows(1..=n);
        store.forget(&(1..=n).collect::<Vec<_>>()).unwrap();
        let mut batches = 0;
        {
            let pins = store.pins.lock().unwrap();
            let mut probe = RowPins {
                spill: pins.spill.clone(),
                cold: pins.cold.clone(),
                ..RowPins::default()
            };
            while let Some(b) = probe.take_batch(FORGET_CHUNK) {
                assert!(b.both.len() <= FORGET_CHUNK);
                batches += 1;
            }
        }
        assert_eq!(batches, 3);
        drop(pin);
        for key in 1..=n {
            assert!(store.try_get(key).unwrap().is_none(), "key {key} deleted");
        }
        let pins = store.pins.lock().unwrap();
        assert!(pins.spill.is_empty() && pins.cold.is_empty());
    }

    // #1880 review: on a shared store, overlapping captures must not block
    // reclamation forever. A delete deferred before a pin was taken waits
    // only for the pins older than it, so it drains once those release even
    // while a newer capture is still in flight (no store-wide gap needed).
    #[test]
    fn overlapping_pins_reclaim_without_a_store_wide_gap() {
        let store = Arc::new(VarSpillStore::open(None).unwrap());
        for key in 1..=4 {
            store.put(key, &vars("v")).unwrap();
        }
        let mut older = store.pin_rows(1..=4);
        store.forget(&[1]).unwrap();
        for next in 2..=4 {
            // A newer capture starts before the older one finishes.
            let newer = store.pin_rows(1..=4);
            store.forget(&[next]).unwrap();
            drop(older);
            for done in 1..next {
                assert!(
                    store.try_get(done).unwrap().is_none(),
                    "key {done} reclaimed"
                );
            }
            assert!(
                store.try_get(next).unwrap().is_some(),
                "key {next} still held for the live capture"
            );
            older = newer;
        }
        // A clone of a pin protects what the original protected.
        let clone = older.clone();
        drop(older);
        assert!(store.try_get(4).unwrap().is_some(), "clone keeps the row");
        drop(clone);
        assert!(store.try_get(4).unwrap().is_none());
    }

    // #1880 review: deferred drains count toward the WAL checkpoint budget,
    // so sustained pinned retirement cannot grow the WAL without bound.
    #[test]
    fn row_pin_release_drain_checkpoints_wal() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-pin-ckpt-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("var-spill.sqlite");
        let mut store = VarSpillStore::open(Some(&path)).unwrap();
        store.ckpt_keys = 8;
        let store = Arc::new(store);
        let wal = dir.join("var-spill.sqlite-wal");
        for key in 1..=16u64 {
            store.put(key, &vars("v")).unwrap();
        }
        let pin = store.pin_rows([1, 2, 3]);
        store.forget_async_owned((1..=16).collect());
        store.flush_forgets();
        drop(pin);
        for key in 1..=16u64 {
            assert!(store.try_get(key).unwrap().is_none(), "key {key} deleted");
        }
        let wal_len = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
        assert_eq!(wal_len, 0, "deferred drain truncated the WAL");
        assert!(store.forget_faults().error().is_none());
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cold_snapshot_round_trips() {
        let store = VarSpillStore::open(None).unwrap();
        let snapshot = cold_snapshot(42, "payload");
        store.put_cold(42, &snapshot).unwrap();
        let got = store.try_get_cold(42).unwrap().expect("snapshot present");
        assert_eq!(got, snapshot);
        assert!(
            store.try_get_cold(42).unwrap().is_some(),
            "read is non-destructive"
        );
        assert!(
            store.try_get_cold(7).unwrap().is_none(),
            "absent key is None"
        );
    }

    // #1331: the new cold-read contract — a cold row must survive a process
    // restart (re-open) and repeated non-destructive `get_cold` calls, exactly as
    // the variable-spill reopen test above covers `get`. Without this guard the
    // file-backed cold tier has no proof a still-cold instance is recoverable
    // after a reboot.
    #[test]
    fn cold_snapshot_survives_reopen_and_repeated_get_cold() {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-cold-reopen-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("var-spill.sqlite");
        let snapshot = cold_snapshot(9, "cold-payload");
        {
            let store = VarSpillStore::open(Some(&path)).unwrap();
            store.put_cold(9, &snapshot).unwrap();
        }
        let store = VarSpillStore::open(Some(&path)).unwrap();
        assert_eq!(
            store.try_get_cold(9).unwrap(),
            Some(snapshot.clone()),
            "cold row survives re-open"
        );
        assert_eq!(
            store.try_get_cold(9).unwrap(),
            Some(snapshot.clone()),
            "get_cold does not consume the row"
        );
        assert_eq!(
            store.try_get_cold(9).unwrap(),
            Some(snapshot),
            "still returned"
        );
        store.forget(&[9]).unwrap();
        assert!(
            store.try_get_cold(9).unwrap().is_none(),
            "forget removes it"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // #1388: an undecodable row is `Err` (unreadable), never `Ok(None)`, and a
    // read never deletes it — on both tiers.
    #[test]
    fn undecodable_rows_are_err_and_survive_the_read() {
        let store = VarSpillStore::open(None).unwrap();
        store.put(1, &vars("x")).unwrap();
        store.put_cold(2, &cold_snapshot(2, "y")).unwrap();
        {
            let conn = store.conn.lock().unwrap();
            conn.execute("UPDATE spill SET vars = 'nope{' WHERE key = 1", [])
                .unwrap();
            conn.execute("UPDATE cold SET snapshot = 'nope{' WHERE key = 2", [])
                .unwrap();
        }
        assert!(store.try_get(1).is_err());
        assert!(store.try_get_cold(2).is_err());
        let conn = store.conn.lock().unwrap();
        let n: i64 = conn
            .query_row(
                "SELECT (SELECT COUNT(*) FROM spill) + (SELECT COUNT(*) FROM cold)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 2, "unreadable rows are never deleted by a read");
    }

    #[test]
    fn forget_drops_spill_and_cold_rows_and_ignores_absent_keys() {
        let store = VarSpillStore::open(None).unwrap();
        store.put(1, &vars("a")).unwrap();
        store.put(2, &vars("b")).unwrap();
        store.put(3, &vars("c")).unwrap();

        // Forgetting terminal instances drops their rows; an absent key (99) is a
        // no-op, and an untouched key (3) survives.
        store.forget(&[1, 2, 99]).unwrap();

        assert!(
            store.try_get(1).unwrap().is_none(),
            "forgotten spill row gone"
        );
        assert!(
            store.try_get(2).unwrap().is_none(),
            "forgotten spill row gone"
        );
        assert!(
            store.try_get(3).unwrap().is_some(),
            "untouched spill row survives"
        );

        // forget also clears the cold tier for the same key.
        store.put(4, &vars("d")).unwrap();
        store.forget(&[4]).unwrap();
        assert!(
            store.try_get(4).unwrap().is_none(),
            "forget clears spill tier for key"
        );

        // Empty slice is a cheap no-op.
        store.forget(&[]).unwrap();
    }

    /// #2842: a post-spike drain is READ-heavy (every activation rehydrates a
    /// spilled payload) while mutating nothing on this store, so a reclaimer that
    /// only watched mutations saw the store as "idle" and ran fsync-heavy
    /// copy-back passes back to back under the connection lock (half the
    /// server's CPU, every rehydrate stalled behind it: drain at ~150/s).
    /// Foreground reads must hold the reclaimer off exactly like writes do.
    #[test]
    fn foreground_reads_hold_off_background_reclaim() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!(
            "varspill-reclaim-reads-{}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        // Gate 0: no background reclaim thread. The test ticks the reclaimer itself
        // (#4786): against the thread's wall clock, a reader the OS paused past the
        // idle window left the store really idle, and reclaim rightly ran.
        let store = VarSpillStore::open_with_params(Some(&path), 0, 300).unwrap();
        let big = "x".repeat(8 * 1024);
        let keys: Vec<Key> = (0..4000).collect();
        for &k in &keys {
            store.put(k, &vars(&big)).unwrap();
        }
        let live: Key = 1_000_000;
        store.put(live, &vars("live")).unwrap();
        let (file_peak, _) = store.db_page_stats();
        store.forget(&keys).unwrap();
        // The forget worker records activity too: let it finish what the writes
        // queued, so that only the reads below count.
        assert!(store.flush_forgets(), "forget worker alive");

        // 1-byte gate: any freelist qualifies. Idle after two quiet ticks.
        let mut reclaimer = Reclaimer::new(
            Arc::clone(&store.conn),
            Arc::clone(&store.activity),
            1,
            2,
            reclaim_pace::DEFAULT_PACE,
        );

        // One read per tick holds reclaim off, on each read path alone: a path that
        // records no activity reaches the idle window within its own loop.
        for tick in 0..10 {
            assert!(store.try_get(live).unwrap().is_some());
            assert_eq!(reclaimer.tick(), None, "tick {tick}: try_get ignored");
        }
        for tick in 0..10 {
            let _ = store.try_get_cold(live).unwrap();
            assert_eq!(reclaimer.tick(), None, "tick {tick}: try_get_cold ignored");
        }
        // A read after a quiet tick starts the idle window again.
        assert_eq!(reclaimer.tick(), None, "one quiet tick is not idle");
        assert!(store.try_get(live).unwrap().is_some());
        assert_eq!(reclaimer.tick(), None, "the read was ignored");
        assert_eq!(
            reclaimer.tick(),
            None,
            "the read did not restart the window"
        );
        let file_during = store.db_page_stats().0;
        assert!(
            file_during >= file_peak,
            "reclaim must not run while foreground reads are active (peak={file_peak}, during={file_during})"
        );

        // Once reads stop too, the second quiet tick reclaims.
        assert!(
            reclaimer.tick().is_some(),
            "reclaim should run once the store is idle"
        );
        let file_after = store.db_page_stats().0;
        assert!(
            file_after < file_peak / 2,
            "the pass should shrink the file (peak={file_peak}, after={file_after})"
        );
        // The reclaimer shares the connection, so it goes first.
        drop(reclaimer);
        close_database(store);
        let _ = std::fs::remove_file(&path);
    }

    /// #2842: every foreground read path records activity on its own, so a
    /// regression in any single path (cold-only or pinned workloads) is caught
    /// independently of the others.
    #[test]
    fn each_read_path_records_activity_independently() {
        let store = Arc::new(VarSpillStore::open_with_params(None, u64::MAX, 60_000).unwrap());
        store.put(1, &vars("a")).unwrap();
        let count = |s: &VarSpillStore| s.activity.load(Ordering::Relaxed);

        let before = count(&store);
        let _ = store.try_get(1).unwrap();
        assert!(count(&store) > before, "try_get must record activity");

        let before = count(&store);
        let _ = store.try_get_cold(1).unwrap();
        assert!(count(&store) > before, "try_get_cold must record activity");

        // Pinned miss path (no preserved copy: falls through to the live row).
        let pin = store.pin_rows([1]);
        let before = count(&store);
        assert!(pin.try_get(1).unwrap().is_some());
        assert!(
            count(&store) > before,
            "RowPin::try_get miss must record activity"
        );

        let before = count(&store);
        let _ = pin.try_get_cold(1).unwrap();
        assert!(
            count(&store) > before,
            "RowPin::try_get_cold miss must record activity"
        );
    }

    #[test]
    fn forget_then_idle_reclaims_file_space_to_the_os() {
        // A file-backed store so we can observe the on-disk high-water shrink. The
        // reclaim gate is 1 byte (any freelist qualifies) and the idle window is
        // short so the background drainer fires quickly once we stop mutating.
        let dir = std::env::temp_dir();
        let path = dir.join(format!("varspill-reclaim-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);

        let store = VarSpillStore::open_with_params(Some(&path), 1, 100).unwrap();

        // Spill a batch large enough to grow the file well past its empty size.
        let big = "x".repeat(8 * 1024);
        let keys: Vec<Key> = (0..4000).collect();
        for &k in &keys {
            store.put(k, &vars(&big)).unwrap();
        }
        let (file_peak, live_peak) = store.db_page_stats();
        assert!(live_peak > 0 && file_peak > 0);

        // Terminal eviction frees the rows onto the freelist but does NOT reclaim
        // inline any more — the file still holds the high-water right after forget.
        store.forget(&keys).unwrap();
        let (file_right_after, live_after) = store.db_page_stats();
        assert!(
            live_after < live_peak / 4,
            "live bytes should collapse after forgetting the batch (peak={live_peak}, after={live_after})"
        );

        // Once the store goes quiet, the background reclaimer drains the freelist and
        // the file shrinks back toward the live set. Poll until it does (bounded).
        let mut file_after = file_right_after;
        for _ in 0..100 {
            std::thread::sleep(std::time::Duration::from_millis(50));
            file_after = store.db_page_stats().0;
            if file_after < file_peak / 2 {
                break;
            }
        }
        assert!(
            file_after < file_peak / 2,
            "background reclaim should shrink the file toward the live set once idle (peak={file_peak}, after={file_after})"
        );

        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn file_backed_store_disables_wal_autocheckpoint() {
        // Regression for the #287 50KB throughput regression: the forget worker's
        // cold-row DELETEs must never trigger SQLite's implicit 1000-page
        // wal_checkpoint, whose fsync (on the shared disk) inflates live raft-log
        // fsync ~7x. The store pins wal_autocheckpoint=0 so the WAL only truncates
        // off the hot path (idle reclaim + the size-gated forget-worker backstop).
        let dir = std::env::temp_dir();
        let path = dir.join(format!("varspill-noautockpt-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);

        let store = VarSpillStore::open_with_params(Some(&path), 1, 100).unwrap();
        let autockpt: i64 = store
            .conn
            .lock()
            .unwrap()
            .query_row("PRAGMA wal_autocheckpoint", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            autockpt, 0,
            "auto-checkpoint must be disabled on the hot path"
        );

        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    /// Frames in `path`'s WAL that a reader must search, read with a PASSIVE
    /// checkpoint on a fresh connection (its second column is the WAL size).
    fn wal_frames(path: &std::path::Path) -> i64 {
        let probe = Connection::open(path).unwrap();
        probe
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| r.get(1))
            .unwrap()
    }

    #[test]
    fn spill_writes_alone_keep_the_wal_bounded() {
        // #3188: with wal_autocheckpoint=0 the only checkpoints were driven by
        // *forgotten* keys. A backlog pre-create spills hundreds of thousands
        // of payloads and forgets none, so the WAL grew to gigabytes and every
        // spill read paid an O(WAL) `walFindFrame` search (59% of the 750k
        // drain's CPU). Spill writes must bound the WAL on their own.
        let dir = std::env::temp_dir();
        let path = dir.join(format!("varspill-walbound-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut store = VarSpillStore::open_with_params(Some(&path), 1, 100).unwrap();
        store.ckpt_write_bytes = 256 * 1024;
        store.wal_limit.store(1024 * 1024, Ordering::Relaxed);
        let mut vars = BTreeMap::new();
        vars.insert("payload".to_string(), Value::Str("x".repeat(10_000)));
        let rows: u64 = 2_000;
        for key in 0..rows {
            store.put(key, &vars).unwrap();
        }
        // The flush barrier orders after every checkpoint request queued so far.
        assert!(store.flush_forgets(), "forget worker alive");
        // One more write lets SQLite restart the fully checkpointed WAL.
        store.put(rows, &vars).unwrap();
        let frames = wal_frames(&path);
        // ~20 MB of payload is ~5,000 frames unbounded; a 256 KiB budget is
        // ~64 frames per checkpoint.
        assert!(
            frames < 500,
            "WAL holds {frames} frames after {rows} spill writes with no forgets"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    /// Peak WAL size of a spill-only backlog of `rows` payloads: the `-wal`
    /// file is reused in place after a restart and never shrinks without a
    /// TRUNCATE checkpoint, so its length is the high-water mark a spill read's
    /// `walFindFrame` search was exposed to during the whole pre-create.
    fn peak_wal_bytes_for_backlog(rows: u64, tag: &str) -> u64 {
        let path = std::env::temp_dir().join(format!(
            "varspill-walratchet-{tag}-{}.sqlite",
            std::process::id()
        ));
        let wal = path.with_extension("sqlite-wal");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        let mut store = VarSpillStore::open_with_params(Some(&path), 1, 100).unwrap();
        store.ckpt_write_bytes = 256 * 1024;
        store.wal_limit.store(1024 * 1024, Ordering::Relaxed);
        let mut vars = BTreeMap::new();
        vars.insert("payload".to_string(), Value::Str("x".repeat(10_000)));
        // `put` only queues work for the background worker, so without a
        // barrier the peak would also measure worker scheduling lag (#4070
        // review). Flush at a fixed write interval (~1 MB, a few checkpoint
        // budgets) to bound that lag. The barrier requests no checkpoint
        // itself, so disabled write-driven checkpoints still grow the WAL.
        //
        // Sample the size after every barrier (#4269): the WAL limit resets the
        // file, so its size at the end lands anywhere between empty and the
        // limit, and a near-empty small run made the 2x bound fail on a large
        // run that was itself bounded.
        let wal_len = || std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
        let mut peak = 0u64;
        for key in 0..rows {
            store.put(key, &vars).unwrap();
            if (key + 1) % 100 == 0 {
                assert!(store.flush_forgets(), "forget worker alive");
                peak = peak.max(wal_len());
            }
        }
        assert!(store.flush_forgets(), "forget worker alive");
        peak = peak.max(wal_len());
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        peak
    }

    #[test]
    fn spill_wal_peak_is_independent_of_backlog_size() {
        // #4067 cost ratchet: the 750k drain collapse (#3188) came from the
        // varspill WAL growing with the spilled backlog, which made every spill
        // read's `walFindFrame` search linear in backlog size, so the drain
        // cost per instance rose with the backlog (superlinear total cost above
        // the 600k regime). The backstop-scan ratchet in `journal.rs` cannot see
        // this mechanism. Pin the cost *shape*: quadrupling the spilled backlog
        // must not grow the peak WAL a reader searches. Without write-driven
        // checkpoints the peak scales ~4x here (~20 MB -> ~80 MB).
        let small = peak_wal_bytes_for_backlog(1_000, "small");
        let large = peak_wal_bytes_for_backlog(4_000, "large");
        assert!(
            small > 0,
            "the WAL was never written: the ratchet is vacuous"
        );
        // A WAL restart can be missed by one budget when a write overlaps a
        // checkpoint, so allow 2x plus slack; linear growth would be 4x.
        assert!(
            large <= 2 * small + 1024 * 1024,
            "peak WAL grew with the backlog: {small} bytes at 1k rows, {large} bytes at 4k \
             (spill reads pay an O(WAL) frame search, so drain cost goes superlinear)"
        );
    }

    #[test]
    fn sustained_rewrites_without_barriers_keep_the_wal_bounded() {
        // #4047: a 750k drain on 0.29.0 grew the varspill WAL to 14.6 GiB.
        // The drain rewrites spilled rows continuously from the engine actor
        // and never waits for the forget worker, so the write-driven PASSIVE
        // checkpoints (#3188) always overlap new commits and the WAL never
        // restarts. The tests above flush the worker every few writes, which
        // hides this. Here the writer never waits: the WAL must stay bounded
        // by the checkpoint budget, not by the total written.
        let path = std::env::temp_dir().join(format!(
            "varspill-walsustained-{}.sqlite",
            std::process::id()
        ));
        let wal = path.with_extension("sqlite-wal");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        let mut store = VarSpillStore::open_with_params(Some(&path), 1, 100).unwrap();
        store.ckpt_write_bytes = 256 * 1024;
        store.wal_limit.store(1024 * 1024, Ordering::Relaxed);
        let mut vars = BTreeMap::new();
        vars.insert("payload".to_string(), Value::Str("x".repeat(10_000)));
        // ~80 MB rewritten over a working set of 500 rows (~5 MB).
        let writes: u64 = 8_000;
        let mut peak = 0u64;
        for i in 0..writes {
            store.put(i % 500, &vars).unwrap();
            if i % 50 == 0 {
                peak = peak.max(std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0));
            }
        }
        peak = peak.max(std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0));
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        assert!(peak > 0, "the WAL was never written: the test is vacuous");
        // 64 budgets of headroom for worker lag; unbounded growth is ~80 MB.
        assert!(
            peak <= 16 * 1024 * 1024,
            "WAL peaked at {peak} bytes after {writes} unflushed rewrites with a 256 KiB budget"
        );
    }

    #[test]
    fn a_near_constant_reader_cannot_keep_the_wal_from_resetting() {
        // #4047 (0.29.0 diag run): all 274 PASSIVE checkpoints backfilled the
        // whole WAL (busy=0, done==frames) while it grew to 11.2 GiB. SQLite
        // only restarts a WAL opportunistically, on a write that finds no
        // reader holding a read mark, so readers that are almost always
        // mid-read starve the restart forever. The bound must not depend on
        // that luck. Here the store's capture reader is inside a read
        // transaction ~95% of the time, as captures are in a drain. (CI on
        // Linux: a reset that only waited on a busy handler still reached
        // 51 MB, so the reset must exclude the reader, not race it.)
        let path =
            std::env::temp_dir().join(format!("varspill-walreader-{}.sqlite", std::process::id()));
        let wal = path.with_extension("sqlite-wal");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        let mut store = VarSpillStore::open_with_params(Some(&path), 1, 100).unwrap();
        store.ckpt_write_bytes = 256 * 1024;
        store.wal_limit.store(1024 * 1024, Ordering::Relaxed);
        let mut vars = BTreeMap::new();
        vars.insert("payload".to_string(), Value::Str("x".repeat(10_000)));
        for key in 0..500u64 {
            store.put(key, &vars).unwrap();
        }
        let store = Arc::new(store);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let stop = Arc::clone(&stop);
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let reader = store.reader.as_ref().unwrap();
                let mut key = 0i64;
                while !stop.load(Ordering::Relaxed) {
                    {
                        // A capture read held open, as `read_live` does under
                        // the reader mutex, but stretched to 2 ms.
                        let conn = reader.lock().unwrap();
                        conn.execute_batch("BEGIN").unwrap();
                        let _: Option<String> = conn
                            .query_row("SELECT vars FROM spill WHERE key = ?1", [key % 500], |r| {
                                r.get(0)
                            })
                            .optional()
                            .unwrap();
                        std::thread::sleep(Duration::from_millis(2));
                        conn.execute_batch("COMMIT").unwrap();
                    }
                    std::thread::sleep(Duration::from_micros(100));
                    key += 1;
                }
            })
        };
        let writes: u64 = 8_000;
        let mut peak = 0u64;
        for i in 0..writes {
            store.put(i % 500, &vars).unwrap();
            if i % 50 == 0 {
                peak = peak.max(std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0));
            }
        }
        peak = peak.max(std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0));
        stop.store(true, Ordering::Relaxed);
        reader.join().unwrap();
        assert_eq!(
            store.wal_reset_busy.load(Ordering::Relaxed),
            0,
            "a WAL reset lost the checkpoint lock"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        assert!(peak > 0, "the WAL was never written: the test is vacuous");
        assert!(
            peak <= 16 * 1024 * 1024,
            "WAL peaked at {peak} bytes after {writes} rewrites beside a near-constant reader"
        );
    }

    #[test]
    fn a_forget_only_drain_beside_a_near_constant_reader_holds_the_wal_limit() {
        // #4047 (PR 4345 run-1798121293202): the WAL reached 839 MiB against a
        // 512 MiB bound in the drain, where forgets append the WAL frames and
        // nothing is written. Only spill writes checked the bound, and the
        // forget worker's own TRUNCATE ran without excluding the reader, so
        // captures starved it. Forgets must hold the limit as writes do.
        let path =
            std::env::temp_dir().join(format!("varspill-waldrain-{}.sqlite", std::process::id()));
        let wal = path.with_extension("sqlite-wal");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        let mut store = VarSpillStore::open_with_params(Some(&path), 0, 100).unwrap();
        store.ckpt_write_bytes = 64 * 1024;
        store.wal_limit.store(128 * 1024, Ordering::Relaxed);
        let rows: u64 = 4_000;
        let mut vars = BTreeMap::new();
        vars.insert("payload".to_string(), Value::Str("x".repeat(10_000)));
        for key in 0..rows {
            store.put(key, &vars).unwrap();
        }
        // No write-driven checkpoints in the drain: only forgets append.
        store.ckpt_write_bytes = u64::MAX;
        // #4419: start the drain from an empty WAL. A WAL reset that restarts
        // rather than truncates leaves the file at its old size and rewrites
        // it from the front, so a write phase can leave `start` anywhere up to
        // the limit and a drain that appends plenty never grows past it. After
        // a TRUNCATE any append grows the file. The write phase leaves
        // checkpoint requests queued, and a PASSIVE pass holds SQLite's
        // checkpoint lock without `conn`, so finish the queue and reset the way
        // production does: under the checkpointer mutex, so it cannot be busy.
        assert!(store.flush_forgets(), "forget worker alive");
        {
            let checkpointer = store.checkpointer.as_ref().unwrap().lock().unwrap();
            let busy =
                VarSpillStore::reset_wal(&checkpointer, &store.conn, store.reader.as_deref())
                    .unwrap();
            assert_eq!(busy, 0, "the WAL reset lost the checkpoint lock");
        }
        let start = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);
        assert_eq!(start, 0, "the WAL was not emptied before the drain");
        let store = Arc::new(store);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let stop = Arc::clone(&stop);
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let reader = store.reader.as_ref().unwrap();
                let mut key = 0i64;
                while !stop.load(Ordering::Relaxed) {
                    {
                        // A capture read held open, as `read_live` does under
                        // the reader mutex, but stretched to 2 ms.
                        let conn = reader.lock().unwrap();
                        conn.execute_batch("BEGIN").unwrap();
                        let _: Option<String> = conn
                            .query_row(
                                "SELECT vars FROM spill WHERE key = ?1",
                                [key % 4_000],
                                |r| r.get(0),
                            )
                            .optional()
                            .unwrap();
                        std::thread::sleep(Duration::from_millis(2));
                        conn.execute_batch("COMMIT").unwrap();
                    }
                    std::thread::sleep(Duration::from_micros(100));
                    key += 1;
                }
            })
        };
        let mut peak = 0u64;
        let mut key = 0u64;
        while key < rows {
            let batch: Vec<Key> = (key..(key + 100).min(rows)).collect();
            store.forget_async(&batch);
            assert!(store.flush_forgets(), "forget worker alive");
            peak = peak.max(std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0));
            key += 100;
        }
        stop.store(true, Ordering::Relaxed);
        reader.join().unwrap();
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        assert!(
            peak > start,
            "the drain never appended to the WAL: the test is vacuous"
        );
        assert!(
            peak <= 512 * 1024,
            "WAL peaked at {peak} bytes in a forget-only drain of {rows} rows (limit 128 KiB)"
        );
    }

    #[test]
    fn writers_bound_the_wal_while_the_forget_worker_is_behind() {
        // #4047 (PR 4345 head run): the budget counted payload bytes, but each
        // write appends whole pages (leaf, interior, pointer-map), so small
        // payloads sent checkpoint requests far too rarely and the WAL still
        // peaked at 1.4 GiB. Same busy reader, 100-byte payloads.
        // Original context (0.29.0 diag run): all 274 PASSIVE checkpoints backfilled the
        // whole WAL (busy=0, done==frames) while it grew to 11.2 GiB. SQLite
        // only restarts a WAL opportunistically, on a write that finds no
        // reader holding a read mark, so readers that are almost always
        // mid-read starve the restart forever. The bound must not depend on
        // that luck. Here the store's capture reader is inside a read
        // transaction ~95% of the time, as captures are in a drain. (CI on
        // Linux: a reset that only waited on a busy handler still reached
        // 51 MB, so the reset must exclude the reader, not race it.)
        let path =
            std::env::temp_dir().join(format!("varspill-walsmall-{}.sqlite", std::process::id()));
        let wal = path.with_extension("sqlite-wal");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        let mut store = VarSpillStore::open_with_params(Some(&path), 1, 100).unwrap();
        store.ckpt_write_bytes = 256 * 1024;
        store.wal_limit.store(1024 * 1024, Ordering::Relaxed);
        let mut vars = BTreeMap::new();
        vars.insert("payload".to_string(), Value::Str("x".repeat(100)));
        for key in 0..500u64 {
            store.put(key, &vars).unwrap();
        }
        // CI on Linux: fast small writes outran the worker's checkpoint
        // cycle (14 MB). Park the worker for the whole run: only the
        // writer-side WAL bound can hold the limit.
        let (parked, release) = store.fault_injection.arm_gate();
        store.forget_async(&[499]);
        parked.recv().unwrap();
        let store = Arc::new(store);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let stop = Arc::clone(&stop);
            let store = Arc::clone(&store);
            std::thread::spawn(move || {
                let reader = store.reader.as_ref().unwrap();
                let mut key = 0i64;
                while !stop.load(Ordering::Relaxed) {
                    {
                        // A capture read held open, as `read_live` does under
                        // the reader mutex, but stretched to 2 ms.
                        let conn = reader.lock().unwrap();
                        conn.execute_batch("BEGIN").unwrap();
                        let _: Option<String> = conn
                            .query_row("SELECT vars FROM spill WHERE key = ?1", [key % 500], |r| {
                                r.get(0)
                            })
                            .optional()
                            .unwrap();
                        std::thread::sleep(Duration::from_millis(2));
                        conn.execute_batch("COMMIT").unwrap();
                    }
                    std::thread::sleep(Duration::from_micros(100));
                    key += 1;
                }
            })
        };
        let writes: u64 = 20_000;
        let mut peak = 0u64;
        for i in 0..writes {
            store.put(i % 500, &vars).unwrap();
            if i % 50 == 0 {
                peak = peak.max(std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0));
            }
        }
        peak = peak.max(std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0));
        stop.store(true, Ordering::Relaxed);
        release.send(()).unwrap();
        reader.join().unwrap();
        assert_eq!(
            store.wal_reset_busy.load(Ordering::Relaxed),
            0,
            "a WAL reset lost the checkpoint lock"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&wal);
        assert!(peak > 0, "the WAL was never written: the test is vacuous");
        assert!(
            peak <= 4 * 1024 * 1024,
            "WAL peaked at {peak} bytes after {writes} rewrites of 100-byte payloads beside a near-constant reader"
        );
    }

    #[test]
    fn overlapping_writes_do_not_keep_the_wal_from_restarting() {
        // #3188 review: a write that starts before a PASSIVE checkpoint
        // finishes and commits after it leaves an uncheckpointed tail, and
        // SQLite restarts the WAL only once it is fully backfilled. Overlap
        // every checkpoint and the WAL must still stay bounded.
        let dir = std::env::temp_dir();
        let path = dir.join(format!("varspill-overlap-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut store = VarSpillStore::open_with_params(Some(&path), 0, 100).unwrap();
        store.ckpt_write_bytes = u64::MAX;
        let (passed_tx, passed_rx) = std::sync::mpsc::channel();
        *store.fault_injection.after_passive.lock().unwrap() = Some(passed_tx);
        let payload = format!("\"{}\"", "x".repeat(10_000));
        let rounds: i64 = 60;
        for round in 0..rounds {
            {
                let conn = store.conn.lock().unwrap();
                conn.execute_batch("BEGIN").unwrap();
                conn.execute(
                    "INSERT OR REPLACE INTO spill (key, vars) VALUES (?1, ?2)",
                    params![round, payload],
                )
                .unwrap();
                // Request the checkpoint mid-transaction and commit only
                // once its PASSIVE pass has finished: a deterministic overlap.
                store
                    .forget
                    .as_ref()
                    .unwrap()
                    .tx
                    .as_ref()
                    .unwrap()
                    .send(ForgetMsg::Checkpoint)
                    .unwrap();
                passed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                conn.execute_batch("COMMIT").unwrap();
            }
            assert!(store.flush_forgets(), "forget worker alive");
        }
        let frames = wal_frames(&path);
        // Each round writes ~3+ frames; unbounded that is hundreds.
        assert!(
            frames < 30,
            "WAL holds {frames} frames after {rounds} overlapped checkpoints"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn writes_overlapping_every_catch_up_attempt_do_not_starve_the_restart() {
        // #3188 review: a small write committed between measuring the gap and
        // taking `conn` on EVERY attempt must not make the worker give up the
        // catch-up, or the WAL never restarts under steady small writes.
        let dir = std::env::temp_dir();
        let path = dir.join(format!("varspill-starve-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut store = VarSpillStore::open_with_params(Some(&path), 0, 100).unwrap();
        store.ckpt_write_bytes = u64::MAX;
        let (passed_tx, passed_rx) = std::sync::mpsc::channel();
        *store.fault_injection.after_passive.lock().unwrap() = Some(passed_tx);
        let payload = format!("\"{}\"", "x".repeat(10_000));
        let rounds: i64 = 40;
        let mut key = 0_i64;
        for _ in 0..rounds {
            let mut first = true;
            // Overlap every attempt: each unlocked pass is followed by a
            // commit before the worker can take `conn`.
            for _ in 0..=LOCKED_CATCH_UP_ATTEMPTS {
                let conn = store.conn.lock().unwrap();
                conn.execute_batch("BEGIN").unwrap();
                conn.execute(
                    "INSERT OR REPLACE INTO spill (key, vars) VALUES (?1, ?2)",
                    params![key, payload],
                )
                .unwrap();
                key += 1;
                if first {
                    store
                        .forget
                        .as_ref()
                        .unwrap()
                        .tx
                        .as_ref()
                        .unwrap()
                        .send(ForgetMsg::Checkpoint)
                        .unwrap();
                    first = false;
                }
                let signalled = passed_rx.recv_timeout(Duration::from_millis(500)).is_ok();
                conn.execute_batch("COMMIT").unwrap();
                if !signalled {
                    break;
                }
            }
            assert!(store.flush_forgets(), "forget worker alive");
        }
        let frames = wal_frames(&path);
        assert!(
            frames < 30,
            "WAL holds {frames} frames after {rounds} checkpoints overlapped on every attempt"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn locked_catch_up_never_copies_a_bulk_write_committed_after_measuring() {
        // #3188 review: the gap is measured before `conn` is taken, so a write
        // larger than LOCKED_CATCH_UP_MAX_FRAMES can commit in between. The
        // locked pass must never be left to copy it.
        let dir = std::env::temp_dir();
        let path = dir.join(format!(
            "varspill-bulkoverlap-{}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let mut store = VarSpillStore::open_with_params(Some(&path), 0, 100).unwrap();
        store.ckpt_write_bytes = u64::MAX;
        let (passed_tx, passed_rx) = std::sync::mpsc::channel();
        *store.fault_injection.after_passive.lock().unwrap() = Some(passed_tx);
        // ~2 MB in one transaction: far more than 256 4 KiB frames.
        let payload = format!("\"{}\"", "x".repeat(2_000_000));
        for round in 0..3_i64 {
            {
                let conn = store.conn.lock().unwrap();
                conn.execute_batch("BEGIN").unwrap();
                conn.execute(
                    "INSERT OR REPLACE INTO spill (key, vars) VALUES (?1, ?2)",
                    params![round, payload],
                )
                .unwrap();
                store
                    .forget
                    .as_ref()
                    .unwrap()
                    .tx
                    .as_ref()
                    .unwrap()
                    .send(ForgetMsg::Checkpoint)
                    .unwrap();
                passed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                conn.execute_batch("COMMIT").unwrap();
            }
            assert!(store.flush_forgets(), "forget worker alive");
        }
        let gap = store.fault_injection.max_locked_gap.load(Ordering::Relaxed);
        assert!(
            gap <= LOCKED_CATCH_UP_MAX_FRAMES,
            "locked catch-up copied {gap} frames under the actor mutex"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn write_driven_checkpoint_does_not_take_the_actor_connection_mutex() {
        // #3188 review: the PASSIVE checkpoint must not hold `conn`, the mutex
        // the engine actor takes to spill (`put`/`put_cold`) and rehydrate
        // (`try_get`); otherwise foreground access waits on its page copy and
        // fsync. Hold `conn` across the bulk pass: it must still finish.
        let dir = std::env::temp_dir();
        let path = dir.join(format!("varspill-ckptlock-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut store = VarSpillStore::open_with_params(Some(&path), 0, 100).unwrap();
        store.ckpt_write_bytes = 1;
        let mut vars = BTreeMap::new();
        vars.insert("payload".to_string(), Value::Str("x".repeat(10_000)));
        for key in 0..50 {
            store.put(key, &vars).unwrap();
        }
        assert!(store.flush_forgets(), "forget worker alive");
        let (passed_tx, passed_rx) = std::sync::mpsc::channel();
        *store.fault_injection.after_passive.lock().unwrap() = Some(passed_tx);
        let guard = store.conn.lock().unwrap();
        // Queue a checkpoint while the actor's connection is held: the bulk
        // PASSIVE pass must finish without it. Only the short tail catch-up
        // after it takes `conn` (#3188 review).
        store.account_written(1);
        let passed = passed_rx.recv_timeout(Duration::from_secs(10));
        drop(guard);
        assert_eq!(
            passed,
            Ok(()),
            "bulk checkpoint blocked on the actor's connection mutex"
        );
        assert!(store.flush_forgets(), "forget worker alive");
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn forget_async_deletes_rows_off_thread_and_flush_makes_them_observable() {
        // A file-backed store spawns the background forget worker; `forget_async`
        // hands the deletes to it, and `flush_forgets` blocks until they land.
        let dir = std::env::temp_dir();
        let path = dir.join(format!("varspill-forget-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);

        let store = VarSpillStore::open_with_params(Some(&path), 0, 2000).unwrap();
        store.put(1, &vars("a")).unwrap();
        store.put(2, &vars("b")).unwrap();
        store.put(3, &vars("c")).unwrap();

        // Enqueue the forget; the actual DELETEs run on the worker thread.
        store.forget_async(&[1, 2]);
        // A flush barrier acks only after every batch queued before it is applied.
        assert!(store.flush_forgets(), "forget worker flushed");

        assert!(
            store.try_get(1).unwrap().is_none(),
            "async-forgotten row gone after flush"
        );
        assert!(
            store.try_get(2).unwrap().is_none(),
            "async-forgotten row gone after flush"
        );
        assert!(
            store.try_get(3).unwrap().is_some(),
            "untouched row survives"
        );

        // Empty slice is a cheap no-op (no message queued).
        store.forget_async(&[]);
        assert!(store.flush_forgets(), "forget worker flushed");

        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn forget_async_falls_back_to_sync_for_in_memory_stores() {
        // In-memory stores have no worker; `forget_async` must delete inline so
        // callers/tests observe the effect immediately, with no flush needed.
        let store = VarSpillStore::open(None).unwrap();
        store.put(5, &vars("x")).unwrap();
        store.forget_async(&[5]);
        assert!(
            store.try_get(5).unwrap().is_none(),
            "in-memory forget_async is synchronous"
        );
        // flush is a no-op when there is no worker.
        assert!(store.flush_forgets(), "forget worker flushed");
    }

    /// #1338 (rework of the reverted #1467): the orphan GC must enumerate the
    /// store in BOUNDED keyset pages — never materialize a whole table — so a
    /// large on-disk orphan backlog cannot exhaust startup memory. This seeds
    /// more than one [`FORGET_CHUNK`] page of orphans (plus live rows) and
    /// asserts every orphan is still reaped while the live rows survive.
    #[test]
    fn gc_orphans_streams_the_enumeration_in_bounded_pages() {
        let store = VarSpillStore::open(None).unwrap();
        // Live keys: retained by the sweep. Orphan keys: reaped. The two key
        // ranges are disjoint and interleave page boundaries so a broken filter
        // cannot pass by accident.
        let live: std::collections::BTreeSet<Key> = (0..64u64).map(|i| i * 2).collect();
        let orphans = FORGET_CHUNK + 137; // > 1 page, with a ragged tail page
        for &key in &live {
            store.put(key, &vars("live")).unwrap();
            store.put_cold(key, &snapshot_for(key)).unwrap();
        }
        for i in 0..orphans as u64 {
            let key = i * 2 + 1;
            store.put(key, &vars("orphan")).unwrap();
            store.put_cold(key, &snapshot_for(key)).unwrap();
        }

        let collected = store
            .gc_orphans(&live, &std::collections::BTreeSet::new(), 0)
            .expect("sweep succeeds");

        // Each orphan key held one row per table and each pass reaps its own
        // table's rows, so the count is the orphan ROWS (2 per key).
        assert_eq!(collected, 2 * orphans as u64, "every orphan row reaped");
        for &key in &live {
            assert!(
                store.try_get(key).unwrap().is_some(),
                "live spill row {key} survives"
            );
            assert!(
                store.try_get_cold(key).unwrap().is_some(),
                "live cold row {key} survives"
            );
        }
        for i in [0u64, 4097, 2 * (orphans as u64 - 1) + 1] {
            let key = i.min(2 * (orphans as u64 - 1) + 1) | 1;
            assert!(
                store.try_get(key).unwrap().is_none(),
                "orphan spill row {key} reaped"
            );
            assert!(
                store.try_get_cold(key).unwrap().is_none(),
                "orphan cold row {key} reaped"
            );
        }
        // The spill-reference set preserves a row even when its key is not live.
        let referenced: std::collections::BTreeSet<Key> = [999_991].into_iter().collect();
        store.put(999_991, &vars("legacy")).unwrap();
        let collected = store
            .gc_orphans(&live, &referenced, 0)
            .expect("sweep succeeds");
        assert_eq!(collected, 0, "nothing left to reap");
        assert!(
            store.try_get(999_991).unwrap().is_some(),
            "a spill-referenced row is preserved"
        );
    }

    /// #1479 review finding: the two GC passes protect DIFFERENT sets — a
    /// `spill` row is also kept for a `spill_referenced` key, a `cold` row is
    /// not — so the cold pass must delete from the cold table ONLY. A key that
    /// is spill-referenced but not live, with a row in BOTH tables (a legacy
    /// spilled instance that was also cold-spilled), must lose only its
    /// orphaned cold row: its spill payload is the only surviving copy of its
    /// variables and is protected.
    #[test]
    fn gc_orphans_cold_pass_preserves_a_spill_referenced_keys_spill_row() {
        let store = VarSpillStore::open(None).unwrap();
        let key = 777_777u64;
        // The key is in neither table's LIVE set, but its spill row is
        // referenced (a legacy snapshot's still-set `variables_spilled` flag).
        store.put(key, &vars("legacy")).unwrap();
        store.put_cold(key, &snapshot_for(key)).unwrap();
        let referenced: std::collections::BTreeSet<Key> = [key].into_iter().collect();

        let collected = store
            .gc_orphans(&std::collections::BTreeSet::new(), &referenced, 0)
            .expect("sweep succeeds");

        assert_eq!(collected, 1, "exactly the orphaned cold row is reaped");
        assert!(
            store.try_get_cold(key).unwrap().is_none(),
            "the orphaned cold row is reaped"
        );
        assert!(
            store.try_get(key).unwrap().is_some(),
            "the spill-referenced payload survives the cold pass (table-scoped deletion)"
        );
    }

    /// #1479 review finding: keys embed a 13-bit partition prefix and are
    /// persisted as `key as i64`, so partitions ≥ 4096 have keys ABOVE
    /// `i64::MAX` — negative in SQLite's signed ordering. The paged sweep must
    /// cover the full signed range (starting at `i64::MIN`), or every high
    /// partition's crash orphans are permanently skipped.
    #[test]
    fn gc_orphans_sweeps_high_partition_keys_beyond_i64_max() {
        use nanobpmn_engine_core::compose_key;

        let store = VarSpillStore::open(None).unwrap();
        // Partition 4096 is the first whose keys set the sign bit.
        let high_orphan = compose_key(4096, 7);
        let high_live = compose_key(4096, 8);
        assert!(
            (high_orphan as i64) < 0,
            "partition-4096 keys are negative as i64"
        );
        assert!((high_live as i64) < 0);
        // A low-partition orphan ahead of them in signed order, so the sweep
        // provably crosses the sign boundary.
        let low_orphan = 42u64;

        for &key in &[high_orphan, high_live, low_orphan] {
            store.put(key, &vars("x")).unwrap();
            store.put_cold(key, &snapshot_for(key)).unwrap();
        }
        let live: std::collections::BTreeSet<Key> = [high_live].into_iter().collect();

        // Sweep as partition 4096: its own high keys are in range, the
        // low-partition orphan is NOT (it is reaped by its own partition's
        // sweep, not this one).
        let collected = store
            .gc_orphans(&live, &std::collections::BTreeSet::new(), 4096)
            .expect("sweep succeeds");

        assert_eq!(
            collected, 2,
            "the high-partition orphan is reaped across the sign boundary (2 rows)"
        );
        assert!(
            store.try_get(high_orphan).unwrap().is_none(),
            "high-partition orphan spill row reaped"
        );
        assert!(
            store.try_get_cold(high_orphan).unwrap().is_none(),
            "high-partition orphan cold row reaped"
        );
        assert!(
            store.try_get(low_orphan).unwrap().is_some(),
            "the low-partition orphan is out of this sweep's partition scope"
        );
        assert!(
            store.try_get(high_live).unwrap().is_some(),
            "the high-partition live spill row survives"
        );
        assert!(
            store.try_get_cold(high_live).unwrap().is_some(),
            "the high-partition live cold row survives"
        );

        // Sweeping as partition 0 then reaps the low orphan.
        let collected = store
            .gc_orphans(
                &std::collections::BTreeSet::new(),
                &std::collections::BTreeSet::new(),
                0,
            )
            .expect("sweep succeeds");
        assert_eq!(collected, 2, "the low-partition orphan's 2 rows are reaped");
        assert!(store.try_get(low_orphan).unwrap().is_none());
        assert!(store.try_get_cold(low_orphan).unwrap().is_none());
    }

    /// #1479 review finding: with P hosted partitions sharing the store, a
    /// sweep that ENUMERATES both whole tables per partition does O(P × store)
    /// work while each partition's engine actor is fenced for its full sweep.
    /// The scan must be restricted to the sweeping partition's own key band
    /// (`[p << 51, (p+1) << 51)` as signed i64). This drives the bound
    /// directly: an orphan INSIDE the band is reaped while rows OUTSIDE it
    /// (another partition's) must come back byte-for-byte untouched — a
    /// whole-table enumeration would visit (and a cross-partition delete would
    /// reap) them.
    #[test]
    fn gc_orphans_enumeration_never_visits_rows_outside_the_partitions_key_band() {
        use nanobpmn_engine_core::compose_key;

        let store = VarSpillStore::open(None).unwrap();
        // Partition 1's band: an orphan (reaped) and a live key (kept).
        let own_orphan = compose_key(1, 5);
        let own_live = compose_key(1, 6);
        store.put(own_orphan, &vars("orphan")).unwrap();
        store
            .put_cold(own_orphan, &snapshot_for(own_orphan))
            .unwrap();
        store.put(own_live, &vars("live")).unwrap();
        store.put_cold(own_live, &snapshot_for(own_live)).unwrap();
        // Partition 0's band: rows a whole-table scan would visit and a
        // cross-partition delete would reap. They must come back byte-for-byte
        // untouched.
        let foreign = compose_key(0, 5);
        store.put(foreign, &vars("foreign")).unwrap();
        store.put_cold(foreign, &snapshot_for(foreign)).unwrap();

        let live: std::collections::BTreeSet<Key> = [own_live].into_iter().collect();
        let collected = store
            .gc_orphans(&live, &std::collections::BTreeSet::new(), 1)
            .expect("sweep succeeds");

        assert_eq!(collected, 2, "exactly the in-band orphan's 2 rows reaped");
        assert!(store.try_get(own_orphan).unwrap().is_none());
        assert!(store.try_get_cold(own_orphan).unwrap().is_none());
        assert!(
            store.try_get(own_live).unwrap().is_some(),
            "in-band live spill row survives"
        );
        assert!(
            store.try_get_cold(own_live).unwrap().is_some(),
            "in-band live cold row survives"
        );
        assert_eq!(
            store.try_get(foreign).unwrap(),
            Some(vars("foreign")),
            "the out-of-band row is byte-for-byte untouched (never enumerated, never deleted)"
        );
        assert!(
            store.try_get_cold(foreign).unwrap().is_some(),
            "the out-of-band cold row is untouched"
        );
    }

    /// #1467 finding (reworked in #1338): a SQLite failure while ENUMERATING the
    /// store's keys must be latched into `forget_faults` exactly like a delete
    /// failure — the documented contract ("never silent") covered deletes but
    /// the reverted implementation returned enumeration errors via `?` before
    /// reaching the fault recorder, leaving `forget_faults().error()` unset.
    /// Deterministic: dropping the `spill` table makes the enumeration query
    /// itself fail with a real SQLite error, no timing involved.
    #[test]
    fn gc_orphans_enumeration_error_is_latched_as_a_fault() {
        let store = VarSpillStore::open(None).unwrap();
        store.put(1, &vars("a")).unwrap();
        {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute("DROP TABLE spill", []).unwrap();
        }

        let err = store
            .gc_orphans(
                &std::collections::BTreeSet::new(),
                &std::collections::BTreeSet::new(),
                0,
            )
            .expect_err("enumerating a dropped table fails");
        assert!(
            store.forget_faults().error().is_some(),
            "the enumeration failure is latched as a fault (never silent)"
        );
        assert!(
            store.forget_faults().retained_keys().is_empty(),
            "no keys retained: no delete was attempted"
        );
        drop(err);
    }

    /// A minimal cold-row payload for key-seeding tests: a real
    /// [`InstanceSnapshot`] of a freshly created instance parked on a job
    /// (a start→end instance completes at once, leaving nothing Active to
    /// snapshot).
    fn snapshot_for(key: Key) -> nanobpmn_engine_core::InstanceSnapshot {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(
                ProcessBuilder::new("demo")
                    .start_event("s")
                    .service_task("w", "jt")
                    .end_event("e")
                    .connect("s", "w")
                    .connect("w", "e")
                    .build()
                    .expect("valid process"),
            ))
            .unwrap();
        let events = engine
            .apply_command(Command::create_instance("demo"))
            .unwrap();
        let inst = events.iter().find_map(|e| e.instance_key()).unwrap();
        let mut snapshot = engine.snapshot_instance(inst).expect("snapshot");
        snapshot.instance.key = key;
        snapshot
    }

    /// A fresh file-backed store in its own temp dir, for tests that need a
    /// second connection (an in-memory store has only one).
    fn file_store(tag: &str) -> (std::path::PathBuf, Arc<VarSpillStore>) {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-varspill-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = VarSpillStore::open(Some(&dir.join("var-spill.sqlite"))).unwrap();
        (dir, Arc::new(store))
    }

    // #3807: the off-actor snapshot writer reads every captured row through
    // its pin. It must not wait on the locks the engine actor takes to spill
    // or rehydrate (`conn`, `pins`): the writer used to hold both across each
    // row's SELECT, so a capture streaming hundreds of thousands of rows
    // starved the actor to ~10 ms a job and job acks timed out. Holding both
    // locks here stands in for the actor; a capture read must still finish.
    #[test]
    fn capture_reads_never_wait_on_the_actor_side_locks() {
        let (dir, store) = file_store("pin-locks");
        store.put(1, &vars("v1")).unwrap();
        store.put_cold(2, &cold_snapshot(2, "c1")).unwrap();
        let pin = store.pin_rows([1, 2]);
        let pins_guard = store.pins.lock().unwrap();
        let conn_guard = store.conn.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let spill = pin
                .try_get(1)
                .map(|v| v.and_then(|m| m.get("data").cloned()));
            let cold = pin.try_get_cold(2).map(|c| c.is_some());
            let _ = tx.send((spill, cold));
            pin
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(5));
        drop(conn_guard);
        drop(pins_guard);
        let pin = reader.join().unwrap();
        let (spill, cold) = got.expect("capture read blocked on the actor-side locks");
        assert_eq!(spill.unwrap(), Some(Value::Str("v1".to_string())));
        assert!(cold.unwrap());
        drop(pin);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // #3807: with the locks gone, an overwrite can land between the writer's
    // live read and its check of the pin's preserved copies. The actor
    // records the pre-image before its INSERT commits, so the preserved copy
    // must win and the capture still reads the row as of the capture.
    #[test]
    fn overwrite_between_live_read_and_preserved_check_reads_as_of_capture() {
        let data = |v: Option<BTreeMap<String, Value>>| v.and_then(|m| m.get("data").cloned());
        let (dir, store) = file_store("pin-race");
        store.put(1, &vars("v1")).unwrap();
        store.put(2, &vars("w1")).unwrap();
        let pin = store.pin_rows([1, 2]);
        // Overwrite AFTER the live read: the live read saw v1, but the check
        // finds the pre-image (also v1). Overwrite BEFORE the read (key 2):
        // the live read sees w2, and the pre-image w1 must win.
        store.put(2, &vars("w2")).unwrap();
        let hook_store = Arc::clone(&store);
        *store.after_live_read.lock().unwrap() = Some(Box::new(move |key| {
            if key == 1 {
                hook_store.put(1, &vars("v2")).unwrap();
            }
        }));
        assert_eq!(data(pin.try_get(1).unwrap()), Some(Value::Str("v1".into())));
        assert_eq!(data(pin.try_get(2).unwrap()), Some(Value::Str("w1".into())));
        *store.after_live_read.lock().unwrap() = None;
        assert_eq!(
            data(store.try_get(1).unwrap()),
            Some(Value::Str("v2".into()))
        );
        drop(pin);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
