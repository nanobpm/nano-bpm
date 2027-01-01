//! The partition registry and compaction governor.

use super::*;

/// Log marker a node writes when its FIRST Raft partition is registered
/// ([`RaftRegistry::insert`] on an empty registry). The mixed-binary upgrade
/// harness (#2116) orders it against [`FIRST_TICK_LOG`] in a restarted
/// node's boot log, to prove the node ticked while its registry was empty.
pub const FIRST_REGISTRATION_LOG: &str = "raft registry: first partition registered";

/// Log marker a node's clock-tick loop writes on its FIRST tick, followed by
/// `path=<Raft|Local> registry_empty=<bool>` (#2116): the restarted-node check
/// asserts a Raft node's mid-bootstrap tick took the Raft path (#2054).
pub const FIRST_TICK_LOG: &str = "clock tick: first tick";

/// Test-only env gate (#2116): when set to `1`, [`hold_until_first_tick`]
/// blocks startup Raft bootstrap until the clock-tick loop has completed its
/// first tick ([`mark_first_tick`]), so the mixed-binary harness exercises the
/// empty-registry tick window deterministically instead of by scheduling luck.
pub const HOLD_REGISTRATION_ENV: &str = "NANOBPMN_TEST_HOLD_REGISTRATION_UNTIL_FIRST_TICK";

pub(super) static FIRST_TICK_DONE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
pub(super) static FIRST_TICK_NOTIFY: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Records that the clock-tick loop finished its first tick, releasing any
/// [`hold_until_first_tick`] waiter.
pub fn mark_first_tick() {
    FIRST_TICK_DONE.store(true, std::sync::atomic::Ordering::SeqCst);
    FIRST_TICK_NOTIFY.notify_waiters();
}

/// Waits for [`mark_first_tick`] iff [`HOLD_REGISTRATION_ENV`] is `1`; a
/// no-op otherwise (production never sets it).
pub async fn hold_until_first_tick() {
    if std::env::var(HOLD_REGISTRATION_ENV).as_deref() != Ok("1") {
        return;
    }
    tracing::info!(target: super::LOG_TARGET, "{HOLD_REGISTRATION_ENV}=1: holding Raft bootstrap until the first clock tick");
    loop {
        // Register interest before checking the flag so a concurrent
        // `notify_waiters` cannot be missed.
        let notified = FIRST_TICK_NOTIFY.notified();
        if FIRST_TICK_DONE.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        notified.await;
    }
}

/// The set of Raft groups this node hosts, keyed by partition id. A node hosts a
/// group for every partition it is a replica of; the falcon handler looks
/// up the target partition here to feed it an inbound RPC, and the write path
/// looks up the partition to propose through its leader. Empty by default — only
/// populated when per-partition Raft is enabled — so the non-Raft path is
/// untouched.
#[derive(Default)]
pub struct RaftRegistry {
    partitions: Mutex<BTreeMap<u64, Arc<RaftPartition>>>,
}

impl RaftRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Hosts `part`, keyed by its partition id.
    pub fn insert(&self, part: Arc<RaftPartition>) {
        super::debug_stall::watch(&part);
        let mut partitions = self.partitions.lock().unwrap_or_else(|e| e.into_inner());
        if partitions.is_empty() {
            tracing::info!(target: super::LOG_TARGET, "{FIRST_REGISTRATION_LOG} partition={}", part.partition_id);
        }
        partitions.insert(part.partition_id, part);
    }

    /// The hosted group for `partition`, if this node replicates it.
    pub fn get(&self, partition: u64) -> Option<Arc<RaftPartition>> {
        self.partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&partition)
            .cloned()
    }

    /// Stops hosting `partition` and returns its group (test seam for an
    /// unhosted partition, e.g. between boot recovery and hosting).
    #[doc(hidden)]
    pub fn remove_for_test(&self, partition: u64) -> Option<Arc<RaftPartition>> {
        self.partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&partition)
    }

    /// Whether this node hosts no Raft groups (the non-Raft default).
    pub fn is_empty(&self) -> bool {
        self.partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    /// A snapshot of every hosted partition, ordered by partition id. Used by the
    /// `/debug/raft` diagnostic endpoint to dump per-partition replication indices.
    pub fn all(&self) -> Vec<Arc<RaftPartition>> {
        let mut parts: Vec<Arc<RaftPartition>> = self
            .partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        parts.sort_by_key(|p| p.partition_id);
        parts
    }
}

/// Spawns the per-node **compaction governor**: a periodic task that compacts each
/// hosted partition's Raft log beyond what the entry-count `LogsSinceLast` policy
/// achieves, so committed memory stays bounded under large payloads *and* is
/// reclaimed at idle.
///
/// The entry-count snapshot cadence is blind to payload size and only fires while
/// entries are being applied. Under large variable payloads (~1 MB batched
/// entries) that leaves two gaps this governor closes:
///
/// - **Byte cadence:** when a partition's log above its last snapshot exceeds
///   [`snapshot_bytes_threshold`], trigger a snapshot now rather than waiting for
///   `LogsSinceLast` entries — bounding the committed log (hence RSS) by *bytes*.
/// - **Quiescence compaction:** when a partition stops applying (its
///   `last_applied` is unchanged across a tick) but still has an un-snapshotted
///   log tail, trigger a snapshot so an idle node truncates its payload-bearing
///   log instead of pinning it until the next write.
///
/// Triggering is idempotent (openraft coalesces a redundant request) and runs on
/// every member — leader *and* follower — because each compacts its own local log.
/// After the snapshot, openraft purges below `max_in_snapshot_log_to_keep`. A `0`
/// tick interval (`NANOBPMN_RAFT_COMPACT_TICK_MS=0`) disables the governor.
/// Pure decision for the compaction governor: given a partition's applied/snapshot
/// indices, its live log bytes, the byte threshold, and the `last_applied` observed
/// on the previous tick, decide whether to trigger a snapshot now.
///
/// `log_bytes` is the bytes ABOVE the last snapshot (the governor passes
/// [`RaftPartition::unsnapshotted_log_bytes`]), never the whole retained log:
/// the retained window below the snapshot is already compacted (#3404).
///
/// Triggers when there is an un-snapshotted log tail AND either the log has grown
/// past `byte_threshold` (byte cadence) or the partition applied nothing since the
/// previous tick (quiescence). Returns `false` when the log is already fully
/// snapshotted, so an idle-and-already-compacted partition is never re-triggered.
///
/// The governor does not call this blindly: [`compaction_precheck`] decides
/// first from cheap counters, so the log-scanning byte read only happens when
/// its answer can change the decision.
pub(crate) fn should_compact(
    last_applied: u64,
    snapshot: u64,
    log_bytes: i64,
    byte_threshold: i64,
    prev_applied: Option<u64>,
) -> bool {
    if last_applied.saturating_sub(snapshot) == 0 {
        return false;
    }
    let over_bytes = byte_threshold > 0 && log_bytes >= byte_threshold;
    let quiescent = prev_applied == Some(last_applied);
    over_bytes || quiescent
}

/// What the compaction governor must do for a partition this tick, decided
/// from cheap inputs only (no log scan).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompactionPrecheck {
    /// No snapshot: fully snapshotted, or the byte trigger cannot fire.
    Skip,
    /// Snapshot now (quiescent with an un-snapshotted tail).
    Trigger,
    /// Only the bytes above the snapshot can decide: read them, then ask
    /// [`should_compact`].
    ReadTailBytes,
}

/// Pure precheck for the compaction governor (#3404 review). Reading the bytes
/// above the snapshot walks the log under the lock appends hold while syncing,
/// so it is only asked for when it can change the answer: there is an
/// un-snapshotted tail, the partition is not quiescent (quiescence triggers
/// regardless of bytes), the byte trigger is enabled, and the whole live log
/// (`total_log_bytes`, an O(1) counter and an upper bound on the tail) reaches
/// the threshold.
pub(crate) fn compaction_precheck(
    last_applied: u64,
    snapshot: u64,
    total_log_bytes: i64,
    byte_threshold: i64,
    prev_applied: Option<u64>,
) -> CompactionPrecheck {
    if last_applied.saturating_sub(snapshot) == 0 {
        return CompactionPrecheck::Skip;
    }
    if prev_applied == Some(last_applied) {
        return CompactionPrecheck::Trigger;
    }
    if byte_threshold <= 0 || total_log_bytes < byte_threshold {
        return CompactionPrecheck::Skip;
    }
    CompactionPrecheck::ReadTailBytes
}

pub fn spawn_compaction_governor(registry: Arc<RaftRegistry>) {
    let tick_ms = compaction_tick_ms();
    if tick_ms == 0 {
        return;
    }
    let byte_threshold = snapshot_bytes_threshold();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(tick_ms));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Per-partition `last_applied` observed on the previous tick, to detect
        // quiescence (a partition that applied nothing since last tick).
        let mut prev_applied: BTreeMap<u64, u64> = BTreeMap::new();
        loop {
            interval.tick().await;
            for part in registry.all() {
                let pid = part.partition_id;
                let (last_applied, snapshot) = part.compaction_indices();
                let was = prev_applied.insert(pid, last_applied);
                let trigger = match compaction_precheck(
                    last_applied,
                    snapshot,
                    part.log_bytes(),
                    byte_threshold,
                    was,
                ) {
                    CompactionPrecheck::Skip => false,
                    CompactionPrecheck::Trigger => true,
                    CompactionPrecheck::ReadTailBytes => should_compact(
                        last_applied,
                        snapshot,
                        part.unsnapshotted_log_bytes(),
                        byte_threshold,
                        was,
                    ),
                };
                if trigger {
                    // Best-effort: a redundant or in-flight trigger is a no-op, and
                    // a transient error (e.g. mid-election) is retried next tick.
                    let _ = part.raft.trigger().snapshot().await;
                }
            }
        }
    });
}
