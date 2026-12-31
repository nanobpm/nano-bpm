//! Raft configuration, snapshot tuning and replication bounds.

use super::*;

/// Default per-RPC AppendEntries deadline (`NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS`).
/// Single source for the peer fast-forward timeout invariant (#2094).
pub const DEFAULT_APPEND_ENTRIES_TIMEOUT_MS: u64 = 1_000;

pub(super) fn raft_env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Max concurrent Raft snapshot builds across all of a node's partitions
/// (`NANOBPMN_RAFT_SNAPSHOT_BUILD_CONCURRENCY`, default 2, floored at 1).
pub(super) fn snapshot_build_concurrency() -> u32 {
    raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_BUILD_CONCURRENCY", 2).clamp(1, 4096) as u32
}

/// Serialized-snapshot byte threshold above which a node is treated as being in the
/// "large state machine" window — a returning owner draining a deep reclaim backlog,
/// or a failover incumbent — that makes snapshot builds expensive
/// (`NANOBPMN_RAFT_RECOVERY_SNAPSHOT_BYTES`, default 32 MiB).
pub(super) fn snapshot_recovery_bytes_threshold() -> u64 {
    raft_env_u64("NANOBPMN_RAFT_RECOVERY_SNAPSHOT_BYTES", 32 * 1024 * 1024)
}

/// Snapshot-FILE byte ceiling for the oversize alert (#1488): when a partition's
/// current snapshot `.bin` on this replica exceeds this, the publish helper logs
/// a WARN naming the partition, the replica, and the size. This is the "cap/alert"
/// half of #100's residual scope — the #100 blowup wrote 8.4 GB follower
/// snapshots against a 435 KB leader snapshot of the same partition, and nothing
/// flagged it until the disk filled. The default (1 GiB) is ~2000x the healthy
/// per-partition snapshot size observed in that soak, so it fires only on a real
/// blowup, never on ordinary growth. `0` disables the WARN (the
/// `nanobpm_raft_snapshot_file_bytes` gauge is still published for a
/// Prometheus-side threshold alert).
/// (`NANOBPMN_RAFT_SNAPSHOT_ALERT_BYTES`, default 1 GiB.)
pub(super) fn snapshot_alert_bytes_threshold() -> u64 {
    raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_ALERT_BYTES", 1024 * 1024 * 1024)
}

/// Publish one partition's current snapshot-file size on this replica: the
/// per-partition/per-replica `nanobpm_raft_snapshot_file_bytes` gauge plus the
/// oversize WARN alert (#1488). Called on every local snapshot build and every
/// follower snapshot install, so both the leader's and the followers' snapshot
/// files carry a size series — an oversized snapshot on ONE replica of ONE
/// partition is then visible per-replica instead of hiding inside the
/// process-wide `raft_snapshot_bytes` last-write gauge.
pub(super) fn observe_snapshot_file_size(partition_id: u64, node_id: NodeId, bytes: u64) {
    crate::metrics::set_raft_snapshot_file_bytes(partition_id, node_id, bytes);
    let threshold = snapshot_alert_bytes_threshold();
    if threshold > 0 && bytes > threshold {
        tracing::warn!(
            target: super::LOG_TARGET,
            partition = partition_id,
            node = node_id,
            snapshot_bytes = bytes,
            threshold_bytes = threshold,
            "Raft snapshot file exceeds the alert threshold \
             (NANOBPMN_RAFT_SNAPSHOT_ALERT_BYTES): an oversized snapshot on one \
             replica of one partition is the #100 blowup signature — check for \
             follower snapshot divergence before the disk fills"
        );
    }
}

/// The single non-regression rule for snapshot publication (#1488 review):
/// returns the currently published snapshot iff it is strictly NEWER than
/// `candidate`, in which case publishing `candidate` would move the durable
/// recovery point backwards. Must be called under the snapshot publication
/// lock so the check and the publish are atomic.
pub(super) fn published_snapshot_supersedes(
    current: &Mutex<Option<StoredSnapshot>>,
    candidate: &SnapshotMeta<NodeId, BasicNode>,
) -> Option<StoredSnapshot> {
    current
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|cur| cur.meta().last_log_id > candidate.last_log_id)
        .cloned()
}

/// Reap every superseded snapshot artifact in `snapshot_dir` that is not the
/// CURRENT snapshot `keep` (#1488). `build_snapshot` and `install_snapshot`
/// unlink only the one file they directly replace, so any older artifact — a
/// pre-#1473 un-tagged `snap-<idx>.bin`, a same-generation file orphaned by a
/// crash between the file write and the durable-pointer write, or a
/// predecessor-generation file a late build/install left behind — accumulated
/// on the replica until a process restart swept it. Under a catch-up retry
/// loop those orphans are multi-GB each (the #100 follower blowup), so they are
/// reaped here, the moment a newer snapshot becomes current, rather than at
/// the next boot. Only recognized snapshot artifacts (`snap-*.bin` /
/// `snap-installed-*.bin`) are touched; the durable pointer and foreign files
/// are left alone, as is every path still registered in `in_flight` (a
/// concurrent build/install that has not yet published it). Best-effort: a
/// removal failure is logged, never fatal.
pub(super) fn reap_superseded_snapshots(
    snapshot_dir: &Path,
    keep: &Path,
    in_flight: &Mutex<std::collections::BTreeSet<PathBuf>>,
    partition_id: u64,
    node_id: NodeId,
) {
    let entries = match std::fs::read_dir(snapshot_dir) {
        Ok(entries) => entries,
        Err(e) => {
            tracing::warn!(
                target: super::LOG_TARGET,
                partition = partition_id,
                node = node_id,
                error = %e,
                "could not list the snapshot dir to reap superseded snapshots"
            );
            return;
        }
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path == keep {
            continue;
        }
        let ours = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.starts_with("snap-"))
            .unwrap_or(false);
        if !ours {
            continue;
        }
        // Registration precedes file creation, so a listed file a concurrent
        // build/install is still producing is always visible here.
        if in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&path)
        {
            continue;
        }
        match std::fs::remove_file(&path) {
            Ok(()) => {
                tracing::info!(
                    target: super::LOG_TARGET,
                    partition = partition_id,
                    node = node_id,
                    reaped = ?path,
                    "reaped a superseded Raft snapshot file"
                );
            }
            Err(e) => {
                tracing::warn!(
                    target: super::LOG_TARGET,
                    partition = partition_id,
                    node = node_id,
                    reaped = ?path,
                    error = %e,
                    "could not reap a superseded Raft snapshot file"
                );
            }
        }
    }
}

/// RAII registration of a snapshot file a build/install is still producing
/// (#1488): while alive, [`reap_superseded_snapshots`] skips the path. Dropped
/// on every exit path (success or error), so a failed build never pins a path.
pub(super) struct InFlightSnapshot {
    set: Arc<Mutex<std::collections::BTreeSet<PathBuf>>>,
    path: PathBuf,
}

impl InFlightSnapshot {
    pub(super) fn register(
        set: &Arc<Mutex<std::collections::BTreeSet<PathBuf>>>,
        path: &Path,
    ) -> Self {
        set.lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(path.to_path_buf());
        Self {
            set: Arc::clone(set),
            path: path.to_path_buf(),
        }
    }
}

impl Drop for InFlightSnapshot {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.path);
    }
}

/// Whether this node's resident state machine is currently large enough that its
/// snapshot builds are expensive (the returning-owner recovery window).
///
/// Keyed on the size of the last-built snapshot rather than a leadership signal:
/// `recovery_fsync_load_active` clears the instant a returning owner reclaims
/// leadership of its partitions, but the expensive build storm runs for the whole
/// time it then spends applying the deep reclaim backlog. The SM size directly
/// tracks that cost and self-releases as the backlog drains, so both the build
/// concurrency limiter (Fix B) and the cadence stretch (Fix C) engage exactly while
/// builds are large and disengage once the SM is back to its lean steady-state size.
pub fn snapshot_recovery_engaged() -> bool {
    crate::metrics::last_snapshot_bytes() as u64 >= snapshot_recovery_bytes_threshold()
}

/// Process-global limiter on concurrent snapshot builds (Fix B for the
/// returning-owner recovery notch).
///
/// A returning owner reclaims all its co-hosted partitions (e.g. 2,5,8,11) at once;
/// they cross their `LogsSinceLast` threshold together and call
/// [`build_snapshot`](PartitionStateMachine::build_snapshot) at nearly the same
/// instant. Each build does a blocking `serde_json` serialize + `sync_all` of a
/// large (~130 MB) state machine, so four fire simultaneously onto the one shared
/// disk and the fsync latency amplifies ~7x (≈96 ms un-contended → ≈711 ms under
/// 4-way contention), stalling the shared Raft-log fsync path and the
/// completion-paced admission servo. This semaphore caps how many build at once;
/// while the SM is large (see [`snapshot_recovery_engaged`]) a build takes the
/// *whole* pool (exclusive) so the co-hosted reclaim builds run strictly one at a
/// time.
pub(super) fn snapshot_build_sem() -> &'static tokio::sync::Semaphore {
    static SNAPSHOT_BUILD_SEM: std::sync::OnceLock<tokio::sync::Semaphore> =
        std::sync::OnceLock::new();
    SNAPSHOT_BUILD_SEM.get_or_init(new_snapshot_build_sem)
}

/// Constructs the snapshot-build semaphore, sized from
/// [`snapshot_build_concurrency`] — the one place its capacity is derived.
pub(super) fn new_snapshot_build_sem() -> tokio::sync::Semaphore {
    tokio::sync::Semaphore::new(snapshot_build_concurrency() as usize)
}

/// The per-partition snapshot cadence, in applied log entries, with a bounded
/// deterministic jitter so the partition replicas a single node hosts do not all
/// cross their snapshot threshold in the same instant.
///
/// Each partition's engine runs on its own single-threaded actor, and building a
/// snapshot briefly blocks that actor on an `O(working set)` `state.clone()` (the
/// serialize itself already runs off the actor, in `build_snapshot`). With a
/// uniform `LogsSinceLast(N)` every co-hosted partition reaches `N` at nearly the
/// same wall-clock time under steady load, so all of their engine actors stall
/// their creates/completes at once and aggregate throughput drops to a sharp
/// notch. Spreading the threshold by a per-partition-deterministic offset
/// staggers those clones so at most one or two partitions pause at a time — the
/// notch flattens into ripple.
///
/// The jitter is a percentage of the base (`NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT`,
/// default 25, capped at 90; `0` disables it for an exact base, which keeps tests
/// that pin a small `NANOBPMN_RAFT_SNAPSHOT_LOGS` deterministic). It is centered
/// on the base, so the average snapshot frequency — and thus the memory/IO vs
/// log-length trade-off — is unchanged.
pub(super) fn snapshot_logs_for_partition(partition_id: u64) -> u64 {
    let base = raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_LOGS", 5000).max(1);
    let pct = raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", 25).min(90);
    jitter_snapshot_logs(base, pct, partition_id)
}

/// The pure, env-free core of [`snapshot_logs_for_partition`]: offset `base` by a
/// bounded, per-partition-deterministic amount within `± base * pct%`, centered on
/// `base`. `pct == 0` returns `base` unchanged. Split out so the jitter's
/// properties (bounded, centered, deterministic, well-spread) are unit-testable
/// without touching process-wide env.
pub(super) fn jitter_snapshot_logs(base: u64, pct: u64, partition_id: u64) -> u64 {
    let base = base.max(1);
    let pct = pct.min(90);
    if pct == 0 {
        return base;
    }
    // ± this many entries around the base.
    let range = (base.saturating_mul(pct) / 100).max(1);
    // A Knuth multiplicative hash spreads consecutive partition ids evenly across
    // the whole [-range, +range] window, so neighbouring partitions (which a node
    // hosts as a contiguous block) land far apart rather than adjacent. The offset
    // arithmetic is done in i128 so it stays exact across the full u64 input
    // domain (a `base` near u64::MAX would overflow i64), then clamped back into
    // [1, u64::MAX].
    let span = range.saturating_mul(2).saturating_add(1);
    let hashed = partition_id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let offset = (hashed % span) as i128 - range as i128;
    (base as i128 + offset).clamp(1, u64::MAX as i128) as u64
}

/// The shared openraft tuning for a nanobpmn partition group: a brisk cadence so
/// elections settle quickly. All three timings are env-overridable for tuning
/// (read once at bootstrap, never in the hot path) — on a heavily contended box a
/// calmer cadence can avoid heartbeat-miss election churn, but the brisk defaults
/// are what the failover tests and the A/B benchmark are validated against. The
/// snapshot cadence is jittered per partition (see
/// [`snapshot_logs_for_partition`]) so co-hosted partitions do not snapshot in
/// lockstep.
pub(super) fn raft_config(partition_id: u64) -> Config {
    Config {
        heartbeat_interval: raft_env_u64("NANOBPMN_RAFT_HEARTBEAT_MS", 250),
        election_timeout_min: raft_env_u64("NANOBPMN_RAFT_ELECTION_MIN_MS", 500),
        election_timeout_max: raft_env_u64("NANOBPMN_RAFT_ELECTION_MAX_MS", 1000),
        // Snapshot every N applied log entries to compact the log (openraft
        // default 5000). Env-tunable so a deployment can trade snapshot frequency
        // (memory/IO) against log length, and so tests can force the snapshot
        // build/install path with a small threshold.
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(snapshot_logs_for_partition(
            partition_id,
        )),
        // Entries retained below the snapshot point for followers to catch up via
        // log replication instead of a full snapshot install. openraft's default
        // is 1000; under large variable payloads a single batched entry can be
        // >1 MB, so 1000 retained entries pin >1 GB per partition *even right
        // after a snapshot*. Env-tunable (`NANOBPMN_RAFT_KEEP_LOGS`) so a
        // large-payload deployment can shrink this floor — a lagging follower then
        // catches up from the (lean) snapshot, which for big payloads is cheaper
        // than shipping the retained log tail.
        max_in_snapshot_log_to_keep: raft_env_u64("NANOBPMN_RAFT_KEEP_LOGS", 1000),
        // Retention accelerator for the reclaim hand-off (ADR 0019): retain up to
        // this many extra already-snapshotted entries when a replication target is
        // behind, so a returning owner (added as a learner on rejoin) catches up by
        // STREAMING the retained tail instead of installing a full state-machine
        // snapshot — which under sustained load cannot finish inside the hand-off
        // catch-up window, so the transfer would otherwise only complete once load
        // eased. Bounded, so a stuck/dead target cannot pin the log without bound.
        // `0` disables it (pure `max_in_snapshot_log_to_keep` purging). Sized to
        // cover a realistic rejoin gap (downtime × per-partition write rate); under
        // large variable payloads a deployment should shrink it (each retained
        // entry can be ~1 MB), trading a snapshot install for retained-log memory.
        // (`NANOBPMN_RAFT_LAGGING_RETAIN`, default 400_000.)
        max_extra_log_to_keep_for_lagging: raft_env_u64("NANOBPMN_RAFT_LAGGING_RETAIN", 400_000),
        // Cap on entries coalesced into one AppendEntries RPC. openraft's default
        // is 300; combined with large (50 KB-variable) batched entries a single
        // catch-up RPC would carry hundreds of MB and blow the ~250 ms
        // AppendEntries timeout, so a lagging follower can never catch up and
        // replication collapses. Bounding entries-per-RPC (with the byte-bounded
        // entries from the propose batcher) keeps each AppendEntries shippable
        // within the timeout. Env-tunable (`NANOBPMN_RAFT_MAX_PAYLOAD_ENTRIES`).
        // Further clamped to the decoded-RPC cap (#2302 review).
        max_payload_entries: replication_bounds().payload_entries,
        // PER-CHUNK budget for an InstallSnapshot segment RPC. openraft's default
        // is a mere 200 ms, and because `send_snapshot_timeout` is 0 that same
        // value also bounds the FINAL segment — whose RPC only returns after the
        // receiver deserializes and applies the ENTIRE snapshot body
        // (PartitionStateMachine install_snapshot does a full serde_json read of
        // the resident engine state: every active process instance). For a large
        // state machine (millions of instances after a long-downtime rejoin under
        // load) that install takes seconds to tens of seconds, so the 200 ms
        // deadline elapses and openraft aborts + restarts the whole snapshot
        // forever (`InstallSnapshot RPC timed out: deadline has elapsed`,
        // request_id Snapshot(N) climbing) — the transfer never lands and a
        // returning owner can never catch up via snapshot install under load.
        //
        // We DON'T fix this with a bigger fixed guess (that rots as state grows).
        // The vendored snapshot transport derives the FINAL segment's deadline
        // from the snapshot SIZE: it budgets `ceil(snapshot_bytes / chunk_size)`
        // of THIS value, so the whole-install deadline auto-scales linearly with
        // the snapshot. This knob is therefore the per-chunk unit (transfer +
        // apply of one `snapshot_max_chunk_size` chunk); pick it generously (the
        // final install is slower per byte than raw transfer). Env-tunable.
        // (`NANOBPMN_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS`, 2s per chunk.)
        install_snapshot_timeout: raft_env_u64("NANOBPMN_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS", 2_000),
        // Per-RPC AppendEntries timeout, DECOUPLED from `heartbeat_interval`.
        // Upstream openraft times each AppendEntries out at one heartbeat (250ms
        // here), so a follower that is alive but momentarily busy — e.g. node18
        // just after it rejoins, simultaneously leading its own 4 partitions,
        // following the other 8, and draining a large catch-up — cannot ack in
        // time, and EVERY AppendEntries is aborted + re-sent. That retry storm
        // (thousands/sec, seen as `timeout after 250ms when AppendEntries 0->2`)
        // burns leader CPU and makes cluster throughput oscillate long after the
        // node is otherwise healthy. Keep fast heartbeats (quick failover) but
        // give each RPC a generous deadline so a loaded follower applies backlog
        // instead of thrashing. (`NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS`, 1s.)
        append_entries_timeout: raft_env_u64(
            "NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS",
            DEFAULT_APPEND_ENTRIES_TIMEOUT_MS,
        ),
        // Derived from the decoded-RPC cap so every JSON-encoded chunk fits
        // under it (#2302): a reduced `NANOBPMN_RAFT_MAX_RPC_BYTES` must never
        // reject the snapshot install a lagging follower depends on.
        snapshot_max_chunk_size: crate::raft_net::snapshot_chunk_bytes_for_cap(
            crate::raft_net::max_rpc_payload_bytes(),
        ),
        ..Default::default()
    }
}

/// Replication's AppendEntries requests (heartbeats and log entries) of this
/// process that were not answered by their deadline, in the Prometheus text
/// format. Counted where replication gives up, so unlike the log lines none can
/// be missing. The leadership check of a linearizable read sends its own
/// AppendEntries requests, which are not counted.
pub fn append_timeouts_prometheus_text() -> String {
    let (heartbeats, entries) = openraft::append_entries_timeouts();
    format!(
        "# HELP nanobpm_raft_append_timeouts_total AppendEntries requests sent by this node \
         for replication that were not answered by their deadline, by kind. Leadership checks \
         for linearizable reads are not counted.\n\
         # TYPE nanobpm_raft_append_timeouts_total counter\n\
         nanobpm_raft_append_timeouts_total{{kind=\"heartbeat\"}} {heartbeats}\n\
         nanobpm_raft_append_timeouts_total{{kind=\"entries\"}} {entries}\n"
    )
}

/// Per-partition live-log byte ceiling that drives a byte-based snapshot: when a
/// partition's non-purged log exceeds this, the compaction governor triggers a
/// snapshot regardless of the (entry-count) `LogsSinceLast` policy. The
/// entry-count cadence is blind to payload size — under 50 KB variables a batched
/// entry is ~1 MB, so 5000 entries is ~5 GB of log before a snapshot would
/// otherwise fire. Bounding by *bytes* keeps the committed log (and thus RSS)
/// bounded under large payloads. `0` disables the byte trigger.
/// (`NANOBPMN_RAFT_SNAPSHOT_BYTES`, default 128 MiB.)
pub(super) fn snapshot_bytes_threshold() -> i64 {
    raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_BYTES", 128 * 1024 * 1024) as i64
}

/// How often the compaction governor evaluates each partition for a byte-based or
/// quiescence-triggered snapshot. (`NANOBPMN_RAFT_COMPACT_TICK_MS`, default 5 s;
/// `0` disables the governor entirely.)
pub(super) fn compaction_tick_ms() -> u64 {
    raft_env_u64("NANOBPMN_RAFT_COMPACT_TICK_MS", 5000)
}

/// Upper bound on commands coalesced into a single Raft log entry. Caps per-entry
/// apply work and entry size; under a steady flood the batch fills toward this and
/// openraft's per-entry overhead is amortized across the whole batch.
pub(super) const MAX_PROPOSE_BATCH: usize = 1024;

/// Byte budget for a single coalesced Raft log entry, capping the propose
/// batcher in addition to [`MAX_PROPOSE_BATCH`] (a count). Under large variable
/// payloads (e.g. 50 KB/instance) a count-only batch of 1024 creates forms a
/// ~50 MB entry; openraft may then bundle several such entries into one
/// AppendEntries, whose transfer cannot finish within the ~250 ms RPC timeout —
/// replication collapses and (sharing the stream transport) starves client
/// traffic, wedging producers. Bounding the entry by bytes keeps each entry (and
/// thus each AppendEntries, with `max_payload_entries`) shippable in time. The
/// batch always contains its first admitted command, so a lone command over the
/// budget still makes progress; only a command over the cap-derived
/// `command_limit_bytes` (which could never replicate) is rejected. Env-tunable (`NANOBPMN_RAFT_MAX_ENTRY_BYTES`, default
/// 1 MiB).
///
/// Clamped (with `NANOBPMN_RAFT_MAX_PAYLOAD_ENTRIES`) to the decoded-RPC cap
/// (#2302 review) so every AppendEntries decodes on the follower.
pub(super) fn replication_bounds() -> crate::raft_net::ReplicationBounds {
    crate::raft_net::replication_bounds_for_cap(
        crate::raft_net::max_rpc_payload_bytes(),
        raft_env_u64("NANOBPMN_RAFT_MAX_ENTRY_BYTES", 1024 * 1024),
        raft_env_u64("NANOBPMN_RAFT_MAX_PAYLOAD_ENTRIES", 16),
    )
}

/// Refuses to start Raft over a durable log retaining an entry too large to
/// replicate under the configured RPC cap (e.g. after a restart with a
/// reduced `NANOBPMN_RAFT_MAX_RPC_BYTES`), with an actionable error rather
/// than a partition that silently cannot commit (#2302 review).
pub(super) fn refuse_unreplicable_retained_log(
    log_store: &crate::raft_logstore::RaftLogStore,
) -> anyhow::Result<()> {
    crate::raft_net::check_retained_entries_fit_cap(
        log_store.largest_retained_entry_bytes(),
        crate::raft_net::max_rpc_payload_bytes(),
    )
    .map_err(anyhow::Error::msg)
}

/// Admits `s` into the batch unless it alone exceeds `limit`: such a
/// command could never replicate under the RPC cap, so it is rejected to its
/// caller rather than appended (#2302 review). Returns its size if admitted.
///
/// The size is the command's EXACT serialized JSON length (never less than
/// `approx_bytes`): `approx_bytes` ignores some variants' payloads (deploys
/// carry whole models) and undercounts JSON escaping, so an estimate-based
/// guard would admit commands that make undecodable AppendEntries.
pub(super) fn admit_submission(mut s: Submission, limit: u64, subs: &mut Vec<Submission>) -> u64 {
    // #4020: a client command that outlived its queue deadline is never
    // proposed; it gets the retryable overload rejection instead of a late
    // success the client has already given up on.
    if s.dequeue_past_deadline() {
        s.reject(ProposeError::Overloaded);
        return 0;
    }
    let Some(bytes) = s.bytes() else {
        // Its waiter withdrew it at the deadline (#4043).
        s.reject(ProposeError::Overloaded);
        return 0;
    };
    if bytes > limit {
        s.reject(ProposeError::Other(format!(
            "command of ~{bytes} bytes exceeds the replicated command limit of {limit} bytes \
             (derived from NANOBPMN_RAFT_MAX_RPC_BYTES)"
        )));
        return 0;
    }
    subs.push(s);
    bytes
}

/// `true` iff `item` must be the only command in its Raft entry (#2387
/// review): a STAGED install batch, whose `Commit` re-emits its whole staged
/// unit (up to `MAX_STAGED_INSTALL_BYTES`) into one atomic journal frame. The
/// unit bound reserves headroom only for the entry's own bookkeeping, not for
/// arbitrary co-batched commands, so the batcher never coalesces it.
///
/// #2584 review: a signal broadcast and a fan-out continuation chunk are
/// each sized to the WHOLE per-entry emitted-bytes budget, and a
/// `ContinueFanout` re-reads its payload from stored state (so its own
/// command size says nothing about its output). Co-batching several of
/// them would sum their chunks into one atomic frame past the limit, so
/// each gets its own entry. Batching is a leader-local choice: followers
/// apply whatever entries they receive, so this needs no version gate.
///
/// #3428: `Journal::commit_raft_entry` exports a whole Raft entry as one
/// `ExportBatch`, and the exporter gate sees only the entry's final phase.
/// A `SetExportingPhase` therefore always gets its own entry, so every phase
/// boundary is a batch boundary (a pause never shares a batch with the
/// business events before or after it).
pub(super) fn needs_own_entry(item: &ReplicatedCommand) -> bool {
    match &item.command {
        Command::InstallDeployment { stage, .. } => !stage.is_publish(),
        Command::BroadcastSignal { .. }
        | Command::ContinueFanout { .. }
        | Command::SetExportingPhase { .. } => true,
        _ => false,
    }
}

/// Sound size of one replicated command for entry accounting: its exact
/// serialized length, floored by the `approx_bytes` estimate.
pub(super) fn submission_bytes(item: &ReplicatedCommand) -> u64 {
    serialized_len(item).max(item.approx_bytes())
}

/// The largest replicated command this node's batcher admits (#2284): the
/// same `command_limit_bytes` [`admit_submission`] enforces.
pub fn replicated_command_limit_bytes() -> u64 {
    replication_bounds().command_limit_bytes
}
