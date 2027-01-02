//! The partition state machine and its snapshot builder.

use super::*;

/// Metadata held by the Raft state machine: the last applied log id and
/// membership. The materialized engine state itself lives on the partition's
/// [`DeepthiHandle`] (driven by [`apply`](RaftStateMachine::apply)) and is
/// captured on demand for snapshots, so the state machine retains no event
/// history of its own.
pub(super) struct SmMeta {
    partition_id: u64,
    last_applied: Option<LogId>,
    last_membership: StoredMembership,
}

impl SmMeta {
    /// The membership of the last applied membership entry.
    pub(super) fn last_membership(&self) -> &StoredMembership {
        &self.last_membership
    }
}

#[cfg(test)]
impl SmMeta {
    /// Test hook: the last applied entry.
    pub(crate) fn last_applied(&self) -> Option<LogId> {
        self.last_applied
    }

    /// Test hook: seeds the last applied entry.
    pub(crate) fn set_last_applied(&mut self, last_applied: Option<LogId>) {
        self.last_applied = last_applied;
    }

    /// Test hook: seeds the membership.
    pub(crate) fn set_last_membership(&mut self, membership: StoredMembership) {
        self.last_membership = membership;
    }
}

/// A one-shot test hook.
#[cfg(test)]
type TestHook = Box<dyn FnOnce() + Send>;

/// The Raft state machine for one partition. Committed commands are applied to
/// the partition's [`DeepthiHandle`] — the *same* single-writer engine actor the
/// rest of the server reads, dispatches jobs from, and runs timers on — so the
/// replicated log and the served state share one materialized copy. Wrapped in
/// an `Arc` so openraft can share it with the snapshot builder.
pub struct PartitionStateMachine {
    /// The partition's engine actor: `apply` forwards each committed command to
    /// it. Held outside the metadata `Mutex` so `apply` can `.await` the engine
    /// round-trip without holding a std lock across the await point.
    engine: DeepthiHandle,
    inner: Arc<Mutex<SmMeta>>,
    snapshot_idx: AtomicU64,
    /// Monotonic sequence for uniquely naming in-flight received snapshot files
    /// (one partition can receive successive snapshots over its lifetime).
    recv_idx: AtomicU64,
    current_snapshot: Mutex<Option<StoredSnapshot>>,
    /// Bumped each time a locally BUILT snapshot is published as current
    /// (#2241, read by `RaftPartition::compact_to_applied`).
    published_builds: Arc<AtomicU64>,
    /// The halt seam shared with this member's partition handle (#4497): once
    /// halted, an install that has not published refuses to publish.
    halt: Arc<super::halt::SmHalt>,
    /// Records the log purge an install deferred once it has published
    /// (#4497). Unset for a member whose log is in memory.
    deferred_purge: std::sync::OnceLock<crate::raft_logstore::DeferredPurge>,
    /// Snapshot files a build or install is still writing / promoting and has
    /// not yet published (#1488). [`reap_superseded_snapshots`] never removes a
    /// path in this set, so an install's prompt reap cannot delete the file a
    /// concurrent DETACHED `build_snapshot` is mid-writing (or an install's
    /// promoted-but-unpublished file) out from under it. Registered via
    /// [`InFlightSnapshot`] BEFORE the file exists, removed on drop.
    in_flight_snapshots: Arc<Mutex<std::collections::BTreeSet<PathBuf>>>,
    /// Directory holding this partition's snapshot files (both the current cached
    /// snapshot and transient incoming ones). Created on construction.
    snapshot_dir: PathBuf,
    /// This partition's crash-durable divergence marker (#1691), resolved once
    /// at construction by the canonical [`divergence_marker_path`].
    marker: PathBuf,
    /// The engine journal's durable dir the marker was resolved from (kept so
    /// a continuation member re-resolves the identical path).
    journal_durable_dir: Option<PathBuf>,
    /// Recovery-only mode (#1701): set by
    /// [`RaftPartition::bootstrap_recovery_receiver`] for a member booted over a
    /// divergence-marked partition. While set, every entry `apply` is refused
    /// BEFORE it touches the engine (the local, known-diverged state is never
    /// extended) and only a leader `InstallSnapshot` is accepted. Cleared only
    /// once that snapshot is adopted, checkpointed as the journal's recovery
    /// base AND the crash-durable marker is cleared — after which the member
    /// continues as a normal replica.
    recovering: Arc<AtomicBool>,
    /// This node's id, for metrics and logs.
    node_id: NodeId,
    /// Test-only barrier (#1405): signalled by an adoption the instant it is
    /// about to wait on the checkpoint permit, so a test can deterministically
    /// observe that adoption reached the wait BEFORE touching the engine.
    #[cfg(test)]
    adoption_permit_waiting: Arc<tokio::sync::Notify>,
    /// Test-only: runs once, between choosing the current snapshot and opening
    /// its body.
    #[cfg(test)]
    before_snapshot_open: Mutex<Option<TestHook>>,
    /// Test-only: runs once, just before the current snapshot is replaced.
    #[cfg(test)]
    before_snapshot_replaced: Mutex<Option<TestHook>>,
    /// The engine lifecycle epoch this member was constructed in (#1473). Every
    /// engine-touching operation (apply, snapshot capture/build/install) enters
    /// the engine's single lifecycle lock SHARED with this epoch
    /// ([`DeepthiHandle::lifecycle_enter`]) and is refused once the epoch has
    /// been retired by [`RaftPartition::retire`] — one lock for the whole class
    /// of "predecessor work races retirement / engine reuse", instead of a
    /// bespoke fence per operation.
    epoch: u64,
    /// Recent chain digests + divergence latch (ADR 0066 slice 5, #1664).
    digest: DigestLedger,
    /// Monotonic generation of this state machine's snapshot file names
    /// (#1473). Derived from the durable snapshot pointer's file name at
    /// construction, so a member that REOPENS a durable snapshot directory
    /// continues in a strictly newer generation than every member that ran
    /// before it — a late predecessor build/install can then never collide
    /// with (or be mistaken for) a successor's artifact on the shared dir.
    generation: u64,
}

impl PartitionStateMachine {
    pub(super) fn new(
        engine: DeepthiHandle,
        partition_id: u64,
        snapshot_dir: PathBuf,
        journal_durable_dir: Option<PathBuf>,
        node_id: NodeId,
    ) -> std::io::Result<Self> {
        std::fs::create_dir_all(&snapshot_dir)?;
        // Restore from the durable current-snapshot pointer if one is present.
        // Once the log has been compacted (openraft persists a `last_purged`
        // marker and drops the covered entries), the snapshot is the ONLY source
        // for the purged prefix; deleting it here — as this used to
        // unconditionally do — bricks the partition on restart (it fails to host
        // with a degenerate `[0, N)` log read; see [`PersistedSnapshotPtr`]). So
        // keep the pointed-at snapshot, adopt its applied metadata, and garbage
        // collect only the OTHER (stale / orphan `incoming-*`) snapshot files.
        // Make the pointer (and the rename that published it) durable BEFORE
        // trusting it: a pointer visible after a restart may still be only in
        // the page cache if its publication's directory sync failed. Deleting
        // the other snapshot (or letting Raft purge logs) on such a pointer
        // could leave no recovery point after a later crash, so fail startup
        // closed when the sync fails (#3925 review).
        sync_dir(&snapshot_dir)?;
        let restored = read_snapshot_ptr(&snapshot_dir);
        let keep = restored.as_ref().map(|s| s.path().to_path_buf());
        if let Ok(entries) = std::fs::read_dir(&snapshot_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if keep.as_deref() == Some(path.as_path()) {
                    continue;
                }
                let ours = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(|n| n.starts_with("snap-") || n.starts_with("incoming-"))
                    .unwrap_or(false);
                if ours {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        if restored.is_none() {
            // No durable snapshot: the pointer (if any) is dead — drop it so a
            // later successful build writes a clean one.
            let _ = std::fs::remove_file(snapshot_ptr_path(&snapshot_dir));
        }
        let (last_applied, last_membership) = restored
            .as_ref()
            .map(|s| (s.meta().last_log_id, s.meta().last_membership.clone()))
            .unwrap_or_else(|| (None, StoredMembership::default()));
        // The generation this member's snapshot file names continue in (#1473):
        // one past the restored artifact's generation, so a member reopening a
        // durable snapshot dir never reuses a name a predecessor generation may
        // still have in flight. A fresh dir (or a pre-#1473 un-tagged pointer)
        // starts at generation 1.
        // Bind this member to the engine's CURRENT lifecycle epoch (#1473): a
        // successor is always constructed after its predecessor's retirement
        // bumped the epoch, so the two can never both be admitted.
        let epoch = engine.lifecycle_epoch();
        let generation = restored
            .as_ref()
            .and_then(|s| {
                s.path()
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(snapshot_generation_of)
            })
            .map(|g| g + 1)
            .unwrap_or(1);
        Ok(Self {
            engine,
            inner: Arc::new(Mutex::new(SmMeta {
                partition_id,
                last_applied,
                last_membership,
            })),
            snapshot_idx: AtomicU64::new(0),
            recv_idx: AtomicU64::new(0),
            current_snapshot: Mutex::new(restored),
            published_builds: Arc::default(),
            halt: Arc::default(),
            deferred_purge: std::sync::OnceLock::new(),
            in_flight_snapshots: Arc::default(),
            marker: divergence_marker_path(
                journal_durable_dir.as_deref(),
                &snapshot_dir,
                partition_id,
            ),
            journal_durable_dir,
            recovering: Arc::default(),
            snapshot_dir,
            node_id,
            #[cfg(test)]
            adoption_permit_waiting: Arc::default(),
            #[cfg(test)]
            before_snapshot_open: Mutex::default(),
            #[cfg(test)]
            before_snapshot_replaced: Mutex::default(),
            epoch,
            generation,
            digest: DigestLedger::default(),
        })
    }

    /// The partition this state machine replicates.
    pub(super) fn partition_id(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .partition_id
    }

    /// This partition's crash-durable divergence marker (#1691).
    pub(super) fn marker(&self) -> &Path {
        &self.marker
    }

    /// A unique per-process, per-partition snapshot directory under the system
    /// temp dir, for in-memory deployments and tests that have no durable log dir
    /// to anchor snapshots to.
    pub(super) fn temp_snapshot_dir(partition_id: u64) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        // A process-wide sequence makes the name unique by construction: the
        // wall clock alone collides on hosts with microsecond resolution
        // (macOS), so two members created in the same tick shared — and one's
        // cleanup deleted — the other's snapshot dir.
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "{RAFT_SNAPSHOT_DIR_PREFIX}{}-p{partition_id}-{nanos}-{seq}",
            std::process::id()
        ))
    }

    /// Arms (or disarms) recovery mode (#1701). Must run BEFORE openraft can
    /// call `apply`, so a recovering member never applies against a
    /// half-restored engine.
    pub(super) fn set_recovering(&self, recovering: bool) {
        self.recovering.store(recovering, Ordering::SeqCst);
    }

    /// The shared recovery flag, for the partition's catch-up watcher (which
    /// clears it once the member has caught up with the leader's commit).
    /// `pub(super)`: only the `raft` module tree may clear recovery, so no
    /// caller elsewhere in the crate can let a recovery-only replica apply
    /// logs early.
    pub(super) fn recovering_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.recovering)
    }

    /// A handle to this member's chain-digest ledger (shared, not a copy).
    pub(crate) fn digest_ledger(&self) -> DigestLedger {
        self.digest.clone()
    }

    /// The shared counter of published snapshot builds. `pub(super)`:
    /// `compact_to_applied` treats an increment as proof a fresh snapshot was
    /// published, so only the `raft` module tree may hold the writable counter.
    pub(super) fn published_builds(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.published_builds)
    }

    /// Test hook: the snapshot directory.
    #[cfg(test)]
    pub(crate) fn snapshot_dir(&self) -> &Path {
        &self.snapshot_dir
    }

    /// Test hook: the published current-snapshot cache.
    #[cfg(test)]
    pub(super) fn current_snapshot(&self) -> &Mutex<Option<StoredSnapshot>> {
        &self.current_snapshot
    }

    /// Test hook: the applied-state metadata.
    #[cfg(test)]
    pub(super) fn meta(&self) -> &Mutex<SmMeta> {
        &self.inner
    }

    /// Test hook: the in-flight snapshot registry.
    #[cfg(test)]
    pub(crate) fn in_flight_snapshots(&self) -> &Mutex<std::collections::BTreeSet<PathBuf>> {
        &self.in_flight_snapshots
    }

    /// Test hook: the adoption-permit wait notifier.
    #[cfg(test)]
    pub(crate) fn adoption_permit_waiting(&self) -> &tokio::sync::Notify {
        &self.adoption_permit_waiting
    }

    /// Test hook: runs `hook` once, just before the current snapshot's body is
    /// next opened.
    #[cfg(test)]
    pub(crate) fn before_next_snapshot_open(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .before_snapshot_open
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(hook));
    }

    /// Test hook: runs `hook` once, just before the current snapshot is next
    /// replaced.
    #[cfg(test)]
    pub(crate) fn before_next_snapshot_replacement(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .before_snapshot_replaced
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(hook));
    }

    /// Test hook: whether the member is in recovery mode.
    #[cfg(test)]
    pub(crate) fn is_recovering(&self) -> bool {
        self.recovering.load(Ordering::SeqCst)
    }

    /// Binds the durable log store whose install-time purge waits for this
    /// member's snapshot publication (#4497).
    pub(super) fn bind_log_store(&self, log: &crate::raft_logstore::RaftLogStore) {
        let _ = self.deferred_purge.set(log.deferred_purge());
    }

    /// The applied metadata, shared with the partition handle.
    pub(super) fn meta_handle(&self) -> Arc<Mutex<SmMeta>> {
        Arc::clone(&self.inner)
    }

    /// The halt seam shared with the partition handle (#4497).
    pub(super) fn halt_handle(&self) -> Arc<super::halt::SmHalt> {
        Arc::clone(&self.halt)
    }

    /// What [`RaftPartition`] needs to retire this member (#1473): the engine
    /// whose lifecycle lock it takes, the epoch this member is bound to, and
    /// the snapshot directory (reclaimed when volatile).
    pub(super) fn retirement_handles(&self) -> (DeepthiHandle, u64, PathBuf) {
        (self.engine.clone(), self.epoch, self.snapshot_dir.clone())
    }

    /// Enters the engine lifecycle lock SHARED for this member (#1473), or
    /// `None` when the member has been retired. Hold the guard for the whole
    /// engine-touching operation: retirement cannot complete while it is held,
    /// and the epoch cannot change under it.
    pub(super) async fn enter_lifecycle(&self) -> Option<LifecycleShared> {
        self.engine.lifecycle_enter(self.epoch).await
    }

    /// Whether this member's lifecycle epoch has been retired (non-blocking
    /// probe; authoritative checks go through [`Self::enter_lifecycle`]).
    pub(super) fn is_retired(&self) -> bool {
        self.engine.lifecycle_epoch() != self.epoch
    }

    /// The typed refusal every lifecycle-fenced operation returns once its
    /// member is retired (#1473).
    pub(super) fn retired_error(
        subject: ErrorSubject<RaftConfig>,
        verb: ErrorVerb,
        what: &str,
    ) -> StorageError {
        StorageError::from_io_error(
            subject,
            verb,
            std::io::Error::other(format!(
                "refusing to {what}: the state machine was retired (its engine lifecycle \
                 epoch ended) (#1473)"
            )),
        )
    }

    /// [`new`](Self::new) with a fresh temp snapshot directory. Used by the
    /// in-memory (volatile-log) bootstraps and the unit tests.
    #[cfg(test)]
    pub(super) fn new_temp(engine: DeepthiHandle, partition_id: u64) -> std::io::Result<Self> {
        Self::new(
            engine,
            partition_id,
            Self::temp_snapshot_dir(partition_id),
            None,
            0,
        )
    }

    /// Test-only continuation member (#1488 review regression): a second SM on
    /// the SAME snapshot dir that shares this member's receive epoch — its
    /// `recv_idx` (so its receive file names continue this member's sequence)
    /// and its in-flight set (so a receive this member has in flight is
    /// registered for the continuation's constructor sweep too). Models a
    /// detached build openraft queued on a rebuilt member while a receive is
    /// still streaming.
    #[cfg(test)]
    pub(super) fn new_continuation_for_test(&self, engine: DeepthiHandle) -> std::io::Result<Self> {
        let mut member = Self::new(
            engine,
            self.partition_id(),
            self.snapshot_dir.clone(),
            self.journal_durable_dir.clone(),
            self.node_id,
        )?;
        member.recv_idx = AtomicU64::new(self.recv_idx.load(Ordering::Relaxed));
        member.in_flight_snapshots = Arc::clone(&self.in_flight_snapshots);
        Ok(member)
    }

    /// Restore the engine to the state captured by the durable current snapshot,
    /// if any. Called once at boot (from
    /// [`bootstrap_member`](RaftPartition::bootstrap_member)) BEFORE the openraft
    /// [`Raft`](openraft::Raft) is constructed, so the state machine already
    /// carries the snapshot's applied metadata (adopted in [`new`](Self::new))
    /// and openraft only has to replay the post-snapshot log tail on top. A no-op
    /// when there is no durable snapshot (the unpurged log replays in full, the
    /// original recovery path).
    ///
    /// A VOLATILE-log member (a fresh receiver) boots through here. It has no
    /// durable snapshot of its own, but its engine journal may still be durable
    /// (an owned partition), so the crash-durable divergence marker (#1691) is
    /// checked here too — a refused boot fences the engine exactly like the
    /// durable path ([`restore_newest_boot_state`](Self::restore_newest_boot_state)).
    pub(super) async fn restore_from_current_snapshot(&self) -> anyhow::Result<()> {
        self.refuse_diverged_boot().await?;
        let path = {
            let guard = self
                .current_snapshot
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(s) => (s.path().to_path_buf(), s.meta().clone()),
                None => return Ok(()),
            }
        };
        let (path, meta) = path;
        let captured: nanobpmn_engine_core::EngineSnapshot =
            tokio::task::spawn_blocking(move || -> std::io::Result<_> {
                let f = std::fs::File::open(&path)?;
                nano_server_storage::snapstream::read_streaming_engine_snapshot_from(f)
            })
            .await??;
        self.adopt_engine_snapshot(captured, &meta).await
    }

    /// Makes `stored` the current snapshot, then unlinks the body it replaces.
    /// Never unlink the current body before this: a reader opens the body the
    /// slot names (see [`Self::open_current_snapshot`]).
    fn replace_current_snapshot(&self, stored: StoredSnapshot) {
        #[cfg(test)]
        Self::run_hook(&self.before_snapshot_replaced);
        let path = stored.path().to_path_buf();
        let previous = self
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(stored);
        if let Some(previous) = previous.filter(|p| p.path() != path) {
            let _ = std::fs::remove_file(previous.path());
        }
    }

    /// Runs a one-shot test hook, if one is set.
    #[cfg(test)]
    fn run_hook(hook: &Mutex<Option<TestHook>>) {
        let hook = hook.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// The current snapshot and its opened body. The slot stays locked across
    /// the open, and a publisher unlinks a body only after it has replaced it
    /// in the slot, so the body is always there to open (#4943): openraft
    /// stops the partition's core on a failed snapshot read. Once open, the
    /// body stays readable after an unlink.
    fn open_current_snapshot(&self) -> Option<(StoredSnapshot, std::io::Result<std::fs::File>)> {
        let slot = self
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let stored = slot.as_ref()?.clone();
        #[cfg(test)]
        Self::run_hook(&self.before_snapshot_open);
        let file = std::fs::File::open(stored.path());
        drop(slot);
        Some((stored, file))
    }

    /// The ONE snapshot-adoption routine (#1405), shared by boot-time adoption
    /// ([`restore_from_current_snapshot`](Self::restore_from_current_snapshot))
    /// and runtime `install_snapshot`: rebuilds the engine from `captured` IN
    /// PLACE (keeping the journal's exporter / partition / var-store / spill
    /// wiring) and then makes that state the journal's durable recovery base
    /// (see below).
    /// Adopting without checkpointing would leave a journal that lacks the
    /// snapshot's state; once a later entry is journaled, a restart prefers that
    /// journal and silently loses every snapshot-only instance.
    ///
    /// The adopted state's applied record is DERIVED from the snapshot's Raft
    /// `meta` (the single source of truth), never trusted from the engine body:
    /// a legacy snapshot body decodes with `raft_applied = None`, and
    /// checkpointing that would let a crash before the snapshot pointer is
    /// published boot with `last_applied = None` and re-execute committed
    /// creates.
    pub(super) async fn adopt_engine_snapshot(
        &self,
        mut captured: nanobpmn_engine_core::EngineSnapshot,
        meta: &SnapshotMeta,
    ) -> anyhow::Result<()> {
        // Carry the snapshot's chain digest (#1664) across the re-derivation:
        // the body's last applied record holds the chain at the snapshot's
        // index (only Blank entries, which leave the chain unchanged, can lie
        // between that record and `meta`), so the installed replica resumes
        // the SAME chain — base included — as the replica that built it.
        let body = captured
            .raft_applied
            .as_ref()
            .filter(|(index, _)| meta.last_log_id.is_some_and(|l| *index <= l.index));
        let carried_digest = body.and_then(|(_, state)| entry_digest_of(state));
        // For the same reason the body tells which entry was the last with
        // anything to project (#4603). A legacy body does not: the snapshot's
        // own index then stands for it, so a gap is never overlooked.
        let journaled = body.map(|(index, state)| journaled_index(*index, state));
        captured.raft_applied = match meta.last_log_id {
            Some(log_id) => Some((
                log_id.index,
                adopted_raft_state(log_id, &meta.last_membership, carried_digest, journaled)?,
            )),
            None => None,
        };
        // The checkpoint permit is acquired BEFORE the engine is restored and
        // held through the base publication, and restore + checkpoint run in
        // ONE actor turn: a periodic checkpoint can therefore never capture the
        // adopted state (and overwrite its variables) between the restore and
        // the base publication, which a crash would leave as an old snapshot
        // paired with adopted variables.
        let permit = self.adoption_checkpoint_permit().await;
        // The adoption folds the journal's retained history, which can be
        // hundreds of MiB: read it under the permit but off the engine
        // thread, so the partition keeps answering meanwhile (#4569).
        let source = self
            .engine
            .with(|journal| journal.loss_history_source())
            .await;
        let adopted = match (source, permit) {
            (Some(source), Some(permit)) => {
                let history = tokio::task::spawn_blocking(move || {
                    nano_server_storage::seglog::AdoptionHistory::read(source, permit)
                })
                .await??;
                self.engine
                    .with(move |journal| journal.adopt_snapshot_with_history(captured, history))
                    .await
            }
            (_, permit) => {
                self.engine
                    .with(move |journal| journal.adopt_snapshot_as_base(captured, permit.as_ref()))
                    .await
            }
        };
        adopted.map_err(|e| anyhow::anyhow!("checkpointing the adopted Raft snapshot failed: {e}"))
    }

    /// Re-seeds the digest ledger (#1664) from the journal's last applied
    /// record — after a snapshot install or a boot restore replaced the state
    /// the previously recorded chains described.
    pub(super) async fn reseed_digest_from_journal(&self) {
        self.digest.reset();
        let recorded = self.engine.with(|journal| journal.raft_applied()).await;
        if let Some((index, state)) = recorded
            && let Some(chain) = nano_server_storage::digest::chain_of_raft_state(&state)
        {
            self.digest.record(index, chain);
        }
    }

    /// Fail-stops this replica on a detected divergence (ADR 0066 slice 5,
    /// #1664) and returns the `StorageError` that shuts its Raft core down:
    ///
    /// - raises the operator alert (`nanobpm_raft_divergence_total` + an error
    ///   log naming the index and both digests) and latches the divergence
    ///   ([`RaftPartition::divergence`]);
    /// - FENCES the journal (as an aborted entry does, #1405), so nothing more
    ///   is applied, snapshotted or served from the diverged state and the
    ///   rebuild reconstructs the engine instead of reusing it;
    /// - quarantines (renames, never deletes — kept for forensics) the local
    ///   snapshot pointer, so the rebuild cannot restore a possibly diverged
    ///   local snapshot and instead resyncs from the leader's snapshot.
    ///
    /// The divergent journal is left untouched for forensics. A leader never
    /// adopts a follower's state: only followers compare.
    pub(super) async fn fail_stop_divergence(&self, divergence: Divergence) -> StorageError {
        let partition_id = self.partition_id();
        crate::metrics::inc_raft_divergence(partition_id, self.node_id);
        tracing::error!(
            target: super::LOG_TARGET,
            partition = partition_id,
            node = self.node_id,
            index = divergence.index,
            detected_at = divergence.detected_at,
            leader_digest = %divergence.leader,
            local_digest = %divergence.local,
            "REPLICA DIVERGENCE (ADR 0066 #1664): this follower's chain digest disagrees with the \
             leader's at the same index — fail-stopping apply; the partition resyncs from the \
             leader's snapshot"
        );
        // Latch + quarantine under the snapshot publication lock (#1664
        // review): an in-flight build/install that publishes afterwards sees
        // the latch under that same lock and refuses, so a diverged state can
        // never become the durable boot baseline again after the quarantine.
        {
            let _publish = self.engine.snapshot_publish_lock().await;
            self.digest.set_diverged(divergence.clone());
            // Crash-durable marker (#1691) BEFORE the quarantine: a restart
            // must never resume the diverged journal, and a self-consistent
            // diverged chain passes replay verification on its own. Anchored
            // at the engine journal's durable dir when it has one, so a
            // volatile-LOG member over a durable journal (a fresh receiver)
            // is still fenced at its stable per-partition location.
            if let Err(e) = persist_divergence_fence(self.marker(), &divergence) {
                tracing::error!(
                    target: super::LOG_TARGET,
                    marker = ?self.marker(),
                    error = %e,
                    "could not persist the divergence marker (#1691)"
                );
            }
            quarantine_snapshot_ptr(&self.snapshot_dir, divergence.detected_at);
        }
        self.engine.with(|journal| journal.abort_raft_entry()).await;
        StorageError::from_io_error(
            ErrorSubject::StateMachine,
            ErrorVerb::Write,
            std::io::Error::other(divergence.to_string()),
        )
    }

    /// Selects the NEWEST consistent boot state for a durable member (#1405):
    /// the journal-rebuilt engine (applied index = its last
    /// [`Event::RaftEntryApplied`] record) or the durable Raft snapshot
    /// (applied index = its meta), together with the matching applied/membership
    /// metadata. The engine was rebuilt from the journal, so when the journal is
    /// at or ahead of the snapshot restoring the OLDER snapshot over it would
    /// discard the journaled suffix — and openraft would then re-execute (and
    /// re-journal) that suffix, running every non-idempotent create twice.
    /// Only a snapshot strictly ahead of the journal (or a journal with no
    /// applied-entry record at all) is restored. The single canonical boot-state
    /// rule for every durable bootstrap path.
    ///
    /// Fails closed when the crash-durable divergence marker (#1691) is
    /// present: the local journal/snapshot is known-diverged and must not be
    /// adopted — the member resyncs from the leader (fresh receiver, or an
    /// installed leader snapshot, which clears the marker).
    pub(super) async fn restore_newest_boot_state(&self) -> anyhow::Result<()> {
        self.refuse_diverged_boot().await?;
        let journaled = self.journaled_applied().await?;
        let snapshot = self
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|s| s.meta().last_log_id);
        match (journaled, snapshot) {
            (Some(journal), Some(snap)) if snap > journal.log_id() => {
                // The snapshot is strictly newer: install it (its metadata was
                // adopted in `new`); openraft replays only the tail after it.
                self.restore_from_current_snapshot().await
            }
            (Some(_), _) => self.seed_last_applied_from_journal().await,
            (None, Some(_)) => self.restore_from_current_snapshot().await,
            (None, None) => Ok(()),
        }?;
        self.reseed_digest_from_journal().await;
        Ok(())
    }

    /// Refuses to adopt local state when the durable divergence marker
    /// (#1691) is present. It does not re-latch in memory: the refused member
    /// never runs, and a latch would refuse the very leader install that
    /// clears the marker.
    /// The single boot-time divergence gate (#1691), run by EVERY bootstrap
    /// constructor before the member is created: when the partition's marker is
    /// present the boot fails closed with a typed [`DivergedBootRefused`] and
    /// the engine is fenced — a refused member is never hosted, and with no
    /// Raft member registered the server's direct (non-Raft) write paths would
    /// otherwise append to the very known-diverged journal this refusal
    /// protects. The journal's fence fails every command closed until the
    /// operator remedy (wipe + rejoin, or a leader resync).
    pub(super) async fn refuse_diverged_boot(&self) -> anyhow::Result<()> {
        if let Err(refused) = self.refuse_diverged_local_state() {
            self.engine.with(|journal| journal.abort_raft_entry()).await;
            return Err(refused);
        }
        Ok(())
    }

    pub(super) fn refuse_diverged_local_state(&self) -> anyhow::Result<()> {
        match read_divergence_marker(self.marker()) {
            None => Ok(()),
            Some(divergence) => Err(DivergedBootRefused {
                partition_id: self.partition_id(),
                marker: self.marker().to_path_buf(),
                divergence,
            }
            .into()),
        }
    }

    /// Acquires the journal's checkpoint permit for an adoption (#1405), off
    /// the engine actor and before entering it (the periodic checkpoint takes
    /// it the same way), so adoption is serialized with any in-flight periodic
    /// capture -> publish cycle without the two deadlocking on the actor.
    pub(super) async fn adoption_checkpoint_permit(
        &self,
    ) -> Option<nano_server_storage::seglog::CheckpointPermit> {
        let seg = self.engine.with(|journal| journal.seg_shared()).await;
        match seg {
            Some(seg) => {
                #[cfg(test)]
                self.adoption_permit_waiting.notify_one();
                Some(seg.checkpoint_permit().await)
            }
            None => None,
        }
    }

    /// Decodes the journal's last [`Event::RaftEntryApplied`] record, if any.
    /// An undecodable record fails closed rather than guessing.
    pub(super) async fn journaled_applied(&self) -> anyhow::Result<Option<JournaledRaftState>> {
        let Some((index, raft_state)) = self.engine.with(|journal| journal.raft_applied()).await
        else {
            return Ok(None);
        };
        serde_json::from_str(&raft_state).map(Some).map_err(|e| {
            anyhow::anyhow!("undecodable Raft applied-entry record at index {index}: {e}")
        })
    }

    /// Seeds `last_applied` (and the membership it established) from the
    /// journal's last [`Event::RaftEntryApplied`] record (#1405), when it is
    /// AHEAD of what the state machine already knows (no Raft snapshot, or an
    /// older one). The engine was rebuilt from that journal, so every entry at
    /// or below the record is already applied; without the seed openraft would
    /// re-apply them from `last_applied = None` and execute non-idempotent
    /// commands twice. An undecodable record fails closed (bootstrap errors)
    /// rather than guessing.
    pub(super) async fn seed_last_applied_from_journal(&self) -> anyhow::Result<()> {
        let Some(recorded) = self.journaled_applied().await? else {
            return Ok(());
        };
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if Some(recorded.log_id()) > inner.last_applied {
            tracing::info!(
                target: super::LOG_TARGET,
                partition = inner.partition_id,
                last_applied = %recorded.log_id(),
                "raft: seeding last_applied from the journal's applied-entry record (#1405)"
            );
            inner.last_applied = Some(recorded.log_id());
            inner.last_membership = recorded.into_membership();
        }
        Ok(())
    }

    /// Test-only install variant (#1488 review regression): runs the whole
    /// publish side (promote, durable pointer, size metric, reap, cache) but
    /// skips the engine adoption, so a test can interleave an install publish
    /// with a paused build on the SAME engine — the adoption's checkpoint
    /// permit is held by that build's capture path, and the state being
    /// adopted is that engine's own.
    #[cfg(test)]
    #[allow(
        clippy::result_large_err,
        reason = "test helper returning openraft's StorageError verbatim; the production install signature is fixed by the RaftStateMachine trait"
    )]
    pub(super) async fn install_snapshot_skip_adoption_for_test(
        &self,
        meta: &SnapshotMeta,
        snapshot: SnapshotFile,
    ) -> Result<(), StorageError> {
        self.install_snapshot_inner(meta, snapshot, false).await
    }

    #[allow(
        clippy::result_large_err,
        reason = "internal split of install_snapshot, whose signature (and Err size) is fixed by the RaftStateMachine trait"
    )]
    async fn install_snapshot_inner(
        &self,
        meta: &SnapshotMeta,
        snapshot: SnapshotFile,
        adopt: bool,
    ) -> Result<(), StorageError> {
        // Engine lifecycle lock (#1473): held SHARED across the WHOLE install —
        // deserialize, publish the pointer, adopt into the engine. A retired
        // member is refused BEFORE deserialization or adoption (so an old
        // snapshot can never overwrite the engine a successor reuses), and
        // retirement cannot complete while an install is mid-flight. Lock
        // order: lifecycle → the snapshot publication lock (the publish) →
        // the journal's checkpoint permit (the adoption); the publication
        // lock is always released before the checkpoint permit is taken.
        let _lifecycle = self.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
                "install a Raft snapshot",
            )
        })?;
        let (std_file, path, in_flight) = snapshot
            .into_parts()
            .await
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), err_source(&e)))?;
        // Register the received `incoming-*.tmp` file in flight from here until
        // its promotion rename below (#1488 review): a concurrent build's reap
        // matches every `snap-`/`incoming-` artifact, so an unregistered
        // receive would be deleted out from under the promotion.
        let _received_in_flight = in_flight
            .unwrap_or_else(|| InFlightSnapshot::register(&self.in_flight_snapshots, &path));

        // Stream-deserialize the received chunked snapshot (#1337) from a
        // blocking task: read the control skeleton, then restore each instance
        // chunk-by-chunk, so the receive side never holds more than one chunk in
        // flight before it is folded into the rebuilt state. openraft leaves the
        // write cursor at the end, so rewind first.
        // Bind the handle to the path (#3925 review): the body is read through
        // `std_file` but promoted by renaming `path`, so record the handle's
        // on-disk identity now and refuse the rename below if `path` no longer
        // names that same file (a swap between open and promotion would
        // otherwise publish a body that was never deserialized).
        let mut handle_identity = FileIdentity::of(&std_file)
            .map_err(|e| StorageError::read_snapshot(Some(meta.signature()), err_source(&e)))?;
        // The handle is returned (not dropped) and held through the rename, so
        // its inode cannot be freed and reused by a replacement file while the
        // identity checks below run.
        let (mut captured, _held_handle): (nanobpmn_engine_core::EngineSnapshot, std::fs::File) =
            tokio::task::spawn_blocking(
                move || -> std::io::Result<(nanobpmn_engine_core::EngineSnapshot, std::fs::File)> {
                    use std::io::Seek;
                    let mut f = std_file;
                    f.seek(std::io::SeekFrom::Start(0))?;
                    let snap =
                        nano_server_storage::snapstream::read_streaming_engine_snapshot_from(&mut f)?;
                    // fsync through the ORIGINAL writable receive handle (#3925
                    // review): syncing by reopening the promoted path could flush
                    // a different file swapped in at that path, leaving the body
                    // the engine adopts unsynced.
                    nano_server_storage::durable_fs::sync_file(&f)?;
                    Ok((snap, f))
                },
            )
        .await
        .map_err(|e| StorageError::read_snapshot(Some(meta.signature()), err_source(&e)))?
        .map_err(|e| StorageError::read_snapshot(Some(meta.signature()), err_source(&e)))?;
        // #4237 review: a snapshot whose partition activated a capability
        // this build cannot run is refused before adoption (fail closed), the
        // snapshot-side twin of the entry decoder's `first_unknown` check: once
        // the activating entry is compacted the snapshot is its only record.
        if let Some(unknown) = super::capability_activation::first_unknown(
            captured
                .state
                .activated_capabilities
                .iter()
                .map(String::as_str),
        ) {
            return Err(StorageError::read_snapshot(
                Some(meta.signature()),
                err_source(&std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("snapshot activated unknown capability {unknown:?}"),
                )),
            ));
        }

        // #4497: the install barrier (test-only; a no-op in production) sits
        // here, after deserialization and before anything is published. A
        // member halted by a crash refuses to publish from here on, so a
        // crashed member's install can never write a recovery point into a
        // durable directory its recovered successor has reopened.
        self.halt.install_checkpoint().await;
        if self.halt.is_halted() {
            return Err(PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(Some(meta.signature())),
                ErrorVerb::Write,
                "publish a Raft snapshot install (the member crashed mid-install)",
            ));
        }

        // Promote the received file to the current snapshot (a rename within the
        // same dir — cheap, no re-serialize, no extra copy) and drop the old one.
        // The name is generation-stamped (#1473) so a late predecessor install
        // can never collide with the successor's artifacts on the reopened dir.
        let snapshot_idx = self.snapshot_idx.fetch_add(1, Ordering::Relaxed) + 1;
        let current_path = self.snapshot_dir.join(format!(
            "snap-installed-g{}-{snapshot_idx}.bin",
            self.generation
        ));
        // In flight until published (#1488): a concurrent build's reap must not
        // delete the promoted-but-unpublished file.
        let _in_flight = InFlightSnapshot::register(&self.in_flight_snapshots, &current_path);
        ensure_path_names_handle(&path, handle_identity)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), err_source(&e)))?;
        std::fs::rename(&path, &current_path).map_err(|e| {
            StorageError::write_snapshot(
                Some(meta.signature()),
                err_source(&std::io::Error::new(
                    e.kind(),
                    format!("promote {path:?} -> {current_path:?}: {e}"),
                )),
            )
        })?;
        // Re-check after the rename: a replacement that landed between the
        // pre-rename check and the rename must not become the durable pointer.
        if let Err(e) = ensure_path_names_handle(&current_path, handle_identity) {
            let _ = std::fs::remove_file(&current_path);
            return Err(StorageError::write_snapshot(
                Some(meta.signature()),
                err_source(&e),
            ));
        }
        // fsync the promoted file, then record it as the durable current snapshot
        // BEFORE unlinking the one it replaces — an installed snapshot is just as
        // much a restart recovery point as a locally-built one, and the log store
        // will purge below it (see [`PersistedSnapshotPtr`]).
        // Sync failures propagate: an install must never report success
        // without a crash-durable recovery point, since the log is purged below it.
        // The body was already fsynced through the held handle; make the
        // rename durable.
        if let Err(e) = sync_dir(&self.snapshot_dir) {
            let _ = std::fs::remove_file(&current_path);
            return Err(StorageError::write_snapshot(
                Some(meta.signature()),
                err_source(&e),
            ));
        }
        // Serialize publication with reaping (#1488 review): the durable
        // pointer write, the current-snapshot cache update, and the
        // superseded-artifact reap run under the partition's snapshot
        // publication lock, so a concurrent build's sweep can never delete
        // the file this install just made the durable recovery point (the
        // in-flight guard alone cannot: it drops when this install returns,
        // while the build's sweep may run afterwards). The lock is dropped
        // BEFORE the adoption below — adoption takes the journal's checkpoint
        // permit, a different lock domain that must never be held together
        // with the publication lock.
        // #3927 review: the latch this replica must carry over the installed
        // body. It is written INTO the published `.bin` (re-serialized before
        // publication), so the one body this replica holds is the truth for a
        // local restart AND for every snapshot it later forwards as leader
        // (`get_current_snapshot` streams this file): no side record that a
        // forwarded snapshot could drop.
        let carry_latch = !captured.state.subscription_process_id_latched
            && self
                .engine
                .with(|journal| journal.subscription_process_id_latch_to_carry())
                .await;
        let mut _rewritten_handle: Option<std::fs::File> = None;
        if carry_latch {
            captured.state.subscription_process_id_latched = true;
            let _in_flight_tmp = InFlightSnapshot::register(
                &self.in_flight_snapshots,
                &current_path.with_extension("tmp"),
            );
            let body = captured.clone();
            let write_path = current_path.clone();
            let covered = meta.last_log_id.map(|l| l.index).unwrap_or(0);
            let rewritten = tokio::task::spawn_blocking(move || {
                rewrite_installed_snapshot_body(&write_path, covered, body)
            })
            .await
            .map_err(|e| {
                StorageError::write_snapshot(
                    Some(meta.signature()),
                    err_source(&std::io::Error::other(e)),
                )
            })?;
            let rewritten_handle = match rewritten {
                Ok(f) => f,
                Err(e) => {
                    let _ = std::fs::remove_file(&current_path);
                    return Err(StorageError::write_snapshot(
                        Some(meta.signature()),
                        err_source(&e),
                    ));
                }
            };
            // The rewrite atomically replaced the promoted body. Take the
            // identity from the writer's own handle (not a pathname lookup a
            // swap could win), and retain it through publication, so the
            // final check names exactly the latch-carrying bytes the engine
            // adopts (#3925 x #3927).
            handle_identity = match FileIdentity::of(&rewritten_handle) {
                Ok(id) => id,
                Err(e) => {
                    let _ = std::fs::remove_file(&current_path);
                    return Err(StorageError::write_snapshot(
                        Some(meta.signature()),
                        err_source(&e),
                    ));
                }
            };
            _rewritten_handle = Some(rewritten_handle);
        }
        let publish_guard: SnapshotPublishGuard = self.engine.snapshot_publish_lock().await;
        // #4497: `crash` halts under this lock, so an install that passed the
        // earlier halt check while the member was live, then waited here,
        // refuses to publish once the member is halted.
        if self.halt.is_halted() {
            let _ = std::fs::remove_file(&current_path);
            return Err(PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(Some(meta.signature())),
                ErrorVerb::Write,
                "publish a Raft snapshot install (the member crashed mid-install)",
            ));
        }
        // A latched divergence (#1664 review) refuses publication under the
        // lock the latch is set under: never publish onto a diverged member.
        if let Some(d) = self.digest.divergence() {
            let _ = std::fs::remove_file(&current_path);
            return Err(StorageError::write_snapshot(
                Some(meta.signature()),
                err_source(&std::io::Error::other(d.to_string())),
            ));
        }
        // Never regress the published snapshot (#1488 review): if a newer
        // snapshot is already published, this install is stale — discard its
        // file and leave the pointer, cache and engine untouched.
        if published_snapshot_supersedes(&self.current_snapshot, meta).is_some() {
            let _ = std::fs::remove_file(&current_path);
            return Ok(());
        }
        // Final identity check under the publication lock, immediately before
        // the pointer write: the promoted path must still name the body the
        // engine adopts, even if it was swapped while waiting for the lock.
        if let Err(e) = ensure_path_names_handle(&current_path, handle_identity) {
            let _ = std::fs::remove_file(&current_path);
            return Err(StorageError::write_snapshot(
                Some(meta.signature()),
                err_source(&e),
            ));
        }
        let stored = StoredSnapshot::new(meta.clone(), current_path);
        write_snapshot_ptr(&self.snapshot_dir, &stored)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), err_source(&e)))?;
        // #4497: openraft purged the log this install covers before it was
        // published, so the store deferred the durable marker. Record it now;
        // a purge that runs after this point is recorded at once.
        if let Some(deferred) = self.deferred_purge.get() {
            deferred.complete().map_err(|e| {
                StorageError::write_snapshot(Some(meta.signature()), err_source(&e))
            })?;
        }
        // #1488: publish the installed snapshot's per-partition/per-replica size
        // (+ the oversize alert) and promptly reap every OTHER superseded
        // snapshot artifact on this follower — under a catch-up retry loop the
        // orphaned leftovers are multi-GB each (the #100 follower blowup) and
        // must not accumulate until the next process restart sweeps them.
        let partition_id = self.partition_id();
        let installed_bytes = std::fs::metadata(stored.path())
            .map(|m| m.len())
            .unwrap_or(0);
        observe_snapshot_file_size(partition_id, self.node_id, installed_bytes);
        // Before the reap: it unlinks the replaced body too.
        let installed = stored.path().to_path_buf();
        self.replace_current_snapshot(stored);
        reap_superseded_snapshots(
            &self.snapshot_dir,
            &installed,
            &self.in_flight_snapshots,
            partition_id,
            self.node_id,
        );
        // Publication + reap are complete: release the publication lock BEFORE
        // the adoption below enters the journal's checkpoint-permit domain.
        drop(publish_guard);

        if adopt {
            // Rebuild the engine actor's state from the captured snapshot IN
            // PLACE. The engine journal is in-memory under Raft (the Raft log is
            // the durable tier), so adopting the snapshot's engine state is the
            // install — but the journal's read-model exporter wiring (and
            // partition id / var store / spill tiers) MUST survive it, or an
            // owned partition catching up via a snapshot install stops
            // projecting and leaks its completed backlog. Adopt it through the
            // single adoption routine, which also checkpoints it as the
            // journal's recovery base BEFORE any later entry is accepted
            // (#1405). The captured engine state carries the snapshot's applied
            // record, so a crash before the pointer above is published still
            // boots from a journal that wins at the snapshot's index. Fail
            // closed: a replica whose journal cannot hold the base must not
            // keep applying.
            self.adopt_engine_snapshot(captured, meta)
                .await
                .map_err(|e| {
                    StorageError::write_snapshot(
                        Some(meta.signature()),
                        err_source(&std::io::Error::other(e.to_string())),
                    )
                })?;
        }

        if adopt {
            // The installed state carries the snapshot's chain (#1664).
            self.reseed_digest_from_journal().await;
            // Only NOW — the leader's state adopted AND checkpointed as the
            // journal's recovery base — is the divergent local state gone, so
            // only now may the crash-durable marker (#1691) be cleared. A
            // crash or adoption/checkpoint failure before this point keeps the
            // marker and the next boot still refuses the diverged journal.
            // Cleared under the publication lock the divergence latch +
            // marker are published under, so a divergence detected
            // concurrently is never erased.
            let _publish = self.engine.snapshot_publish_lock().await;
            if let Some(d) = self.digest.divergence() {
                return Err(StorageError::write_snapshot(
                    Some(meta.signature()),
                    err_source(&std::io::Error::other(d.to_string())),
                ));
            }
            clear_divergence_marker(self.marker()).map_err(|e| {
                StorageError::write_snapshot(Some(meta.signature()), err_source(&e))
            })?;
            // The authoritative state is adopted, checkpointed and the marker
            // durably cleared: a recovery-only member (#1701) now continues
            // as a normal replica and applies the leader's log from here on.
            // Clear the journal's divergence-recovery mode with it (#1608
            // review): the adopted base IS the authoritative state, so a
            // later ordinary adoption may backfill again — but only from
            // history written AFTER this adoption: the adoption durably
            // raised the journal's backfill floor past the diverged
            // pre-recovery prefix, which stays in the sealed segments / cold
            // archive and is never folded in again (nor on restart).
            self.engine
                .with(|journal| journal.set_divergence_recovery(false))
                .await;
            self.recovering.store(false, Ordering::SeqCst);
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.last_applied = meta.last_log_id;
            inner.last_membership = meta.last_membership.clone();
        }
        Ok(())
    }
}

/// Filename prefix for the per-process, per-partition snapshot staging dirs a
/// volatile-log member anchors its snapshots under (see
/// [`PartitionStateMachine::temp_snapshot_dir`]). Shared with
/// [`sweep_orphaned_snapshot_dirs`] so creation and cleanup never drift.
pub(super) const RAFT_SNAPSHOT_DIR_PREFIX: &str = "nanobpmn-raftsnap-";

/// Upper bound on how long [`RaftPartition::retire`] waits for in-flight
/// detached snapshot builds to drain before giving up on reclaiming the volatile
/// snapshot dir (#1473). A build normally finishes in well under a second (one
/// bounded serialize + fsync); 30 s bounds the wait against a wedged build
/// without blocking a rebuild forever — past it the dir is left for the next
/// boot's orphan sweep.
pub(super) const RETIRE_DRAIN_BOUND: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether `pid` names a live process. Linux-only signal via `/proc/<pid>`; on
/// other platforms (dev/test) we conservatively report "alive" so the sweep
/// never removes a dir it cannot prove is orphaned.
pub(super) fn pid_is_alive(pid: u32) -> bool {
    if cfg!(target_os = "linux") {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    } else {
        true
    }
}

/// Remove orphaned per-process snapshot staging dirs left in the system temp dir
/// by dead nano processes. Each volatile-log (receiver / failover) member anchors
/// its snapshots under `nanobpmn-raftsnap-<pid>-p<part>-<ts>`; a member rebuild
/// (new ts) or a process restart (new pid) orphans the old dir, and an aborted
/// `InstallSnapshot` can leave a multi-GB partial inside it. Nothing else ever
/// reclaims them, so across restarts they can fill the disk (observed: 175+ GB on
/// a soak node, tripping the deploy disk preflight). Swept once at raft bootstrap:
/// a dir is removed only when its embedded pid is neither this process nor a live
/// one, so a co-located nano instance is never disturbed.
///
/// Logs one line for the whole sweep, whatever the number of dirs: a line for
/// each pushed everything else out of a log's tail (#5134).
pub fn sweep_orphaned_snapshot_dirs() {
    let swept = sweep_orphaned_snapshot_dirs_in(&std::env::temp_dir(), |path| {
        std::fs::remove_dir_all(path)
    });
    if swept.removed > 0 {
        tracing::info!(
            target: super::LOG_TARGET,
            removed = swept.removed,
            "reclaimed orphaned raft snapshot staging dirs"
        );
    }
    if let Some((path, error)) = &swept.first_failure {
        tracing::warn!(
            target: super::LOG_TARGET,
            failed = swept.failed,
            ?path,
            %error,
            "could not reclaim every orphaned raft snapshot staging dir; \
             path and error are those of the first"
        );
    }
}

/// What one [`sweep_orphaned_snapshot_dirs_in`] did.
#[derive(Debug, Default)]
pub(super) struct SnapshotDirSweep {
    pub(super) removed: usize,
    pub(super) failed: usize,
    pub(super) first_failure: Option<(PathBuf, std::io::Error)>,
}

/// [`sweep_orphaned_snapshot_dirs`] over the directory `temp`, without logging.
/// `remove` deletes one dir; a test injects its failures.
pub(super) fn sweep_orphaned_snapshot_dirs_in(
    temp: &Path,
    remove: impl Fn(&Path) -> std::io::Result<()>,
) -> SnapshotDirSweep {
    let mut swept = SnapshotDirSweep::default();
    let me = std::process::id();
    let Ok(entries) = std::fs::read_dir(temp) else {
        return swept;
    };
    for entry in entries.flatten() {
        if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }
        let name = entry.file_name();
        let Some(pid) = name
            .to_str()
            .and_then(|n| n.strip_prefix(RAFT_SNAPSHOT_DIR_PREFIX))
            .and_then(|rest| rest.split('-').next())
            .and_then(|pid| pid.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == me || pid_is_alive(pid) {
            continue;
        }
        let path = entry.path();
        match remove(&path) {
            Ok(()) => swept.removed += 1,
            // Another process on this host swept it first.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                swept.failed += 1;
                swept.first_failure.get_or_insert((path, e));
            }
        }
    }
    swept
}

/// A point-in-time snapshot builder: holds an [`EngineSnapshot`] and metadata
/// captured atomically (relative to `apply`) when the state-machine worker minted
/// it, so [`build_snapshot`](RaftSnapshotBuilder::build_snapshot) only has to
/// serialize an already-consistent state — no engine round-trip, no race with a
/// concurrent apply.
///
/// `captured` holds the streaming capture parts ([`Journal::streaming_snapshot_parts`]):
/// the control skeleton, the resident per-instance payloads, the cold routing
/// keys, and the store handles to resolve off-heap rows. `build_snapshot`
/// streams them to disk in bounded chunks, so the whole cold/spilled set is
/// never folded into one in-memory `EngineSnapshot` (#1337). The serialize is
/// **fail-closed**: if any cold/spilled row will not read, `build_snapshot`
/// returns a [`StorageError`] **before** publishing anything, so openraft treats
/// the build as failed and — critically — does **not** purge the covered log. An
/// incomplete snapshot is therefore never minted as the durable recovery point:
/// the log that can still regenerate the omitted state is preserved intact on
/// disk, so no data is lost. This is a hard fail-stop, not a graceful retry:
/// openraft propagates the `StorageError` as a `Fatal`, which drives this
/// partition's Raft core to [`ServerState::Shutdown`](openraft::ServerState::Shutdown)
/// (see [`is_shutdown`](RaftPartition::is_shutdown)). There is no auto-restart
/// in this crate, so the partition stops applying entries and every
/// instance/job routed here is stranded until the process is restarted — at
/// which point recovery replays the preserved log. The unreadable payload is
/// thus traded for availability loss, never data loss.
pub struct PartitionSnapshotBuilder {
    sm: Arc<PartitionStateMachine>,
    /// The streaming capture parts (#1337): a small control skeleton plus the
    /// resident per-instance payloads, the cold routing keys, and the store
    /// handles to resolve off-heap rows during the streaming serialize. `None`
    /// once taken by `build_snapshot`, or when the journal was fenced after an
    /// aborted Raft entry (#1405) so no capture was taken. Holding the parts — rather than one folded
    /// `EngineSnapshot` — is what lets `build_snapshot` stream the cold set
    /// straight from the spill store to disk without materializing it in RAM.
    captured: Option<(
        nano_server_storage::snapstream::StreamingCapture,
        Vec<nanobpmn_engine_core::Key>,
        nano_server_storage::snapstream::SpillStores,
    )>,
    last_applied: Option<LogId>,
    last_membership: StoredMembership,
    /// Test-only barrier waited on just before the build takes the snapshot
    /// publication lock (#1488 review regression): lets a test hold a build at
    /// "file written, publish not yet started" while a concurrent install
    /// publishes and returns, deterministically forcing the
    /// build-sweep-after-install-publish interleaving the snapshot publication
    /// lock protects against.
    #[cfg(test)]
    test_writer_barrier: Option<Arc<tokio::sync::Barrier>>,
    /// Test-only `(reached, release)` barrier pair (#1488 review regression):
    /// parks the build INSIDE the publication lock — after the pointer +
    /// cache publish, before the reap — so a test can prove a competing
    /// publisher cannot publish until this one releases the lock.
    #[cfg(test)]
    test_publish_barrier: Option<super::halt::BuildPublishBarrier>,
}

#[cfg(test)]
impl PartitionSnapshotBuilder {
    /// Test hook: a builder over `sm` holding `captured` (or `None`, as if
    /// the capture were already consumed), with no applied state.
    pub(super) fn for_test(
        sm: Arc<PartitionStateMachine>,
        captured: Option<(
            nano_server_storage::snapstream::StreamingCapture,
            Vec<nanobpmn_engine_core::Key>,
            nano_server_storage::snapstream::SpillStores,
        )>,
    ) -> Self {
        Self {
            sm,
            captured,
            last_applied: None,
            last_membership: StoredMembership::default(),
            test_writer_barrier: None,
            test_publish_barrier: None,
        }
    }

    /// Test hook: parks the build before it takes the publication lock.
    pub(crate) fn set_test_writer_barrier(&mut self, barrier: Arc<tokio::sync::Barrier>) {
        self.test_writer_barrier = Some(barrier);
    }

    /// Test hook: parks the build inside the publication lock.
    pub(crate) fn set_test_publish_barrier(
        &mut self,
        reached: Arc<tokio::sync::Barrier>,
        release: Arc<tokio::sync::Barrier>,
    ) {
        self.test_publish_barrier = Some((reached, release));
    }

    /// Test hook: whether a streaming capture was taken.
    pub(crate) fn has_capture(&self) -> bool {
        self.captured.is_some()
    }
}

/// How long log cleanup waits for a voter's slow projection.
pub const LOG_HOLD_ENV: &str = "NANOBPMN_READ_MODEL_LOG_HOLD_MS";
const DEFAULT_LOG_HOLD_MS: u64 = 60_000;

fn log_hold() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var(LOG_HOLD_ENV)
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(DEFAULT_LOG_HOLD_MS),
    )
}

/// Waits until `tap`'s store covers `index` on disk, at most `limit`; `false` when
/// the limit ran out, which is recorded and logged.
pub(crate) async fn await_log_release(
    tap: &nano_server_storage::voter_tap::VoterTap,
    index: u64,
    limit: std::time::Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    while tap.holds_log(index) {
        if tokio::time::Instant::now() >= deadline {
            tap.note_overrun();
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    true
}

impl PartitionStateMachine {
    async fn await_voter_projection(&self, applied: Option<LogId>) {
        if applied.is_none() {
            return;
        }
        // The last entry that reached the journal: a blank entry past it never
        // reaches the projection.
        let fed = self
            .engine
            .try_with(|j: &mut Journal| Some((j.voter_tap()?, j.last_journaled_entry()?)))
            .await;
        let Some(Some((tap, index))) = fed else {
            return;
        };
        let limit = log_hold();
        if !await_log_release(&tap, index, limit).await {
            tracing::warn!(
                index,
                "ALERT: this voter's read-model projection is behind, or not synced to disk, for \
                 more than {LOG_HOLD_ENV}={} ms; its log is cleaned up without it. If the node \
                 restarts before the projection catches up, the read model is filled from another voter",
                limit.as_millis()
            );
        }
    }
}

impl RaftSnapshotBuilder<RaftConfig> for PartitionSnapshotBuilder {
    type SnapshotData = SnapshotFile;

    async fn build_snapshot(&mut self) -> Result<Snapshot, std::io::Error> {
        // Fail closed: refuse to publish a snapshot whose off-heap fold was
        // incomplete. openraft purges the log this snapshot subsumes as soon as a
        // `build_snapshot` succeeds, so sealing an incomplete capture here would
        // permanently discard the only copy of the omitted cold/spilled state.
        // Returning an error aborts the build before the durable pointer is
        // written and before the log is purged, so the covered log is preserved
        // and no data is lost. Note this is a hard fail-stop, not a retry:
        // openraft propagates this `StorageError` as a `Fatal`, shutting down this
        // partition's Raft core (`ServerState::Shutdown`, see `is_shutdown`). The
        // partition then stops applying entries and strands its instances/jobs
        // until the process restarts and replays the preserved log — availability
        // is sacrificed to guarantee the omitted state is never lost.
        let (capture, cold_keys, stores) = self.captured.take().ok_or_else(|| {
            StorageError::from_io_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "refusing to build a Raft snapshot: no streaming capture (the \
                     journal is fenced after an aborted Raft entry, #1405, or the parts \
                     were already consumed by a second build_snapshot call); aborting \
                     before the covered log is purged",
                ),
            )
        })?;
        let snapshot_idx = self.sm.snapshot_idx.fetch_add(1, Ordering::Relaxed) + 1;

        let meta = SnapshotMeta {
            last_log_id: self.last_applied,
            last_membership: self.last_membership.clone(),
        };

        // Stream the state capture straight to disk in bounded chunks (#1337)
        // rather than folding the whole cold/spilled set into one in-memory
        // `EngineSnapshot` and serializing it. The control skeleton + resident
        // payloads are already captured; each cold instance is read row-by-row
        // from the spill store and each spilled variable map resolved as it
        // serializes, so the peak transient is one chunk, never the whole
        // working set. Fail-closed: an unreadable cold/spilled row aborts the
        // write (a `StorageError`) before the durable pointer is written and
        // before the log is purged — exactly the old fail-closed fold semantics.
        //
        // Fix B: cap concurrent snapshot builds across this node's partitions. While
        // the resident SM is large (a returning owner / failover incumbent, see
        // `snapshot_recovery_engaged`) take the whole pool so the co-hosted reclaim
        // builds serialize onto the shared disk one at a time instead of piling four
        // simultaneous large fsyncs (~7x fsync amplification). Held across the
        // serialize + `sync_all` (+ the durable-pointer fsync) until this returns.
        // A voter's projection that is behind keeps the log it still needs,
        // up to a limit (#4603). Before the permit: a slow projection must
        // not hold up the other partitions' snapshots.
        self.sm.await_voter_projection(self.last_applied).await;
        let build_permits = if snapshot_recovery_engaged() {
            snapshot_build_concurrency()
        } else {
            1
        };
        let _build_permit = snapshot_build_sem().acquire_many(build_permits).await.ok();
        // Enter the engine lifecycle lock (#1473) AFTER the build semaphore (the
        // documented lock order) and hold it across the whole serialize +
        // publish: this build is a DETACHED task openraft never joins, so
        // without it a build could write into a snapshot dir its successor
        // reopened. A retired member is refused HERE, before any file I/O; and
        // retirement cannot complete while this guard is held.
        let _lifecycle = self.sm.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
                "build a Raft snapshot",
            )
        })?;
        // Generation-stamped name (#1473): a predecessor build that outlives its
        // member can never collide with the successor's `snap-g<N+1>-…` names on
        // the reopened durable dir.
        let path = self
            .sm
            .snapshot_dir
            .join(format!("snap-g{}-{snapshot_idx}.bin", self.sm.generation));
        // Register the path as in flight BEFORE the file exists (#1488), so a
        // concurrent install's reap never deletes it mid-write / pre-publish.
        // The streaming writer stages the body in `path.with_extension("tmp")`
        // and renames it into place, so the `.tmp` staging file is registered
        // too — it matches the reaper's `snap-` prefix and is otherwise
        // deletable out from under the writer's reopen/rename.
        let _in_flight = InFlightSnapshot::register(&self.sm.in_flight_snapshots, &path);
        let _in_flight_tmp =
            InFlightSnapshot::register(&self.sm.in_flight_snapshots, &path.with_extension("tmp"));
        let covered = self.last_applied.map(|l| l.index).unwrap_or(0);
        let serialize_start = std::time::Instant::now();
        // The streaming serialize blocks on file I/O and the spill-store reads;
        // run it on a blocking task (not the async executor / engine actor). The
        // store handles were captured on the engine thread, so this is purely
        // synchronous — no nested engine round-trip.
        let write_path = path.clone();
        let write_result = tokio::task::spawn_blocking(move || {
            // A post-latch snapshot is written at the format its state
            // requires, which a member predating the latch refuses; before
            // the latch an old member of the mixed cluster can still install
            // it (#2404, #2660).
            let header = nano_server_storage::seglog::snapshot_envelope_header_line(
                write_path
                    .parent()
                    .unwrap_or_else(|| std::path::Path::new(".")),
                capture.state().snapshot_format_version(),
            )?;
            nano_server_storage::snapstream::write_streaming_snapshot_from_stores(
                &write_path,
                &header,
                covered,
                // Not a seglog journal base: no rebase-floor identity (#1405).
                None,
                capture,
                &cold_keys,
                stores,
                // Raft snapshots are self-contained (never lean/control-only):
                // resolve every spilled placeholder so a follower installs every
                // variable with no dependency on any store.
                false,
                &mut || Ok(()),
            )
        })
        .await
        .map_err(|e| {
            StorageError::write_snapshot(
                Some(meta.signature()),
                err_source(&std::io::Error::other(e)),
            )
        })?;
        // Fail closed: an unreadable off-heap row aborts the build before the
        // durable pointer is written and before openraft purges the covered log.
        if let Err(e) = write_result {
            // No pointer names this body yet, so a failed directory barrier must
            // not leave it behind (#4610).
            let _ = std::fs::remove_file(&path);
            return Err(
                StorageError::write_snapshot(Some(meta.signature()), err_source(&e)).into(),
            );
        }

        // Writable: Windows' FlushFileBuffers rejects a read-only handle.
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| StorageError::read_snapshot(Some(meta.signature()), err_source(&e)))?;
        let serialize_dur = serialize_start.elapsed();
        let snapshot_bytes = file.metadata().map(|m| m.len()).unwrap_or(0);
        // Durable enough to serve to a follower even across a crash: the log is
        // still the authoritative tier, but a torn snapshot must never be shipped.
        let fsync_start = std::time::Instant::now();
        nano_server_storage::durable_fs::sync_file(&file)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), err_source(&e)))?;
        // Attribute the returning-owner recovery notch to snapshot-build IO: a
        // large resident SM makes this serialize + sync_all stall the shared
        // Raft-log fsync path (see nanobpm_raft_snapshot_* metrics).
        crate::metrics::observe_snapshot_build(
            serialize_dur,
            fsync_start.elapsed(),
            snapshot_bytes,
        );

        // Record the durable pointer to this snapshot BEFORE anything unlinks the
        // one it replaces AND before build_snapshot returns: openraft may purge
        // the log this snapshot subsumes as soon as it returns, so a restartable
        // recovery point must already be on disk (see [`PersistedSnapshotPtr`]).
        // The publish + reap below run under the partition's snapshot
        // publication lock (#1488 review): a concurrent install's publish can
        // then never interleave with this sweep, so the sweep can never delete
        // a file the install just made the durable recovery point.
        //
        // Test-only barrier (#1488 review regression): park the build just
        // BEFORE it takes the publication lock, so a test can interleave a
        // full install publish+return and then release this build into its
        // publish+sweep — the exact "build sweeps after the install's guard
        // dropped" interleaving the publication lock protects against.
        #[cfg(test)]
        if let Some(barrier) = self.test_writer_barrier.take() {
            barrier.wait().await;
        }
        let _publish = self.sm.engine.snapshot_publish_lock().await;
        // A latched divergence (#1664 review) refuses publication under the
        // lock the latch is set under: an already-captured build must never
        // republish the diverged state as the boot baseline.
        if let Some(d) = self.sm.digest.divergence() {
            let _ = std::fs::remove_file(&path);
            return Err(StorageError::write_snapshot(
                Some(meta.signature()),
                err_source(&std::io::Error::other(d.to_string())),
            )
            .into());
        }
        // Never regress the published snapshot (#1488 review): a build
        // captured at index N that reaches publication after a concurrent
        // install already published M > N must not replace the pointer/cache
        // (OpenRaft may already purge through M). Discard this stale build and
        // hand back the newer published snapshot instead.
        let newer = published_snapshot_supersedes(&self.sm.current_snapshot, &meta);
        if let Some(newer) = newer {
            let _ = std::fs::remove_file(&path);
            let (newer_meta, newer_path) = newer.into_parts();
            let tokio_file = tokio::fs::File::open(&newer_path).await.map_err(|e| {
                StorageError::read_snapshot(Some(newer_meta.signature()), err_source(&e))
            })?;
            return Ok(Snapshot {
                meta: newer_meta,
                snapshot: SnapshotFile::open(tokio_file, newer_path, &self.sm.halt.snapshot_gate())
                    .await,
            });
        }
        let stored = StoredSnapshot::new(meta.clone(), path.clone());
        write_snapshot_ptr(&self.sm.snapshot_dir, &stored)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), err_source(&e)))?;

        // Publish as the current snapshot and unlink the file it replaces.
        self.sm.replace_current_snapshot(stored);
        self.sm.published_builds.fetch_add(1, Ordering::SeqCst);
        #[cfg(test)]
        if let Some((reached, release)) = self.test_publish_barrier.take() {
            reached.wait().await;
            release.wait().await;
        }
        // #1488: publish the per-partition/per-replica snapshot size (+ the
        // oversize alert) and reap every OTHER superseded artifact still in the
        // dir — an orphaned older-generation or un-tagged file must not
        // accumulate until the next process restart sweeps it.
        let partition_id = self.sm.partition_id();
        observe_snapshot_file_size(partition_id, self.sm.node_id, snapshot_bytes);
        reap_superseded_snapshots(
            &self.sm.snapshot_dir,
            &path,
            &self.sm.in_flight_snapshots,
            partition_id,
            self.sm.node_id,
        );

        let tokio_file = tokio::fs::File::open(&path)
            .await
            .map_err(|e| StorageError::read_snapshot(Some(meta.signature()), err_source(&e)))?;
        Ok(Snapshot {
            meta,
            snapshot: SnapshotFile::open(tokio_file, path, &self.sm.halt.snapshot_gate()).await,
        })
    }
}

/// The receive half of the chunked (v1) `InstallSnapshot` transport, kept by
/// `openraft-legacy` once openraft 0.10 moved it off `RaftStateMachine`
/// (#3399): the receiver IS the snapshot data, an `incoming-*.tmp` file.
impl openraft_legacy::network_v1::SnapshotReceiverFactory<RaftConfig>
    for Arc<PartitionStateMachine>
{
    type SnapshotReceiver = SnapshotFile;

    async fn begin_receiving_snapshot(&mut self) -> Result<SnapshotFile, std::io::Error> {
        Ok(PartitionStateMachine::begin_receiving_snapshot(self).await?)
    }
}

impl RaftStateMachine<RaftConfig> for Arc<PartitionStateMachine> {
    type SnapshotBuilder = PartitionSnapshotBuilder;
    type SnapshotData = SnapshotFile;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), std::io::Error> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), std::io::Error>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<RaftConfig>, std::io::Error>>
            + Unpin
            + OptionalSend,
    {
        use futures_util::StreamExt as _;
        // Drain the batch, then run the 0.9-shaped batch apply: every response is
        // sent only after the whole batch's durability barrier has resolved, so a
        // client never sees an acknowledgement the journal has not committed.
        let mut batch = Vec::new();
        let mut responders = Vec::new();
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            batch.push(entry);
            responders.push(responder);
        }
        let responses = self.apply_entries(batch).await?;
        for (responder, response) in responders.into_iter().zip(responses) {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        // Capture the engine's materialized state and the applied metadata as a
        // consistent pair. This runs on the state-machine worker, which drives
        // `apply` and snapshot building sequentially, so no command is applied
        // between the engine read and the `last_applied`/membership read — the
        // captured state corresponds exactly to `last_applied`.
        //
        // Capture the streaming parts (#1337): the control skeleton + the
        // resident per-instance payloads + the cold routing keys + the store
        // handles to resolve off-heap rows. This never folds the whole
        // cold/spilled set into one in-memory `EngineSnapshot` — that
        // materialization is the #1337 defect. The capture only reads live state
        // + the cold index; the cold / spilled rows are read from the store
        // during `build_snapshot`'s streaming serialize, which fails closed (a
        // `StorageError`, so the covered log is never purged) if any row will
        // not read.
        // Capture under the engine lifecycle lock (#1473). A retired member (a
        // queued `BuildSnapshot` that runs after retirement) captures NOTHING,
        // so its `build_snapshot` fails closed before any file I/O.
        let captured = match self.enter_lifecycle().await {
            Some(_lifecycle) => {
                self.engine
                    .with(|journal| journal.streaming_snapshot_parts())
                    .await
            }
            None => None,
        };
        let (last_applied, last_membership) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            (inner.last_applied, inner.last_membership.clone())
        };
        PartitionSnapshotBuilder {
            sm: self.clone(),
            captured,
            last_applied,
            last_membership,
            #[cfg(test)]
            test_writer_barrier: None,
            #[cfg(test)]
            test_publish_barrier: self.halt.take_build_publish_barrier(),
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: SnapshotFile,
    ) -> Result<(), std::io::Error> {
        Ok(self.install_snapshot_inner(meta, snapshot, true).await?)
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, std::io::Error> {
        // Held across the open (#4828), so a retired member opens no file: its
        // directory may be moved away.
        let _lifecycle = self.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Read,
                "serve a Raft snapshot",
            )
        })?;
        match self.open_current_snapshot() {
            Some((stored, file)) => {
                let (meta, path) = stored.into_parts();
                let file = file.map_err(|e| {
                    StorageError::read_snapshot(Some(meta.signature()), err_source(&e))
                })?;
                let file = tokio::fs::File::from_std(file);
                Ok(Some(Snapshot {
                    meta,
                    snapshot: SnapshotFile::open(file, path, &self.halt.snapshot_gate()).await,
                }))
            }
            None => Ok(None),
        }
    }
}

impl PartitionStateMachine {
    /// Applies a batch of committed entries, returning one response per entry
    /// in order (the openraft 0.9 `apply` contract, kept so the v2 stream
    /// adapter answers each responder only after the whole batch is durable).
    pub(crate) async fn apply_entries<I>(
        self: &Arc<Self>,
        entries: I,
    ) -> Result<Vec<ReplicatedResponse>, StorageError>
    where
        I: IntoIterator<Item = Entry> + Send,
    {
        // Engine lifecycle lock (#1473): hold it SHARED for the whole batch, so a
        // retirement (exclusive) can neither land mid-batch nor be followed by
        // an apply that resumes from a durability barrier and submits entries
        // to an engine a successor now owns. A retired member is refused.
        let _lifecycle = self.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::StateMachine,
                ErrorVerb::Write,
                "apply a Raft entry",
            )
        })?;
        // Recovery-only member (#1701): refuse every entry BEFORE touching the
        // engine. Its local state is known-diverged; only an authoritative
        // leader snapshot may replace it, so nothing is applied on top of it.
        // The refusal is a fatal `StorageError` (the core stops, the
        // supervisor rebuilds the member, still in recovery) — never a silent
        // skip that would advance `last_applied` past unapplied entries.
        if self.recovering.load(Ordering::SeqCst) {
            return Err(StorageError::from_io_error(
                ErrorSubject::StateMachine,
                ErrorVerb::Write,
                std::io::Error::other(format!(
                    "partition {}: recovery-only member refuses to apply log entries until \
                     the leader's snapshot is installed (#1701)",
                    self.partition_id()
                )),
            ));
        }
        let mut responses = Vec::new();
        // Each Normal entry is a BATCH of commands. We apply the whole batch in a
        // single engine-actor round-trip (the actor runs them in submission order),
        // collecting each command's events + durable-commit barrier, then await all
        // the barriers together — so the journal's group-commit writer coalesces the
        // batch into one write+fsync instead of one fsync per command. We never hold
        // the std::Mutex across an engine `.await`.
        for entry in entries {
            let log_id = entry.log_id;
            match entry.payload {
                EntryPayload::Blank => {
                    // A Blank entry journals nothing, so the chain is unchanged.
                    self.digest.record_unchanged(log_id.index);
                    self.inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_applied = Some(log_id);
                    responses.push(ReplicatedResponse::default());
                }
                EntryPayload::Normal(batch) => {
                    // Entry-level atomic apply (#1405): apply every command of the
                    // batch against the LIVE journal in ONE actor hop, BUFFERING
                    // the events, then journal the WHOLE entry — every command's
                    // events plus a `RaftEntryApplied` record naming this log id —
                    // as ONE atomic journal frame with a single durability barrier.
                    // The reader drops a torn frame whole, so a crash can never
                    // keep part of an entry, and the journal knows atomically which
                    // entry it last applied (bootstrap seeds `last_applied` from it,
                    // see `seed_last_applied_from_journal`).
                    //
                    // Per-command error classification
                    // (`EngineError::is_environmental`, #1388):
                    //
                    // * DETERMINISTIC rejection — a pure function of `(command,
                    //   replicated state)`, identical on every replica. It is
                    //   recorded against its command and the batch CONTINUES.
                    //
                    // * ENVIRONMENTAL failure — an off-heap row THIS replica cannot
                    //   read. The entry FAILS CLOSED: the buffer is discarded (the
                    //   journal never sees any of the entry), `last_applied` does not
                    //   move, and a `StorageError` makes openraft shut this replica's
                    //   Raft core down. The live engine may hold the entry's partial
                    //   effects, but they were never durable: recovery rebuilds from
                    //   the journal, so nothing needs undoing and no non-idempotent
                    //   prefix command can execute twice.
                    //
                    // The command `kind` is captured alongside each outcome so the
                    // error-mapping phase below can apply the command-specific HTTP
                    // status contract (`engine_error_status_for`).
                    type ApplyOutcome = Result<
                        (
                            Arc<Vec<Event>>,
                            Option<crate::deploy_resolution::DeploymentResolution>,
                            Option<crate::job_error::JobErrorMeta>,
                        ),
                        nanobpmn_engine_core::EngineError,
                    >;
                    // Divergence digest (ADR 0066 slice 5, #1664): compare the
                    // leader's claimed chain with ours at the same index BEFORE
                    // applying anything more — never continue on diverged state.
                    if let Some(claim) = batch.digest
                        && let Some(local) = self.digest.check(&claim)
                    {
                        return Err(self
                            .fail_stop_divergence(Divergence {
                                index: claim.index,
                                detected_at: log_id.index,
                                leader: claim.chain,
                                local,
                            })
                            .await);
                    }
                    let membership = self
                        .inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_membership
                        .clone();
                    // Track the applied voter/learner set so the batcher
                    // re-arms the digest cutover when membership changed
                    // while it was idle (#1715 review).
                    self.digest.note_membership(membership.membership());
                    let cutover = batch.digest_cutover;
                    type EntryOutcomes = Vec<(&'static str, ApplyOutcome)>;
                    let applied: std::io::Result<(
                        EntryOutcomes,
                        crate::journal::Commit,
                        EntryDigest,
                        u64,
                    )> = self
                        .engine
                        .with(move |journal| {
                            journal.begin_raft_entry();
                            let mut outcomes = Vec::with_capacity(batch.items.len());
                            for ReplicatedCommand {
                                command,
                                now,
                                operation_reference,
                                caller,
                                terminal_deadlines,
                                remote_buffered_delivery,
                                event_gateway_runtime,
                                boundary_canceling_listeners,
                                message_correlation_ack_v2,
                                start_dispatch_ack,
                                stored_value_bounds,
                                stored_value_bounds_v2,
                                fanout_bounds,
                                start_admission_shed,
                                adhoc_tool_boundaries,
                                adhoc_script_tools,
                                fanout_byte_bounds,
                                fanout_teardown_continuations,
                                deployment_reused_definition,
                                config_distribution,
                                subscription_process_id,
                                usage_assigned_at,
                                scope_teardown_stages,
                                signal_output_staging,
                                adhoc_container_outputs,
                                activate_capabilities,
                                // #3597: only the entry's stamp; apply is
                                // identical either way (the fence itself is
                                // the replicated `FenceEnforcementPolicy`).
                                enforcement_policy_fenced: _,
                                // Validated against the command at decode.
                                entry_version: _,
                                budget_semantics,
                            } in batch.items
                            {
                                journal.note_raft_entry_instant(now);
                                // #2370: the budget semantics the leader
                                // stamped, applied as written. Validated at
                                // decode; an unknown stamp that got here
                                // anyway fails the entry closed rather than
                                // run under guessed semantics.
                                let Some(scope) = budget_scope_for(budget_semantics) else {
                                    journal.abort_raft_entry();
                                    return Err(std::io::Error::other(format!(
                                        "unsupported budget semantics \
                                         {budget_semantics} in committed batch"
                                    )));
                                };
                                journal.set_budget_scope(scope);
                                // #2390: the input bounds the leader marked,
                                // applied as written, so an entry written
                                // before every member supported them keeps
                                // the previous release's limits everywhere.
                                journal.set_input_bounds(input_bounds_for(
                                    stored_value_bounds,
                                    stored_value_bounds_v2,
                                ));
                                // #2578: the fan-out cap the leader marked,
                                // applied as written (unmarked: unbounded).
                                journal.set_fanout_cap(fanout_cap_for(fanout_bounds));
                                // #2584: the fan-out emitted-bytes budget the
                                // leader marked, applied as written
                                // (unmarked: unbounded in bytes).
                                journal.set_fanout_byte_budget(fanout_byte_budget_for(
                                    fanout_byte_bounds,
                                ));
                                // #632: the ad-hoc tool-boundary semantics the
                                // leader marked, applied as written (unmarked:
                                // the previous release's routing).
                                journal.set_adhoc_tool_boundaries(adhoc_tool_boundaries);
                                // #2906: the ad-hoc script-tool semantics the
                                // leader marked, applied as written (unmarked:
                                // the previous release's routing, and no
                                // script-tool deployment).
                                journal.set_adhoc_script_tools(adhoc_script_tools);
                                // #3049: the fan-out teardown continuations
                                // the leader marked, applied as written
                                // (unmarked: inline teardown, as the previous
                                // release did).
                                journal.set_fanout_teardown_continuations(
                                    fanout_teardown_continuations,
                                );
                                // #3080: the reused-definition record the
                                // leader marked, applied as written
                                // (unmarked: the previous release's record).
                                journal
                                    .set_deployment_reused_definition(deployment_reused_definition);
                                // #3733: the ordered configuration
                                // distribution the leader marked, applied as
                                // written (unmarked: the previous release's
                                // records, e.g. an older leader's entry or a
                                // retained legacy one).
                                // A command carrying a distribution revision
                                // (a revisioned copy or an acknowledgement)
                                // is ordered whatever the mark: it is already
                                // stamped with the config-distribution
                                // cluster version, and applying it
                                // last-writer-wins would drop its revision or
                                // tombstone (#3733 review).
                                journal.set_config_distribution(config_distribution_semantics(
                                    &command,
                                    config_distribution,
                                ));
                                // #3278: whether assignments carry their
                                // timestamp, applied as written (unmarked:
                                // the previous release's event bytes).
                                journal.set_usage_assigned_at(usage_assigned_at);
                                // #3698: the staged scope-teardown
                                // announcements the leader marked, applied as
                                // written (unmarked: every container
                                // announced at once, as the previous release).
                                journal.set_scope_teardown_stages(scope_teardown_stages);
                                // #4052: the staged signal recipient output
                                // the leader marked, applied as written
                                // (unmarked: delivered whole, unless the
                                // partition already latched it).
                                journal.set_signal_output_staging(signal_output_staging);
                                // #4222: the ad-hoc container output mappings
                                // the leader marked, applied as written. The
                                // first marked entry records the partition's
                                // one-way latch; unmarked: the previous
                                // release's completion, which drops them,
                                // unless the partition already latched it (a
                                // member restart must not lose the outputs).
                                journal
                                    .set_adhoc_container_outputs_envelope(adhoc_container_outputs);
                                // #4237: the capabilities the leader activated
                                // in this entry, journalled once as the
                                // partition's one-way latch. Applied as
                                // written; never re-derived from peer state.
                                journal.set_capability_activation_envelope(activate_capabilities);
                                // #4663: job priority as Camunda decides it
                                // only once the partition activated
                                // `job-priority-v1` (read from its state);
                                // until then as the previous release did.
                                journal.set_camunda_job_priority(false);
                                // The leader's replicated rolling-upgrade
                                // decisions (#1949, #2037), re-armed before
                                // EVERY apply so no command inherits another's.
                                journal.set_remote_buffered_delivery(remote_buffered_delivery);
                                // #2004: the leader's replicated decision
                                // whether this command may latch the
                                // event-gateway runtime.
                                journal.set_event_gateway_runtime(event_gateway_runtime);
                                // #3464: the leader's replicated decision
                                // whether this command may latch the boundary
                                // `canceling`-listener deferral.
                                journal
                                    .set_boundary_canceling_listeners(boundary_canceling_listeners);
                                journal.set_message_correlation_ack_v2(message_correlation_ack_v2);
                                // #3927: the leader's replicated decision
                                // whether this command's routed openings
                                // carry the subscribing process id, applied
                                // exactly as committed.
                                journal.set_subscription_process_id(subscription_process_id);
                                // #2404: the leader's replicated decision
                                // whether this command may latch the
                                // start-dispatch acknowledgement protocol.
                                journal.set_start_dispatch_ack(start_dispatch_ack);
                                // #2277: the leader's disk-pressure start
                                // admission, applied as written.
                                journal.set_start_admission_shed(start_admission_shed);
                                // Per-command actor profiling (off unless
                                // NANOBPM_CMD_PROFILE): time + allocated-byte
                                // delta by command kind, on the engine thread.
                                let timer = crate::cmd_profile::start();
                                let kind = command.kind();
                                // #2244: capture a deployment's requested ids
                                // so its metadata resolves atomically below.
                                let deploy_ids =
                                    crate::deploy_resolution::DeploymentRequestIds::of_command(
                                        &command,
                                    );
                                // #4136: the job a thrown error settles, as
                                // of this apply (which may drop it).
                                let job_error = crate::job_error::JobErrorMeta::before(
                                    journal.state(),
                                    &command,
                                );
                                let outcome = journal.apply_command_attributed_at(
                                    command,
                                    now,
                                    operation_reference,
                                    &terminal_deadlines,
                                    caller.as_ref(),
                                );
                                crate::cmd_profile::finish(timer, kind);
                                match outcome {
                                    Err(e) if e.is_environmental() => {
                                        journal.abort_raft_entry();
                                        return Err(std::io::Error::other(format!(
                                            "environmental failure applying committed \
                                             batch: {e}"
                                        )));
                                    }
                                    outcome => {
                                        let resolution = match (&outcome, deploy_ids) {
                                            (Ok(_), Some(ids)) => {
                                                Some(crate::deploy_resolution::resolve_deployment(
                                                    journal.state(),
                                                    &ids,
                                                ))
                                            }
                                            _ => None,
                                        };
                                        outcomes.push((
                                            kind,
                                            outcome.map(|(ev, _)| (ev, resolution, job_error)),
                                        ))
                                    }
                                }
                            }
                            // Fold exactly the events this entry journals
                            // into the chain and record it in the same frame.
                            let (digest, event_bytes) =
                                journal.sized_raft_entry_digest(log_id.index, cutover);
                            let raft_state =
                                journaled_raft_state(log_id, &membership, Some(digest))
                                    .inspect_err(|_| journal.abort_raft_entry())?;
                            let (_, commit) = journal
                                .commit_raft_entry(log_id.index, raft_state)
                                .inspect_err(|_| journal.abort_raft_entry())?;
                            Ok((outcomes, commit, digest, event_bytes))
                        })
                        .await;
                    let (outcomes, commit, digest, event_bytes) = match applied {
                        Ok(ok) => ok,
                        Err(e) => {
                            tracing::error!(
                                target: super::LOG_TARGET,
                                error = %e,
                                "raft apply: failing closed on a committed entry \
                                 (nothing journaled, last_applied NOT advanced) — \
                                 recover this replica from its journal (#1405)"
                            );
                            return Err(StorageError::from_io_error(
                                ErrorSubject::StateMachine,
                                ErrorVerb::Write,
                                e,
                            ));
                        }
                    };
                    // The entry's single durability barrier.
                    commit.wait().await;
                    self.digest.record(log_id.index, digest.chain);

                    // Build the per-command responses.
                    let mut items = Vec::with_capacity(outcomes.len());
                    // An instance ending here keeps its shell on EVERY replica
                    // (#4517): any of them may lead next and serve the snapshot
                    // the projecting member catches up from. The journal's
                    // projection ledger recorded it, and the retirement
                    // broadcast reaps it once it is projected.
                    for outcome in outcomes {
                        match outcome {
                            (_, Ok((events, deployment, job_error))) => {
                                items.push(ReplicatedItem {
                                    events,
                                    error: None,
                                    error_title: None,
                                    deployment,
                                    job_error,
                                });
                            }
                            // A rejected command produced no events; the log entry is
                            // still consumed so every replica stays in lockstep. The
                            // leader surfaces the mapped rejection to its client,
                            // keyed on the command kind so each endpoint keeps its
                            // HTTP status contract across both deployment modes. #1308.
                            (kind, Err(e)) => {
                                items.push(rejected_item(kind, &e));
                            }
                        }
                    }
                    self.inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_applied = Some(log_id);
                    // Whoever drops the response (the Raft core on a follower)
                    // runs on an async worker, so it must not be the one that
                    // frees an oversized command's events (#4789).
                    if event_bytes >= event_disposal::OFF_WORKER_BYTES {
                        event_disposal::free_off_worker(
                            items.iter().map(|i| Arc::clone(&i.events)).collect(),
                        );
                    }
                    responses.push(ReplicatedResponse { items });
                }
                EntryPayload::Membership(mem) => {
                    // Journal the applied-entry record carrying the NEW
                    // membership (#1405) so a snapshot-less bootstrap that seeds
                    // `last_applied` from the journal also recovers the
                    // membership the skipped log prefix established.
                    let membership = StoredMembership::new(Some(log_id), mem);
                    let journaled_membership = membership.clone();
                    let (commit, digest) = self
                        .engine
                        .with(move |journal| {
                            journal.begin_raft_entry();
                            // A membership entry journals no command events,
                            // but still advances the chain (#1664).
                            let digest = journal.raft_entry_digest(log_id.index, false);
                            let raft_state =
                                journaled_raft_state(log_id, &journaled_membership, Some(digest))
                                    .inspect_err(|_| journal.abort_raft_entry())?;
                            journal
                                .commit_raft_entry(log_id.index, raft_state)
                                .map(|(_, commit)| (commit, digest))
                                .inspect_err(|_| journal.abort_raft_entry())
                        })
                        .await
                        .map_err(|e| {
                            StorageError::from_io_error(
                                ErrorSubject::StateMachine,
                                ErrorVerb::Write,
                                e,
                            )
                        })?;
                    commit.wait().await;
                    self.digest.record(log_id.index, digest.chain);
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    inner.last_applied = Some(log_id);
                    inner.last_membership = membership;
                    responses.push(ReplicatedResponse::default());
                }
            }
        }
        Ok(responses)
    }

    /// Opens a fresh on-disk receive file for an incoming chunked snapshot.
    pub(crate) async fn begin_receiving_snapshot(
        self: &Arc<Self>,
    ) -> Result<SnapshotFile, StorageError> {
        // Engine lifecycle lock (#1473): held SHARED across the sweep AND the
        // file open below — not just a one-shot probe. A predecessor receive
        // that passed a bare `is_retired()` check could still be parked in the
        // `truncate(true)` open while retirement constructs a durable successor
        // on the SAME snapshot dir; both members derive their receive path from
        // the same partition id and process id (`incoming-<pid>-<seq>.tmp`) and
        // each member's `recv_idx` restarts at 0, so the predecessor's delayed
        // open would truncate the successor's just-received incoming snapshot.
        // Holding the epoch-checked guard means retirement cannot complete
        // until this open has finished, and a receive that starts after
        // retirement is refused before it touches the dir.
        let _lifecycle = self.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Read,
                "receive a Raft snapshot",
            )
        })?;
        // Reclaim any orphaned partials from previously-aborted installs in this
        // dir before starting a fresh receive. openraft never resumes a prior
        // `begin_receiving_snapshot` file, so any leftover `incoming-*.tmp` is dead
        // weight: under a catch-up-timeout retry loop (ADR 0019 snapshot churn)
        // each aborted InstallSnapshot would otherwise leave a multi-GB partial
        // behind, and they accumulate until the disk fills. Sweeping here bounds
        // the in-flight partials for this partition to one.
        if let Ok(entries) = std::fs::read_dir(&self.snapshot_dir) {
            for entry in entries.flatten() {
                if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with("incoming-"))
                {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        // A fresh, empty on-disk file that openraft streams the incoming snapshot
        // chunks into (AsyncWrite + AsyncSeek), so the receiving side never buffers
        // the whole snapshot in RAM either.
        let seq = self.recv_idx.fetch_add(1, Ordering::Relaxed);
        let path = self
            .snapshot_dir
            .join(format!("incoming-{}-{seq}.tmp", std::process::id()));
        // Register the receive in flight BEFORE the file is created (#1488
        // review): a concurrent build's publish+reap sweeps every unmatched
        // artifact, so an unregistered receive would be deleted mid-stream.
        let in_flight = InFlightSnapshot::register(&self.in_flight_snapshots, &path);
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .await
            .map_err(|e| StorageError::write_snapshot(None, err_source(&e)))?
            .into_std()
            .await;
        // The chunks are written after this lifecycle guard is gone, so the file
        // belongs to the member's gate, which retirement closes (#4497).
        Ok(SnapshotFile::receiving(
            file,
            path,
            in_flight,
            &self.halt.snapshot_gate(),
        ))
    }
}
