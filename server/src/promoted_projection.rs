//! Read-model projections of the partitions a manually promoted observer
//! leads (ADR 0072, #3732). Kept out of `main.rs` per the line ratchet
//! (#3380).
//!
//! An observer owns no read-model shard, so after a promotion it led every
//! partition without projecting any of them: recovered instances and new
//! writes were invisible to searches, and by-key reads were forwarded to the
//! lost static owners. On promotion (and when a committed promotion is
//! resumed at boot) each promoted partition gets a shard that is backfilled
//! from its engine state and fed by an exporter for every later commit, and
//! by-key reads of a partition this node projects that way are served
//! locally ([`ServerImpl::projects_promoted_partition`]).

use nanobpmn_engine_core::RaftEntryId;

use crate::*;

impl ServerImpl {
    /// Starts projecting every partition in `partitions` this node leads
    /// through a promotion and holds no shard for. A partition whose
    /// projection fails (e.g. an unreadable cold tier) is logged and kept
    /// pending: a background task retries it while this node still leads it
    /// (#3732 review), and a repeated promotion request retries it too, so a
    /// transient failure never leaves the partition unprojected until restart.
    pub(crate) async fn project_promoted_partitions(&self, partitions: &[u64]) {
        self.promoted
            .wanted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(partitions.iter().copied());
        let _ = self.try_project_promoted_partitions(partitions).await;
        if self.promoted.supervised.swap(true, Ordering::AcqRel) {
            return;
        }
        // One supervisor per server (#3732 review): retries a projection a
        // transient failure left pending, rebinds a shard whose engine actor
        // was rebuilt for a newer lineage, and retires the shard of a
        // partition this node no longer leads, so a detached shard (one no
        // exporter feeds any more) never keeps serving GET and search rows.
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                server.supervise_promoted_partitions().await;
            }
        });
    }

    /// One supervisor pass over every partition a promotion asked this node
    /// to project.
    async fn supervise_promoted_partitions(&self) {
        let wanted: Vec<u64> = self
            .promoted
            .wanted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect();
        let mut led = Vec::new();
        for p in wanted {
            if self.i_lead_raft(p) {
                led.push(p);
            } else {
                self.retire_promoted_projection(p).await;
            }
        }
        let _ = self.try_project_promoted_partitions(&led).await;
    }

    /// Removes partition `p`'s promoted shard from the read model (reads
    /// route to the partition's current owner again) and fences its exporter
    /// out of the in-flight gauge, releasing exactly what it contributed.
    /// Also detaches the exporter from the engine (#4517 review), so this
    /// member keeps and reaps ended instances like any other replica again.
    /// Idempotent: the supervisor repeats it, which retries a detach that a
    /// busy engine refused.
    async fn retire_promoted_projection(&self, p: u64) {
        let _guard = self.promoted.projecting().lock().await;
        if self.engine.local_for_partition(p).is_some() || self.i_lead_raft(p) {
            return;
        }
        if self.store.remove_shard(p).is_some() {
            if let Some(old) = self.promoted.take_live(p) {
                old.gauge.retire(&self.inflight);
            }
            tracing::info!(
                "observer promotion: partition {p} is no longer led here; its promoted \
                 projection is retired (#3732)"
            );
        }
        if let Some(part) = self.raft.get(p) {
            let handle = part.sm_engine().clone();
            if let Err(e) =
                crate::replica_read::bounded_engine_turn(&handle, Journal::clear_exporter).await
            {
                tracing::warn!(
                    "observer promotion: partition {p}'s exporter is not detached yet, \
                     retrying: {e}"
                );
            }
        }
    }

    /// One projection attempt per partition; returns the partitions that
    /// failed.
    async fn try_project_promoted_partitions(&self, partitions: &[u64]) -> Vec<u64> {
        let mut failed = Vec::new();
        for &p in partitions {
            if let Err(e) = self.project_promoted_partition(p).await {
                tracing::error!(
                    "observer promotion: partition {p} is not projected into the local read \
                     model yet, retrying: {e} (#3732)"
                );
                failed.push(p);
            }
        }
        failed
    }

    /// Backfills a fresh shard for `p` from its engine state and wires the
    /// engine's exporter to it, in ONE engine-actor turn: every event the
    /// backfill does not reflect reaches the exporter, and none is projected
    /// twice. A no-op when `p` is statically owned, or when its promoted
    /// shard is still bound to the current engine actor (it has an
    /// exporter). A shard whose actor was rebuilt for a newer lineage (the
    /// fresh journal has no exporter) is rebound (#3732 review): re-backfilled
    /// into a fresh shard that replaces the stale one.
    async fn project_promoted_partition(&self, p: u64) -> Result<(), String> {
        // Serialized (#3732 review): a background retry and a repeated
        // promotion request may race on one partition, and the loser's
        // `set_exporter` would replace the winner's exporter channel.
        let _guard = self.promoted.projecting().lock().await;
        if self.engine.local_for_partition(p).is_some() && self.store.owns_partition(p) {
            return Ok(());
        }
        let held = self.store.owns_partition(p);
        let part = self
            .raft
            .get(p)
            .ok_or_else(|| "no local member of the partition".to_string())?;
        let handle = part.sm_engine().clone();
        // Bounded and cancel-before-start (#3732 review): an actor that stops
        // draining its mailbox must not hold the projection lock (and the promotion
        // that awaits it) indefinitely, and a timed-out job never runs later
        // to attach an exporter whose receiver is gone. The partition stays
        // pending and the background task retries it.
        let shard = Arc::new(ReadStore::open(None).map_err(|e| e.to_string())?);
        let (tx, rx) = mpsc::channel::<ExportBatch>();
        let queued = Arc::new(AtomicU64::new(0));
        let seeded = Arc::clone(&shard);
        let gauge = Arc::clone(&queued);
        let bound = crate::replica_read::bounded_engine_turn(
            &handle,
            move |j| -> Result<Option<u64>, String> {
                if held && j.has_exporter() {
                    return Ok(None);
                }
                // Spill-aware and fail-closed (#3732 review): cold-spilled
                // instances and spilled variables are folded in, so the
                // backfill holds every instance the engine does, and an
                // unreadable cold row aborts the projection instead of
                // silently omitting rows later events can never create.
                let snap = j.try_engine_snapshot().ok_or_else(|| {
                    "the partition's journal is fenced or its cold tier is unreadable".to_string()
                })?;
                seed_promoted_shard(&seeded, &snap.state)?;
                // The backfill projected every ended instance it seeded, whose
                // ends are never exported again: acknowledge them (#4517 review)
                // so they do not pin the projected mark this member broadcasts. Their
                // shells and ended elements stay, and so do later ones: this
                // shard is in memory and is rebuilt from the engine.
                j.acknowledge_backfill();
                // A gate that starts paused acknowledges that pause at the
                // engine's revision, captured in this same turn (#3732
                // review), exactly like the boot path's `boot_pause_revisions`.
                let pause_revision =
                    pause_ack_revision(snap.state.exporting_phase, snap.state.exporting_revision);
                j.set_exporter(tx, gauge);
                j.set_audit_store(seeded);
                Ok(Some(pause_revision))
            },
        )
        .await??;
        let Some(boot_pause_revision) = bound else {
            return Ok(());
        };
        // Active instances the backfill recovered, published to `inflight`
        // BEFORE the shard is exposed (#3732 review): once exposed, a
        // completion or an orphan sweep may retire a recovered row, and its
        // decrement must find the baseline already counted. The baseline and
        // every later delta go through this projection's own gauge fence, so
        // a replaced or retired projection releases exactly what it
        // contributed and its predecessor exporter's late updates are dropped.
        let gauge = Arc::new(PromotedGauge::default());
        gauge.apply(&self.inflight, to_delta(shard.active_instance_count()));
        let registered = if held {
            self.store.replace_shard(p, Arc::clone(&shard)).is_some()
        } else {
            self.store.add_shard(p, Arc::clone(&shard))
        };
        if !registered {
            gauge.retire(&self.inflight);
            return Ok(());
        }
        let live = LiveProjection {
            shard: Arc::clone(&shard),
            gauge: Arc::clone(&gauge),
        };
        if let Some(old) = self.promoted.put_live(p, live) {
            old.gauge.retire(&self.inflight);
        }
        let signals = self.store.export_signals(p).unwrap_or_default();
        // Through the promoted projection sink (#3732 review): the local shard
        // is ALWAYS authoritative for a promoted partition, since it serves
        // these reads and its in-flight accounting is seeded above. A
        // `remote` exporter is therefore teed (local + remote mirror) rather
        // than remote-only, which would leave the local shard frozen at the
        // backfill and the in-flight index empty.
        let capture_worker = start_capture_worker(p, &shard).map_err(|e| e.to_string())?;
        let (sink, _) =
            promoted_sink_cfg(ReadExporterCfg::from_env()).build_sink(p, shard, Default::default());
        spawn_exporter(
            p,
            Vec::new(),
            Vec::new(),
            false,
            rx,
            sink,
            queued,
            ShardRetention::Off,
            self.engine.downgrade(),
            self.instances_changed.clone(),
            self.inflight.clone(),
            Some(gauge),
            self.activity.clone(),
            if self.engine.topology().has_remote_replicas() {
                Some(self.pending_retirements.clone())
            } else {
                None
            },
            signals,
            boot_pause_revision,
            None,
            // Terminal keys evict through the promoted engine (#3732 review).
            Some((p, part.sm_engine().downgrade())),
            capture_worker,
            #[cfg(feature = "console")]
            self.trace_store.clone(),
        );
        tracing::info!("observer promotion: partition {p} is projected into the local read model");
        Ok(())
    }

    /// A local by-key miss on a partition this node projects through a
    /// promotion (#3732), answered from its engine; `None` when `key`'s
    /// partition is not a promoted one (the caller's routing applies).
    pub(crate) async fn promoted_instance_miss(
        &self,
        key: u64,
        visible: &nanobpmn_engine_core::identity::read_scope::ReadScope,
    ) -> Option<apis::process_instance::GetProcessInstanceResponse> {
        use apis::process_instance::GetProcessInstanceResponse as Resp;
        let forbidden = || Resp::Status403_Forbidden(ReadFamily::ProcessInstance.forbidden());
        // #3732: a promoted observer's backfill holds no cold-spilled
        // instance, so a local miss on a partition it projects is answered
        // from its engine before reporting 404; a lookup that cannot decide
        // (fenced journal, unreadable cold row, dead actor) answers 503.
        if !self.projects_promoted_partition(partition_of(key)) {
            return None;
        }
        {
            let chain = match self.process_instance_lookup_from_replica(key).await {
                Ok(Some(chain)) => chain,
                Ok(None) => {
                    return Some(
                        Resp::Status404_TheProcessInstanceWithTheGivenKeyWasNotFound(rejection(
                            ProblemKind::NotFound,
                            format!("No process instance with key {key}."),
                        )),
                    );
                }
                // A lookup that could not decide is retryable, never a 404
                // (lifted to 503 by `engine_forbidden::guard`).
                Err(e) => {
                    return Some(
                        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                            rejection(
                                ProblemKind::Unavailable,
                                format!("process instance {key} could not be read: {e}"),
                            ),
                        ),
                    );
                }
            };
            if !visible.admits(&chain[0].process_definition_id) {
                return Some(forbidden());
            }
            Some(Resp::Status200_TheProcessInstanceIsSuccessfullyReturned(
                self.replica_instance_result(&chain),
            ))
        }
    }

    /// Ended instance `key` from this node's promoted projection, for a peer
    /// that cannot reach the static owner (#4706 review): the promoted engine
    /// evicts an ended instance once its shard has projected it, so the
    /// shard's history is then the only copy here. `None` unless the shard is
    /// proven to have projected through a leader-confirmed position taken
    /// after the call and is still the current one. The caller bounds the
    /// whole answer ([`REPLICA_READ_BOUND`](crate::replica_read::REPLICA_READ_BOUND)).
    pub(crate) async fn promoted_history_body(&self, key: u64) -> Option<serde_json::Value> {
        let p = partition_of(key);
        if !self.projects_promoted_partition(p) {
            return None;
        }
        let part = self.raft.get(p)?;
        Box::pin(self.partition_raft_fence(p, true, ENGINE_HEALTH_PROBE_BOUND))
            .await
            .ok()?;
        // Under the projection lock the captured shard is the one the
        // engine's exporter feeds: a rebind swaps both while holding it.
        let (shard, fence) = {
            let _guard = self.promoted.projecting().lock().await;
            let shard = self.store.shard_for_partition(p)?;
            let fence = crate::replica_read::bounded_engine_turn(part.sm_engine(), |j| {
                (!j.is_fenced()).then(|| j.projection_fence()).flatten()
            })
            .await
            .ok()??;
            (shard, fence)
        };
        // A dropped fence means the exporter is gone or hard-paused: not
        // projected.
        fence.await.ok()?;
        let server = self.clone();
        crate::store_read::read(move || server.projected_history_row(p, &part, &shard, key))
            .await
            .ok()?
    }

    /// The second half of [`promoted_history_body`](Self::promoted_history_body):
    /// `key`'s row in `shard`, which projected through the fence `part`
    /// passed. Both are judged AFTER the row is read, so a shard retired or
    /// replaced, or leadership lost, in between serves nothing. Only an ended
    /// row is history; the engine answers for every other state. Blocks while a
    /// batch is projected into the shard: call it on the blocking pool (#4791).
    pub(crate) fn projected_history_row(
        &self,
        p: u64,
        part: &Arc<crate::raft::RaftPartition>,
        shard: &Arc<ReadStore>,
        key: u64,
    ) -> Option<serde_json::Value> {
        let row = shard.try_process_instance(key).ok()??;
        if !matches!(
            row.state,
            ProcessInstanceState::Completed | ProcessInstanceState::Terminated
        ) {
            return None;
        }
        let result = self.replica_instance_result(std::slice::from_ref(&row));
        let current = self.projects_promoted_partition(p)
            && !self.promotion_adoption_pending(p)
            && !part.awaiting_leader_state()
            && self.raft.get(p).is_some_and(|now| Arc::ptr_eq(&now, part))
            && self
                .store
                .shard_for_partition(p)
                .is_some_and(|now| Arc::ptr_eq(&now, shard));
        current.then(|| serde_json::to_value(result).ok()).flatten()
    }

    /// Retires the orphaned candidates of the collected partitions and takes
    /// them off the in-flight gauge, shard by shard; returns how many. Blocks
    /// while a projection holds a shard: call it on the blocking pool.
    ///
    /// The wait for a shard may be long, so everything the sweep decided
    /// before it is checked again once the shard is free
    /// ([`readstore::ScannedShard::retire`], #4988 review).
    ///
    /// A promoted partition's rows are retired in the shard captured together
    /// with its gauge fence, and counted through that fence (#3732 review): if
    /// the projection is replaced or removed meanwhile, the fence drops the
    /// update, so the successor's share is never reduced by rows it did not
    /// count. A promoted partition without a live projection, or whose
    /// projection is not the one the candidates were read from, is left for a
    /// later sweep: `live` says nothing about the rows of a later backfill.
    pub(crate) fn retire_orphans(
        &self,
        mut candidates: readstore::OrphanCandidates,
        live: &std::collections::BTreeSet<Key>,
        collected: &std::collections::BTreeSet<u64>,
    ) -> usize {
        let (static_scope, promoted_scope): (std::collections::BTreeSet<u64>, _) = collected
            .iter()
            .partition(|&&p| self.engine.local_for_partition(p).is_some());
        let mut promoted_reconciled = 0usize;
        for p in promoted_scope {
            let Some(projection) = self.promoted.live(p) else {
                continue;
            };
            let Some(scanned) = candidates.of_shard(&projection.shard) else {
                continue;
            };
            let scope = std::collections::BTreeSet::from([p]);
            let count = |n| projection.gauge.apply(&self.inflight, -to_delta(n));
            let n = scanned.retire(live, Some(&scope), count);
            promoted_reconciled = promoted_reconciled.saturating_add(n);
        }
        candidates.retain(|k| orphan_candidate_in_collected(k, &static_scope));
        let count = |n| {
            let adjusts = !self.inflight_remote_owned.load(Ordering::Relaxed);
            crate::inflight_saturating_add_signed(
                &self.inflight,
                crate::reconcile_inflight_delta(adjusts, n),
            );
        };
        let static_reconciled =
            self.store
                .reconcile_orphaned_active_scoped(&candidates, live, &static_scope, &count);
        promoted_reconciled.saturating_add(static_reconciled)
    }

    /// Whether by-key reads of partition `p` are served by this node's
    /// promoted projection (#3732): it holds `p`'s shard without statically
    /// owning `p`, and it currently leads `p`. Once it no longer leads `p`
    /// (a returning voter reclaimed it), reads route to the static owner
    /// again, since the shard stops receiving that lineage's writes.
    pub(crate) fn projects_promoted_partition(&self, p: u64) -> bool {
        self.holds_promoted_shard(p) && self.i_lead_raft(p)
    }

    /// Whether this node holds a read-model shard for `p` without statically
    /// owning `p`: a promoted projection, which is always maintained locally
    /// (teed even in remote exporter mode), so its in-flight accounting is
    /// local too (#3732 review).
    pub(crate) fn holds_promoted_shard(&self, p: u64) -> bool {
        self.engine.local_for_partition(p).is_none() && self.store.owns_partition(p)
    }
}

fn to_delta(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// A live promoted projection: its shard and the fence of what that shard
/// contributes to the in-flight gauge. Kept as one value, so no caller can
/// count one projection's rows through another's fence.
#[derive(Clone)]
struct LiveProjection {
    shard: Arc<ReadStore>,
    gauge: Arc<PromotedGauge>,
}

/// The promoted projections this server maintains (#3732).
#[derive(Default)]
pub(crate) struct PromotedProjections {
    /// Partitions a promotion asked this node to project.
    wanted: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// Each live promoted projection.
    live: std::sync::Mutex<std::collections::BTreeMap<u64, LiveProjection>>,
    /// Whether the supervisor task runs.
    supervised: std::sync::atomic::AtomicBool,
    /// Serializes every projection, rebind and retirement of a promoted
    /// partition (#3732 review): a supervisor pass and a repeated promotion
    /// request may race on one partition, and the loser's `set_exporter`
    /// would replace the winner's exporter channel. Per server (#4491): it
    /// guards this server's shards only, so it must never make one server
    /// wait on another's projection.
    projecting: tokio::sync::Mutex<()>,
}

impl PromotedProjections {
    /// The lock serializing this server's projections (#4491).
    fn projecting(&self) -> &tokio::sync::Mutex<()> {
        &self.projecting
    }

    fn live(&self, p: u64) -> Option<LiveProjection> {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .cloned()
    }

    fn put_live(&self, p: u64, new: LiveProjection) -> Option<LiveProjection> {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, new)
    }

    fn take_live(&self, p: u64) -> Option<LiveProjection> {
        self.live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&p)
    }
}

/// One promoted projection's share of the in-flight gauge, fenced by
/// generation (#3732 review). Every update the projection makes (its
/// backfill baseline, its exporter's deltas, its sweep retirements) goes
/// through [`apply`](Self::apply), which records what it contributed. Once
/// [`retire`](Self::retire)d (the shard was replaced or removed), the
/// contribution is released in one step and every later update from the
/// predecessor exporter is dropped, so a late completion can never reduce
/// the successor's baseline.
#[derive(Default)]
pub(crate) struct PromotedGauge {
    /// (retired, net contribution), updated together under the lock.
    state: std::sync::Mutex<(bool, i64)>,
    /// Run once, right after an update moved the gauge and before the fence
    /// records it.
    #[cfg(test)]
    before_record: std::sync::Mutex<Option<crate::TestHook>>,
}

impl PromotedGauge {
    /// Applies `delta` to `inflight` and records it, unless retired.
    pub(crate) fn apply(&self, inflight: &AtomicUsize, delta: i64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.0 || delta == 0 {
            return;
        }
        // Record what this update moved (saturation at zero moves less), so a
        // retirement never releases more than this projection added.
        let moved = crate::inflight_saturating_add_signed(inflight, delta);
        #[cfg(test)]
        if let Some(hook) = self.before_record.lock().ok().and_then(|mut h| h.take()) {
            hook();
        }
        st.1 = st.1.saturating_add(moved);
    }

    /// Fences the projection out and releases its net contribution.
    pub(crate) fn retire(&self, inflight: &AtomicUsize) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.0 {
            return;
        }
        st.0 = true;
        if st.1 > 0 {
            crate::inflight_saturating_add_signed(inflight, -st.1);
        }
        st.1 = 0;
    }
}

/// Applies an exporter's in-flight `delta`: through its projection's gauge
/// fence when it projects a promoted partition, else straight to the gauge.
pub(crate) fn apply_inflight(inflight: &AtomicUsize, fence: Option<&PromotedGauge>, delta: i64) {
    match fence {
        Some(g) => g.apply(inflight, delta),
        None => {
            crate::inflight_saturating_add_signed(inflight, delta);
        }
    }
}

/// Retires exported terminal instance keys: buffers them for the RF>1
/// follower retirement digest and evicts their hot engine state on the
/// partition that minted each key. Shared by the steady-state exporter and the
/// boot-tail redelivery (#2634), so a terminal in the recovered tail is reaped
/// exactly like one in a live batch.
pub(crate) fn retire_terminal_keys(
    completed: Vec<u64>,
    retirements: Option<&RetirementBuffer>,
    engine: &WeakPartitions,
    promoted: Option<&(u64, WeakDeepthiHandle)>,
) {
    if completed.is_empty() {
        return;
    }
    // Under RF>1, buffer the same terminal keys for broadcast to
    // this partition's followers (the retirement digest). Leader-local
    // completion + this exporter eviction never enter the raft log, so
    // a follower replica would otherwise pile them up as never-reaped
    // `Active` shells. Grouped by minting partition (a batch may span
    // the shard's owned partitions); the ~500 ms tick drains + sends.
    if let Some(buf) = retirements {
        let mut buf = buf.lock().unwrap_or_else(|e| e.into_inner());
        for &key in &completed {
            buf.entry(nanobpmn_engine_core::partition_of(key))
                .or_default()
                .push(key);
        }
    }
    // Reclaim hot state for the whole batch; no per-batch
    // shrink_to_fit (reallocating every map needlessly throttles
    // command throughput — capacity is reused by new instances).
    // Each instance lives on the partition that minted its key, so
    // route the eviction there. Fire-and-forget: the exporter has
    // no reply to wait for.
    if let Some(only) = engine.only() {
        only.spawn_job(move |journal| {
            journal.evict_instances(&completed);
        });
    } else {
        let mut by_partition: std::collections::HashMap<usize, Vec<u64>> =
            std::collections::HashMap::new();
        for key in completed {
            by_partition
                .entry(nanobpmn_engine_core::partition_of(key) as usize)
                .or_default()
                .push(key);
        }
        for (idx, keys) in by_partition {
            // Route by GLOBAL partition id.
            // A completed instance is always owned locally (it came
            // from this node's read-store export), so this resolves.
            if let Some(handle) = eviction_handle(engine, promoted, idx as u64) {
                handle.spawn_job(move |journal| {
                    journal.evict_instances(&keys);
                });
            }
        }
    }
}

/// The last Raft entry `events` complete, if any.
pub(crate) fn last_raft_entry<'a>(
    events: impl DoubleEndedIterator<Item = &'a nanobpmn_engine_core::Event>,
) -> Option<RaftEntryId> {
    events.rev().find_map(|e| match e {
        nanobpmn_engine_core::Event::RaftEntryApplied {
            index, raft_state, ..
        } => Some(RaftEntryId::new(*index, raft_state)),
        _ => None,
    })
}

/// Tells partition `partition`'s engine that its Raft entries up to `entry` are
/// projected, so it drops the ended element instances it kept for a snapshot,
/// unless this member's read model is rebuilt from them (#4957). Call it after exporting `entry` to `sink`: it is sent once the sink
/// confirms everything exported so far, which a remote target does later.
/// Fire-and-forget, like the eviction of [`retire_terminal_keys`].
pub(crate) fn acknowledge_projected_entry(
    entry: Option<RaftEntryId>,
    sink: &dyn ProjectionSink,
    partition: u64,
    engine: &WeakPartitions,
    promoted: Option<&(u64, WeakDeepthiHandle)>,
) {
    if let Some(entry) = entry
        && let Some(handle) = eviction_handle(engine, promoted, partition).cloned()
    {
        sink.once_acknowledged(Box::new(move || {
            handle.spawn_job(move |journal| journal.elements_projected(entry));
        }));
    }
}

/// The engine handle a terminal key minted on partition `p` is evicted
/// through: the statically owned handle, else the promoted partition's own
/// engine (#3732 review) when this exporter projects that promoted partition.
/// A promoted observer owns no static handle, and Raft apply skips terminal
/// eviction on the leader, so without the fallback completed instances and
/// their jobs would accumulate in the promoted engine.
fn eviction_handle<'a>(
    engine: &'a WeakPartitions,
    promoted: Option<&'a (u64, WeakDeepthiHandle)>,
    p: u64,
) -> Option<&'a WeakDeepthiHandle> {
    engine
        .local_for_partition(p)
        .or_else(|| promoted.filter(|(pp, _)| *pp == p).map(|(_, h)| h))
}
/// The exporter configuration a promoted partition projects through: the
/// configured one, except that a remote-only exporter becomes a tee to the
/// same endpoint, so the local shard keeps projecting every commit.
fn promoted_sink_cfg(cfg: ReadExporterCfg) -> ReadExporterCfg {
    match cfg {
        ReadExporterCfg::Remote { endpoint } => ReadExporterCfg::Tee { endpoint },
        other => other,
    }
}

/// Backfills an empty promoted shard from the partition's engine `state`,
/// recording its exporting phase so the exporter gate starts in the
/// engine's phase (a paused engine stays paused).
fn seed_promoted_shard(
    shard: &ReadStore,
    state: &nanobpmn_engine_core::State,
) -> Result<(), String> {
    shard
        .seed_from_engine_state(state)
        .map_err(|e| e.to_string())?;
    let phase = state.exporting_phase;
    shard
        .record_exporting_state(
            phase,
            nanobpmn_engine_core::next_exporting_hold(phase, None, 0),
            state.exporting_revision,
        )
        .map_err(|e| e.to_string())
}

/// The revision a promoted exporter's gate acknowledges as its starting
/// pause: the engine's exporting revision when it is hard-paused, else 0
/// (the same rule as the boot path's `boot_pause_revisions`).
fn pause_ack_revision(phase: nanobpmn_engine_core::ExportingPhase, revision: u64) -> u64 {
    if phase == nanobpmn_engine_core::ExportingPhase::Paused {
        revision
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use nanobpmn_engine_core::{Event, ExportingPhase};

    use super::{
        LiveProjection, PromotedGauge, PromotedProjections, apply_inflight, pause_ack_revision,
        promoted_sink_cfg,
    };
    use crate::readstore::ReadStore;
    use crate::{Journal, ReadExporterCfg};

    /// #4491: the projection lock guards ONE server's shards and exporters,
    /// so it is per server. A process-wide lock made a promotion wait behind
    /// every other in-process server's projection supervisor (each pass
    /// bounded by engine-turn timeouts against dead actors), so a promotion
    /// under parallel cluster tests stalled past its caller's deadline.
    #[test]
    fn projection_lock_is_per_server() {
        let a = PromotedProjections::default();
        let b = PromotedProjections::default();
        let _held = a.projecting().try_lock().expect("a is free");
        assert!(
            b.projecting().try_lock().is_ok(),
            "another server's projection never waits on this one's"
        );
        assert!(a.projecting().try_lock().is_err(), "it still serializes a");
    }

    /// #3732 review: a promoted partition never projects remote-only, so its
    /// local shard (which serves the reads) sees every create and completion.
    #[test]
    fn promoted_sink_keeps_the_local_projection() {
        let e = Some("http://localhost:1".to_string());
        assert!(matches!(
            promoted_sink_cfg(ReadExporterCfg::Remote { endpoint: e.clone() }),
            ReadExporterCfg::Tee { endpoint } if endpoint == e
        ));
        assert!(matches!(
            promoted_sink_cfg(ReadExporterCfg::Tee {
                endpoint: e.clone()
            }),
            ReadExporterCfg::Tee { .. }
        ));
        assert!(matches!(
            promoted_sink_cfg(ReadExporterCfg::Sqlite),
            ReadExporterCfg::Sqlite
        ));
    }

    /// #3732 review: a partition promoted while hard-paused at revision R
    /// must hand R (not 0) to its exporter's pause acknowledgement.
    #[test]
    fn pause_ack_revision_carries_a_hard_pause_revision() {
        assert_eq!(pause_ack_revision(ExportingPhase::Paused, 7), 7);
        assert_eq!(pause_ack_revision(ExportingPhase::Exporting, 7), 0);
    }

    /// #3732 review: a replaced projection's late exporter update (a
    /// completion queued before the replacement) must not reduce the
    /// successor's baseline: retiring releases exactly the predecessor's net
    /// contribution and fences its later deltas.
    #[test]
    fn a_retired_projection_cannot_move_the_gauge() {
        let g = AtomicUsize::new(0);
        let old = PromotedGauge::default();
        old.apply(&g, 2); // two Active instances
        let new = PromotedGauge::default();
        new.apply(&g, 1); // the successor's baseline: one still Active
        old.retire(&g);
        assert_eq!(g.load(Ordering::Acquire), 1);
        old.apply(&g, -1); // the predecessor's late completion
        assert_eq!(g.load(Ordering::Acquire), 1);
        old.retire(&g); // idempotent
        assert_eq!(g.load(Ordering::Acquire), 1);
    }

    /// #3732 review: sweep retirements and completions net against the
    /// contribution, so retiring after them releases only what remains, and
    /// saturation never lets a retirement release more than was added.
    #[test]
    fn retirement_releases_the_net_contribution() {
        let g = AtomicUsize::new(5);
        let p = PromotedGauge::default();
        p.apply(&g, 3);
        p.apply(&g, -1);
        p.retire(&g);
        assert_eq!(g.load(Ordering::Acquire), 5);
        let g = AtomicUsize::new(1);
        let p = PromotedGauge::default();
        p.apply(&g, -4); // saturates: moves 1
        p.apply(&g, 2);
        p.retire(&g);
        assert_eq!(g.load(Ordering::Acquire), 1);
    }

    /// #4988 review: a fence records what its own update moved, not what
    /// another projection moved between that update and the record, so retiring
    /// it releases no share but its own.
    #[test]
    fn concurrent_projections_release_only_their_own_share() {
        let g = Arc::new(AtomicUsize::new(0));
        let (one, other) = (PromotedGauge::default(), Arc::new(PromotedGauge::default()));
        one.apply(&g, 3);
        let (gauge, writer) = (Arc::clone(&g), Arc::clone(&other));
        *one.before_record.lock().unwrap() = Some(Box::new(move || writer.apply(&gauge, 2)));
        one.apply(&g, -1);
        assert_eq!(g.load(Ordering::Acquire), 4, "both updates landed");
        one.retire(&g);
        assert_eq!(g.load(Ordering::Acquire), 2, "the other share is intact");
        other.retire(&g);
        assert_eq!(g.load(Ordering::Acquire), 0);
    }

    /// The gauge reports what a saturated update moved.
    #[test]
    fn the_gauge_reports_what_an_update_moved() {
        let g = AtomicUsize::new(3);
        assert_eq!(crate::inflight_saturating_add_signed(&g, 2), 2);
        assert_eq!(crate::inflight_saturating_add_signed(&g, -1), -1);
        assert_eq!(crate::inflight_saturating_add_signed(&g, -9), -4);
        assert_eq!(crate::inflight_saturating_add_signed(&g, -9), 0);
    }

    const P: u64 = 1;

    /// A server that owns partition 0 only, so `P` can be a promoted one.
    fn server_without_p() -> crate::ServerImpl {
        let topology = crate::cluster::Topology::genesis(crate::cluster::ClusterSettings {
            node_id: 0,
            peers: vec!["http://n0".into(), "http://n1".into()],
            num_partitions: 2,
            replication_factor: 1,
            observers: Vec::new(),
        });
        let journals = topology.local_partitions();
        let journals = journals.iter().map(|p| Journal::in_memory_partition(*p));
        let server = crate::build_server_in_memory(journals.collect(), topology);
        assert!(server.engine.local_for_partition(P).is_none());
        server
    }

    fn created(key: u64) -> Event {
        Event::ProcessInstanceCreated {
            instance_key: key,
            process_id: "p".to_string(),
            variables: std::collections::BTreeMap::new(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    /// A projection of `P` holding `key` as its one Active instance, counted.
    fn projection_of(server: &crate::ServerImpl, key: u64) -> LiveProjection {
        let shard = Arc::new(ReadStore::open(None).unwrap());
        shard.export(&[&created(key)]).unwrap();
        let gauge = Arc::new(PromotedGauge::default());
        gauge.apply(&server.inflight, 1);
        LiveProjection { shard, gauge }
    }

    /// Exposes `new` as `P`'s projection in place of the live one.
    fn replace_projection(server: &crate::ServerImpl, new: LiveProjection) {
        assert!(
            server
                .store
                .replace_shard(P, Arc::clone(&new.shard))
                .is_some()
        );
        let old = server.promoted.put_live(P, new).expect("a live projection");
        old.gauge.retire(&server.inflight);
    }

    /// #4988 review: a projection replaced after its suspects were judged but
    /// before the queued retirement starts: the suspects are not looked up in
    /// the successor, where the same key may be a running instance.
    #[test]
    fn suspects_of_a_replaced_projection_are_not_retired_in_its_successor() {
        let server = server_without_p();
        let key = nanobpmn_engine_core::compose_key(P, 1);
        let before = server.inflight.load(Ordering::Acquire);
        let old = projection_of(&server, key);
        assert!(server.store.add_shard(P, Arc::clone(&old.shard)));
        assert!(server.promoted.put_live(P, old).is_none());
        let candidates = server.store.orphan_suspects(&|k| k == key);
        assert_eq!(candidates.len(), 1);

        let new = projection_of(&server, key);
        replace_projection(&server, new.clone());
        let retired = server.retire_orphans(candidates, &BTreeSet::new(), &BTreeSet::from([P]));

        assert_eq!(retired, 0);
        assert_eq!(new.shard.active_instance_count(), 1);
        assert_eq!(server.inflight.load(Ordering::Acquire), before + 1);
    }

    /// #4988 review: a projection replaced while the orphan sweep waits for
    /// its shard keeps its successor's share: the sweep counts the row it
    /// retires through the fence of the shard it retired it in.
    #[test]
    fn a_sweep_of_a_replaced_projection_leaves_its_successor_alone() {
        let server = server_without_p();
        let key = nanobpmn_engine_core::compose_key(P, 1);
        let before = server.inflight.load(Ordering::Acquire);
        let old = projection_of(&server, key);
        assert!(server.store.add_shard(P, Arc::clone(&old.shard)));
        assert!(server.promoted.put_live(P, old.clone()).is_none());
        let candidates = server.store.orphan_suspects(&|k| k == key);
        assert_eq!(candidates.len(), 1);

        std::thread::scope(|s| {
            let write = old.shard.hold_write_lock();
            let sweep = s.spawn(|| {
                server.retire_orphans(candidates, &BTreeSet::new(), &BTreeSet::from([P]))
            });
            let started = std::time::Instant::now();
            while old.shard.lock_waiters() == 0 && started.elapsed().as_secs() < 30 {
                std::thread::yield_now();
            }
            let waited = old.shard.lock_waiters() > 0;
            replace_projection(&server, projection_of(&server, key));
            drop(write);
            assert_eq!(sweep.join().unwrap(), 1);
            assert!(waited, "the sweep never waited for the replaced shard");
        });
        assert_eq!(
            server.inflight.load(Ordering::Acquire),
            before + 1,
            "the successor's Active instance is no longer counted"
        );

        // A sweep of the live projection does count.
        let candidates = server.store.orphan_suspects(&|k| k == key);
        let retired = server.retire_orphans(candidates, &BTreeSet::new(), &BTreeSet::from([P]));
        assert_eq!(retired, 1);
        assert_eq!(server.inflight.load(Ordering::Acquire), before);
    }

    /// Runs `meanwhile` while the retirement of `key`, the one Active row of the
    /// static partition 0, waits for its shard; returns how many rows the
    /// retirement took.
    fn retire_while(server: &crate::ServerImpl, key: u64, meanwhile: impl FnOnce()) -> usize {
        let shard = server.store.shard_for_partition(0).unwrap();
        let candidates = server.store.orphan_suspects(&|k| k == key);
        assert_eq!(candidates.len(), 1);
        std::thread::scope(|s| {
            let write = shard.hold_write_lock();
            let sweep = s.spawn(|| {
                server.retire_orphans(candidates, &BTreeSet::new(), &BTreeSet::from([0]))
            });
            let started = std::time::Instant::now();
            while shard.lock_waiters() == 0 && started.elapsed().as_secs() < 30 {
                std::thread::yield_now();
            }
            let waited = shard.lock_waiters() > 0;
            meanwhile();
            drop(write);
            let retired = sweep.join().unwrap();
            assert!(waited, "the sweep never waited for the shard");
            retired
        })
    }

    /// Counts one Active row of the static partition 0, in a shard no exporter
    /// feeds. The exporter thread the server started publishes its gate's held
    /// signal whenever it first runs, so on a loaded host it could clear the one
    /// a test has just set.
    fn counted_static_row(server: &crate::ServerImpl) -> u64 {
        let key = nanobpmn_engine_core::compose_key(0, 1);
        let shard = Arc::new(ReadStore::open(None).unwrap());
        assert!(server.store.replace_shard(0, Arc::clone(&shard)).is_some());
        let signals = server.store.export_signals(0).unwrap();
        assert_eq!(
            Arc::strong_count(&signals),
            2,
            "only the model and this test hold the signals, no exporter"
        );
        shard.export(&[&created(key)]).unwrap();
        server.inflight.fetch_add(1, Ordering::AcqRel);
        key
    }

    /// #4988 review: a hard pause that begins while the retirement waits for
    /// its shard: the rows may lag behind events the gate now holds.
    #[test]
    fn a_retirement_a_hard_pause_overtakes_changes_nothing() {
        let server = server_without_p();
        let key = counted_static_row(&server);
        let before = server.inflight.load(Ordering::Acquire);
        let signals = server.store.export_signals(0).unwrap();
        let retired = retire_while(&server, key, || {
            signals.set_held_suffix_pending(true);
            signals.ack_paused(1);
        });
        assert_eq!(retired, 0);
        assert_eq!(server.store.active_instance_count(), 1);
        assert_eq!(server.inflight.load(Ordering::Acquire), before);

        signals.set_held_suffix_pending(false);
        assert_eq!(retire_while(&server, key, || ()), 1);
        assert_eq!(server.inflight.load(Ordering::Acquire), before - 1);
    }

    /// #4988 review: a hard pause is acknowledged only after the rows an
    /// admitted retirement took are off the gauge.
    #[test]
    fn a_pause_is_acknowledged_after_an_admitted_retirement() {
        let server = server_without_p();
        let key = counted_static_row(&server);
        let shard = server.store.shard_for_partition(0).unwrap();
        let signals = server.store.export_signals(0).unwrap();
        let candidates = server.store.orphan_suspects(&|k| k == key);
        let mut while_counting = None;
        std::thread::scope(|s| {
            let scanned = candidates.of_shard(&shard).unwrap();
            let retired = scanned.retire(&BTreeSet::new(), None, |_| {
                s.spawn(|| signals.ack_paused(1));
                // Until the acknowledgement has met the retirement, or gone
                // past it.
                let started = std::time::Instant::now();
                while signals.acks_blocked() == 0
                    && signals.paused_ack() == 0
                    && started.elapsed().as_secs() < 30
                {
                    std::thread::yield_now();
                }
                while_counting = Some((signals.acks_blocked(), signals.paused_ack()));
            });
            assert_eq!(retired, 1);
        });
        assert_eq!(
            while_counting,
            Some((1, 0)),
            "(blocked, acknowledged): the acknowledgement did not wait"
        );
        assert_eq!(signals.paused_ack(), 1);
    }

    /// #4988 review: a snapshot the shard is reconciled with between the read
    /// of the suspects and their retirement may hold one of them as running, so
    /// a live set older than it retires nothing.
    #[test]
    fn a_retirement_a_reseed_overtakes_changes_nothing() {
        let server = server_without_p();
        let key = counted_static_row(&server);
        let before = server.inflight.load(Ordering::Acquire);
        let candidates = server.store.orphan_suspects(&|k| k == key);
        let shard = server.store.shard_for_partition(0).unwrap();
        shard
            .reconcile_from_engine_state(&nanobpmn_engine_core::State::default())
            .unwrap();
        let scope = BTreeSet::from([0]);
        assert_eq!(
            server.retire_orphans(candidates, &BTreeSet::new(), &scope),
            0
        );
        assert_eq!(server.store.active_instance_count(), 1);
        assert_eq!(server.inflight.load(Ordering::Acquire), before);

        // The next sweep reads its suspects after the reseed.
        assert_eq!(retire_while(&server, key, || ()), 1);
        assert_eq!(server.inflight.load(Ordering::Acquire), before - 1);
    }

    /// #4988 review: a promoted shard removed after it was scanned may still be
    /// busy. The retirement of the static rows does not wait for it.
    #[test]
    fn a_removed_shard_does_not_hold_up_the_static_rows() {
        let server = server_without_p();
        let key = counted_static_row(&server);
        let before = server.inflight.load(Ordering::Acquire);
        let removed = projection_of(&server, nanobpmn_engine_core::compose_key(P, 1));
        assert!(server.store.add_shard(P, Arc::clone(&removed.shard)));
        let candidates = server.store.orphan_suspects(&|_| true);
        assert_eq!(candidates.len(), 2);
        assert!(server.store.remove_shard(P).is_some());
        removed.gauge.retire(&server.inflight);

        std::thread::scope(|s| {
            let busy = removed.shard.hold_write_lock();
            let (done, retired) = std::sync::mpsc::channel();
            let server = &server;
            s.spawn(move || {
                let scope = BTreeSet::from([0, P]);
                done.send(server.retire_orphans(candidates, &BTreeSet::new(), &scope))
            });
            let retired = retired.recv_timeout(std::time::Duration::from_secs(30));
            drop(busy);
            assert_eq!(retired, Ok(1), "it waited for the removed shard");
        });
        assert_eq!(
            server.store.process_instance(key).map(|r| r.state),
            Some(crate::ProcessInstanceState::Completed)
        );
        assert_eq!(server.inflight.load(Ordering::Acquire), before - 1);
    }

    /// A static exporter (no fence) updates the gauge directly.
    #[test]
    fn unfenced_updates_go_straight_to_the_gauge() {
        let g = AtomicUsize::new(1);
        apply_inflight(&g, None, -3);
        assert_eq!(g.load(Ordering::Acquire), 0);
    }
}
