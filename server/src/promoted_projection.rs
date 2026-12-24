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

use crate::*;

impl ServerImpl {
    /// Starts projecting every partition in `partitions` this node leads
    /// through a promotion and holds no shard for. A partition whose
    /// projection fails (e.g. an unreadable cold tier) is logged and kept
    /// pending: a background task retries it while this node still leads it
    /// (#3732 review), and a repeated promotion request retries it too, so a
    /// transient failure never leaves the partition unprojected until restart.
    pub(crate) async fn project_promoted_partitions(&self, partitions: &[u64]) {
        let failed = self.try_project_promoted_partitions(partitions).await;
        if failed.is_empty() {
            return;
        }
        let server = self.clone();
        tokio::spawn(async move {
            let mut pending = failed;
            while !pending.is_empty() {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                pending.retain(|&p| server.i_lead_raft(p));
                pending = server.try_project_promoted_partitions(&pending).await;
            }
        });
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
        static PROJECTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _guard = PROJECTING.lock().await;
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
        // draining its mailbox must not hold `PROJECTING` (and the promotion
        // that awaits it) indefinitely, and a timed-out job never runs later
        // to attach an exporter whose receiver is gone. The partition stays
        // pending and the background task retries it.
        let lease = Arc::new(
            tokio::time::timeout(ENGINE_HEALTH_PROBE_BOUND, handle.lifecycle_shared())
                .await
                .map_err(|_| "the partition's engine lifecycle is busy".to_string())?,
        );
        let shard = Arc::new(ReadStore::open(None).map_err(|e| e.to_string())?);
        let (tx, rx) = mpsc::channel::<ExportBatch>();
        let queued = Arc::new(AtomicU64::new(0));
        let seeded = Arc::clone(&shard);
        let gauge = Arc::clone(&queued);
        let bound = handle
            .try_with_within(
                ENGINE_HEALTH_PROBE_BOUND,
                &lease,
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
                        "the partition's journal is fenced or its cold tier is unreadable"
                            .to_string()
                    })?;
                    seed_promoted_shard(&seeded, &snap.state)?;
                    // A gate that starts paused acknowledges that pause at the
                    // engine's revision, captured in this same turn (#3732
                    // review), exactly like the boot path's `boot_pause_revisions`.
                    let pause_revision = pause_ack_revision(
                        snap.state.exporting_phase,
                        snap.state.exporting_revision,
                    );
                    j.set_exporter(tx, gauge);
                    j.set_audit_store(seeded);
                    Ok(Some(pause_revision))
                },
            )
            .await
            .ok_or_else(|| "the partition's engine actor is gone or stalled".to_string())??;
        drop(lease);
        let Some(boot_pause_revision) = bound else {
            return Ok(());
        };
        // Active instances the backfill recovered, published to `inflight`
        // BEFORE the shard is exposed (#3732 review): once exposed, a
        // completion or an orphan sweep may retire a recovered row, and its
        // decrement must find the baseline already counted. Rolled back if
        // registration loses; a rebound shard's stale baseline is released.
        let seeded_active = shard.active_instance_count();
        self.inflight.fetch_add(seeded_active, Ordering::AcqRel);
        let registered = if held {
            self.store
                .replace_shard(p, Arc::clone(&shard))
                .map(|old| release_inflight(&self.inflight, old.active_instance_count()))
                .is_some()
        } else {
            self.store.add_shard(p, Arc::clone(&shard))
        };
        if !registered {
            release_inflight(&self.inflight, seeded_active);
            return Ok(());
        }
        let signals = self.store.export_signals(p).unwrap_or_default();
        // Through the promoted projection sink (#3732 review): the local shard
        // is ALWAYS authoritative for a promoted partition, since it serves
        // these reads and its in-flight accounting is seeded above. A
        // `remote` exporter is therefore teed (local + remote mirror) rather
        // than remote-only, which would leave the local shard frozen at the
        // backfill and the in-flight index empty.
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
            self.engine.clone(),
            self.instances_changed.clone(),
            self.inflight.clone(),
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
            Some((p, part.sm_engine().clone())),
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
            return Some(Resp::Status200_TheProcessInstanceIsSuccessfullyReturned(
                process_instance_result(
                    &chain[0],
                    &readstore::RootResolver::new(|k| {
                        chain
                            .iter()
                            .find(|r| r.key == k)
                            .cloned()
                            .or_else(|| self.store.process_instance(k))
                    }),
                ),
            ));
        }
    }

    /// Retires the orphaned candidates of the collected partitions, split
    /// into (promoted, static) counts for [`sweep_inflight_delta`].
    pub(crate) fn reconcile_orphans_split(
        &self,
        sqlite_candidates: readstore::OrphanCandidates,
        live: &std::collections::BTreeSet<Key>,
        collected: &std::collections::BTreeSet<u64>,
    ) -> (usize, usize) {
        // #3732 review: a promoted partition's shard is always projected
        // locally (teed even in remote mode) and its in-flight count was
        // seeded locally, so its retirements adjust the gauge regardless of
        // `inflight_remote_owned`, which only describes the static shards.
        let (promoted_scope, static_scope): (std::collections::BTreeSet<u64>, _) = collected
            .iter()
            .partition(|&&p| self.holds_promoted_shard(p));
        let mut promoted_candidates = sqlite_candidates.clone();
        promoted_candidates.retain(|k| orphan_candidate_in_collected(k, &promoted_scope));
        let mut static_candidates = sqlite_candidates;
        static_candidates.retain(|k| orphan_candidate_in_collected(k, &static_scope));
        let promoted_reconciled = if promoted_scope.is_empty() {
            0
        } else {
            self.store
                .reconcile_orphaned_active_scoped(&promoted_candidates, live, &promoted_scope)
        };
        let static_reconciled = if static_scope.is_empty() {
            0
        } else {
            self.store
                .reconcile_orphaned_active_scoped(&static_candidates, live, &static_scope)
        };
        (promoted_reconciled, static_reconciled)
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

/// Subtracts `n` from the in-flight gauge, saturating at zero.
fn release_inflight(inflight: &AtomicUsize, n: usize) {
    let _ = inflight.try_update(Ordering::AcqRel, Ordering::Acquire, |v| {
        Some(v.saturating_sub(n))
    });
}

/// Retires exported terminal instance keys: buffers them for the RF>1
/// follower retirement digest and evicts their hot engine state on the
/// partition that minted each key. Shared by the steady-state exporter and the
/// boot-tail redelivery (#2634), so a terminal in the recovered tail is reaped
/// exactly like one in a live batch.
pub(crate) fn retire_terminal_keys(
    completed: Vec<u64>,
    retirements: Option<&RetirementBuffer>,
    engine: &Partitions,
    promoted: Option<&(u64, DeepthiHandle)>,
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
    if let Some(only) = engine.all().first().filter(|_| engine.is_single()) {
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
            // Route by GLOBAL partition id: `all()` is the compacted
            // slice of owned handles, so it cannot be indexed by id.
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

/// The engine handle a terminal key minted on partition `p` is evicted
/// through: the statically owned handle, else the promoted partition's own
/// engine (#3732 review) when this exporter projects that promoted partition.
/// A promoted observer owns no static handle, and Raft apply skips terminal
/// eviction on the leader, so without the fallback completed instances and
/// their jobs would accumulate in the promoted engine.
fn eviction_handle<'a>(
    engine: &'a Partitions,
    promoted: Option<&'a (u64, DeepthiHandle)>,
    p: u64,
) -> Option<&'a DeepthiHandle> {
    engine
        .local_for_partition(p)
        .or_else(|| promoted.filter(|(pp, _)| *pp == p).map(|(_, h)| h))
}
/// The orphan sweep's gauge delta (#3732 review): retirements on promoted
/// (locally projected) shards always count; static-shard retirements count
/// only when local reconciliation owns the gauge.
pub(crate) fn sweep_inflight_delta(
    reconcile_adjusts_gauge: bool,
    promoted_reconciled: usize,
    static_reconciled: usize,
) -> i64 {
    reconcile_inflight_delta(true, promoted_reconciled).saturating_add(reconcile_inflight_delta(
        reconcile_adjusts_gauge,
        static_reconciled,
    ))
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
    use nanobpmn_engine_core::ExportingPhase;

    use super::{pause_ack_revision, promoted_sink_cfg, release_inflight};
    use crate::ReadExporterCfg;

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

    /// #3732 review: in remote exporter mode the static shards' sweep
    /// retirements leave the gauge alone, but a promoted shard is projected
    /// and counted locally, so its retirements must release admission
    /// capacity; otherwise a sweep that beats a backlogged completion leaks it.
    #[test]
    fn promoted_sweep_retirements_always_release_the_gauge() {
        assert_eq!(crate::sweep_inflight_delta(false, 2, 5), -2);
        assert_eq!(crate::sweep_inflight_delta(true, 2, 5), -7);
        assert_eq!(crate::sweep_inflight_delta(false, 0, 5), 0);
    }

    /// #3732 review: a partition promoted while hard-paused at revision R
    /// must hand R (not 0) to its exporter's pause acknowledgement.
    #[test]
    fn pause_ack_revision_carries_a_hard_pause_revision() {
        assert_eq!(pause_ack_revision(ExportingPhase::Paused, 7), 7);
        assert_eq!(pause_ack_revision(ExportingPhase::Exporting, 7), 0);
    }

    /// #3732 review: rolling back or releasing a baseline never wraps the
    /// gauge below zero.
    #[test]
    fn release_inflight_saturates() {
        let g = std::sync::atomic::AtomicUsize::new(3);
        release_inflight(&g, 2);
        assert_eq!(g.load(std::sync::atomic::Ordering::Acquire), 1);
        release_inflight(&g, 5);
        assert_eq!(g.load(std::sync::atomic::Ordering::Acquire), 0);
    }
}
