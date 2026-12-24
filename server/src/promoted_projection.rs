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
    /// twice. A no-op when the model already holds `p`'s shard.
    async fn project_promoted_partition(&self, p: u64) -> Result<(), String> {
        // Serialized (#3732 review): a background retry and a repeated
        // promotion request may race on one partition, and the loser's
        // `set_exporter` would replace the winner's exporter channel.
        static PROJECTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _guard = PROJECTING.lock().await;
        if self.store.owns_partition(p) {
            return Ok(());
        }
        let part = self
            .raft
            .get(p)
            .ok_or_else(|| "no local member of the partition".to_string())?;
        let shard = Arc::new(ReadStore::open(None).map_err(|e| e.to_string())?);
        let (tx, rx) = mpsc::channel::<ExportBatch>();
        let queued = Arc::new(AtomicU64::new(0));
        let seeded = Arc::clone(&shard);
        let gauge = Arc::clone(&queued);
        let boot_pause_revision = part
            .sm_engine()
            .try_with(move |j| -> Result<u64, String> {
                // Spill-aware and fail-closed (#3732 review): cold-spilled
                // instances and spilled variables are folded in, so the
                // backfill holds every instance the engine does, and an
                // unreadable cold row aborts the projection instead of
                // silently omitting rows later events can never create.
                let snap = j.try_engine_snapshot().ok_or_else(|| {
                    "the partition's journal is fenced or its cold tier is unreadable".to_string()
                })?;
                seed_promoted_shard(&seeded, &snap.state)?;
                // A gate that starts paused acknowledges that pause at the
                // engine's revision, captured in this same turn (#3732
                // review), exactly like the boot path's `boot_pause_revisions`.
                let pause_revision =
                    pause_ack_revision(snap.state.exporting_phase, snap.state.exporting_revision);
                j.set_exporter(tx, gauge);
                j.set_audit_store(seeded);
                Ok(pause_revision)
            })
            .await
            .ok_or_else(|| "the partition's engine actor is gone".to_string())??;
        // Active instances the backfill recovered, published to `inflight`
        // exactly once (#3732 review): only by the call that registers the
        // shard, and before its exporter thread runs, so a later terminal
        // export subtracts from a baseline that already counts them.
        let seeded_active = shard.active_instance_count();
        if !self.store.add_shard(p, Arc::clone(&shard)) {
            return Ok(());
        }
        self.inflight.fetch_add(seeded_active, Ordering::AcqRel);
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

    use super::{pause_ack_revision, promoted_sink_cfg};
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
}
