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
    /// through a promotion and holds no shard for. Best effort per
    /// partition: a failure is logged, and reads of that partition keep
    /// their pre-promotion routing.
    pub(crate) async fn project_promoted_partitions(&self, partitions: &[u64]) {
        for &p in partitions {
            if let Err(e) = self.project_promoted_partition(p).await {
                tracing::error!(
                    "observer promotion: partition {p} is not projected into the local read \
                     model: {e} (#3732)"
                );
            }
        }
    }

    /// Backfills a fresh shard for `p` from its engine state and wires the
    /// engine's exporter to it, in ONE engine-actor turn: every event the
    /// backfill does not reflect reaches the exporter, and none is projected
    /// twice. A no-op when the model already holds `p`'s shard.
    async fn project_promoted_partition(&self, p: u64) -> Result<(), String> {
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
        part.sm_engine()
            .try_with(move |j| -> Result<(), String> {
                if j.is_fenced() {
                    return Err("the partition's journal is fenced".into());
                }
                seed_promoted_shard(&seeded, j.engine().state())?;
                j.set_exporter(tx, gauge);
                j.set_audit_store(seeded);
                Ok(())
            })
            .await
            .ok_or_else(|| "the partition's engine actor is gone".to_string())??;
        if !self.store.add_shard(p, Arc::clone(&shard)) {
            return Ok(());
        }
        let signals = self.store.export_signals(p).unwrap_or_default();
        spawn_exporter(
            p,
            Vec::new(),
            Vec::new(),
            false,
            rx,
            shard,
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
            0,
            None,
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
        self.engine.local_for_partition(p).is_none()
            && self.store.owns_partition(p)
            && self.i_lead_raft(p)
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
