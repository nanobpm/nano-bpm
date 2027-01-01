//! `ServerImpl` glue of the durable observer-promotion lineage (#3703,
//! ADR 0072), kept out of `main.rs`; the decisions live in
//! [`crate::promoted_lineage`].

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::deepthi::DeepthiHandle;
use crate::{
    CompletedObserverPromotion, ObserverPromotion, ObserverPromotionError, ServerImpl,
    StagedObserverLineages, adopted_lineage, promoted_lineage, promotion_formed_epoch_marker,
    raft_log_dir_for, refuse_to_start, restart_safe_formed_epoch,
};

/// The voters of the latest membership `req` replicates (a snapshot's, or the
/// last one among the appended entries); empty when it carries none.
fn replicated_voters(req: &crate::raft_net::RaftRpcRequest) -> Vec<u64> {
    use crate::raft_net::RaftRpcRequest as R;
    match req {
        R::InstallSnapshot(r) => r.meta.last_membership.voter_ids().collect(),
        R::AppendEntries(r) => r
            .entries
            .iter()
            .rev()
            .find_map(|e| match &e.payload {
                openraft::EntryPayload::Membership(m) => Some(m.voter_ids().collect()),
                _ => None,
            })
            .unwrap_or_default(),
        R::Vote(_) => Vec::new(),
    }
}

impl ServerImpl {
    /// Refuses a new observer promotion when this node already holds a
    /// committed durable promoted lineage (#3703, ruling R9016). Restaging over
    /// it could lose acknowledged writes (its directories would be cleared
    /// before replacements exist), so nothing is changed. The operator
    /// restarts the node to recover the lineage, or the node adopts a newer
    /// lineage, which retires the marker.
    pub(crate) fn refuse_promotion_over_committed_marker(
        &self,
    ) -> Result<(), ObserverPromotionError> {
        if let Some(root) = self.observer_promotion_root() {
            match promoted_lineage::read_marker(&root) {
                Ok(None) => {}
                Ok(Some(marker)) => {
                    return Err(ObserverPromotionError::DurableLineageHeld {
                        generation: marker.generation,
                    });
                }
                Err(e) => return Err(ObserverPromotionError::Persist(e)),
            }
        }
        Ok(())
    }

    /// Stages the durable lineage of every partition in `priors` before any
    /// lineage changes (#3703), recording the formed-epoch watermarks to
    /// restore if it never commits (#4622), and returns its data root (`None`
    /// in an in-memory deployment). An observer replicates onto volatile logs; the promoted
    /// lineage is formed on durable ones under the data root, and only the
    /// marker written after every baseline is durable makes it survive a
    /// restart. `begin_staging` refuses when a marker exists and discards its
    /// own partial staging on failure, so there is nothing to undo.
    pub(crate) fn stage_promoted_lineage(
        &self,
        priors: &promoted_lineage::FormedPriors,
    ) -> Result<Option<PathBuf>, ObserverPromotionError> {
        let durable_root = self.observer_promotion_root();
        if let Some(root) = &durable_root {
            let partitions: Vec<_> = priors
                .iter()
                .map(|(&partition, prior)| promoted_lineage::StagedPartition {
                    partition,
                    staged: Some(prior.staged),
                    prior: prior.on_disk,
                })
                .collect();
            if let Err(e) = promoted_lineage::begin_staging(root, &partitions) {
                return Err(ObserverPromotionError::Persist(e.to_string()));
            }
        }
        Ok(durable_root)
    }

    /// Builds the fresh member of a self-promoted partition `p` (#3703). A
    /// manual observer promotion (`require_seeded`) forms its lineage on a
    /// durable log under the data root, staged by the caller; a
    /// leader-durable self-promotion keeps the volatile one.
    pub(crate) async fn bootstrap_promotion_member(
        &self,
        me: u64,
        p: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn crate::raft_net::RaftTransport>,
        log_dir: Option<PathBuf>,
    ) -> anyhow::Result<crate::raft::RaftPartition> {
        match log_dir {
            Some(dir) => {
                crate::raft::RaftPartition::bootstrap_fresh_durable_member(
                    me, p, engine, transport, dir,
                )
                .await
            }
            None => {
                crate::raft::RaftPartition::bootstrap_member(me, p, engine, transport, None).await
            }
        }
    }

    /// The data root a manual observer promotion persists its lineage under
    /// (#3703): the directory holding `raft/p<N>`, `None` in an in-memory
    /// deployment (the promoted lineage then stays volatile).
    pub(crate) fn observer_promotion_root(&self) -> Option<PathBuf> {
        #[cfg(test)]
        if let Some(root) = self
            .rebuild_depth_probe
            .promotion_data_root
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            return Some(root);
        }
        let dir = raft_log_dir_for(0)?;
        Some(dir.parent()?.parent()?.to_path_buf())
    }

    /// The durable Raft member directory of `p` (`<data_dir>/raft/p<N>`),
    /// honouring the promotion data root (#3703).
    pub(crate) fn raft_member_dir(&self, p: u64) -> Option<PathBuf> {
        self.observer_promotion_root()
            .map(|root| promoted_lineage::member_dir(&root, p))
    }

    /// The formed-epoch watermark marker of `p` under its member dir (#3703).
    pub(crate) fn formed_epoch_marker(&self, p: u64) -> Option<PathBuf> {
        self.raft_member_dir(p)
            .map(|d| promotion_formed_epoch_marker(&d))
    }

    /// Resumes the durable lineage of `p` a committed manual observer
    /// promotion formed at `epoch` (#3703), at boot. Skips a partition already
    /// hosted or superseded by a newer lineage. `Err` when the lineage cannot
    /// be resumed: the node must refuse to start, because shutdown recovery
    /// never rebuilds a promoted observer's lineage.
    pub(crate) async fn resume_promoted_partition(
        &self,
        p: u64,
        epoch: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn crate::raft_net::RaftTransport>,
    ) -> Result<(), String> {
        let me = u64::from(self.engine.topology().node_id);
        let _rebuild_guard = self.partition_rebuild_lock(p).lock_owned().await;
        if self.raft_registry().get(p).is_some() {
            return Ok(());
        }
        // Revalidate under the rebuild lock (#3703 review): an
        // announcement that adopted a newer lineage after the
        // marker was read moved the register off ours; never
        // reopen the superseded lineage then.
        let still_ours = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .copied()
            == Some((epoch, me));
        if !still_ours {
            tracing::warn!(
                "observer promotion: node {} does not resume its promoted lineage \
                 of partition {p} (epoch {epoch}): a newer lineage superseded it",
                me
            );
            return Ok(());
        }
        let part = self
            .host_promoted_lineage(p, epoch, engine, transport)
            .await?;
        self.publish_resumed_lineage(p, epoch, part).await
    }

    /// Publishes the promoted lineage of `p` that
    /// [`Self::host_promoted_lineage`] resumed at `epoch`. `Err` when its core
    /// stopped before its replication was released.
    pub(crate) async fn publish_resumed_lineage(
        &self,
        p: u64,
        epoch: u64,
        part: crate::raft::HeldPartition,
    ) -> Result<(), String> {
        let me = u64::from(self.engine.topology().node_id);
        if self.publish_booted_core(p, part).await?.is_suspended() {
            tracing::warn!(
                "observer promotion: node {me} does not resume its promoted lineage of \
                 partition {p} (epoch {epoch}): a peer's promotion is not recorded yet (#4312)"
            );
            return Ok(());
        }
        self.follow_recorded_loss(p);
        tracing::warn!(
            "observer promotion: node {me} resumed its promoted lineage of partition {p} \
             (epoch {epoch}) as sole voter (#3703)"
        );
        Ok(())
    }

    /// Publishes a staged observer promotion, all or nothing (#3703, #3772):
    /// snapshots every baseline into its durable log directory, then, with the
    /// rebuild lock of EVERY partition held, revalidates each staged member,
    /// commits the marker, projects the partitions, unstages them and releases
    /// their proposals. An announcement moves a partition's
    /// register and replaces its member only under that lock, and a staged
    /// partition declines hand-offs, so nothing can supersede a partition
    /// between its check and the publication. On a failure only the
    /// partitions still holding this promotion's reservation are rolled back,
    /// so the node stays an observer.
    pub(crate) async fn publish_promoted_lineage(
        &self,
        root: Option<&Path>,
        (me, generation, n): (u64, u64, u64),
        promoted_parts: &[(u64, u64, Arc<crate::raft::RaftPartition>)],
        undo: &promoted_lineage::PromotionRollback,
        staged: StagedObserverLineages,
    ) -> Result<(), ObserverPromotionError> {
        let mut failed = None;
        // Before the locks: a snapshot may take seconds, and the validation
        // below covers whatever happened meanwhile.
        if root.is_some() {
            for (p, _, part) in promoted_parts {
                if !self
                    .ensure_promotion_seed_snapshot_within(
                        part,
                        *p,
                        crate::OBSERVER_PROMOTION_WAIT_MS,
                    )
                    .await
                {
                    failed = Some(*p);
                    break;
                }
            }
        }
        let locks = self.lock_partition_rebuilds(n).await;
        let failed = failed
            .or_else(|| {
                promoted_parts
                    .iter()
                    .find(|(p, epoch, part)| !self.staged_member_intact(*p, *epoch, part))
                    .map(|(p, _, _)| *p)
            })
            .or_else(|| {
                let committed = root.is_none_or(|root| {
                    self.commit_promotion_marker(root, (me, generation), promoted_parts)
                });
                (!committed).then(|| n.saturating_sub(1))
            });
        if let Some(p) = failed {
            tracing::error!(
                "observer promotion: partition {p} was superseded, terminated or could not \
                 persist its promoted lineage before publication; rolling back every partition \
                 this promotion still reserves (#3703, #3772)"
            );
            let rolled_back = self
                .roll_back_observer_promotion_locked(&locks, undo, root)
                .await;
            return Err(ObserverPromotionError::Failed {
                partition: p,
                rolled_back,
            });
        }
        // #4280 review: the marker committed; only now retire the adoptions.
        self.retire_superseded_adoption_record();
        for &(p, epoch, _) in promoted_parts {
            self.clear_superseded_adoption_pin(p, epoch);
            self.follow_recorded_loss(p);
        }
        // #3732: project every promoted partition locally before it accepts
        // a write, so recovered and new instances are readable here.
        let promoted: Vec<u64> = promoted_parts.iter().map(|(p, _, _)| *p).collect();
        self.project_promoted_partitions(&promoted).await;
        for (_, _, part) in promoted_parts {
            part.release_proposals();
        }
        drop(staged);
        drop(locks);
        Ok(())
    }

    /// Whether the member this promotion staged for `p` may be published
    /// (#3772): the reservation at `epoch` still stands, and `part` is still
    /// the installed member and still running. Called with `p`'s rebuild lock
    /// held, so the answer stays true until the lock is released.
    fn staged_member_intact(
        &self,
        p: u64,
        epoch: u64,
        part: &Arc<crate::raft::RaftPartition>,
    ) -> bool {
        self.holds_recovery_reservation(p, epoch)
            && self.raft.get(p).is_some_and(|cur| Arc::ptr_eq(&cur, part))
            && !part.is_shutdown()
    }

    /// Commits the promotion marker of `promoted_parts` under `root` (#3703).
    /// `false` when nothing may be published.
    fn commit_promotion_marker(
        &self,
        root: &Path,
        (me, generation): (u64, u64),
        promoted_parts: &[(u64, u64, Arc<crate::raft::RaftPartition>)],
    ) -> bool {
        let marker = promoted_lineage::PromotionMarker {
            node: me,
            generation,
            partitions: promoted_parts
                .iter()
                .map(|(p, epoch, _)| promoted_lineage::PromotedPartition {
                    partition: *p,
                    epoch: *epoch,
                })
                .collect(),
        };
        // Revalidated under the marker lock (#3703 review): a
        // partition that adopted a newer lineage while the baselines
        // were snapshotted must not be published at its old epoch.
        match promoted_lineage::commit_marker_if(root, &marker, |e| {
            self.holds_recovery_reservation(e.partition, e.epoch)
        }) {
            Ok(true) => true,
            Ok(false) => {
                tracing::error!(
                    "observer promotion: a partition adopted a newer lineage before \
                     the promotion marker committed"
                );
                false
            }
            Err(e) => {
                tracing::error!("observer promotion: cannot commit the promotion marker: {e}");
                false
            }
        }
    }

    /// Takes the rebuild lock of every partition `0..n`, in ascending order
    /// (#3772). Every other path holds at most ONE rebuild lock and never
    /// waits for another while it does, so this cannot deadlock. The one path
    /// that moves a register without the lock, a leadership hand-off, is
    /// declined for a staged partition.
    async fn lock_partition_rebuilds(&self, n: u64) -> Vec<tokio::sync::OwnedMutexGuard<()>> {
        let mut locks = Vec::new();
        for p in 0..n {
            locks.push(self.partition_rebuild_lock(p).lock_owned().await);
        }
        locks
    }

    /// Before adopting `leader_node`'s announced `epoch` of `p` (#3703): folds
    /// this node's committed marker into the promotion register, then durably
    /// retires `p` from the marker ([`Self::retire_own_promotion`]) when the
    /// announcement wins the fence. `false` when that failed: the member is
    /// fenced and the announcement must not be acknowledged. Callers hold the
    /// marker lock.
    pub(crate) fn retire_marker_before_adoption(
        &self,
        marker_guard: &promoted_lineage::MarkerGuard,
        p: u64,
        epoch: u64,
        leader_node: u64,
        me: u64,
    ) -> bool {
        // An announcement can land before boot restored the register
        // from the marker (#3703 review): fold the committed marker in
        // first, so the fence below judges the announcement against the
        // persisted lineage and an older one can never retire it.
        let root = self.observer_promotion_root();
        if let Some(root) = &root
            && let Ok(Some(marker)) = promoted_lineage::read_marker(root)
            && marker.node == me
        {
            self.seed_promotion_register(&marker, me);
        }
        if leader_node != me {
            let would_win = {
                let map = self
                    .promotion_epoch
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let (cur_epoch, cur_leader) =
                    map.get(&p).copied().unwrap_or((0, crate::fence::NO_LEADER));
                crate::fence::wins(cur_epoch, cur_leader, epoch, leader_node)
            };
            if would_win
                && let Some(root) = &root
                && !self.retire_own_promotion(marker_guard, root, p, epoch, leader_node)
            {
                // A write may have landed without its directory sync (#3703
                // review): the persisted lineage is uncertain,
                // so fence the member now. The adoption mark makes every
                // owned-partition fence refuse writes for `p` (no write can
                // be acknowledged that a restart as an observer would
                // ignore) and stays set until a retried announcement
                // retires the marker and installs the new receiver.
                self.fence_partition_on_uncertain_retirement(p);
                return false;
            }
        }
        true
    }

    /// Durably gives up this node's marked promotion of `p` for `leader`'s
    /// lineage from `epoch` on: the one way a running node retires its marker.
    /// Whom it follows is recorded BEFORE the marker goes (#4673). A crash in
    /// between leaves both, and boot finishes the retirement
    /// ([`Self::finish_marker_retirement`]). With neither, a restart would let a
    /// stale voter refill this node with the lost lineage. `false`: not durable;
    /// a retry repeats both steps. Without a marked promotion of `p` it only
    /// repeats the marker's durability barrier.
    pub(crate) fn retire_own_promotion(
        &self,
        guard: &promoted_lineage::MarkerGuard,
        root: &std::path::Path,
        p: u64,
        epoch: u64,
        leader: u64,
    ) -> bool {
        let me = u64::from(self.engine.topology().node_id);
        let retired = promoted_lineage::read_marker(root)
            .map_err(std::io::Error::other)
            .and_then(|marker| {
                let marked = marker.is_some_and(|m| m.node == me && m.epoch_of(p).is_some());
                if marked && !self.record_followed_lineage(p, epoch, leader) {
                    return Err(std::io::Error::other(
                        "the followed lineage is not recorded",
                    ));
                }
                promoted_lineage::retire_partition_locked(guard, root, p, me)
            });
        if let Err(e) = &retired {
            tracing::error!(
                "observer promotion: node {me} cannot retire partition {p} from its promotion \
                 marker before it follows node {leader} (epoch {epoch}): {e}; a retry finishes it"
            );
        }
        retired.is_ok()
    }

    /// The committed manual observer promotion this node resumes at boot
    /// (#3703), `None` on a voter, without a data root, or when there is no
    /// committed promotion (a staged one is discarded). Seeds the promotion
    /// register of every marked partition, so the resumed lineage is served
    /// and not demoted. Refuses to start on an unreadable or foreign marker.
    pub(crate) fn recover_promoted_lineage_at_boot(
        &self,
        topology: &crate::cluster::Topology,
    ) -> Option<promoted_lineage::PromotionMarker> {
        if !topology.is_local_observer() {
            return None;
        }
        let root = self.observer_promotion_root()?;
        let me = u64::from(topology.node_id);
        // Under the marker lock (#3703 review): an announcement retires a
        // partition from the marker under the same lock, so the marker read
        // and the register seeding are atomic against it.
        let marker_guard = promoted_lineage::marker_lock();
        let marker = match promoted_lineage::recover_at_boot_locked(
            &marker_guard,
            &root,
            me,
            topology.num_partitions,
        ) {
            Ok(marker) => marker?,
            Err(e) => refuse_to_start(&e),
        };
        let marker = self.finish_marker_retirement(&marker_guard, &root, marker, me)?;
        self.seed_promotion_register(&marker, me);
        Some(marker)
    }

    /// Finishes at boot the hand-backs a crash cut short after this node
    /// recorded the lineage it follows and before it retired its marker
    /// (#4673). The record is the newer of the two, so it wins. Returns what
    /// is left of `marker`.
    fn finish_marker_retirement(
        &self,
        guard: &promoted_lineage::MarkerGuard,
        root: &std::path::Path,
        mut marker: promoted_lineage::PromotionMarker,
        me: u64,
    ) -> Option<promoted_lineage::PromotionMarker> {
        let record = adopted_lineage::read_record(root).unwrap_or_else(|e| refuse_to_start(&e));
        for p in adopted_lineage::superseded_promotions(record.as_ref(), &marker, me) {
            if let Err(e) = promoted_lineage::retire_partition_locked(guard, root, p, me) {
                refuse_to_start(&format!(
                    "partition {p}: cannot retire the promotion marker of a lineage this node \
                     handed back: {e}"
                ));
            }
            marker.partitions.retain(|e| e.partition != p);
        }
        (!marker.partitions.is_empty()).then_some(marker)
    }

    /// Seeds the promotion register from this node's committed `marker`
    /// (#3703): each marked partition is registered at its marked epoch
    /// unless the register already holds an entry that wins over it, so a
    /// newer announcement that landed first is never overwritten. Callers
    /// hold the marker lock.
    pub(crate) fn seed_promotion_register(
        &self,
        marker: &promoted_lineage::PromotionMarker,
        me: u64,
    ) {
        let mut map = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for entry in &marker.partitions {
            let (cur_epoch, cur_leader) = map
                .get(&entry.partition)
                .copied()
                .unwrap_or((0, crate::fence::NO_LEADER));
            if (cur_epoch, cur_leader) == (entry.epoch, me)
                || crate::fence::wins(cur_epoch, cur_leader, entry.epoch, me)
            {
                map.insert(entry.partition, (entry.epoch, me));
            }
        }
    }

    /// Hosts the durable lineage a committed manual observer promotion
    /// formed for `p` at `epoch` (#3703), and checks the recovered log
    /// against the marker ([`promoted_lineage::verify_recovered_lineage`]).
    /// `Err` when the node must refuse to start.
    pub(crate) async fn host_promoted_lineage(
        &self,
        p: u64,
        epoch: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn crate::raft_net::RaftTransport>,
    ) -> Result<crate::raft::HeldPartition, String> {
        let me = u64::from(self.engine.topology().node_id);
        let dir = self
            .raft_member_dir(p)
            .ok_or_else(|| format!("partition {p}: no data directory for the promoted lineage"))?;
        let formed = restart_safe_formed_epoch(None, Some(&promotion_formed_epoch_marker(&dir)))
            .map_err(|e| format!("partition {p}: cannot read the formed promotion epoch: {e}"))?;
        // #4229: boot with outbound replication HELD. The member restores the
        // promoted snapshot here, and a feature-enabling entry compacted into
        // it is visible only in that state: `required_features_for` gates
        // AppendEntries by their payload, never an InstallSnapshot. Nothing
        // is sent to a peer until the recovered requirements are latched
        // below, the lineage is validated and the caller publishes it.
        let part =
            crate::raft::RaftPartition::bootstrap_member_held(me, p, engine, transport, Some(dir))
                .await
                .map_err(|e| format!("partition {p}: cannot resume the promoted lineage: {e}"))?;
        let voters = match part.effective_voter_ids().await {
            Ok(v) => v,
            Err(e) => {
                part.raft.shutdown().await.ok();
                return Err(format!(
                    "partition {p}: cannot read the promoted lineage's membership: {e}"
                ));
            }
        };
        let to_observer = voters.iter().any(|v| *v != me && self.is_observer_node(*v));
        if let Err(e) =
            promoted_lineage::verify_recovered_lineage((me, p, epoch), &voters, to_observer, formed)
        {
            part.raft.shutdown().await.ok();
            return Err(e);
        }
        self.latch_restored_requirements(p, &part).await?;
        Ok(part)
    }

    /// Latches every requirement the restored state of the held `part`
    /// carries, before its publication releases replication. Fails closed on
    /// an unknown answer, with the core stopped.
    async fn latch_restored_requirements(
        &self,
        p: u64,
        part: &crate::raft::HeldPartition,
    ) -> Result<(), String> {
        if self.required_cluster_features().await.is_some() {
            return Ok(());
        }
        part.raft.shutdown().await.ok();
        Err(format!(
            "partition {p}: cannot scan the restored state's feature requirements before \
             replicating the restored lineage (#4229)"
        ))
    }

    /// Resumes the hand-off target log of `p` in `dir` (#4303), still held:
    /// every path that hosts one goes through here, so no snapshot leaves
    /// before the features it needs are required of the peers (#4673).
    pub(crate) async fn resume_handoff_target(
        &self,
        p: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn crate::raft_net::RaftTransport>,
        dir: std::path::PathBuf,
    ) -> anyhow::Result<crate::raft::HeldPartition> {
        let me = u64::from(self.engine.topology().node_id);
        let part = crate::raft::RaftPartition::bootstrap_handoff_target_member(
            me, p, engine, transport, dir,
        )
        .await?;
        self.latch_restored_requirements(p, &part)
            .await
            .map_err(anyhow::Error::msg)?;
        Ok(part)
    }

    /// Restores the completed-promotion record of a resumed manual observer
    /// promotion (#3703), so a repeated request at the same generation is
    /// idempotent, and restarts the fence loop of its lineages.
    pub(crate) async fn resume_observer_promotion(
        &self,
        marker: &promoted_lineage::PromotionMarker,
    ) {
        let report = marker
            .partitions
            .iter()
            .map(|e| ObserverPromotion {
                partition: e.partition,
                epoch: e.epoch,
                promoted: true,
                applied_index: None,
                durable: true,
            })
            .collect();
        // Only a marker covering EVERY partition is a completed promotion
        // (#3703 review): after a partial retirement, caching the remainder
        // would answer a higher-generation request `AlreadyPromoted` while the
        // retired partition is led elsewhere. The remaining lineages are
        // still resumed and fenced.
        if marker.covers_all(self.engine.topology().num_partitions) {
            *self.observer_promotion.lock().await = Some(CompletedObserverPromotion {
                generation: marker.generation,
                report,
            });
        }
        // #3732: the resumed lineages are projected locally again.
        let resumed: Vec<u64> = marker.partitions.iter().map(|e| e.partition).collect();
        self.project_promoted_partitions(&resumed).await;
        self.spawn_promoted_observer_fence(
            marker
                .partitions
                .iter()
                .map(|e| (e.partition, e.epoch))
                .collect(),
        );
    }

    /// Rolls back an observer promotion's partitions `0..=last` (#3590):
    /// takes their rebuild locks, then
    /// [`Self::roll_back_observer_promotion_locked`].
    pub(crate) async fn roll_back_observer_promotion(
        &self,
        last: u64,
        undo: &promoted_lineage::PromotionRollback,
        root: Option<&Path>,
    ) -> Vec<u64> {
        let locks = self.lock_partition_rebuilds(last.saturating_add(1)).await;
        self.roll_back_observer_promotion_locked(&locks, undo, root)
            .await
    }

    /// Each partition whose rebuild lock is in `locks` (the locks of
    /// partitions `0..locks.len()`) and that still holds this promotion's
    /// reservation is rebuilt as a leaderless receiver, every reservation is
    /// released, and a staged durable lineage under `root` is discarded
    /// (#3703). Only when that discard succeeded are the formed-epoch
    /// watermarks lowered again (#4231). Returns the partitions rebuilt.
    ///
    /// The reservation is read under the lock that also covers the rebuild
    /// (#3772): a superseding announcement either installed its receiver
    /// before the check, and is preserved, or waits until the rollback is
    /// complete.
    async fn roll_back_observer_promotion_locked(
        &self,
        locks: &[tokio::sync::OwnedMutexGuard<()>],
        undo: &promoted_lineage::PromotionRollback,
        root: Option<&Path>,
    ) -> Vec<u64> {
        let mut rolled_back = Vec::new();
        for ((q, &epoch_q), lock) in (0u64..).zip(&undo.epochs).zip(locks) {
            // A newer lineage adopted meanwhile is preserved: only a
            // partition still holding this promotion's reservation is rolled
            // back.
            if !self.holds_recovery_reservation(q, epoch_q) {
                continue;
            }
            if self
                .rebuild_as_receiver_locked(q, crate::fence::NO_LEADER, None, lock)
                .await
            {
                rolled_back.push(q);
            }
        }
        for &(q, epoch, prev) in &undo.reserved {
            self.release_recovery_epoch(q, epoch, prev);
        }
        if let Err(e) = self.discard_staged_promotion(undo, root) {
            tracing::error!(
                "observer promotion: cannot finish discarding the staged lineage: {e}; formed \
                 epochs not yet restored on disk stay raised. If its marker survived, the next boot resumes \
                 that lineage; otherwise the next promotion attempt or boot finishes the \
                 discard and restores them first"
            );
        }
        rolled_back
    }

    /// Discards the staged lineage of a rolled-back promotion under `root`,
    /// then lowers the in-memory formed-epoch watermarks it raised (#4231).
    ///
    /// The receivers replicate onto volatile logs again, so the staged
    /// directories are unused. The marker may already be published (its rename
    /// landed, its directory sync failed), and the next boot resumes the
    /// lineage it names only at a matching watermark. So the watermarks are
    /// lowered only once the marker's removal is durable (#4231 review), the
    /// persisted ones by [`promoted_lineage::abort_staging_locked`], then at
    /// once the in-memory ones, whether or not the staging record can then be
    /// dropped (#4775 review). On an earlier failure the in-memory ones stay
    /// raised. Either way the next promotion finishes the discard first
    /// ([`Self::capture_formed_watermarks`], #4775).
    fn discard_staged_promotion(
        &self,
        undo: &promoted_lineage::PromotionRollback,
        root: Option<&Path>,
    ) -> std::io::Result<()> {
        let marker_guard = promoted_lineage::marker_lock();
        let mut formed = self
            .promotion_formed_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut restore = |_: &[promoted_lineage::StagedPartition]| {
            for (&p, prior) in &undo.priors {
                restore_in_memory_watermark(&mut formed, p, prior.in_memory, prior.staged);
            }
        };
        match root {
            Some(root) => promoted_lineage::abort_staging_locked(&marker_guard, root, restore),
            None => {
                restore(&[]);
                Ok(())
            }
        }
    }

    /// Captures the formed-epoch watermark of partitions `0..n` before a
    /// manual observer promotion raises it (#4231), for
    /// [`Self::discard_staged_promotion`] and the staging record. First
    /// finishes the discard of an earlier promotion whose rollback failed
    /// part-way (#4775), so the captured values are the original ones; the
    /// in-memory watermarks it raised return to the persisted priors. If it
    /// fails again, the promotion fails before anything changes. An unreadable
    /// watermark fails the promotion before anything changes, and so does a
    /// durable promotion whose epoch (`epochs`, indexed by partition) is below
    /// a retained watermark that no staging record can restore: the
    /// next boot would refuse that lineage
    /// ([`crate::fence::admit_over_formed`]).
    pub(crate) fn capture_formed_watermarks(
        &self,
        epochs: &[u64],
    ) -> Result<promoted_lineage::FormedPriors, ObserverPromotionError> {
        let mut priors = promoted_lineage::FormedPriors::new();
        let marker_guard = promoted_lineage::marker_lock();
        let mut formed = self
            .promotion_formed_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(root) = self.observer_promotion_root() {
            promoted_lineage::finish_discard_locked(&marker_guard, &root, |discarded| {
                for s in discarded {
                    if let Some(staged) = s.staged {
                        restore_in_memory_watermark(&mut formed, s.partition, s.prior, staged);
                    }
                }
            })
            .map_err(|e| {
                ObserverPromotionError::Persist(format!(
                    "cannot finish discarding an earlier promotion: {e}"
                ))
            })?;
        }
        for (p, &epoch) in (0u64..).zip(epochs) {
            let mem = formed.get(&p).copied();
            let disk = match self.formed_epoch_marker(p) {
                Some(m) => {
                    let disk = promoted_lineage::read_formed_epoch_file(&m)
                        .map_err(|e| ObserverPromotionError::Persist(e.to_string()))?;
                    crate::fence::admit_over_formed(epoch, mem.max(disk))
                        .map_err(ObserverPromotionError::Generation)?;
                    disk
                }
                None => None,
            };
            priors.insert(
                p,
                promoted_lineage::FormedPrior {
                    staged: epoch,
                    in_memory: mem,
                    on_disk: disk,
                },
            );
        }
        Ok(priors)
    }

    /// Fences partition `p` after a marker retirement whose persistence is
    /// uncertain (#3703 review): sets a fresh adoption mark without moving the
    /// promotion register, so the standing group stops acknowledging writes
    /// while a retried announcement still wins the fence and retires again.
    pub(crate) fn fence_partition_on_uncertain_retirement(&self, p: u64) {
        // Same lock order as an adoption: the mark is set under the epoch
        // lock, so no fence reads the register without seeing it.
        let _epochs = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let generation = self
            .promotion_adoption_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .saturating_add(1);
        self.promotion_adoption_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, generation);
    }
}

/// Hosts this node's member of `partition` — which it statically owns — from
/// its unmarked legacy directory (#2241; every partition since #2284, whose
/// legacy logs predate deployments reaching them through their own log) with outbound replication HELD, compacts its log to a
/// freshly built snapshot, and returns it still held: publishing it
/// ([`ServerImpl::publish_booted_core`]) releases replication, unless a peer's
/// adoption is pending (#4312). The legacy log
/// lacks pre-#2229 deployments, so a resyncing replica must reach the owner's
/// state through that snapshot, never by replaying the log — and a restored
/// leader would start replaying it to peers the moment its core runs. Fails
/// closed: if compaction fails the member is retired and NOT returned, so
/// partition 0 is not hosted on this node this boot (the next boot retries)
/// rather than replicating a log that rebuilds replicas without deployments.
pub(crate) async fn host_legacy_partition_owner(
    node_id: u64,
    partition: u64,
    engine: DeepthiHandle,
    transport: Arc<dyn crate::raft_net::RaftTransport>,
    dir: PathBuf,
    deploy_source: Option<(u64, DeepthiHandle)>,
) -> anyhow::Result<crate::raft::HeldPartition> {
    let seed_target = engine.clone();
    let part = crate::raft::RaftPartition::bootstrap_member_held(
        node_id,
        partition,
        engine,
        transport,
        Some(dir.clone()),
    )
    .await?;
    // A legacy SIBLING's definitions reached it out of the log (#2284 round
    // 6): durably they live only in the node's deployment-copy journal —
    // partition 0's on its owner, else the node's FIRST owned partition's
    // (round 8, see [`crate::legacy_deploy_source_partition`]) — and this boot no
    // longer installs them out of the log. Restore them from that locally
    // recovered state BEFORE the cutover snapshot, so the snapshot (what
    // every replica resyncs from) never holds retained instances without the
    // definitions they resolve. Version-guarded: never regresses newer state.
    if let Some((source_partition, source)) = deploy_source
        && source_partition != partition
    {
        let events = source
            .with(|journal| crate::deployment_replication_events(journal))
            .await;
        if !events.is_empty()
            && let Err(e) = seed_target
                .with(move |journal| journal.install_deployment_if_newer(&events))
                .await
        {
            tracing::error!(error = %e, "deployment install refused: partition fenced (#2447)");
        }
    }
    // Stamp the marker BEFORE replication is released (fail closed): once the
    // member votes or acks, an unmarked dir would be moved aside on a later
    // non-owner boot, discarding acknowledged entries and its vote.
    let compacted = match part.compact_to_applied(30_000).await {
        Ok(index) => crate::legacy_owner_snapshot_check(
            index,
            crate::raft::durable_snapshot_index(&dir),
            &dir,
        )
        .and_then(|index| {
            crate::write_deploy_raft_log_marker(&dir)
                .map(|()| index)
                .map_err(|e| anyhow::anyhow!("stamping the deploy-through-Raft-log marker: {e}"))
        }),
        Err(e) => Err(anyhow::anyhow!(e)),
    };
    match compacted {
        Ok(index) => {
            tracing::info!(
                "raft: compacted partition {partition}'s legacy log through index {index} so \
                 replicas resync from the owner's snapshot (#2241, #2284)"
            );
            Ok(part)
        }
        Err(e) => {
            if let Err(re) = part.retire().await {
                tracing::error!(
                    "raft: retiring partition {partition} after a failed compaction: {re}"
                );
            }
            anyhow::bail!(
                "could not compact partition {partition}'s legacy log ({e}); not hosting it \
                 this boot so no replica replays it without its pre-upgrade deployments, \
                 retried on the next boot (#2241, #2284)"
            )
        }
    }
}

/// Returns the in-memory formed-epoch watermark of `p` to `prior` when
/// [`promoted_lineage::restores_formed_watermark`] says so.
fn restore_in_memory_watermark(
    formed: &mut std::collections::HashMap<u64, u64>,
    p: u64,
    prior: Option<u64>,
    staged: u64,
) {
    if !promoted_lineage::restores_formed_watermark(prior, staged, formed.get(&p).copied()) {
        return;
    }
    match prior {
        Some(v) => formed.insert(p, v),
        None => formed.remove(&p),
    };
}

/// Display text of the #3703 `ObserverPromotionError` variants.
pub(crate) fn fmt_promotion_error(
    f: &mut std::fmt::Formatter<'_>,
    e: &ObserverPromotionError,
) -> std::fmt::Result {
    match e {
        ObserverPromotionError::DurableLineageHeld { generation } => write!(
            f,
            "this node already holds a durable promoted lineage (recovery generation \
             {generation}); nothing was changed. Restart the node to recover that \
             lineage, or let it adopt a newer lineage, which retires it"
        ),
        ObserverPromotionError::Persist(detail) => write!(
            f,
            "the promoted lineage could not be persisted ({detail}); the node is still \
             an observer; retry the promotion"
        ),
        _ => Ok(()),
    }
}

impl ServerImpl {
    /// Binds `p`'s completed adoption to the receiver member `part` just
    /// installed for it (#3773; see [`Self::adopted_receiver_live`]).
    pub(crate) fn bind_adopted_receiver(&self, p: u64, part: &Arc<crate::raft::RaftPartition>) {
        self.receiver_adopted_member
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, Arc::downgrade(part));
    }

    /// Pins `p` to the lineage `(epoch, leader)` its INSTALLED member already
    /// follows (a hand-back moved the vote, #4104) and binds that member, so
    /// the inbound sender guard refuses every other lineage, also once a
    /// recovery replaces the member with an empty receiver. Runs without the
    /// rebuild lock (a caller may hold it): the core is read under the binding
    /// lock, and every installer publishes its core before it binds it, so
    /// whichever runs last binds the registered core.
    pub(crate) fn pin_followed_lineage(&self, p: u64, pin: (u64, u64)) {
        self.receiver_adopted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, pin);
        let mut bound = self
            .receiver_adopted_member
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(part) = self.raft.get(p) {
            bound.insert(p, Arc::downgrade(&part));
        }
    }

    /// Whether the receiver member bound to `p`'s completed adoption is
    /// still the registered, running core of `p` (#3773). `false` once it
    /// shut down, was replaced, or no member was ever bound.
    pub(crate) fn adopted_receiver_live(&self, p: u64) -> bool {
        let bound = self
            .receiver_adopted_member
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .and_then(std::sync::Weak::upgrade);
        match (bound, self.raft.get(p)) {
            (Some(bound), Some(cur)) => Arc::ptr_eq(&bound, &cur) && !cur.is_shutdown(),
            _ => false,
        }
    }

    /// Persists this node's step-down to `leader_node`'s lineage of `p` at
    /// `epoch` (#3704), when [`adopted_lineage::must_persist`] says so.
    /// `false` when the record could not be written: the step-down must not
    /// be acknowledged.
    pub(crate) fn persist_adopted_lineage(&self, p: u64, epoch: u64, leader_node: u64) -> bool {
        let Some(root) = self.observer_promotion_root() else {
            return true;
        };
        let topology = self.engine.topology();
        let leader_is_observer = u32::try_from(leader_node).is_ok_and(|n| topology.is_observer(n));
        if !adopted_lineage::must_persist(
            leader_is_observer,
            adopted_lineage::is_recorded(&root, p),
        ) {
            return true;
        }
        self.record_followed_lineage(p, epoch, leader_node)
    }

    /// Records durably, under the data root if there is one, that this node
    /// follows `leader_node`'s lineage of `p` from `epoch` on.
    pub(crate) fn record_followed_lineage(&self, p: u64, epoch: u64, leader_node: u64) -> bool {
        let Some(root) = self.observer_promotion_root() else {
            return true;
        };
        let me = u64::from(self.engine.topology().node_id);
        // From the record on, boot discards the directory (#4684).
        if !self.mark_newer_copy_kept(p, epoch) {
            return false;
        }
        match adopted_lineage::record_adoption(&root, me, p, epoch, leader_node) {
            Ok(()) => true,
            Err(e) => {
                tracing::error!(
                    "node {me} cannot record its adoption of node {leader_node}'s lineage of \
                     partition {p} (epoch {epoch}); not acknowledging the step-down: {e}"
                );
                false
            }
        }
    }

    /// Whether an installer may complete the adoption pending on `p` (#3704
    /// review): the register's adoption of another leader's lineage must be
    /// recorded durably first, exactly as the pinned rebuild does. `false`
    /// when the record could not be written: the installer then leaves the
    /// adoption pending, so it stays fenced and a duplicate announcement
    /// retries the write instead of acknowledging it.
    pub(crate) fn pending_adoption_persisted(&self, p: u64) -> bool {
        let me = u64::from(self.engine.topology().node_id);
        let register = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .copied();
        match register {
            Some((epoch, leader)) if leader != me && leader != crate::fence::NO_LEADER => {
                self.persist_adopted_lineage(p, epoch, leader)
            }
            _ => true,
        }
    }

    /// Whether `p` has a pending adoption of ANOTHER node's lineage (#4312):
    /// a core still on the old lineage must then stay suspended. A pending
    /// self-promotion names this node in the register and is not one.
    pub(crate) fn peer_adoption_pending(&self, p: u64) -> bool {
        let register = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .copied();
        crate::adopted_lineage_guard::old_core_must_suspend(
            self.promotion_adoption_pending(p),
            register.map(|(_, leader)| leader),
            u64::from(self.engine.topology().node_id),
            crate::fence::NO_LEADER,
        )
    }

    /// Whether boot must leave `p` unhosted (#4312): an announcement that
    /// arrived first left a peer's adoption pending (e.g. its record could not
    /// be written), so the local log is of an abandoned lineage and no core
    /// may start on it. The re-announcement hosts the receiver. Call it with
    /// `p`'s rebuild lock held, before constructing a core.
    ///
    /// `recorded`: the `(epoch, leader)` of the durable adoption record boot
    /// is about to host, if any. A mark for exactly that lineage is satisfied
    /// by hosting it ([`recovered_receiver_clears_mark`]); any other pending
    /// adoption supersedes the record.
    pub(crate) fn boot_leaves_unhosted(&self, p: u64, recorded: Option<(u64, u64)>) -> bool {
        if !self.peer_adoption_pending(p) {
            return false;
        }
        if let Some((epoch, leader)) = recorded
            && self.promotion_epoch_is(p, epoch, leader)
        {
            return false;
        }
        tracing::warn!(
            partition = p,
            "raft: not hosting the partition from its old lineage: a peer's promotion is \
             pending; its re-announcement hosts this node as a receiver (#4312)"
        );
        // Unhosted, so its live set is not authoritative for the GC sweep.
        self.gc_recovery_incomplete
            .store(true, std::sync::atomic::Ordering::Relaxed);
        true
    }

    /// Forms `p`'s group from `members` on the core boot hosted, retrying a
    /// transient failure. Returns that core, or `None` when boot must not form
    /// the group.
    ///
    /// Each attempt selects the core, rechecks the adoption state and
    /// initialises under `p`'s rebuild lock, which an adoption holds until its
    /// receiver is installed (#4279). So an adoption that completes while boot
    /// waits is seen here, and a later one replaces the formed core. Without
    /// the lock, boot could initialise the adopted receiver with the original
    /// voters and lead alongside the promoted node.
    ///
    /// A core replaced between two attempts is not formed either: shutdown
    /// recovery may have built it as an empty receiver of a peer's group.
    pub(crate) async fn form_group_at_boot(
        &self,
        p: u64,
        members: &std::collections::BTreeMap<u64, openraft::BasicNode>,
    ) -> Option<Arc<crate::raft::RaftPartition>> {
        let mut selected: Option<Arc<crate::raft::RaftPartition>> = None;
        loop {
            {
                let _rebuild_guard = self.partition_rebuild_lock(p).lock_owned().await;
                if self.peer_adoption_pending(p) || self.receiver_adopted_for(p).is_some() {
                    tracing::info!(
                        partition = p,
                        "raft: not forming the original group: this node adopted a peer's \
                         promotion (#4279)"
                    );
                    return None;
                }
                let part = self.raft_registry().get(p)?;
                if selected
                    .as_ref()
                    .is_some_and(|first| !Arc::ptr_eq(first, &part))
                {
                    tracing::warn!(
                        partition = p,
                        "raft: not forming the group: its core was replaced during boot (#4279)"
                    );
                    return None;
                }
                match part.initialize(members.clone()).await {
                    Ok(()) => {
                        tracing::info!(
                            "raft: node {} formed the group for partition {p} (mode {:?}, voters {:?})",
                            self.engine.topology().node_id,
                            self.replication_mode,
                            members.keys().collect::<Vec<_>>(),
                        );
                        return Some(part);
                    }
                    Err(e) => {
                        tracing::warn!("raft: initialize partition {p} failed: {e}; retrying");
                    }
                }
                selected = Some(part);
            }
            // The lock is free here, so an adoption or a recovery can run.
            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        }
    }

    /// Publishes a core boot hosted for `p` and opens its replication, or
    /// suspends it when an announcement that arrived during its construction
    /// left a peer's adoption pending (#4312). Checked after the insert: an
    /// adoption marked later finds the core in the registry and suspends it
    /// itself.
    ///
    /// The only way to register a [`HeldPartition`](crate::raft::HeldPartition).
    /// The caller checks the returned core for a suspension before it treats
    /// the partition as led. `Err` when the core stopped before its replication
    /// was released: nothing leads the partition from it.
    pub(crate) async fn publish_booted_core(
        &self,
        p: u64,
        part: crate::raft::HeldPartition,
    ) -> Result<Arc<crate::raft::RaftPartition>, String> {
        part.publish(
            |part| self.install_member(part),
            || self.peer_adoption_pending(p),
        )
        .await
    }

    /// [`Self::publish_booted_core`] for boot's hosting loops: whether `p` is
    /// hosted. A core that stopped before its release is left to shutdown
    /// recovery, which rebuilds it. Its replay may be incomplete, so this bars
    /// the GC sweep, as for a failed hosting.
    pub(crate) async fn publish_booted_or_bar_gc(
        &self,
        p: u64,
        part: crate::raft::HeldPartition,
    ) -> bool {
        if let Err(e) = self.publish_booted_core(p, part).await {
            tracing::error!("raft: hosting a stopped member: {e} (#2241)");
            self.gc_recovery_incomplete
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return false;
        }
        true
    }

    /// The adoption token an installer passes to `install_raft_group` for
    /// `p` (#3704 review): `observed` only when the pending adoption is
    /// durably recorded (see [`Self::pending_adoption_persisted`]), else 0,
    /// which leaves the adoption pending.
    pub(crate) fn adoption_token_if_persisted(&self, p: u64, observed: u64) -> u64 {
        adopted_lineage::completion_token(
            observed,
            observed == 0 || self.pending_adoption_persisted(p),
        )
    }

    /// Pins `p` to the adoption an install with token `observed` completes,
    /// BEFORE the receiver is published (#3704 review), so the inbound
    /// sender guard holds from the receiver's first RPC on. Call it after
    /// [`Self::adoption_token_if_persisted`]: a 0 token pins nothing unless
    /// `adopted_receiver` (a fresh rebuild of a node that already adopted the
    /// lineage, which must stay pinned to it).
    pub(crate) fn pin_adoption_before_publish(
        &self,
        p: u64,
        observed: u64,
        adopted_receiver: bool,
    ) {
        let me = u64::from(self.engine.topology().node_id);
        let register = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .copied();
        let already_pinned = self.receiver_adopted_for(p).is_some();
        if let Some(pin) = crate::adopted_lineage_guard::pin_before_publish(
            crate::adopted_lineage_guard::pin_advances(
                observed != 0,
                adopted_receiver,
                already_pinned,
            ),
            register,
            me,
            crate::fence::NO_LEADER,
        ) {
            self.receiver_adopted
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(p, pin);
        }
    }

    /// Whether this node follows another node's adopted lineage of `p`
    /// (#3704 review): a completed adoption, or a durable adoption record
    /// covering `p`. Such a node is a receiver, never a voter of the old group.
    pub(crate) fn is_adopted_receiver(&self, p: u64) -> bool {
        if self.receiver_adopted_for(p).is_some() {
            return true;
        }
        let Some(root) = self.observer_promotion_root() else {
            return false;
        };
        matches!(adopted_lineage::read_record(&root), Ok(Some(r)) if r.of(p).is_some())
    }

    /// Refuses an inbound Raft RPC to `part` (partition `p`) whose leader or
    /// candidate is outside the adopted lineage `p` follows (#3704 review; see
    /// [`crate::adopted_lineage_guard`]). The pin is seeded with the promotion
    /// register at boot, before the receiver is published, so it holds while
    /// the receiver's membership is still empty.
    pub(crate) async fn refuse_unadopted_raft_sender(
        &self,
        p: u64,
        part: &crate::raft::RaftPartition,
        req: &crate::raft_net::RaftRpcRequest,
    ) -> Result<(), String> {
        let topology = self.engine.topology();
        let me = u64::from(topology.node_id);
        if crate::adopted_lineage_guard::refuses_replayed_sole_vote(
            topology.is_local_observer(),
            me,
            &replicated_voters(req),
        ) {
            return Err(format!(
                "raft rpc refused: partition {p}'s sender replays a membership in which observer \
                 {me} was the sole voter; waiting for a newer snapshot (#4104)"
            ));
        }
        self.release_adoption_pin_once_voter(p, part).await;
        // One read of all three under the register's lock, which an adoption
        // (register, then mark) and a hand-back (pin, then register) hold too.
        // The mark is read before the pin: an install pins, then clears the
        // mark. Reads the field: the method of that name takes this lock.
        let (register, adoption_pending, pin) = {
            let map = self
                .promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let pending = self
                .promotion_adoption_pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&p);
            (map.get(&p).copied(), pending, self.receiver_adopted_for(p))
        };
        let names_observer = register
            .and_then(|(_, leader)| u32::try_from(leader).ok())
            .is_some_and(|leader| topology.is_observer(leader));
        let (pinned, trust_members) = crate::adopted_lineage_guard::fence_mode(
            pin.is_some(),
            adoption_pending,
            names_observer,
        );
        if !pinned {
            return Ok(());
        }
        let sender = crate::raft_net::sender_of(req);
        // #4303 review: exactly one leader is admitted, the winner of the
        // register and the pin under `fence::wins` (a hand-off pin names its
        // incumbent even when the register does not).
        let admitted =
            crate::adopted_lineage_guard::admitted_leader(register, pin, crate::fence::NO_LEADER);
        let members: Vec<u64> = if !trust_members {
            Vec::new()
        } else {
            part.raft
                .with_raft_state(|s| {
                    let ms = &s.membership_state;
                    let mut v: Vec<u64> = ms.effective().membership().voter_ids().collect();
                    v.extend(ms.committed().membership().voter_ids());
                    v
                })
                .await
                .map_err(|e| format!("cannot read the membership of partition {p}: {e}"))?
        };
        if crate::adopted_lineage_guard::refuses(pinned, admitted, &members, sender) {
            return Err(format!(
                "raft rpc from node {sender:?} refused: partition {p} follows the adopted \
                 lineage of node {admitted:?}, and the sender is outside it (#3704)"
            ));
        }
        Ok(())
    }

    /// Discards the old voting log of `p` once its member retired (#3704),
    /// when an adoption record covers `p`. Best effort: boot finishes it.
    pub(crate) fn discard_adopted_voting_log(&self, p: u64) {
        let Some(root) = self.observer_promotion_root() else {
            return;
        };
        if !matches!(adopted_lineage::read_record(&root), Ok(Some(r)) if r.of(p).is_some()) {
            return;
        }
        if let Err(e) = adopted_lineage::discard_voting_log(&root, p) {
            tracing::warn!(
                "cannot discard the superseded voting log of partition {p} ({e}); it is \
                 discarded at the next boot"
            );
            return;
        }
        nano_server_storage::handover::crash_point("adoption-log-discarded");
    }

    /// Retires this node's adoption of `p` durably because it is about to
    /// lead, or be the sole voter of, a new lineage of `p` (a leader-durable
    /// failover self-promotion or a reclaim hand-off,
    /// https://github.com/nanobpm/nano-bpm/issues/4280). Call it before the
    /// new lineage can accept a write. `false` (the record cannot be
    /// updated) means this node must NOT take leadership. Without a data
    /// root there is no record. The in-memory pin is cleared by the caller
    /// once the new lineage is installed ([`Self::clear_adoption_pin`]).
    ///
    /// `handoff_from` names the incumbent `(leader, epoch)` of a hand-off: a
    /// stale one (not the adopted lineage, or older than it) is refused and
    /// the adoption kept ([`adopted_lineage::supersede_adoption`]).
    pub(crate) fn supersede_adoption_before_leading(
        &self,
        p: u64,
        handoff_from: Option<(u64, u64)>,
    ) -> bool {
        let Some(root) = self.observer_promotion_root() else {
            return true;
        };
        let me = u64::from(self.engine.topology().node_id);
        match adopted_lineage::supersede_adoption(&root, me, p, handoff_from) {
            Ok(retired) => {
                if retired {
                    tracing::info!(
                        "partition {p}: node {me} leads a new lineage; its adoption record is \
                         superseded (#4280)"
                    );
                }
                true
            }
            Err(e) => {
                tracing::error!(
                    "partition {p}: cannot supersede the adoption record ({e}); refusing to \
                     take leadership (#4280)"
                );
                false
            }
        }
    }

    /// Requester side of a hand-off reservation (#4280): the vote moves on
    /// its confirmation. Called only AFTER the reservation is durable (a
    /// reservation failure keeps the record and the pin) and only for the
    /// incumbent whose lineage was adopted at an epoch below `offered` (a
    /// delayed ack from an earlier incumbent is refused). The caller holds
    /// the rebuild lock of `p`, which serializes this with a newer adoption.
    ///
    /// The adoption is NOT removed here (#4280 review): it is durably marked
    /// hand-off-reserved, so a crash before the vote transfer restarts this
    /// node as a pinned receiver of the adopted lineage, and the pin stays.
    /// Both are retired once the transfer establishes this node's voting role
    /// ([`Self::release_adoption_pin_locked`]).
    pub(crate) fn supersede_adoption_for_handoff(
        &self,
        p: u64,
        offered: u64,
        incumbent_node: Option<u64>,
    ) -> std::io::Result<()> {
        let Some(root) = self.observer_promotion_root() else {
            return Ok(());
        };
        let me = u64::from(self.engine.topology().node_id);
        let from = (
            incumbent_node.unwrap_or(u64::MAX),
            offered.saturating_sub(1),
        );
        // #4303 review: a leader-durable hand-off target records its
        // confirmation intent durably even without an adoption entry, so a
        // restart never hosts it as a volatile receiver the incumbent could
        // still move the vote to.
        let intent =
            self.handoff_lands_on_disk(incumbent_node)
                .then(|| adopted_lineage::HandoffIntent {
                    discard_old: !self.raft.get(p).is_some_and(|c| c.has_durable_log()),
                });
        adopted_lineage::reserve_adoption_for_handoff(&root, me, p, from, intent)
            .map(|reserved| {
                if !reserved {
                    return;
                }
                // The reserved entry is pinned in memory too, so the sender
                // guard and the durable retirement
                // ([`Self::release_adoption_pin_locked`]) see it this lifetime.
                self.receiver_adopted
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .entry(p)
                    .or_insert((from.1, from.0));
                // #4280 review: hold proposals BEFORE the vote moves, so an
                // automatic election cannot accept a write while the record
                // still names this node a receiver; released only after the
                // durable retirement ([`Self::release_adoption_pin_locked`]).
                if let Some(part) = self.raft.get(p) {
                    part.hold_proposals();
                }
            })
            .inspect_err(|e| {
                tracing::error!(
                    "partition {p}: cannot fence the adoption for the hand-off ({e}); refusing \
                     it (#4280)"
                );
            })
    }

    /// Ends the preparation of a reserved hand-off of `p` right before the
    /// confirmation that moves the vote (#4303 review), once the target runs
    /// on the durable member directory. `false`: it could not be recorded
    /// durably, so the confirmation must not be sent (the incumbent keeps
    /// the vote). Without a data root there is nothing to record.
    pub(crate) fn complete_handoff_preparation(&self, p: u64, offer: (u64, u64)) -> bool {
        let Some(root) = self.observer_promotion_root() else {
            return true;
        };
        let me = u64::from(self.engine.topology().node_id);
        match adopted_lineage::complete_handoff_preparation(&root, me, p, offer) {
            Ok(()) => true,
            Err(e) => {
                tracing::error!(
                    "partition {p}: cannot record the end of the hand-off preparation ({e}); \
                     not confirming it (#4303)"
                );
                false
            }
        }
    }

    /// Leader-durable sole-voter election (#4280 review): `observed` is the
    /// live core of `p` whose committed membership named this node the sole
    /// voter. Under the rebuild lock of `p` (so a concurrent adoption cannot
    /// install a newer receiver in between) it revalidates that `observed`
    /// is still the installed core and still the sole voter, supersedes the
    /// adoption durably, clears the pin and triggers the election.
    ///
    /// `Some(true)`: elected. `Some(false)`: the core changed meanwhile, so
    /// nothing was retired; the next tick re-evaluates. `None`: the adoption
    /// could not be superseded, or this node is the sole voter only by an old
    /// membership (#5040); the caller falls through to the takeover rules.
    pub(crate) async fn elect_sole_voter_core(
        &self,
        p: u64,
        observed: &Arc<crate::raft::RaftPartition>,
    ) -> Option<bool> {
        let me = u64::from(self.engine.topology().node_id);
        let _rebuild_guard = self.partition_rebuild_lock(p).lock_owned().await;
        let installed = self.raft.get(p);
        if !sole_voter_core_unchanged(installed.as_ref(), observed, me) {
            return Some(false);
        }
        // #5040: an old membership in a copy that is not finished. This node is
        // not the group's voter; what it holds is weighed like any other copy.
        match observed
            .replays_old_membership(crate::self_promotion_server::RECEIVED_BUDGET)
            .await
        {
            Ok(false) => {}
            Ok(true) => return None,
            Err(e) => {
                tracing::warn!(partition = p, "leader-durable: not electing yet: {e}");
                return Some(false);
            }
        }
        // #4303 review: while a hand-off is being prepared the installed core
        // may be the competing OLD-lineage core, and superseding would drop the
        // preparing reservation while its directory survives. Refuse without
        // falling through to self-promotion; the next tick re-evaluates.
        if crate::adopted_lineage_guard::sole_voter_election_blocked(self.adoption_record_state(p))
        {
            tracing::warn!(
                partition = p,
                "leader-durable: a hand-off of this partition is still being prepared; not \
                 electing the sole voter (#4303)"
            );
            return Some(false);
        }
        if !self.take_over_transferred_lineage(p, observed) {
            return Some(false);
        }
        if !self.supersede_adoption_before_leading(p, None) {
            return None;
        }
        self.clear_adoption_pin(p);
        self.release_proposals_unless_forming(p, observed);
        if let Err(e) = observed.raft.trigger().elect().await {
            tracing::warn!(
                partition = p,
                "leader-durable: could not trigger election: {e}"
            );
        }
        Some(true)
    }

    /// What the adoption record says about `p` (#4303 review): the single
    /// reader behind every [`RecordState`] decision. No data root: `Absent`.
    pub(crate) fn adoption_record_state(
        &self,
        p: u64,
    ) -> crate::adopted_lineage_guard::RecordState {
        use crate::adopted_lineage_guard::RecordState;
        match self
            .observer_promotion_root()
            .as_deref()
            .map(adopted_lineage::read_record)
        {
            None | Some(Ok(None)) => RecordState::Absent,
            Some(Ok(Some(r))) => match r.of(p) {
                None => RecordState::Absent,
                Some(e) if e.handoff_reserved && e.handoff_preparing => {
                    RecordState::HandoffPreparing
                }
                Some(e) if e.handoff_reserved => RecordState::HandoffReserved,
                Some(_) => RecordState::Adopted,
            },
            Some(Err(_)) => RecordState::Unreadable,
        }
    }

    /// Inbound-RPC entry of [`Self::release_adoption_pin_locked`]: takes the
    /// rebuild lock of `p` WITHOUT waiting (a busy lock keeps the pin; the
    /// next RPC re-evaluates) and acts only while `part` is still the
    /// installed core of `p`, so a concurrent adoption that replaced it
    /// never has its fresh pin cleared from a stale read (#4280 review).
    pub(crate) async fn release_adoption_pin_once_voter(
        &self,
        p: u64,
        part: &crate::raft::RaftPartition,
    ) {
        if self.receiver_adopted_for(p).is_none() {
            return;
        }
        let Ok(_rebuild_guard) = self.partition_rebuild_lock(p).try_lock_owned() else {
            return;
        };
        if !self
            .raft
            .get(p)
            .is_some_and(|cur| std::ptr::eq(Arc::as_ptr(&cur), part))
        {
            return;
        }
        self.release_adoption_pin_locked(p, part).await;
    }

    /// Whether a replacement receiver of `p` must hold proposals (#4280
    /// review): the record holds a hand-off reservation for `p`, or cannot
    /// be read (fail closed). Released only by the durable retirement
    /// ([`Self::release_adoption_pin_locked`]).
    pub(crate) fn replacement_must_hold_proposals(&self, p: u64) -> bool {
        let Some(root) = self.observer_promotion_root() else {
            return false;
        };
        match adopted_lineage::read_record(&root) {
            Ok(None) => false,
            Ok(Some(r)) => r.of(p).is_some_and(|e| e.handoff_reserved),
            Err(_) => true,
        }
    }

    /// The durable member directory a rebuilt receiver of `p` must live in
    /// (#4303 review): `Some` iff this node is a leader-durable hand-off
    /// target with a reservation still recorded (an unreadable record counts,
    /// fail-closed). The incumbent may hold this node's confirmation and move
    /// the vote to whatever core is installed, so every replacement receiver
    /// is built on a durable log, never a volatile one.
    ///
    /// A confirmed hand-off with no adoption record leaves no reservation on
    /// disk, so the in-process confirmation ([`Self::handoff_confirmed`])
    /// also marks the target (#4303 review).
    pub(crate) fn handoff_target_rebuild_dir(&self, p: u64) -> Option<PathBuf> {
        // #4673: in quorum mode only an operator hand-back lands on disk.
        let on_disk = self.handoff_lands_on_disk(self.handoff_source(p));
        if !crate::adopted_lineage_guard::is_durable_handoff_target(
            on_disk,
            on_disk && self.replacement_must_hold_proposals(p),
            self.handoff_confirmed(p),
        ) {
            return None;
        }
        self.raft_member_dir(p)
    }

    /// Records `part` as the fresh durable hand-off receiver of `p` (#4303
    /// review), built on an emptied member directory for the hand-off from
    /// `incumbent` offering lineage epoch `epoch` (`None`: unknown): the only
    /// core that may receive the vote (see
    /// [`Self::is_durable_handoff_receiver`]).
    pub(crate) fn note_durable_handoff_receiver(
        &self,
        p: u64,
        part: &Arc<crate::raft::RaftPartition>,
        incumbent: Option<u64>,
        epoch: Option<u64>,
    ) {
        self.durable_handoff_receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, (Arc::downgrade(part), incumbent, epoch));
        self.stamp_handoff_receiver(p, epoch);
    }

    /// The incumbent node and offered lineage epoch the registered durable
    /// receiver of `p` was built for.
    pub(crate) fn durable_handoff_receiver_binding(&self, p: u64) -> (Option<u64>, Option<u64>) {
        self.durable_handoff_receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .map_or((None, None), |(_, i, e)| (*i, *e))
    }

    /// Forgets this node's in-memory hand-off reservation of `p` after a
    /// clean failure (#3479 review). The durable-receiver registration is
    /// bound to its incumbent and survives, so a retry by the same incumbent
    /// keeps the receiver's accumulated snapshot and log (#4303 review); an
    /// unbound registration (`None` incumbent) is dropped, so no other
    /// incumbent can ever confirm on it.
    pub(crate) fn end_handoff_reservation(&self, p: u64) {
        self.handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&p);
        let mut reg = self
            .durable_handoff_receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if reg.get(&p).is_some_and(|(_, i, _)| i.is_none()) {
            reg.remove(&p);
        }
    }

    /// Ends this node's hand-off of `p` on completion (#3479 / #4303 review):
    /// forgets both its in-memory reservation and its durable-receiver
    /// registration, so a later hand-off never confirms on this receiver.
    pub(crate) fn end_handoff_attempt(&self, p: u64) {
        self.handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&p);
        self.durable_handoff_receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&p);
    }

    /// Whether `core` is the durable receiver built for a hand-off of `p`
    /// (#4303 review): only that core holds the incumbent's lineage. A
    /// retained durable core of the old lineage is never one.
    pub(crate) fn is_durable_handoff_receiver(
        &self,
        p: u64,
        core: &Arc<crate::raft::RaftPartition>,
    ) -> bool {
        core.has_durable_log()
            && self
                .durable_handoff_receiver
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&p)
                .is_some_and(|(w, _, _)| std::ptr::eq(w.as_ptr(), Arc::as_ptr(core)))
    }

    /// Whether `core` is the durable receiver built for the hand-off of `p`
    /// from `incumbent` offering lineage epoch `epoch` (#4303 review): a
    /// receiver built for another incumbent, or for another lineage epoch of
    /// the same incumbent, holds that lineage and must be rebuilt.
    pub(crate) fn is_durable_handoff_receiver_of(
        &self,
        p: u64,
        core: &Arc<crate::raft::RaftPartition>,
        incumbent: u64,
        epoch: u64,
    ) -> bool {
        let (bound_node, bound_epoch) = self.durable_handoff_receiver_binding(p);
        self.is_durable_handoff_receiver(p, core)
            && crate::adopted_lineage_guard::receiver_bound_to(bound_node, incumbent)
            && crate::adopted_lineage_guard::receiver_bound_to(bound_epoch, epoch)
    }

    /// Whether this node confirmed a hand-off of `p` this process lifetime
    /// (its reservation, [`Self::reserve_handoff_epoch`], is tracked
    /// independently of any adoption record).
    pub(crate) fn handoff_confirmed(&self, p: u64) -> bool {
        self.handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&p)
    }

    /// The single reservation-hold gate for every published replacement
    /// receiver (#4246 review; the hold of a promotion that is not durable yet
    /// is [`Self::install_member`]'s): each receiver publisher (boot recovery's
    /// `install_recovered_receiver`, and `publish_rebuilt_receiver` /
    /// `publish_recovered_group`, the only callers of `install_raft_group`)
    /// calls this before publishing, so no path can publish a receiver that
    /// may acknowledge writes while a reserved adoption is still recorded.
    pub(crate) fn hold_proposals_if_reserved(&self, p: u64, part: &crate::raft::RaftPartition) {
        if self.replacement_must_hold_proposals(p) {
            part.hold_proposals();
        }
    }

    /// Requester side of a completed hand-off (#4280 review): the transfer
    /// established this node's voting role, so retire a reserved adoption
    /// durably and clear its pin NOW (no later inbound RPC is guaranteed).
    /// A voting role not committed locally yet keeps the pin; the next
    /// inbound RPC or the shutdown recovery releases it. `false`: the
    /// record could not be updated, so this node must not campaign.
    pub(crate) async fn release_adoption_after_handoff(&self, p: u64) -> bool {
        let Some(part) = self.raft.get(p) else {
            return true;
        };
        let _rebuild_guard = self.partition_rebuild_lock(p).lock_owned().await;
        let still_installed = self.raft.get(p).is_some_and(|cur| Arc::ptr_eq(&cur, &part));
        if still_installed && !self.release_adoption_pin_locked(p, &part).await {
            // #4280 review: OpenRaft would still elect the sole voter on its
            // own. Keep proposals held and shut the core down: the shutdown
            // supervisor retries the retirement independently of inbound
            // RPCs and leaves the partition down while it fails.
            part.hold_proposals();
            if let Err(e) = part.raft.shutdown().await {
                tracing::warn!(partition = p, "hand-off: core shutdown failed: {e}");
            }
            tracing::error!(
                partition = p,
                "hand-off: the adoption fence of this partition remains; not campaigning, core \
                 shut down for the recovery supervisor to retry (#4280)"
            );
            return false;
        }
        true
    }

    /// Shutdown recovery of `p`, under its rebuild lock (#4280 review): a
    /// hand-off that established this node's voting role retires its
    /// reserved adoption before the core is classified, so a shutdown never
    /// rebuilds the new sole voter as an empty adopted receiver.
    ///
    /// `false`: the record could not be updated; the caller leaves `p` down
    /// (no rebuild, no discard) and the supervisor retries.
    pub(crate) async fn reconcile_adoption_pin_before_recovery(&self, p: u64) -> bool {
        match self.raft.get(p) {
            Some(old) => self.release_adoption_pin_locked(p, &old).await,
            None => true,
        }
    }

    /// Releases the adopted-lineage pin of `p` once the receiver `part`'s
    /// membership names this node a voter (#4280 review): the incumbent's
    /// vote transfer established this node's own voting role, so the generic
    /// lineage guard takes over. A reserved hand-off entry is retired
    /// durably FIRST; a standing adoption or an unreadable record keeps the
    /// pin ([`crate::adopted_lineage_guard::pin_release`]). The caller holds
    /// the rebuild lock of `p` and `part` is its installed (or just shut
    /// down) core. Returns `false` only when a reserved entry could not be
    /// retired durably: this node must then not take leadership of `p`.
    pub(crate) async fn release_adoption_pin_locked(
        &self,
        p: u64,
        part: &crate::raft::RaftPartition,
    ) -> bool {
        use crate::adopted_lineage_guard::{PinRelease, RecordState, pin_release};
        if self.receiver_adopted_for(p).is_none() {
            return true;
        }
        let me = u64::from(self.engine.topology().node_id);
        let record = self.adoption_record_state(p);
        // #4280 review: a shut-down core whose membership is not provably
        // committed gives no evidence; a reserved hand-off then stays fenced
        // and the partition stays down rather than retire on an uncommitted
        // joint configuration or rebuild a possible voter as a receiver.
        let Some(voter) = voting_role_evidence(part, me).await else {
            // #4303 review: a confirmed hand-off target may have acknowledged
            // the final membership; unknown evidence keeps it fenced too.
            if matches!(
                record,
                RecordState::HandoffReserved | RecordState::HandoffPreparing
            ) || self.handoff_confirmed(p)
            {
                tracing::error!(
                    "partition {p}: the committed membership of the shut-down core is unknown; \
                     keeping the hand-off fence and refusing to recover (#4280)"
                );
                return false;
            }
            return true;
        };
        // #4673: a joint membership of an operator hand-back is not the vote.
        // Until the observer stops voting this node stays its receiver, whose
        // reserved record makes a restart resume the durable member.
        if voter && self.shares_vote_with_observer(part).await {
            return true;
        }
        match pin_release(record, voter, self.observer_lineage_staged(p)) {
            PinRelease::Keep => true,
            PinRelease::Refuse => {
                tracing::error!(
                    "partition {p}: the adoption record is unreadable; keeping the fence and \
                     refusing to lead (#4280)"
                );
                false
            }
            PinRelease::RetireThenRelease => {
                if !self.take_over_transferred_lineage(p, part) {
                    return false;
                }
                if !self.supersede_adoption_before_leading(p, None) {
                    return false;
                }
                self.clear_adoption_pin(p);
                // The proposals held since the hand-off reservation may flow
                // now that no record can restore the receiver role.
                self.release_proposals_unless_forming(p, part);
                true
            }
        }
    }

    /// After a staged observer promotion COMMITTED its marker (#4280
    /// review): retires every adoption entry the marker supersedes. Never
    /// before the commit, so a failed or crashed staging keeps the previous
    /// adoption (record and pin) intact. A failure to rewrite the record is
    /// safe: boot drops entries the committed marker supersedes
    /// ([`adopted_lineage::reconcile_with_promotion`]) without discarding the
    /// promoted lineage's log.
    fn retire_superseded_adoption_record(&self) {
        let me = u64::from(self.engine.topology().node_id);
        if let Some(root) = self.observer_promotion_root()
            && let Err(e) = adopted_lineage::retire_superseded_by_marker(&root, me)
        {
            tracing::warn!(
                "observer promotion: cannot retire the superseded adoption record ({e}); \
                 boot retires it (#4280)"
            );
        }
    }

    /// Clears the adoption pin of `p` only when the committed `(epoch, me)`
    /// supersedes it: a newer adoption keeps its sender fence (#4280 review).
    /// Called with `p`'s rebuild lock held.
    pub(crate) fn clear_superseded_adoption_pin(&self, p: u64, epoch: u64) {
        let me = u64::from(self.engine.topology().node_id);
        let pin = self.receiver_adopted_for(p);
        if pin.is_some_and(|(e, l)| promotion_supersedes_pin(e, l, epoch, me)) {
            self.clear_adoption_pin(p);
        }
    }

    /// Clears the adopted-lineage pin of `p` (#4280): this node now leads,
    /// or is the sole voter of, a lineage of its own.
    pub(crate) fn clear_adoption_pin(&self, p: u64) {
        self.receiver_adopted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&p);
        self.receiver_adopted_member
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&p);
    }

    /// The receiver lineages this node recorded before a restart (#3704).
    /// Seeds the promotion register and the completed-adoption record of
    /// each, so the node follows the recorded leader and never forms or
    /// resumes the old group. Refuses to start on an unreadable or foreign
    /// record. Empty without a data root.
    pub(crate) fn recover_adopted_lineages_at_boot(
        &self,
        topology: &crate::cluster::Topology,
    ) -> std::collections::HashMap<u64, adopted_lineage::AdoptedPartition> {
        let Some(root) = self.observer_promotion_root() else {
            return std::collections::HashMap::new();
        };
        let me = u64::from(topology.node_id);
        let record = match adopted_lineage::recover_at_boot(&root, me, topology.num_partitions) {
            Ok(Some(record)) => record,
            Ok(None) => return std::collections::HashMap::new(),
            Err(e) => refuse_to_start(&e),
        };
        let mut map = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut adopted = self
            .receiver_adopted
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut out = std::collections::HashMap::new();
        for e in &record.partitions {
            let (cur_epoch, cur_leader) = map
                .get(&e.partition)
                .copied()
                .unwrap_or((0, crate::fence::NO_LEADER));
            if crate::fence::wins(cur_epoch, cur_leader, e.epoch, e.leader) {
                map.insert(e.partition, (e.epoch, e.leader));
            }
            adopted.insert(e.partition, (e.epoch, e.leader));
            out.insert(e.partition, *e);
        }
        out
    }

    /// Hosts partition `p` at boot as a fresh receiver of the lineage this
    /// node recorded adopting (#3704), never on its old voting log. Skips a
    /// partition already hosted. Boot only: refuses to start when it cannot.
    pub(crate) async fn host_adopted_receiver(
        &self,
        p: u64,
        adopted: adopted_lineage::AdoptedPartition,
        engine: DeepthiHandle,
        transport: Arc<dyn crate::raft_net::RaftTransport>,
    ) {
        let _rebuild_guard = self.partition_rebuild_lock(p).lock_owned().await;
        if self.raft_registry().get(p).is_some() {
            return;
        }
        // #4312: `adopted` was read when boot began; a newer adoption may be
        // pending since, and then the recorded lineage is abandoned too.
        if self.boot_leaves_unhosted(p, Some((adopted.epoch, adopted.leader))) {
            return;
        }
        if let Err(e) = self
            .host_adopted_receiver_locked(p, adopted, engine, transport)
            .await
        {
            refuse_to_start(&format!(
                "partition {p}: cannot host the adopted receiver lineage: {e}"
            ));
        }
    }

    /// [`Self::host_adopted_receiver`] under `p`'s rebuild lock, with no live
    /// member of `p`. A running node calls it too, so a failure is the
    /// caller's to retry and never ends the process; nothing is installed then.
    pub(crate) async fn host_adopted_receiver_locked(
        &self,
        p: u64,
        adopted: adopted_lineage::AdoptedPartition,
        engine: DeepthiHandle,
        transport: Arc<dyn crate::raft_net::RaftTransport>,
    ) -> anyhow::Result<()> {
        #[cfg(test)]
        anyhow::ensure!(
            !self
                .fail_receiver_rebuild_for_test
                .load(std::sync::atomic::Ordering::SeqCst),
            "injected receiver setup failure"
        );
        let me = u64::from(self.engine.topology().node_id);
        // #4303: a reserved hand-off's member directory holds the lineage the
        // incumbent transferred (or was transferring) onto this node's durable
        // receiver log, possibly with this node already its sole voter:
        // resume it, so a crash after the vote moved loses nothing. A plain
        // adoption never resumes the directory (its old voting log is gone).
        let resume_dir = if adopted.handoff_reserved {
            self.raft_member_dir(p)
        } else {
            None
        };
        let handoff_receiver = resume_dir.is_some() && !adopted.handoff_preparing;
        let hosted = match resume_dir {
            // #4303 review: classify the directory FALLIBLY. Only a
            // positively unseeded one (no published snapshot, no replicated
            // entry, no commit) is discarded and restarted afresh: nothing of
            // the transferred lineage is applied and the incumbent kept the
            // vote. Unreadable, corrupt or ambiguous state may be the sole
            // voter's log, so it is left untouched and the partition stays
            // down for an operator.
            Some(dir) => match crate::raft::probe_handoff_target_dir(&dir) {
                Ok(crate::raft::HandoffTargetDir::Unseeded) => {
                    match crate::discard_member_dir(&dir) {
                        Ok(()) => crate::raft::RaftPartition::bootstrap_fresh_durable_receiver(
                            me, p, engine, transport, dir,
                        )
                        .await
                        .map(Into::into),
                        Err(e) => Err(anyhow::anyhow!(
                            "cannot discard the unseeded hand-off log {}: {e}",
                            dir.display()
                        )),
                    }
                }
                // Seeded: resume from the transferred lineage's snapshot, never
                // from an engine journal that may still name the old lineage
                // (a crash between pointer publication and adoption).
                Ok(crate::raft::HandoffTargetDir::Seeded(_)) => {
                    self.resume_handoff_target(p, engine, transport, dir).await
                }
                Err(e) => Err(anyhow::anyhow!(
                    "refusing to host the reserved hand-off of partition {p}: its member \
                     directory {} cannot be classified ({e}); it is left untouched",
                    dir.display()
                )),
            },
            None => {
                crate::raft::RaftPartition::bootstrap_receiver_healing(me, p, engine, transport)
                    .await
                    .map(Into::into)
            }
        };
        let part: crate::raft::HeldPartition = hosted?;
        let register = |part: Arc<crate::raft::RaftPartition>| {
            // #4303 review: boot finished any pending preparation (the old
            // directory discarded) before hosting, so a receiver built on
            // the reserved member directory IS the hand-off receiver:
            // register it before publication, so a retry never rebuilds it.
            if handoff_receiver {
                self.note_durable_handoff_receiver(
                    p,
                    &part,
                    Some(adopted.leader),
                    Some(adopted.offered_handoff_epoch()),
                );
            }
            // #4280 review: a reserved hand-off may complete on this
            // replacement; it accepts no proposal until the durable
            // retirement ([`Self::release_adoption_pin_locked`]).
            self.install_recovered_receiver(p, part, adopted.epoch, adopted.leader);
        };
        // #4312: a mark the install kept is a newer adoption's.
        part.publish(register, || self.peer_adoption_pending(p))
            .await
            .map_err(anyhow::Error::msg)?;
        tracing::warn!(
            "node {me} hosts partition {p} as a receiver of node {}'s lineage (epoch \
             {}) it adopted before the restart; it does not resume its old voting \
             log (#3704)",
            adopted.leader,
            adopted.epoch
        );
        Ok(())
    }

    /// Registers the fresh receiver boot recovery built for `p`'s adopted
    /// lineage `(epoch, leader)` (#3704 review). A stale announcement that beat
    /// recovery may have left an adoption mark; when the register still names
    /// exactly the recovered lineage, no newer adoption is pending, so the mark
    /// is cleared atomically with the install. A newer adoption (the register
    /// moved past the record) keeps its mark until its own rebuild installs.
    pub(crate) fn install_recovered_receiver(
        &self,
        p: u64,
        part: Arc<crate::raft::RaftPartition>,
        epoch: u64,
        leader: u64,
    ) {
        self.hold_proposals_if_reserved(p, &part);
        let map = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.bind_adopted_receiver(p, &part);
        self.install_member(part);
        if recovered_receiver_clears_mark(map.get(&p).copied(), epoch, leader) {
            self.promotion_adoption_pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&p);
        }
    }
}

/// Pure decision (#3704 review): whether installing the fresh receiver boot
/// recovery built for the recorded adoption `(epoch, leader)` clears `p`'s
/// adoption mark, given the promotion `register` read under its lock. Only
/// when the register names exactly the recovered lineage: a stale mark is then
/// satisfied by this receiver, while a newer (unpersisted) adoption has moved
/// the register and keeps its mark.
pub(crate) fn recovered_receiver_clears_mark(
    register: Option<(u64, u64)>,
    epoch: u64,
    leader: u64,
) -> bool {
    register == Some((epoch, leader))
}

/// Whether the committed `(epoch, me)` of this node's own promotion
/// supersedes the adopted-lineage pin `(pin_epoch, pin_leader)` (#4280
/// review): equal, or the promotion wins the fence. Pure.
pub(crate) fn promotion_supersedes_pin(
    pin_epoch: u64,
    pin_leader: u64,
    epoch: u64,
    me: u64,
) -> bool {
    (pin_epoch, pin_leader) == (epoch, me) || crate::fence::wins(pin_epoch, pin_leader, epoch, me)
}

/// This node's voting role in `part`'s COMMITTED membership (#4280 review).
/// A live core answers from its committed membership state. A shut-down
/// core only publishes its EFFECTIVE membership, which may be an appended
/// but uncommitted joint configuration: it answers only when that
/// membership's log index is at or below the last applied index (applied
/// implies committed), and `None` (unknown) otherwise.
pub(crate) async fn voting_role_evidence(
    part: &crate::raft::RaftPartition,
    me: u64,
) -> Option<bool> {
    match part
        .raft
        .with_raft_state(move |s| {
            s.membership_state
                .committed()
                .membership()
                .voter_ids()
                .any(|v| v == me)
        })
        .await
    {
        Ok(v) => Some(v),
        Err(_) => {
            let metrics = part.raft.metrics();
            let m = metrics.borrow();
            let committed = membership_provably_committed(
                m.membership_config.log_id().as_ref().map(|l| l.index),
                m.last_applied.as_ref().map(|l| l.index),
            );
            committed.then(|| {
                m.membership_config
                    .membership()
                    .voter_ids()
                    .any(|v| v == me)
            })
        }
    }
}

/// Whether a membership logged at `membership_index` is provably committed
/// given the `last_applied` index (#4280 review): only an applied entry is
/// known committed; the never-logged initial membership is empty. Pure.
pub(crate) fn membership_provably_committed(
    membership_index: Option<u64>,
    last_applied: Option<u64>,
) -> bool {
    match (membership_index, last_applied) {
        // The initial membership (never logged) is empty and trivially
        // committed: it names no voter.
        (None, _) => true,
        (Some(m), Some(a)) => m <= a,
        (Some(_), None) => false,
    }
}

/// Whether `part` is a live core whose committed membership names `me` the
/// sole voter (the leader-durable sole-voter election, #4280). A suspended
/// core never is, even while it still stops (#4312).
///
/// Reads the metrics, which lag the core: right after a core is built or
/// `initialize` returns they may still name no voter, so `false` proves nothing
/// there. Ask [`effective_voter_ids`](crate::raft::RaftPartition::effective_voter_ids)
/// instead (#5007).
pub(crate) fn is_live_sole_voter(part: &crate::raft::RaftPartition, me: u64) -> bool {
    if part.is_suspended() || part.is_shutdown() {
        return false;
    }
    let metrics = part.raft.metrics();
    let m = metrics.borrow();
    let voters: Vec<u64> = m.membership_config.membership().voter_ids().collect();
    voters == [me]
}

/// Whether the core `installed` for a partition is still the `observed`
/// live sole-voter core (#4280 review): a concurrent adoption replaces it.
pub(crate) fn sole_voter_core_unchanged(
    installed: Option<&Arc<crate::raft::RaftPartition>>,
    observed: &Arc<crate::raft::RaftPartition>,
    me: u64,
) -> bool {
    installed.is_some_and(|cur| Arc::ptr_eq(cur, observed)) && is_live_sole_voter(observed, me)
}

impl ServerImpl {
    /// Recovery gate for an adopted lineage (#3704, #4280), kept out of
    /// `main.rs`: `None` leaves `p` down untouched; otherwise returns
    /// `(adopted_receiver, disposable, durable_voter)` for the rebuild
    /// decision; `durable_voter` is a voting role on a durable log (#4303).
    pub(crate) async fn adopted_recovery_gate(
        &self,
        p: u64,
        me: u64,
    ) -> Option<(bool, bool, bool)> {
        let topology = self.engine.topology().clone();
        // #3704 review: a node that adopted another lineage is a receiver of
        // it in every mode, never a voter resuming the old membership.
        // #4280 review: a retirement that fails leaves `p` down untouched.
        if !self.reconcile_adoption_pin_before_recovery(p).await {
            return None;
        }
        let adopted_receiver = self.is_adopted_receiver(p);
        let disposable = crate::follower_is_disposable_learner(
            self.replication_mode == crate::ReplicationMode::LeaderDurable,
            topology.is_local_observer(),
        );
        let (voter, volatile) = match self.raft.get(p) {
            Some(old) => {
                // #4303 review: unknown voting-role evidence is never read as
                // "not a voter" on a hand-off target (reserved or confirmed):
                // it may hold the acknowledged final membership, so its
                // member directory must not be treated as disposable.
                let voter = match voting_role_evidence(&old, me).await {
                    Some(voter) => voter,
                    None if self.handoff_target_rebuild_dir(p).is_some()
                        || self.handoff_confirmed(p) =>
                    {
                        tracing::error!(
                            partition = p,
                            "the committed membership of the shut-down core of a hand-off \
                             target is unknown; keeping it down rather than discarding a \
                             possible voter's log (#4303)"
                        );
                        return None;
                    }
                    None => false,
                };
                (voter, !old.has_durable_log())
            }
            None => (false, false),
        };
        if crate::adopted_lineage_guard::volatile_voter_refuses_recovery(
            adopted_receiver,
            disposable,
            volatile,
            voter,
        ) {
            tracing::error!(
                partition = p,
                "raft partition core is SHUTDOWN on this node's voting role, whose lineage is \
                 on a volatile log: rebuilding it as an empty receiver would drop the group's \
                 voter and resuming the durable member directory would resume an empty or \
                 older lineage — NOT auto-recovering (restart the node) (#4280)"
            );
            return None;
        }
        let durable_voter = voter && !volatile;
        // #4673: the joint member of an observer's hand-back keeps its pin
        // until the vote moves, but it already votes, on the log it confirmed.
        // Resume that log: a fresh receiver would be a volatile voter.
        let joint_target = durable_voter
            && match self.raft.get(p) {
                Some(old) => {
                    self.is_durable_handoff_receiver(p, &old)
                        && self.shares_vote_with_observer(&old).await
                }
                None => false,
            };
        Some((adopted_receiver && !joint_target, disposable, durable_voter))
    }
}

impl ServerImpl {
    /// Publishes a receiver rebuilt by `rebuild_as_receiver_locked` (#3704
    /// review). An unpinned rebuild completes a pending adoption only once it
    /// is recorded (a pinned one persisted it before). The adopted lineage is
    /// pinned BEFORE the empty receiver is published, so the old lineage can
    /// never populate it; a pinned rebuild then discards the retired member's
    /// voting log (boot finishes a discard that fails here).
    pub(crate) fn publish_rebuilt_receiver(
        &self,
        p: u64,
        part: &Arc<crate::raft::RaftPartition>,
        leader_node: u64,
        expected: Option<(u64, u64)>,
        adoption_token: u64,
        replacement_durable: bool,
    ) {
        let observed = if expected.is_some() {
            adoption_token
        } else {
            self.adoption_token_if_persisted(p, adoption_token)
        };
        if let Some((epoch, _)) = expected {
            self.receiver_adopted
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(p, (epoch, leader_node));
        } else {
            self.pin_adoption_before_publish(p, observed, false);
        }
        self.hold_proposals_if_reserved(p, part);
        // #3773: bind unconditionally. `install_raft_group` binds only when a
        // pending adoption token matches `observed`; an announced adoption
        // (`expected`) or one whose mark is already cleared has none, yet its
        // receiver is still the member a duplicate announcement must find live.
        // After publication: see `pin_followed_lineage`.
        self.install_raft_group(p, part.clone(), observed);
        self.bind_adopted_receiver(p, part);
        self.bind_unseeded_generation(p, part);
        // #4303 review: a durable replacement lives in the member directory.
        if crate::adopted_lineage_guard::discard_old_log_after_publish(
            expected.is_some(),
            replacement_durable,
        ) {
            self.discard_adopted_voting_log(p);
        }
    }

    /// Publishes a group rebuilt by shutdown auto-recovery: pins the adoption
    /// before publishing (#3704 review), holds proposals while a reserved
    /// hand-off may complete on this replacement (#4280 review), and discards
    /// the old voting log of an adopted fresh receiver.
    pub(crate) fn publish_recovered_group(
        &self,
        p: u64,
        part: &Arc<crate::raft::RaftPartition>,
        observed: u64,
        adopted_fresh: bool,
        replacement_durable: bool,
    ) {
        self.pin_adoption_before_publish(p, observed, adopted_fresh);
        self.hold_proposals_if_reserved(p, part);
        self.install_raft_group(p, part.clone(), observed);
        self.bind_unseeded_generation(p, part);
        // A hand-back may have pinned `p` after the recovery classified it
        // (#4104): a volatile replacement is always a fresh receiver, so it is
        // that lineage's receiver too.
        // A resumed hand-off receiver still follows its pin too (#4673).
        if adopted_fresh
            || ((!replacement_durable || self.is_durable_handoff_receiver(p, part))
                && self.receiver_adopted_for(p).is_some())
        {
            // #3773: the fresh receiver of the adopted lineage is the member
            // a duplicate announcement must find live.
            self.bind_adopted_receiver(p, part);
        }
        // #4303 review: a durable replacement lives in the member directory.
        if crate::adopted_lineage_guard::discard_old_log_after_publish(
            adopted_fresh,
            replacement_durable,
        ) {
            self.discard_adopted_voting_log(p);
        }
    }
}
