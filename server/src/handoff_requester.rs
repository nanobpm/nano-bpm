//! The requester side of a leadership hand-off (#3479 / #4303): handling
//! the incumbent's ACK, rebuilding the receiver on a durable log and
//! confirming the reservation. Moved out of `main.rs` (line ratchet #3380).
//! Every destructive step goes through
//! [`crate::handoff_teardown_guard::handoff_teardown_decision`] (R9232).

use crate::*;

impl ServerImpl {
    /// Requester side: the incumbent acknowledged (or declined) our hand-off
    /// request. On accept we make sure our member for `partition` is a plain
    /// receiver so the incumbent can replicate to us as a learner (our own
    /// competing group would otherwise reject its log). On a decline
    /// (`accepted = false`) we clear the pending marker so the recovery tick's
    /// legacy self-promote can proceed.
    pub(crate) async fn handle_handoff_ack(
        &self,
        partition: u64,
        incumbent_epoch: u64,
        accepted: bool,
        incumbent_node: Option<u64>,
    ) {
        tracing::debug!(partition, incumbent_epoch, accepted, "hand-off ack");
        // Requester side of the durable reservation (#3479 review): record the
        // identity the hand-off will name before we can inherit it.
        // Fail closed: if the reservation cannot be made durable here, we do
        // not join as a receiver, so the incumbent's catch-up cannot complete
        // and the vote is never transferred to a node whose watermark a
        // restart could lose.
        let reserved_epoch = if accepted {
            // #4280 review: serialize with an adoption of `partition`.
            let _rebuild_guard = self.partition_rebuild_lock(partition).lock_owned().await;
            let seen = self.promotion_register(partition);
            // Fast path, then the shared gate (R9232): reserving marks the
            // member directory for discard, so it is a destructive step.
            let admission = if crate::handoff_reservation::handoff_ack_admissible(
                seen,
                incumbent_epoch.saturating_add(1),
                incumbent_node,
            ) {
                self.handoff_teardown_decision(
                    crate::handoff_teardown_guard::Step::Reserve,
                    partition,
                    incumbent_epoch.saturating_add(1),
                    incumbent_node,
                    seen,
                )
                .await
            } else {
                Err(crate::handoff_teardown_guard::Refusal::RegisterAtOrPastOffer)
            };
            if let Err(refusal) = admission {
                tracing::warn!(
                    partition,
                    incumbent_epoch,
                    ?refusal,
                    "hand-off: a stale ACK (the lineage already moved past its offer); not \
                     reserving (#4303)"
                );
                return;
            }
            // #5100: reserving can discard this node's own copy.
            if self
                .keep_copy_before_handoff(partition, incumbent_node, incumbent_epoch)
                .await
            {
                self.reserve_handoff_epoch(
                    partition,
                    incumbent_epoch.saturating_add(1),
                    incumbent_node,
                )
                .ok()
                .map(|e| (e, seen))
            } else {
                None
            }
        } else {
            None
        };
        let Some((reserved_epoch, seen_register)) = reserved_epoch else {
            self.handoff_pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&partition);
            return;
        };
        // #4303: the vote may move only to a member whose log, vote and
        // snapshot of the transferred lineage are crash-durable. So before we
        // confirm, host the receiver on an
        // EMPTY durable log in the member directory whenever this node has
        // one: the incumbent then replicates the lineage onto disk, and once
        // the vote moves every write this sole voter acknowledges survives a
        // crash. This runs AFTER the reservation, which discards an adopted
        // node's old voting log from that same directory (#4280). Only in
        // leader-durable mode: there the hand-off makes this node the SOLE
        // voter, and the member directory's old lineage is already superseded
        // by the incumbent's. A quorum voter's log is never discarded for a
        // voting incumbent's offer.
        // #4673: an operator hand-back from a promoted observer makes this
        // node the sole voter in quorum mode too, and that lineage supersedes
        // the lost quorum's.
        let member_dir = if self.handoff_lands_on_disk(incumbent_node) {
            self.raft_member_dir(partition)
        } else {
            None
        };
        let incumbent = incumbent_node.unwrap_or_else(|| {
            self.promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&partition)
                .map(|(_, leader)| *leader)
                .unwrap_or(u64::MAX)
        });
        let offer = crate::handoff_reservation::HandoffOffer {
            incumbent_node,
            offered: incumbent_epoch.saturating_add(1),
            seen_register,
        };
        {
            // #4303 review: decide and rebuild under ONE hold of the rebuild
            // lock. The rebuild re-checks this offer immediately before it
            // retires the core or deletes the member directory (R9232).
            let guard = self.partition_rebuild_lock(partition).lock_owned().await;
            let cur = self.raft.get(partition);
            if handoff_receiver_needs_rebuild(
                // #4312: a suspended core never runs again, so it is no
                // receiver: replace it rather than move the vote onto it.
                cur.as_ref().is_some_and(|c| !c.is_suspended()),
                self.i_lead_raft(partition),
                member_dir.is_some(),
                cur.as_ref().is_some_and(|c| {
                    self.is_durable_handoff_receiver_of(
                        partition,
                        c,
                        incumbent,
                        incumbent_epoch.saturating_add(1),
                    )
                }),
            ) && !self
                .rebuild_as_receiver_on(
                    partition,
                    incumbent,
                    None,
                    &guard,
                    member_dir.clone(),
                    Some(offer),
                )
                .await
            {
                // #4303 review: the competing durable core may still be
                // installed (e.g. predecessor retirement timed out). Its
                // log is durable but of the OLD lineage, so never confirm
                // or clear the preparation: stay fenced, the incumbent
                // keeps the vote.
                tracing::warn!(
                    partition,
                    "hand-off: rebuilding the receiver failed or a newer offer or promotion \
                     superseded this one; keeping the preparation fenced and not confirming \
                     the reservation (#4303)"
                );
                return;
            }
        }
        // #4303: confirm only while this offer is still current (the SAME
        // decision the teardown runs, R9232) and the core the vote would move
        // to is this offer's durable receiver (or this node has no durable
        // member directory at all: an in-memory deployment). Without the
        // confirmation the incumbent never transfers the vote and keeps
        // leading. The preparation is cleared BEFORE the confirmation moves
        // the vote, so boot then resumes the directory as the new lineage.
        {
            let _rebuild_guard = self.partition_rebuild_lock(partition).lock_owned().await;
            if let Err(refusal) = self
                .handoff_teardown_decision(
                    crate::handoff_teardown_guard::Step::Confirm,
                    partition,
                    offer.offered,
                    offer.incumbent_node,
                    offer.seen_register,
                )
                .await
            {
                tracing::warn!(
                    partition,
                    ?refusal,
                    "hand-off: a newer offer or promotion superseded this one; not \
                     confirming it (#4303)"
                );
                return;
            }
            let durable_target = self.raft.get(partition).is_some_and(|c| {
                self.is_durable_handoff_receiver_of(partition, &c, incumbent, offer.offered)
            });
            if !handoff_target_may_confirm(member_dir.is_some(), durable_target) {
                tracing::warn!(
                    partition,
                    "hand-off: the receiver is not this offer's durable log; not confirming \
                     the reservation, so the incumbent keeps the vote (#4303)"
                );
                return;
            }
            // The vote never moves to a log stamped below its own epoch.
            if let Some(core) = self.raft.get(partition)
                && !self.stamp_transferred_epoch(partition, &core)
            {
                return;
            }
            let offer = (incumbent, offer.offered);
            if !self.complete_handoff_preparation(partition, offer) {
                return;
            }
        }
        // Confirm the durable reservation to the incumbent (#3479 review),
        // which transfers the vote only after this arrives.
        if let Some(incumbent) = incumbent_node
            && let Ok(link) = self.peers.link(incumbent as u32).await
        {
            link.send_handoff_reserved(
                partition,
                reserved_epoch,
                self.engine.topology().node_id as u64,
            )
            .await
            .ok();
        }
    }

    /// [`Self::rebuild_as_receiver_locked`] on a chosen log: `durable_dir =
    /// None` builds the usual volatile fresh receiver; `Some(dir)` discards
    /// `dir` durably and builds a fresh receiver on an empty durable log there
    /// (#4303: a hand-off target, which may become the sole voter).
    pub(crate) async fn rebuild_as_receiver_on(
        &self,
        p: u64,
        leader_node: u64,
        expected: Option<(u64, u64)>,
        _rebuild_guard: &tokio::sync::OwnedMutexGuard<()>,
        durable_dir: Option<PathBuf>,
        handoff: Option<crate::handoff_reservation::HandoffOffer>,
    ) -> bool {
        use crate::raft::RaftPartition;
        // #3704 review: the fast path is only for a COMPLETED adoption; while
        // one is still pending its record may be missing, so fall through and
        // persist it before acknowledging.
        if let Some((epoch, _)) = expected
            && self.receiver_adopted_for(p) == Some((epoch, leader_node))
            && !self.promotion_adoption_pending(p)
            && self.adopted_receiver_live(p)
        {
            return true;
        }
        let adoption_token = self.promotion_adoption_token(p);
        if let Some((epoch, generation)) = expected
            && (adoption_token != generation || !self.promotion_epoch_is(p, epoch, leader_node))
        {
            return false;
        }
        // #3704: a returning voter stepping down to a promoted observer's
        // lineage records the adoption durably, and discards its old voting
        // log, BEFORE it acknowledges; a restart then boots it as a receiver
        // and never re-forms the old quorum. A failure leaves the adoption
        // pending, so the member stays fenced and a re-announcement retries.
        // #4312: the old core is stopped FIRST, so while the record is
        // unwritten it can neither campaign, replicate, acknowledge nor
        // commit beside the promoted lineage, not even work it had already
        // queued. Only its replacement resumes the partition.
        if expected.is_some()
            && let Some(old) = self.raft.get(p)
        {
            if let Err(e) = old.suspend().await {
                tracing::error!(
                    partition = p,
                    "not adopting the promoted lineage yet: {e}; a re-announcement retries (#4312)"
                );
                return false;
            }
            nano_server_storage::handover::crash_point("adoption-core-stopped");
        }
        // #4684: read this node's own copy first. The record makes boot discard
        // the directory, so a newer copy must be marked before it is written.
        if expected.is_some() && self.raft.get(p).is_none() && !self.lineage_readable(p).await {
            return false;
        }
        // The epoch at which `leader_node` leads the lineage to follow.
        let led_at = expected
            .map(|(epoch, _)| epoch)
            .or(handoff.map(|o| o.offered.saturating_sub(1)));
        let gave_up = match led_at {
            Some(epoch) => match self.learn_what_was_given_up(p, leader_node, epoch).await {
                Some(gave_up) => Some(gave_up),
                None => return false,
            },
            None => None,
        };
        if let Some((epoch, _)) = expected
            && !self.persist_adopted_lineage(p, epoch, leader_node)
        {
            return false;
        }
        // Test-only overlap probe: entering the critical section increments the
        // depth, leaving it decrements. The rebuild lock keeps this at most 1; a
        // concurrent rebuild that slipped past the lock would push it to 2.
        #[cfg(test)]
        let _depth_guard = RebuildDepthGuard::enter(&self.rebuild_depth_probe);
        #[cfg(test)]
        if self
            .fail_receiver_rebuild_for_test
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return false;
        }
        let me = self.engine.topology().node_id as u64;
        // #4303 (R9232): the ONE gate before a hand-off retires the installed
        // core or deletes its member directory. Under the rebuild lock, right
        // before the destructive step, re-read every authoritative source;
        // anything stale or unreadable refuses without changing anything.
        if let Some(offer) = handoff
            && let Err(refusal) = self
                .handoff_teardown_decision(
                    crate::handoff_teardown_guard::Step::Teardown,
                    p,
                    offer.offered,
                    offer.incumbent_node,
                    offer.seen_register,
                )
                .await
        {
            tracing::warn!(
                partition = p,
                ?refusal,
                "hand-off: this offer is no longer current; not retiring the receiver or \
                 deleting its member directory (#4303)"
            );
            return false;
        }
        // Fully retire the predecessor (#1473) and take its engine only while it
        // is alive and unfenced; a dead/fenced predecessor engine is
        // reconstructed from durable state (never reused — a dead actor's
        // mailbox is never drained, and a fenced journal refuses every apply).
        let Some(engine) = self
            .retire_and_resolve_engine(p, RebuildEngineMode::Receiver)
            .await
        else {
            tracing::error!(
                "node {me} cannot rebuild partition {p} as receiver: the predecessor did not \
                 retire or no healthy engine could be resolved; the supervisor retries (#1473)"
            );
            return false;
        };
        // #4684: a copy this lineage does not supersede is never lost to the
        // receiver.
        let followed = expected
            .map(|(epoch, _)| epoch)
            .or(handoff.map(|o| o.offered));
        if let (Some(led_at), Some(epoch)) = (led_at, followed)
            && !self.keep_newer_copy(p, (led_at, leader_node), epoch).await
        {
            return false;
        }
        let transport = self.raft_transport_for_start().await;
        // A fresh receiver: empty log, vote and committed state, so the new leader
        // never meets a divergent committed prefix (issue #1454).
        // #4303 review: a reserved hand-off target never gets a volatile
        // receiver, whichever path rebuilds it: the incumbent may still hold
        // its confirmation and move the vote to it.
        let durable_dir = durable_dir.or_else(|| self.handoff_target_rebuild_dir(p));
        let replacement_durable = durable_dir.is_some();
        let rebuilt = match durable_dir {
            None => RaftPartition::bootstrap_receiver_healing(me, p, engine, transport).await,
            Some(dir) => match discard_member_dir(&dir) {
                Ok(()) => {
                    RaftPartition::bootstrap_fresh_durable_receiver(me, p, engine, transport, dir)
                        .await
                }
                Err(e) => Err(anyhow::anyhow!(
                    "cannot discard the superseded member directory {}: {e}",
                    dir.display()
                )),
            },
        };
        match rebuilt {
            Ok(part) => {
                let part = Arc::new(part);
                if let Some(gave_up) = gave_up {
                    self.follow_loss(p, gave_up);
                }
                if replacement_durable {
                    self.note_durable_handoff_receiver(
                        p,
                        &part,
                        Some(leader_node),
                        handoff.map(|o| o.offered),
                    );
                }
                // #3704 review: pin, then publish (see the helper).
                self.publish_rebuilt_receiver(
                    p,
                    &part,
                    leader_node,
                    expected,
                    adoption_token,
                    replacement_durable,
                );
                #[cfg(test)]
                self.rebuild_depth_probe
                    .receiver_rebuilds
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                true
            }
            Err(e) => {
                tracing::error!("node {me} failed to rebuild partition {p} as receiver: {e}");
                false
            }
        }
    }
}

/// Durably removes a superseded Raft member directory (#4303), so a fresh
/// durable receiver can be built on it: the removal is fsynced on the parent
/// before the new log is created, so a crash never resumes a mix of both. A
/// copy marked to be kept is set aside first, whoever gets here (#5109).
pub(crate) fn discard_member_dir(dir: &Path) -> std::io::Result<()> {
    crate::self_promotion::discard_or_keep(dir)?;
    crate::self_promotion::discard(dir)
}

/// Whether the requester of an accepted hand-off must rebuild its receiver
/// before reserving (#4303). Pure. A missing core, or one leading a competing
/// group, is always rebuilt (ADR 0019); a non-leader core is rebuilt only to
/// move it onto a durable log, when this node has a member directory and the
/// core is not a durable receiver built for this hand-off: a volatile one,
/// or a durable core of the OLD lineage (#4303 review: e.g. a non-leading
/// predecessor whose retirement timed out), which a restart would otherwise
/// resume as the transferred lineage.
pub(crate) fn handoff_receiver_needs_rebuild(
    hosted: bool,
    leads: bool,
    has_member_dir: bool,
    durable_handoff_receiver: bool,
) -> bool {
    !hosted || leads || (has_member_dir && !durable_handoff_receiver)
}

/// Whether the requester may confirm its hand-off reservation, which is what
/// moves the vote to it (#4303). Pure. With a durable member directory the
/// core must be a durable receiver built for this hand-off (never a retained
/// core of the old lineage); an in-memory deployment has nothing more
/// durable to offer.
pub(crate) fn handoff_target_may_confirm(
    has_member_dir: bool,
    durable_handoff_receiver: bool,
) -> bool {
    !has_member_dir || durable_handoff_receiver
}

#[cfg(test)]
#[path = "handoff_durable_target_tests.rs"]
mod handoff_durable_target_tests;
