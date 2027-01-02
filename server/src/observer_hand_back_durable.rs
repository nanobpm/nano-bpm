//! Durable operator hand-back (#4673): moving a promoted partition's vote to a
//! returning voter that keeps its Raft log on disk.
//!
//! The observer drives the leadership hand-off protocol (#3479, #4303) as its
//! incumbent. The returning voter durably reserves the epoch, rebuilds its
//! member on an empty durable log and confirms; only then does the vote move.
//! At every crash point at most one side can lead on its own:
//!
//! - Before the final membership commits, the observer keeps its promotion
//!   marker and resumes its lineage. The voter keeps its reserved adoption
//!   record and resumes the directory as a receiver.
//! - After it commits, the observer's committed membership excludes it, so it
//!   records that it follows the voter and then retires its marker
//!   ([`ServerImpl::follow_moved_vote`]), so no crash leaves it without either;
//!   the voter retires its record and resumes as the sole voter.
//!
//! The voter stamps the empty log with the reserved epoch before it confirms, in
//! both replication modes. The stamp stays with the log for good, so a partition
//! with one configured voter is told from one that was handed back.
//!
//! No message is needed to finish: [`ServerImpl::settle_moved_vote`] completes
//! either side from the replicated membership alone.

use std::{sync::Arc, time::Duration};

use nano_falcon_protocol::cluster_join::FEATURE_DURABLE_HAND_BACK;
use openraft::{Instant as _, async_runtime::WatchReceiver as _};

use crate::observer_hand_back::HandBackReservation;
use crate::{
    CatchupStep, DeepthiHandle, HANDOFF_LAG_POLL, HANDOFF_LAG_THRESHOLD, ReplicationMode,
    ServerImpl,
    adopted_lineage_guard::RecordState,
    evaluate_catchup, handoff_catchup_max_from_env, handoff_catchup_stall_from_env,
    lineage_gate::{History, PeerLineage},
    promoted_lineage_server::voting_role_evidence,
    raft::RaftPartition,
    refuse_to_start, restart_safe_formed_epoch,
};

/// The voters of `part`'s latest logged membership, both halves of a joint one.
fn effective_voters(part: &RaftPartition) -> Vec<u64> {
    let metrics = part.raft.metrics();
    let m = metrics.borrow_watched();
    m.membership_config.membership().voter_ids().collect()
}

/// Whether boot resumes a member directory whose newest membership has
/// `durable` voters as the lineage a hand-back moved to node `me`. Pure. `me` is
/// then its sole voter. An ordinary group looks the same when `me` is its only
/// `configured` voter: there only the log's `stamped` epoch, which the receiver
/// of a hand-back writes before the vote moves, tells the two apart.
pub(crate) fn resumes_handed_back(
    me: u64,
    durable: &[u64],
    configured: &[u64],
    stamped: bool,
) -> bool {
    durable == [me] && (stamped || configured != [me])
}

/// Whether a promoted observer must campaign to finish a hand-back cut short
/// by its restart. Pure. The final membership is in its log (`votes` is false)
/// but not proven committed, and nobody leads. The new voter may lack that
/// entry; it then cannot win against this longer log, and openraft never
/// campaigns on its own for a node outside the membership. An explicit election
/// works for as long as the committed membership still has this node voting.
///
/// Once this node won that election it `leads`, although Raft names no leader
/// that its latest membership excludes. Another election would depose it while
/// its entries are on their way to the new voter. Nor does it campaign again
/// while its last candidacy is still [`campaigning`].
pub(crate) fn must_finish_commit(
    promoted: bool,
    votes: bool,
    committed_votes: Option<bool>,
    leads: bool,
    campaigning: bool,
    has_leader: bool,
) -> bool {
    promoted && !votes && committed_votes != Some(false) && !leads && !campaigning && !has_leader
}

/// Whether node `me`, whose Raft vote has been `vote` for `age`, is a candidate
/// that may still win. Pure. A new election replaces the candidate, and openraft
/// then drops the answers to the old one, so campaigning faster than the voters
/// answer never elects anybody. `timeout` is the longest election timeout; no
/// vote request outlives it. A vote for itself reloaded at boot counts as well,
/// which delays the first election by at most `timeout`.
pub(crate) fn campaigning(
    me: u64,
    vote: &crate::oraft::Vote,
    age: Duration,
    timeout: Duration,
) -> bool {
    vote.leader_id().node_id == me && !vote.is_committed() && age < timeout
}

/// What a restarted node does with the durable copy it received from an
/// observer whose hand-back has not moved the vote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ObserverCopy {
    /// Resume it as the receiver, whatever the self-promotion gate says.
    Resume,
    /// Keep it held: a peer that does not lead has more of the lineage.
    Hold,
    /// Not such a copy, or a peer leads its lineage or a later one: the gate
    /// decides.
    Gate,
}

/// Decides [`ObserverCopy`] for the copy `local` (#4684). Pure.
///
/// The observer that sent the copy is no replica, so the gate never asks it and
/// would wait for voters that may be down for good. The receiver cannot lead
/// alone: only the observer's vote makes it a voter. A lineage before
/// `incumbent_epoch`, the one the observer leads, is ignored. A longer copy of
/// that same lineage still wins (#4773): the observer may be lost, and this copy
/// may be partial. The operator then hands back to that peer.
///
/// `peers` are all the answers, not the gate's verdict: the gate stops at a peer
/// that is starting or leads, and then never names a longer copy. `peers_first`
/// of them win a tie, as in [`crate::lineage_gate::decide`].
pub(crate) fn decide_observer_copy(
    from_observer: bool,
    vote_moved: bool,
    incumbent_epoch: u64,
    local: History,
    peers: &[PeerLineage],
    peers_first: usize,
) -> ObserverCopy {
    if !from_observer || vote_moved {
        return ObserverCopy::Gate;
    }
    let mut longer = false;
    // The one the gate would follow.
    let mut leader: Option<History> = None;
    for (i, peer) in peers.iter().enumerate() {
        match *peer {
            PeerLineage::Leads(theirs) => {
                leader = leader.or(Some(theirs));
            }
            PeerLineage::Holds(theirs) | PeerLineage::HoldsPart(theirs) => {
                longer |= theirs.epoch >= incumbent_epoch
                    && theirs.entries > 0
                    && (theirs > local || (theirs == local && i < peers_first));
            }
            PeerLineage::Unknown | PeerLineage::Pending | PeerLineage::Empty => {}
        }
    }
    match leader {
        Some(theirs) if theirs.epoch >= incumbent_epoch => ObserverCopy::Gate,
        _ if longer => ObserverCopy::Hold,
        _ => ObserverCopy::Resume,
    }
}

impl ServerImpl {
    /// Whether a hand-off `incumbent` offers this node lands on its disk
    /// (#4303): always in `leader-durable` mode, where the receiver becomes the
    /// sole voter. In `quorum` mode only a promoted observer's hand-back does
    /// (#4673); a quorum voter's log is never discarded for a voter's offer.
    pub(crate) fn handoff_lands_on_disk(&self, incumbent: Option<u64>) -> bool {
        self.replication_mode == ReplicationMode::LeaderDurable
            || incumbent.is_some_and(|n| self.is_observer_node(n))
    }

    /// The incumbent of the hand-off of `p` this node takes part in as the
    /// receiver, from memory or from the durable record.
    pub(crate) fn handoff_source(&self, p: u64) -> Option<u64> {
        let reserved = self
            .handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .and_then(|r| r.incumbent_node);
        reserved
            .or_else(|| self.durable_handoff_receiver_binding(p).0)
            .or_else(|| {
                let root = self.observer_promotion_root()?;
                let record = crate::adopted_lineage::read_record(&root).ok()??;
                record
                    .of(p)
                    .filter(|e| e.handoff_reserved)
                    .map(|e| e.leader)
            })
    }

    /// Whether this node is the receiver of an observer's hand-back of `p`.
    pub(crate) fn takes_vote_from_observer(&self, p: u64) -> bool {
        self.handoff_source(p)
            .is_some_and(|n| self.is_observer_node(n))
    }

    /// Moves the register of `p` to the finished hand-off's `(epoch, leader)`,
    /// never backwards. The receiver of a promoted observer's vote also starts
    /// the new lineage's fence and compaction (#4673).
    pub(crate) fn take_handed_off_register(&self, p: u64, epoch: u64, leader: u64) {
        let me = u64::from(self.engine.topology().node_id);
        // Read before the register's lock, which is a leaf.
        let source_observes = self.takes_vote_from_observer(p);
        self.note_handed_over_log(p, epoch);
        let from_observer = {
            let mut map = self
                .promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let before = map.get(&p).copied();
            if epoch < before.map_or(0, |(e, _)| e) {
                return;
            }
            map.insert(p, (epoch, leader));
            before != Some((epoch, leader))
                && (source_observes || before.is_some_and(|(_, l)| self.is_observer_node(l)))
        };
        if leader == me && from_observer {
            self.start_handed_back_lineage(p, epoch);
        }
    }

    /// Whether `part`'s committed membership is the joint one of a hand-back:
    /// a configured observer still votes beside this node, so the vote has not
    /// moved yet.
    pub(crate) async fn shares_vote_with_observer(&self, part: &RaftPartition) -> bool {
        let committed = part
            .raft
            .with_raft_state(|s| {
                let m = s.membership_state.committed().membership();
                m.voter_ids().collect::<Vec<u64>>()
            })
            .await
            .unwrap_or_else(|_| effective_voters(part));
        let me = u64::from(self.engine.topology().node_id);
        committed.contains(&me) && committed.iter().any(|n| self.is_observer_node(*n))
    }

    /// Follows a moved vote of `p` ([`Self::follow_moved_vote`]) and finishes a
    /// hand-back whose completion was lost or that a crash cut short (#4673).
    /// Periodic; does nothing outside a hand-back.
    pub(crate) async fn settle_moved_vote(&self, p: u64) {
        self.follow_moved_vote(p);
        let Some(part) = self.raft.get(p) else {
            return;
        };
        let me = u64::from(self.engine.topology().node_id);
        if self.engine.topology().is_local_observer() {
            let promoted = self.current_app_epoch(p) != 0 && !self.observer_lineage_staged(p);
            let votes = effective_voters(&part).contains(&me);
            if !promoted || votes {
                return;
            }
            let committed = voting_role_evidence(&part, me).await;
            // One read of the core: a candidate that wins in between must not
            // look like neither a candidate nor a leader.
            let timeout = Duration::from_millis(part.raft.config().election_timeout_max);
            let role = part.raft.with_raft_state(move |s| {
                let age = s
                    .vote_last_modified()
                    .map_or(Duration::MAX, |t| t.elapsed());
                let leads = s.server_state == openraft::ServerState::Leader;
                (leads, campaigning(me, s.vote_ref(), age, timeout))
            });
            let Ok((leads, campaigns)) = role.await else {
                return; // The core stopped: it cannot campaign.
            };
            let has_leader = part.current_leader().is_some();
            if must_finish_commit(promoted, votes, committed, leads, campaigns, has_leader) {
                tracing::warn!(
                    partition = p,
                    "observer hand-back: campaigning to finish the vote's move"
                );
                if let Err(e) = part.raft.trigger().elect(false).await {
                    tracing::warn!(partition = p, "observer hand-back: cannot campaign: {e}");
                }
            }
            return;
        }
        if !self.takes_vote_from_observer(p) {
            return;
        }
        if self.i_lead_raft(p) && self.shares_vote_with_observer(&part).await {
            // The observer stopped between the two membership entries, and this
            // node won the joint election: finish what it began.
            let change = part.change_voters_to(vec![me]);
            match crate::store_read::within(super::observer_hand_back::HAND_BACK_TIMEOUT, change)
                .await
            {
                Ok(Ok(())) => self.follow_moved_vote(p),
                Ok(Err(e)) => {
                    tracing::warn!(partition = p, "observer hand-back: not finished yet: {e}");
                    return;
                }
                Err(_) => return,
            }
        }
        if self.adoption_record_state(p) == RecordState::HandoffReserved
            && voting_role_evidence(&part, me).await == Some(true)
            && !self.shares_vote_with_observer(&part).await
            && self.release_adoption_after_handoff(p).await
        {
            self.end_handoff_attempt(p);
        }
    }

    /// Boot (#4673): hosts `p` from the member directory of a vote an operator
    /// hand-back moved here, as its sole voter at the epoch it reserved.
    /// `false`: there is none, so the caller hosts `p` as usual. In
    /// `leader-durable` mode the self-promotion gate (#4684) resumes it.
    ///
    /// The usual `quorum` path would take the compacted log for one a leader
    /// must refill, or form the configured group over it.
    pub(crate) async fn host_handed_back_partition(
        &self,
        p: u64,
        engine: &DeepthiHandle,
        transport: &Arc<dyn crate::raft_net::RaftTransport>,
    ) -> bool {
        let topology = self.engine.topology();
        let me = u64::from(topology.node_id);
        if topology.is_local_observer() || self.lineage_gated() {
            return false;
        }
        let Some(dir) = self.raft_member_dir(p) else {
            return false;
        };
        let refuse = |e: &dyn std::fmt::Display| -> ! {
            refuse_to_start(&format!(
                "partition {p}: cannot resume the lineage an observer handed back: {e}"
            ))
        };
        // Before the log is read: a hand-off that arrives during boot may have
        // installed a member already, and an append in progress looks like a
        // broken log.
        let _rebuild_guard = self.partition_rebuild_lock(p).lock_owned().await;
        if self.raft.get(p).is_some() {
            return true;
        }
        // The reservation persisted the epoch before the vote moved. Without
        // one no hand-back touched this directory: the usual path hosts it,
        // and heals an unreadable log.
        let epoch = match restart_safe_formed_epoch(None, self.formed_epoch_marker(p).as_deref()) {
            Ok(Some(e)) => e,
            Ok(None) => return false,
            Err(e) => refuse(&e),
        };
        let configured: Vec<u64> = topology.replicas_of(p).into_iter().map(u64::from).collect();
        let stamped = match crate::self_promotion::stamped_epoch(&dir) {
            Ok(stamp) => stamp.is_some(),
            Err(e) => refuse(&e),
        };
        match crate::raft::durable_voters(&dir) {
            Ok(v) if resumes_handed_back(me, &v, &configured, stamped) => {}
            Ok(_) => return false,
            Err(e) => refuse(&e),
        }
        if self.boot_leaves_unhosted(p, None) {
            return true;
        }
        let part = match self
            .resume_handoff_target(p, engine.clone(), transport.clone(), dir)
            .await
        {
            Ok(part) => part,
            Err(e) => refuse(&e),
        };
        // Before the member is reachable, so it never answers as a follower of
        // the observer.
        self.promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, (epoch, me));
        if let Err(e) = self.publish_booted_core(p, part).await {
            refuse(&e);
        }
        self.start_handed_back_lineage(p, epoch);
        tracing::warn!(
            "observer hand-back: node {me} resumed partition {p} (epoch {epoch}) as sole voter"
        );
        true
    }

    /// Whether node `n` can take a promoted observer's vote onto its disk.
    pub(crate) async fn supports_durable_hand_back(&self, n: u64) -> bool {
        let Ok(n) = u32::try_from(n) else {
            return false;
        };
        match self.peers.link(n).await {
            Ok(link) => link.supports(FEATURE_DURABLE_HAND_BACK),
            Err(_) => false,
        }
    }

    /// Reserves the hand-off lease of `p` for the operator: the one hand-off a
    /// published manual promotion does not refuse (#4104).
    pub(crate) fn lease_operator_hand_back(&self, p: u64) -> bool {
        self.lease_handoff_unless(p, || false)
    }

    /// Moves the vote of `p` from this promoted observer to disk-backed
    /// returning voter `target` through the hand-off protocol. `Err`: the vote
    /// did not provably move; a retry resumes.
    pub(crate) async fn hand_back_durably(
        &self,
        p: u64,
        part: &RaftPartition,
        target: u64,
        change_timeout: Duration,
    ) -> Result<(), String> {
        if !self.lease_operator_hand_back(p) {
            return Err("a hand-off of this partition is already in flight".to_string());
        }
        let result = self
            .drive_durable_hand_back(p, part, target, change_timeout)
            .await;
        self.release_handoff_lease(p);
        match result {
            Ok(epoch) => {
                // The marker goes before the register moves, so this order
                // matters: a restart must never resume the old lineage once
                // this node says it follows the new one.
                self.reply_handoff_complete(target, p, epoch).await;
                Ok(())
            }
            Err(reason) => {
                let me = u64::from(self.engine.topology().node_id);
                let voters = effective_voters(part);
                let joint = part.in_joint_config() || !voters.contains(&me);
                self.reply_handoff_failed(target, p, joint, reason.clone())
                    .await;
                Err(reason)
            }
        }
    }

    /// The steps of [`Self::hand_back_durably`] under the lease. Returns the
    /// epoch `target` leads at.
    pub(crate) async fn drive_durable_hand_back(
        &self,
        p: u64,
        part: &RaftPartition,
        target: u64,
        change_timeout: Duration,
    ) -> Result<u64, String> {
        let me = u64::from(self.engine.topology().node_id);
        let epoch = self.current_app_epoch(p);
        let next = crate::fence::hand_back_epoch(epoch).ok_or("no epoch follows this one")?;
        // A voter of the joint membership confirmed before that was proposed,
        // and keeps its durable reservation until the observer stops voting.
        let new_epoch = if effective_voters(part).contains(&target) {
            next
        } else {
            self.handoff_reserved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&p);
            if !self.ensure_promotion_seed_snapshot(part, p).await {
                return Err("the seed snapshot is not published yet".to_string());
            }
            self.reply_handoff_ack(target, p, epoch, true).await;
            // Before the catch-up: the voter restarts on an empty log, so
            // progress it reported earlier proves nothing.
            let reserved = self.await_handoff_reservation(p, target, epoch).await?;
            // Before the vote can move: an attempt that fails from here on may
            // still hand the lineage over at this epoch.
            self.note_hand_back_reservation(
                p,
                HandBackReservation {
                    promoted: epoch,
                    voter: target,
                    reserved,
                },
            );
            self.await_handoff_catchup(part, p, target).await?;
            reserved
        };
        let change = part.change_voters_to(vec![target]);
        let changed = crate::store_read::within(change_timeout, change)
            .await
            .unwrap_or_else(|_| Err(anyhow::anyhow!("timed out after {change_timeout:?}")));
        if let Err(e) = changed {
            // It may still have committed: only the committed membership says.
            if voting_role_evidence(part, me).await != Some(false) {
                return Err(e.to_string());
            }
            tracing::warn!(
                "observer hand-back: partition {p}'s membership change reported {e} but node \
                 {me} no longer votes; treating the vote as moved"
            );
        }
        Ok(new_epoch)
    }

    /// Waits until learner `requester_node` has caught up with this leader.
    /// `Err(reason)`: it stalled, ran out of time or leadership was lost.
    pub(crate) async fn await_handoff_catchup(
        &self,
        part: &RaftPartition,
        partition: u64,
        requester_node: u64,
    ) -> Result<(), String> {
        // Poll the learner toward zero lag with an ADAPTIVE, snapshot-transfer-aware
        // deadline: succeed the instant it reaches HANDOFF_LAG_THRESHOLD; keep going
        // while it is still installing/streaming (matched OR snapshot bytes making
        // progress); abort on a genuine stall or the absolute hard cap (see
        // [`evaluate_catchup`]). The soft ceiling is the normal budget; while a
        // snapshot install is actively transferring at the soft ceiling we EXTEND
        // (up to the hard cap) rather than guillotine a large-but-progressing
        // install — and extend the completion write-pause in lockstep so the log
        // head stays frozen for the whole extended install (else the snapshot point
        // moves and the learner re-snapshots forever). The write-gate keeps new
        // creates off this partition throughout.
        let soft_deadline = std::time::Instant::now() + self.handoff_catchup_ceiling();
        let hard_deadline = std::time::Instant::now()
            + handoff_catchup_max_from_env(self.handoff_catchup_ceiling());
        let stall_grace = handoff_catchup_stall_from_env();
        let mut best_matched: Option<u64> = None;
        let mut best_bytes: u64 = 0;
        let mut last_advance = std::time::Instant::now();
        let mut pause_extended = false;
        loop {
            if !self.i_lead_raft(partition) {
                return Err("lost leadership during catch-up".to_string());
            }
            let lag = part.replication_lag(requester_node);
            let matched = part.learner_matched(requester_node);
            let snapshot_bytes = part.snapshot_bytes_sent(requester_node);
            let now = std::time::Instant::now();
            // Once we cross the soft ceiling while an install is still streaming,
            // the catch-up may run up to the hard cap — so extend the completion
            // write-pause to cover it (idempotent), keeping the log head frozen for
            // the whole extended install so the snapshot point can't move.
            if !pause_extended && now >= soft_deadline && snapshot_bytes.is_some() {
                self.extend_handoff_pause(partition, hard_deadline);
                pause_extended = true;
            }
            match evaluate_catchup(
                lag,
                matched,
                snapshot_bytes,
                &mut best_matched,
                &mut best_bytes,
                &mut last_advance,
                now,
                soft_deadline,
                hard_deadline,
                HANDOFF_LAG_THRESHOLD,
                stall_grace,
            ) {
                CatchupStep::Done => return Ok(()),
                CatchupStep::Abort(reason) => return Err(reason.to_string()),
                CatchupStep::Continue => {}
            }
            tokio::time::sleep(HANDOFF_LAG_POLL).await;
        }
    }

    /// Waits until `requester_node` confirms that it durably reserved the
    /// hand-off epoch, and returns it.
    pub(crate) async fn await_handoff_reservation(
        &self,
        partition: u64,
        requester_node: u64,
        incumbent_epoch: u64,
    ) -> Result<u64, String> {
        // #3479 review: require positive confirmation that the requester
        // durably reserved `(incumbent + 1)` before changing membership. A
        // caught-up receiver whose reservation failed never confirms, so the
        // vote is never transferred to a node a restart could let reuse the
        // hand-off lineage.
        // The requester may reserve ABOVE `incumbent + 1` when it already
        // formed that lineage itself (a fresh promotion before a restart): the
        // hand-off then names the requester's higher epoch, never a reused one.
        let min_epoch = incumbent_epoch.saturating_add(1);
        let confirm_deadline = std::time::Instant::now() + self.handoff_catchup_ceiling();
        loop {
            if let Some(e) =
                self.handoff_reservation_confirmed(partition, requester_node, min_epoch)
            {
                return Ok(e);
            }
            if !self.i_lead_raft(partition) {
                return Err("lost leadership awaiting reservation".to_string());
            }
            if std::time::Instant::now() >= confirm_deadline {
                return Err("requester did not confirm its hand-off epoch reservation".to_string());
            }
            tokio::time::sleep(HANDOFF_LAG_POLL).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_moved_vote_is_resumed() {
        for stamped in [false, true] {
            assert!(resumes_handed_back(0, &[0], &[0, 1, 2], stamped));
            // The configured group, a joint membership, another voter, no log.
            for durable in [&[0, 1, 2][..], &[0, 3], &[3], &[]] {
                assert!(!resumes_handed_back(0, durable, &[0, 1, 2], stamped));
            }
            // The stamp is written before the vote moves, so it proves nothing
            // while the observer still votes.
            for durable in [&[0, 3][..], &[3], &[]] {
                assert!(!resumes_handed_back(0, durable, &[0], stamped));
            }
        }
        // With one configured voter only the stamp tells. Red before the fix:
        // the handed-back lineage was taken for the configured group.
        assert!(!resumes_handed_back(0, &[0], &[0], false));
        assert!(resumes_handed_back(0, &[0], &[0], true));
    }

    /// Every set of three answers, in every order. Red before the fix: the gate
    /// held the copy for as long as the other voters were down, though the
    /// observer it came from was up; and a peer that was starting or led the
    /// superseded lineage hid a longer copy, so this one was resumed.
    #[test]
    fn an_observers_copy_yields_only_to_a_longer_one_whatever_else_is_answered() {
        const INCUMBENT: u64 = 7;
        let at = |epoch, entries| History {
            epoch,
            term: 1,
            entries,
        };
        let local = at(INCUMBENT, 9);
        // Nothing to yield to: silent, starting, empty, or a voter of the
        // lineage the promotion superseded, or a shorter copy.
        let harmless = [
            PeerLineage::Unknown,
            PeerLineage::Pending,
            PeerLineage::Empty,
            PeerLineage::Leads(at(6, 90)),
            PeerLineage::Holds(at(6, 90)),
            PeerLineage::HoldsPart(at(INCUMBENT, 8)),
        ];
        let longer = [
            PeerLineage::Holds(at(INCUMBENT, 10)),
            PeerLineage::HoldsPart(at(INCUMBENT, 10)),
            PeerLineage::Holds(at(8, 1)),
        ];
        let leads = [
            PeerLineage::Leads(at(INCUMBENT, 1)),
            PeerLineage::Leads(at(8, 1)),
        ];
        let decide = |peers: &[PeerLineage]| {
            // Another voter's hand-off, and a vote that moved, take the gate.
            for (from_observer, moved) in [(false, false), (true, true), (false, true)] {
                let other = decide_observer_copy(from_observer, moved, INCUMBENT, local, peers, 0);
                assert_eq!(other, ObserverCopy::Gate, "{peers:?}");
            }
            decide_observer_copy(true, false, INCUMBENT, local, peers, 0)
        };
        assert_eq!(decide(&[]), ObserverCopy::Resume);
        for a in harmless {
            for b in harmless {
                assert_eq!(decide(&[a, b]), ObserverCopy::Resume, "{a:?} {b:?}");
                for (peers, expected) in longer
                    .map(|l| (l, ObserverCopy::Hold))
                    .into_iter()
                    // A leader goes first only: the gate follows the first one.
                    .chain(leads.map(|l| (l, ObserverCopy::Gate)))
                {
                    let first = [peers, a, b];
                    assert_eq!(decide(&first), expected, "{first:?}");
                    if matches!(peers, PeerLineage::Leads(_)) {
                        continue;
                    }
                    for order in [[a, peers, b], [a, b, peers]] {
                        assert_eq!(decide(&order), expected, "{order:?}");
                    }
                }
            }
        }
        // A tie goes to the first in line, as in the gate.
        let tie = [PeerLineage::Unknown, PeerLineage::Holds(local)];
        for (first, expected) in [(1, ObserverCopy::Resume), (2, ObserverCopy::Hold)] {
            let decided = decide_observer_copy(true, false, INCUMBENT, local, &tie, first);
            assert_eq!(decided, expected);
        }
    }

    #[test]
    fn an_observer_campaigns_only_to_finish_an_uncommitted_hand_back() {
        let finish = must_finish_commit;
        for committed in [None, Some(true)] {
            assert!(finish(true, false, committed, false, false, false));
            assert!(!finish(true, false, committed, false, false, true));
            // Red before the fix: it campaigned again and deposed itself.
            assert!(!finish(true, false, committed, true, false, false));
            // Red before the fix: it replaced a candidacy that could still win.
            assert!(!finish(true, false, committed, false, true, false));
            assert!(!finish(true, true, committed, false, false, false));
            assert!(!finish(false, false, committed, false, false, false));
        }
        assert!(!finish(true, false, Some(false), false, false, false));
    }

    #[test]
    fn a_candidacy_lasts_until_its_election_deadline() {
        let timeout = Duration::from_secs(8);
        let just_before = timeout - Duration::from_millis(1);
        let own = crate::oraft::Vote::new(5, 3);
        assert!(campaigning(3, &own, Duration::ZERO, timeout));
        assert!(campaigning(3, &own, just_before, timeout));
        assert!(!campaigning(3, &own, timeout, timeout));
        // A vote for another candidate, or one that was won.
        assert!(!campaigning(0, &own, Duration::ZERO, timeout));
        let won = crate::oraft::Vote::new_committed(5, 3);
        assert!(!campaigning(3, &won, Duration::ZERO, timeout));
    }
}
