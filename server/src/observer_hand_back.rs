//! Operator hand-back of a manually promoted observer (#4104, follow-up of
//! #3590 / ADR 0072).
//!
//! A manual observer promotion makes the observer the sole voter of every
//! partition. Every AUTOMATIC leadership path (observer reconciliation, the
//! `leader-durable` recovery tick's reclaim and hand-off request, hand-off
//! acceptance) refuses to move such a partition
//! ([`ServerImpl::partition_led_by_live_promoted_observer`]). This module is
//! the one path allowed to bypass that guard: an explicit operator command,
//! run on the promoted observer, that transfers each promoted partition's vote
//! to a caught-up returning voter (the observer stays a learner).
//!
//! The promotion identity moves with the vote. It is derived, on every node,
//! from the replicated membership ([`moved_vote_register`]) rather than sent:
//! a message could be lost, and nodes other than the two involved read the
//! register too (another observer's promotion, a replica's self-promotion).
//!
//! A disk-backed returning voter takes the vote through the durable hand-off
//! protocol ([`crate::observer_hand_back_durable`], #4673), and a disk-backed
//! observer retires its promotion marker once the vote has moved
//! ([`ServerImpl::follow_moved_vote`]). The preflight refuses, before anything
//! changes, to move a vote from disk to memory, and a returning voter that
//! does not say where its log is or cannot take it durably.

use std::sync::Arc;

use openraft::async_runtime::WatchReceiver as _;

use crate::{ServerImpl, voters_without_observers};

/// One partition's outcome of an operator hand-back (#4104).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ObserverHandBack {
    pub(crate) partition: u64,
    /// The voter set the partition was handed to.
    pub(crate) voters: Vec<u64>,
}

/// Why an operator hand-back (#4104) did not (fully) happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ObserverHandBackError {
    /// This node leads no partition through a published manual promotion
    /// (HTTP 409); nothing changed.
    NotPromoted,
    /// A promotion or hand-back is in flight on this node (HTTP 409).
    InProgress,
    /// Promoted partition `partition` has no caught-up, non-observer learner
    /// to take its vote (HTTP 409); nothing changed. Wait for the returning
    /// voter to catch up and retry.
    NoCaughtUpVoter { partition: u64 },
    /// This node keeps its Raft log on disk and selected returning voter
    /// `node` keeps it in memory (HTTP 409); nothing changed.
    VolatileVoter { node: u64 },
    /// Selected returning voter `node` keeps its Raft log on disk but runs a
    /// version that would discard it at its next restart (HTTP 409); nothing
    /// changed.
    OlderVersion { node: u64 },
    /// Selected returning voter `node` did not report whether its Raft log is
    /// on disk (HTTP 409); nothing changed.
    StorageUnknown { node: u64 },
    /// The membership change of `partition` failed (HTTP 500); the partitions
    /// in `handed_back` were already handed back. Retrying hands back the rest.
    Failed {
        partition: u64,
        handed_back: Vec<u64>,
        reason: String,
    },
}

impl std::fmt::Display for ObserverHandBackError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPromoted => write!(
                f,
                "hand-back refused: this node leads no partition through a manual observer \
                 promotion (or has already handed all of them back); run it on the promoted \
                 observer"
            ),
            Self::InProgress => write!(
                f,
                "hand-back refused: an observer promotion or hand-back is already in progress \
                 on this node"
            ),
            Self::NoCaughtUpVoter { partition } => write!(
                f,
                "hand-back refused: partition {partition} has no caught-up returning voter \
                 (a non-observer learner that has acknowledged the whole log); nothing changed, \
                 retry once the returning voters have caught up"
            ),
            Self::VolatileVoter { node } => write!(
                f,
                "hand-back refused: this observer keeps its Raft log on disk but returning voter \
                 {node} keeps it in memory, so its next restart would lose the partition. \
                 Nothing changed; give node {node} a data directory (NANOBPMN_DATA_DIR) and retry"
            ),
            Self::OlderVersion { node } => write!(
                f,
                "hand-back refused: returning voter {node} runs an older version that would \
                 discard its Raft log at its next restart. Nothing changed; upgrade it and retry"
            ),
            Self::StorageUnknown { node } => write!(
                f,
                "hand-back refused: cannot determine whether returning voter {node} keeps its \
                 Raft log on disk (it is unreachable, still recovering, or runs an older \
                 version). Nothing changed; retry once every node is up and on this version"
            ),
            Self::Failed {
                partition,
                handed_back,
                reason,
            } => write!(
                f,
                "hand-back of partition {partition} failed: {reason}; partitions \
                 {handed_back:?} were handed back, retry to hand back the rest"
            ),
        }
    }
}

/// The pure decision of a hand-back (#4104): `led[p]` is whether this node
/// leads `p` through a published manual promotion, `has_target[p]` whether `p`
/// has a caught-up returning voter. All-or-nothing: refused when nothing is
/// led, or when ANY led partition lacks a target. Otherwise the led
/// partitions, in order. Total.
pub(crate) fn plan_hand_back(
    led: &[bool],
    has_target: &[bool],
) -> Result<Vec<u64>, ObserverHandBackError> {
    let mut out = Vec::new();
    let mut missing = None;
    let mut i = 0;
    while i < led.len() {
        if led.get(i).copied().unwrap_or(false) {
            if missing.is_none() && !has_target.get(i).copied().unwrap_or(false) {
                missing = Some(i as u64);
            }
            out.push(i as u64);
        }
        i += 1;
    }
    if out.is_empty() {
        return Err(ObserverHandBackError::NotPromoted);
    }
    match missing {
        Some(partition) => Err(ObserverHandBackError::NoCaughtUpVoter { partition }),
        None => Ok(out),
    }
}

/// Whether returning voter `node` takes the vote through the durable hand-off
/// (`Ok(true)`) or directly, given whether this observer's Raft log is on disk
/// (`from_disk`), the voter's answer to "is your Raft log on disk?" (`None`:
/// it did not say, so refuse) and whether it `supports` the durable hand-back.
/// Pure.
pub(crate) fn admit_returning_voter(
    node: u64,
    from_disk: bool,
    to_disk: Option<bool>,
    supports: bool,
) -> Result<bool, ObserverHandBackError> {
    match to_disk {
        None => Err(ObserverHandBackError::StorageUnknown { node }),
        Some(true) if supports => Ok(true),
        Some(true) => Err(ObserverHandBackError::OlderVersion { node }),
        Some(false) if from_disk => Err(ObserverHandBackError::VolatileVoter { node }),
        Some(false) => Ok(false),
    }
}

/// The register `(epoch, leader)` a partition's promotion identity moves to
/// once an operator hand-back moved its vote, or `None` when it did not move.
/// `register` names a promoted observer (`leader_is_observer`) and
/// `sole_voter` is the [`vote_holder`] of the local member of THAT lineage
/// (`sole_is_observer`: a configured observer).
///
/// The identity goes to the new voter at [`crate::fence::hand_back_epoch`],
/// the superseding epoch, as an automatic hand-off does. Every node derives
/// the same value, since only the operator hand-back moves a promoted
/// observer's vote. It always names the INHERITED log: a fresh self-promoted
/// log skips it ([`crate::fence::next_self_promotion_epoch`]). Total.
pub(crate) fn moved_vote_register(
    register: (u64, u64),
    leader_is_observer: bool,
    sole_voter: Option<u64>,
    sole_is_observer: bool,
) -> Option<(u64, u64)> {
    let (epoch, leader) = register;
    let voter = sole_voter?;
    if !leader_is_observer || sole_is_observer || voter == leader {
        return None;
    }
    Some((crate::fence::hand_back_epoch(epoch)?, voter))
}

/// The epoch `reserved` that returning voter `voter` durably reserved to take
/// over the lineage this observer promoted at epoch `promoted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HandBackReservation {
    pub(crate) promoted: u64,
    pub(crate) voter: u64,
    pub(crate) reserved: u64,
}

/// Whether the hand-back of the lineage this observer promoted at epoch
/// `promoted` is complete, given its register `(epoch, leader)`.
///
/// `moved` is the promotion epoch this observer gave up because the committed
/// membership showed the vote at a voter. That proves the hand-back whatever
/// epoch and voter the lineage has reached since. Without it (an announcement
/// overtook that membership) the register must name the inherited log.
///
/// A higher epoch alone proves nothing: a fresh self-promoted log skips only
/// [`crate::fence::hand_back_epoch`], so it can get the epoch a voter's second
/// reservation gets too. An inherited log has the hand-back epoch, or exactly
/// the epoch the voter confirmed to this observer (`reservation`): a fresh log
/// of that voter always starts past every epoch it reserved. Total.
pub(crate) fn hand_back_completed(
    promoted: u64,
    register: (u64, u64),
    leader_is_observer: bool,
    moved: Option<u64>,
    reservation: Option<HandBackReservation>,
) -> bool {
    let (epoch, leader) = register;
    if leader_is_observer {
        return false;
    }
    moved == Some(promoted)
        || crate::fence::hand_back_epoch(promoted) == Some(epoch)
        || reservation
            .is_some_and(|r| r.promoted == promoted && r.voter == leader && r.reserved == epoch)
}

/// The sole voter node `me` may act on, from the only voter (if exactly one)
/// of its latest LOGGED membership (`effective_sole`) and of its COMMITTED
/// one (`committed_sole`).
///
/// The new voter itself may move on its own appended entry: it is the only
/// voter of that configuration, so its log holds the entry. Every other node
/// decides from the committed membership alone, in both directions. An
/// appended lone new voter only proves the joint configuration committed, not
/// that the new voter holds the final entry: the hand-back may never commit,
/// and a bystander that had moved early would name a leader that never
/// inherited the log.
/// Conversely, a later uncommitted membership (say, a learner addition) does
/// not undo a committed hand-back. A bystander that never learns of the commit
/// keeps its old register. Either way a FRESH log the new voter self-promotes
/// while the hand-back commits is announced past both registers
/// ([`crate::fence::next_self_promotion_epoch`]), so it wins and rebuilds the
/// bystander as a receiver. Total.
pub(crate) fn vote_holder(
    me: u64,
    effective_sole: Option<u64>,
    committed_sole: Option<u64>,
) -> Option<u64> {
    if effective_sole == Some(me) {
        Some(me)
    } else {
        committed_sole
    }
}

/// The only voter of `membership`, if it has exactly one.
fn sole_voter_of(membership: &openraft::Membership<u64, openraft::BasicNode>) -> Option<u64> {
    let mut voters = membership.voter_ids();
    let first = voters.next();
    first.filter(|_| voters.next().is_none())
}

/// One tick of a promoted lineage's step-down fence for a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FenceStep {
    /// This node leads at the fence's epoch: re-add and announce.
    Act,
    /// This node holds the epoch and votes but has not won the election yet
    /// (a hand-back's new voter is still a follower): keep it pending.
    Wait,
    /// This node no longer holds the epoch or no longer votes: stop.
    Drop,
}

/// Pure decision for [`FenceStep`]: pending is kept on the promotion epoch,
/// not on raft leadership, so a delayed election never ends the fence.
pub(crate) fn promoted_fence_step(holds_epoch: bool, leads: bool, votes: bool) -> FenceStep {
    if !holds_epoch {
        FenceStep::Drop
    } else if leads {
        FenceStep::Act
    } else if votes {
        FenceStep::Wait
    } else {
        FenceStep::Drop
    }
}

/// What a hand-back still has to do for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransferStep {
    /// Not promoted here, or handed back already.
    Nothing,
    /// This node still votes: change the voters.
    ChangeVoters,
    /// The final membership, without this node, is in the log but not proven
    /// committed (an earlier attempt timed out): only its commit is missing.
    AwaitCommit,
    /// The vote provably moved, but this node still holds the promotion (its
    /// marker could not be retired): only that is missing.
    RetireOnly,
}

/// Pure decision for [`TransferStep`]. `published`: the promotion register
/// names this node leader of a published lineage. `committed_votes`: whether
/// it votes in the COMMITTED membership (`None`: unknown, so still owed);
/// `effective_votes`: whether it votes in the latest logged one. Raft
/// leadership is deliberately no input: OpenRaft reports no leader as soon as
/// the final membership is appended, long before the vote has moved.
pub(crate) fn transfer_step(
    published: bool,
    committed_votes: Option<bool>,
    effective_votes: bool,
) -> TransferStep {
    if !published {
        TransferStep::Nothing
    } else if committed_votes == Some(false) {
        TransferStep::RetireOnly
    } else if effective_votes {
        TransferStep::ChangeVoters
    } else {
        TransferStep::AwaitCommit
    }
}

/// One planned transfer: the partition's member, the voters it goes to and
/// what is left to do.
type Transfer = (Arc<crate::raft::RaftPartition>, Vec<u64>, TransferStep);

/// Bound on one partition's membership change, so a returning voter that
/// went away again cannot wedge the command.
/// Longer in tests: they run many clusters at once on few cores, where a live
/// voter can take more than 10 s to answer.
pub(crate) const HAND_BACK_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(if cfg!(test) { 60 } else { 10 });

impl ServerImpl {
    /// The epoch this node claims for a FRESH log over `register`: the one
    /// rule of every self-promotion path, gated (#4684) or not. Over a manually
    /// promoted observer it skips the epoch an operator hand-back assigns: the
    /// hand-back may still commit through our old core, and that epoch then
    /// names the inherited log (#4104).
    pub(crate) fn self_promotion_claim(&self, (epoch, leader): (u64, u64)) -> u64 {
        let topology = self.engine.topology();
        let leader_is_observer = u32::try_from(leader).is_ok_and(|n| topology.is_observer(n));
        let me = u64::from(topology.node_id);
        crate::fence::next_self_promotion_epoch(epoch, leader, me, leader_is_observer)
    }

    /// [`Self::follow_moved_vote`] for every partition.
    pub(crate) fn follow_moved_votes(&self) {
        for p in 0..self.engine.topology().num_partitions {
            self.follow_moved_vote(p);
        }
    }

    /// Moves this node's promotion register of `p` with the vote an operator
    /// hand-back moved ([`moved_vote_register`]). Called before the register
    /// is read to pick an incumbent, a leader or an epoch, and periodically.
    /// The new voter also starts the step-down fence of its lineage, so a
    /// replica that missed the promotion or the hand-back rejoins it.
    /// Idempotent; a failed durable write leaves the register for a retry.
    pub(crate) fn follow_moved_vote(&self, p: u64) {
        let topology = self.engine.topology();
        let me = u64::from(topology.node_id);
        let is_observer = |n: u64| u32::try_from(n).is_ok_and(|n| topology.is_observer(n));
        // This node's own promotion marker, if it is the one handing back. The
        // marker lock comes before the register's, and is taken before the
        // register is looked at: boot seeds the register under it, so the
        // register cannot name this node without the marker being held here.
        let own_marker = is_observer(me)
            .then(|| self.observer_promotion_root())
            .flatten()
            .map(|root| (crate::promoted_lineage::marker_lock(), root));
        let mut map = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(&register) = map.get(&p) else {
            return;
        };
        if !is_observer(register.1) || self.observer_lineage_staged(p) {
            return;
        }
        // Until its rebuild is installed, an adoption's register labels a
        // lineage the local member does not belong to. Checked before the
        // member is read: an install registers it, then clears the mark.
        let pending = self
            .promotion_adoption_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&p);
        if pending {
            return;
        }
        let Some(part) = self.raft.get(p) else {
            return;
        };
        // The metrics only publish the EFFECTIVE membership, which may be a
        // later uncommitted one: the committed one is the applied one.
        let effective_sole = sole_voter_of(
            part.raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership(),
        );
        let committed_sole = sole_voter_of(part.applied_membership().membership());
        let sole_voter = vote_holder(me, effective_sole, committed_sole);
        let Some((epoch, voter)) = moved_vote_register(
            register,
            true,
            sole_voter,
            sole_voter.is_some_and(is_observer),
        ) else {
            return;
        };
        // Durable before the register moves, and repeated by a retry.
        let recorded = if voter == me {
            self.note_assigned_promotion_epoch(p, epoch).is_ok()
        } else if register.1 == me {
            // Also when a failed attempt already retired the marker: that one
            // recorded whom this node follows, and only the barrier is owed.
            own_marker
                .as_ref()
                .is_none_or(|(guard, root)| self.retire_own_promotion(guard, root, p, epoch, voter))
        } else {
            // A disk-backed follower must restart following the new voter.
            self.persist_adopted_lineage(p, epoch, voter)
        };
        if !recorded {
            return;
        }
        if register.1 == me {
            // After the marker, whose lineage boot checks against this epoch.
            if self.note_assigned_promotion_epoch(p, epoch).is_err() {
                return;
            }
        }
        if voter != me {
            // Before the register moves, so the sender guard never lapses: an
            // observer that handed back held no pin, and a disk record alone
            // (none in memory) fences nothing this lifetime.
            self.pin_followed_lineage(p, (epoch, voter));
        }
        if register.1 == me {
            // With the register's lock held: whoever sees the register moved
            // also sees the proof ([`Self::handed_back`]).
            self.lineage
                .moved_votes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(p, register.0);
        }
        map.insert(p, (epoch, voter));
        drop(map);
        tracing::warn!(
            "observer hand-back: partition {p}'s promotion identity moved from node {} to node \
             {voter} (epoch {epoch})",
            register.1
        );
        if voter == me {
            self.start_handed_back_lineage(p, epoch);
        }
    }

    /// Whether `node` is a configured observer.
    pub(crate) fn is_observer_node(&self, node: u64) -> bool {
        u32::try_from(node).is_ok_and(|n| self.engine.topology().is_observer(n))
    }

    /// What the new voter of a handed-back `p` runs at `epoch`: the step-down
    /// fence of its lineage and the compaction past the hand-back.
    pub(crate) fn start_handed_back_lineage(&self, p: u64, epoch: u64) {
        self.spawn_promoted_observer_fence(vec![(p, epoch)]);
        self.spawn_compaction_past_hand_back(p, epoch);
    }

    /// Compacts the new voter's member of `p` past the committed hand-back.
    /// Its inherited snapshot and log prefix still name the observer sole
    /// voter: an observer that comes back empty refuses them
    /// ([`crate::adopted_lineage_guard::refuses_replayed_sole_vote`]), so it
    /// only resyncs from a snapshot taken after the hand-back. Retried until
    /// it succeeds or this node no longer holds `epoch`.
    fn spawn_compaction_past_hand_back(&self, p: u64, epoch: u64) {
        let server = self.clone();
        let me = u64::from(self.engine.topology().node_id);
        tokio::spawn(async move {
            while server.current_app_epoch(p) == epoch {
                #[cfg(test)]
                if server
                    .rebuild_depth_probe
                    .hold_hand_back_compaction
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    return;
                }
                // A stopped member has nothing to compact; its replacement may.
                if let Some(part) = server.raft.get(p)
                    && !part.is_shutdown()
                    && sole_voter_of(part.applied_membership().membership()) == Some(me)
                {
                    match part
                        .compact_to_applied(crate::LEADER_DURABLE_PROMOTE_SNAPSHOT_WAIT_MS)
                        .await
                    {
                        Ok(_) => return,
                        Err(e) => tracing::warn!(
                            "observer hand-back: partition {p} is not compacted past the \
                             hand-back yet ({e}); retrying"
                        ),
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        });
    }

    /// Announces this node's lineage of `p` to every member of its group that
    /// never acknowledged an entry from it, or whose latest RPC failed: a
    /// replica that missed the hand-back, or restarted before it recorded it,
    /// follows the old leader and refuses ours, so the log alone never reaches
    /// it. An earlier acknowledgement proves nothing then: openraft keeps the
    /// matched log id across RPC errors. One that already follows us is
    /// unaffected.
    pub(crate) async fn announce_to_unmatched_members(&self, p: u64, epoch: u64) {
        let topology = self.engine.topology().clone();
        let me = topology.node_id;
        let Some(part) = self.raft.get(p) else {
            return;
        };
        let unmatched: Vec<u32> = part
            .raft
            .metrics()
            .borrow_watched()
            .replication
            .iter()
            .flatten()
            .filter(|(n, matched)| {
                **n != u64::from(me) && (matched.is_none() || part.last_rpc_failed(**n))
            })
            .filter_map(|(n, _)| u32::try_from(*n).ok())
            .collect();
        for n in unmatched {
            if let Ok(link) = self.peers.link(n).await {
                link.promote_sync(
                    p,
                    epoch,
                    u64::from(me),
                    topology.peer_addr(me).unwrap_or("").to_string(),
                    std::time::Duration::from_millis(crate::LEADER_DURABLE_STEPDOWN_ACK_TIMEOUT_MS),
                )
                .await
                .ok();
            }
        }
    }

    /// Whether this node votes in the latest logged membership of `p`.
    pub(crate) fn votes_in_raft(&self, p: u64) -> bool {
        let me = u64::from(self.engine.topology().node_id);
        self.raft.get(p).is_some_and(|part| {
            part.raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me)
        })
    }

    /// Waits (unbounded: the caller sets the limit) until `part`'s committed
    /// membership no longer has this node voting.
    async fn vote_moved(&self, part: &crate::raft::RaftPartition) {
        let me = u64::from(self.engine.topology().node_id);
        while crate::promoted_lineage_server::voting_role_evidence(part, me).await != Some(false) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Follows the moved vote of `p` until this node no longer holds its
    /// promotion. The committed final membership may take a moment to apply.
    /// Fails, naming the partitions already handed back (`done`), if it still
    /// holds it after [`HAND_BACK_TIMEOUT`].
    async fn finish_moved_vote(
        &self,
        p: u64,
        done: &[ObserverHandBack],
    ) -> Result<(), ObserverHandBackError> {
        let deadline = tokio::time::Instant::now() + HAND_BACK_TIMEOUT;
        loop {
            self.follow_moved_vote(p);
            if self.current_app_epoch(p) == 0 {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ObserverHandBackError::Failed {
                    partition: p,
                    handed_back: done.iter().map(|r| r.partition).collect(),
                    reason: "the vote moved, but this node could not retire its promotion"
                        .to_string(),
                });
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Remembers the epoch a returning voter reserved for `p`, so that the
    /// lineage is recognised at that epoch too ([`Self::handed_back`]).
    pub(crate) fn note_hand_back_reservation(&self, p: u64, reservation: HandBackReservation) {
        self.lineage
            .hand_back_reservations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, reservation);
    }

    /// Whether the promotion identity of every partition of the completed
    /// promotion `report` moved to a voter by a hand-back
    /// ([`hand_back_completed`]). The register's lock is held while the proof is
    /// read, so an announcement cannot move the register on in between.
    fn handed_back(&self, report: &[crate::ObserverPromotion]) -> bool {
        let registers = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let moved = self
            .lineage
            .moved_votes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let reservations = self
            .lineage
            .hand_back_reservations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        report.iter().all(|r| {
            registers.get(&r.partition).is_some_and(|&register| {
                hand_back_completed(
                    r.epoch,
                    register,
                    self.is_observer_node(register.1),
                    moved.get(&r.partition).copied(),
                    reservations.get(&r.partition).copied(),
                )
            })
        })
    }

    /// Operator hand-back (#4104): run on a manually promoted observer, hands
    /// every partition whose published promotion it still holds back to the
    /// most caught-up returning voter ([`voters_without_observers`]), the only
    /// path that bypasses the automatic-path guard. Preflights every promoted
    /// partition first (all-or-nothing refusal: see the module docs); then changes the voters partition by
    /// partition. A transfer an earlier attempt left uncommitted is still owed
    /// ([`transfer_step`]) and is waited for. Serialized with [`Self::promote_observer`]; on success the
    /// completed promotion record is dropped, so a later promotion starts
    /// afresh. A retry that finds only finished transfers succeeds with an empty
    /// list; repeating a hand-back that succeeded is refused.
    pub(crate) async fn hand_back_observer_promotion(
        &self,
    ) -> Result<Vec<ObserverHandBack>, ObserverHandBackError> {
        let Ok(mut done) = self.observer_promotion.try_lock() else {
            return Err(ObserverHandBackError::InProgress);
        };
        let topology = self.engine.topology().clone();
        let n = topology.num_partitions;
        let me = u64::from(topology.node_id);
        let mut led = Vec::new();
        let mut retired = false;
        let mut targets: Vec<Option<Transfer>> = Vec::new();
        for p in 0..n {
            let part = self.raft.get(p);
            let published = crate::published_manual_promotion(
                topology.is_local_observer(),
                self.current_app_epoch(p),
                self.observer_lineage_staged(p)
                    || part.as_ref().is_some_and(|part| part.proposals_held()),
            );
            let Some(part) = part.filter(|_| published) else {
                // A published lineage without a hosted member has no target.
                led.push(published);
                targets.push(None);
                continue;
            };
            let committed_votes =
                crate::promoted_lineage_server::voting_role_evidence(&part, me).await;
            let (voters, learners, last_log) = observer_voting_view(&part);
            let mut step = transfer_step(published, committed_votes, voters.contains(&me));
            if step == TransferStep::RetireOnly {
                // A vote that moved since the last attempt is not reported again.
                self.finish_moved_vote(p, &[]).await?;
                retired = true;
                step = TransferStep::Nothing;
            }
            led.push(step != TransferStep::Nothing);
            targets.push(match step {
                TransferStep::Nothing | TransferStep::RetireOnly => None,
                TransferStep::ChangeVoters => {
                    voters_without_observers(&voters, &learners, last_log, &topology.observers)
                        .map(|keep| (part, keep, step))
                }
                TransferStep::AwaitCommit => Some((part, voters, step)),
            });
        }
        // An earlier attempt moved the last vote but could not retire its
        // marker. Whether this command or a reconciliation tick retired it
        // since, the hand-back is complete.
        if !led.contains(&true)
            && (retired || done.as_ref().is_some_and(|d| self.handed_back(&d.report)))
        {
            *done = None;
            return Ok(Vec::new());
        }
        let has_target: Vec<bool> = targets.iter().map(Option::is_some).collect();
        let plan = plan_hand_back(&led, &has_target)?;
        // Ask every selected returning voter before the first vote moves. One
        // whose transfer only awaits its commit was admitted before that
        // membership was proposed.
        let returning: std::collections::BTreeSet<u64> = targets
            .iter()
            .flatten()
            .filter(|(_, _, step)| *step == TransferStep::ChangeVoters)
            .flat_map(|(_, keep, _)| keep.iter().copied())
            .collect();
        let from_disk = self.observer_promotion_root().is_some();
        let mut durable = std::collections::BTreeSet::new();
        for node in returning {
            let to_disk = self.peer_raft_log_on_disk(node).await;
            let supports = self.supports_durable_hand_back(node).await;
            if admit_returning_voter(node, from_disk, to_disk, supports)? {
                durable.insert(node);
            }
        }
        let mut out: Vec<ObserverHandBack> = Vec::new();
        for p in plan {
            let Some((part, voters, step)) = usize::try_from(p)
                .ok()
                .and_then(|i| targets.get_mut(i))
                .and_then(Option::take)
            else {
                continue;
            };
            let durable_target = voters.first().copied().filter(|v| durable.contains(v));
            let changed = if step == TransferStep::ChangeVoters
                && let Some(target) = durable_target
            {
                self.hand_back_durably(p, &part, target, HAND_BACK_TIMEOUT)
                    .await
                    .map_err(anyhow::Error::msg)
            } else {
                crate::store_read::within(HAND_BACK_TIMEOUT, async {
                    match step {
                        TransferStep::AwaitCommit => self.vote_moved(&part).await,
                        TransferStep::Nothing | TransferStep::RetireOnly => {}
                        TransferStep::ChangeVoters => {
                            part.change_voters_to(voters.clone()).await?;
                        }
                    }
                    Ok(())
                })
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("timed out after {HAND_BACK_TIMEOUT:?}")))
            };
            if let Err(e) = changed {
                // A timed-out or errored change may still have committed: only
                // when the COMMITTED membership provably excludes this node
                // did the vote move (#4104 review). Unproven (an appended but
                // uncommitted change, or no evidence) is a failure.
                let moved = crate::promoted_lineage_server::voting_role_evidence(&part, me).await
                    == Some(false);
                if !moved {
                    return Err(ObserverHandBackError::Failed {
                        partition: p,
                        handed_back: out.iter().map(|r| r.partition).collect(),
                        reason: e.to_string(),
                    });
                }
                tracing::warn!(
                    "observer hand-back: partition {p}'s membership change reported {e} but \
                     node {me} no longer votes; treating the vote as moved"
                );
            }
            self.finish_moved_vote(p, &out).await?;
            tracing::warn!(
                "observer hand-back: node {me} handed partition {p}'s vote to {voters:?} by \
                 operator command (#4104)"
            );
            out.push(ObserverHandBack {
                partition: p,
                voters,
            });
        }
        *done = None;
        Ok(out)
    }
}

/// The endpoint URL to POST for `cluster hand-back [--url <u>]`, from the
/// arguments after `hand-back`; `base` is the default node. `Err(usage)` on
/// bad arguments.
pub(crate) fn parse_hand_back_args(args: &[String], mut base: String) -> Result<String, String> {
    let mut rest = args.iter();
    while let Some(a) = rest.next() {
        match (a.as_str(), rest.next()) {
            ("--url", Some(u)) => base = u.trim_end_matches('/').to_string(),
            _ => return Err(crate::CLUSTER_ADMIN_USAGE.to_string()),
        }
    }
    Ok(format!("{base}/debug/cluster/hand-back"))
}

/// `POST /debug/cluster/hand-back` (#4104): the operator's hand-back of
/// every partition THIS manually promoted observer leads to a caught-up
/// returning voter. 409 when refused (nothing changed), 500 when a membership
/// change failed part-way (retry hands back the rest). Runs in its own
/// caller-preserving task, like the promotion.
pub(crate) async fn observer_hand_back_handler(server: ServerImpl) -> axum::response::Response {
    use ObserverHandBackError as E;
    let outcome = nano_server_storage::caller_scope::spawn(async move {
        server.hand_back_observer_promotion().await
    })
    .await
    .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
    let (status, body) = match outcome {
        Ok(parts) => (
            axum::http::StatusCode::OK,
            serde_json::json!({ "partitions": parts }),
        ),
        Err(
            e @ (E::NotPromoted
            | E::InProgress
            | E::NoCaughtUpVoter { .. }
            | E::VolatileVoter { .. }
            | E::OlderVersion { .. }
            | E::StorageUnknown { .. }),
        ) => (
            axum::http::StatusCode::CONFLICT,
            serde_json::json!({ "detail": e.to_string() }),
        ),
        Err(e @ E::Failed { .. }) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({ "detail": e.to_string() }),
        ),
    };
    axum::response::Response::builder()
        .status(status)
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap_or_else(|_| axum::response::Response::new(axum::body::Body::empty()))
}

/// Partition `part`'s voters, its non-voting learners with their matched log
/// index (leader-only replication metrics) and its last log index: the inputs
/// [`voters_without_observers`] picks a voting transfer from. Shared by the
/// automatic observer demotion and the operator hand-back (#4104).
pub(crate) fn observer_voting_view(
    part: &crate::raft::RaftPartition,
) -> (Vec<u64>, Vec<(u64, u64)>, u64) {
    let voters: Vec<u64> = part
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    // Non-voting learners with their matched log index (leader-only), so a
    // group whose every voter is an observer can hand voting to the most
    // caught-up eligible learner instead of keeping the observer voting.
    let (last_log, learners): (u64, Vec<(u64, u64)>) = {
        let metrics = part.raft.metrics();
        let m = metrics.borrow_watched();
        let last_log = m.last_log_index.unwrap_or(0);
        let repl = m.replication.as_ref();
        let learners = m
            .membership_config
            .membership()
            .non_write_voter_ids()
            .map(|n| {
                let matched = repl
                    .and_then(|r| r.get(&n))
                    .and_then(|l| l.as_ref().map(|id| id.index))
                    .unwrap_or(0);
                (n, matched)
            })
            .collect();
        (last_log, learners)
    };
    (voters, learners, last_log)
}

#[cfg(test)]
mod tests {

    /// A hand-back's new voter that has not won its election at the fence's
    /// first check keeps the fence pending instead of dropping it.
    #[test]
    fn fence_waits_for_a_delayed_election() {
        assert_eq!(promoted_fence_step(true, false, true), FenceStep::Wait);
        assert_eq!(promoted_fence_step(true, true, true), FenceStep::Act);
        assert_eq!(promoted_fence_step(false, false, true), FenceStep::Drop);
        assert_eq!(promoted_fence_step(false, true, true), FenceStep::Drop);
        assert_eq!(promoted_fence_step(true, false, false), FenceStep::Drop);
    }

    use super::*;

    /// A transfer is owed until its final membership is committed, whatever
    /// the raft leadership: an appended but uncommitted one is not done.
    #[test]
    fn a_transfer_is_owed_until_it_is_committed() {
        for effective in [false, true] {
            for committed in [None, Some(false), Some(true)] {
                assert_eq!(
                    transfer_step(false, committed, effective),
                    TransferStep::Nothing
                );
            }
            assert_eq!(
                transfer_step(true, Some(false), effective),
                TransferStep::RetireOnly
            );
        }
        for committed in [None, Some(true)] {
            assert_eq!(
                transfer_step(true, committed, true),
                TransferStep::ChangeVoters
            );
            assert_eq!(
                transfer_step(true, committed, false),
                TransferStep::AwaitCommit
            );
        }
    }

    #[test]
    fn the_promotion_identity_moves_with_the_vote() {
        assert_eq!(
            moved_vote_register((7, 3), true, Some(0), false),
            Some((8, 0))
        );
    }

    #[test]
    fn only_the_new_voter_acts_on_an_appended_membership() {
        // The new voter (0) moves on its own appended entry.
        for committed in [None, Some(3), Some(0)] {
            assert_eq!(vote_holder(0, Some(0), committed), Some(0));
        }
        // Every other node (the old leader included) decides from the
        // committed membership, whatever is appended after it.
        for me in [2, 3, 4] {
            for effective in [None, Some(0), Some(1)] {
                for committed in [None, Some(3), Some(0)] {
                    assert_eq!(vote_holder(me, effective, committed), committed);
                }
            }
        }
    }

    #[test]
    fn the_promotion_identity_stays_without_a_completed_hand_back() {
        for (register, leader_is_observer, sole, sole_is_observer) in [
            ((7, 3), true, Some(3), true),         // still votes
            ((7, 3), true, None, false),           // joint, or an empty receiver
            ((7, 1), false, Some(0), false),       // not a manual promotion
            ((7, 3), true, Some(4), true),         // never handed to an observer
            ((u64::MAX, 3), true, Some(0), false), // no superseding epoch
        ] {
            assert_eq!(
                moved_vote_register(register, leader_is_observer, sole, sole_is_observer),
                None
            );
        }
    }

    /// #5244: epoch 9 is both a second reservation and a fresh log's claim.
    #[test]
    fn a_later_epoch_needs_proof_of_the_hand_back() {
        let reserved = |promoted, voter, reserved| {
            Some(HandBackReservation {
                promoted,
                voter,
                reserved,
            })
        };
        let names = |register, r| hand_back_completed(7, register, false, None, r);
        // The hand-back epoch never names a fresh log.
        assert!(names((8, 0), None));
        assert!(names((8, 0), reserved(7, 0, 9)));
        assert!(names((9, 0), reserved(7, 0, 9)));
        for (register, r) in [
            ((9, 0), None),
            ((9, 0), reserved(7, 0, 8)), // reserved one epoch, leads another
            ((9, 1), reserved(7, 0, 9)), // another voter
            ((10, 0), reserved(7, 0, 9)), // a later, fresh log
            ((9, 0), reserved(5, 0, 9)), // reserved for an earlier promotion
            ((7, 0), None),
        ] {
            assert!(!names(register, r), "{register:?} {r:?}");
        }
        for epoch in [8, 9] {
            let r = reserved(7, 4, 9);
            assert!(!hand_back_completed(7, (epoch, 4), true, Some(7), r));
        }
        assert!(!hand_back_completed(u64::MAX, (0, 0), false, None, None));
        // A vote seen to move proves it at any later epoch, for its promotion.
        for register in [(8, 0), (9, 1), (12, 2)] {
            assert!(hand_back_completed(7, register, false, Some(7), None));
        }
        assert!(!hand_back_completed(7, (9, 1), false, Some(5), None));
    }

    #[test]
    fn nothing_promoted_is_refused() {
        for led in [&[false, false][..], &[]] {
            assert_eq!(
                plan_hand_back(led, &[true, true]),
                Err(ObserverHandBackError::NotPromoted)
            );
        }
    }

    #[test]
    fn any_promoted_partition_without_a_voter_refuses_all() {
        assert_eq!(
            plan_hand_back(&[true, true, true], &[true, false, true]),
            Err(ObserverHandBackError::NoCaughtUpVoter { partition: 1 })
        );
        assert_eq!(
            plan_hand_back(&[true], &[]),
            Err(ObserverHandBackError::NoCaughtUpVoter { partition: 0 })
        );
    }

    #[test]
    fn only_promoted_partitions_are_handed_back() {
        assert_eq!(
            plan_hand_back(&[true, false, true], &[true, false, true]),
            Ok(vec![0, 2])
        );
    }

    #[test]
    fn a_vote_never_moves_from_disk_to_memory_or_to_an_unknown_log() {
        use ObserverHandBackError::{OlderVersion, StorageUnknown, VolatileVoter};
        for supports in [false, true] {
            assert_eq!(
                admit_returning_voter(1, false, Some(false), supports),
                Ok(false)
            );
            assert_eq!(
                admit_returning_voter(1, true, Some(false), supports),
                Err(VolatileVoter { node: 1 })
            );
            for from_disk in [false, true] {
                assert_eq!(
                    admit_returning_voter(1, from_disk, None, supports),
                    Err(StorageUnknown { node: 1 })
                );
            }
        }
        for from_disk in [false, true] {
            assert_eq!(
                admit_returning_voter(1, from_disk, Some(true), true),
                Ok(true)
            );
            assert_eq!(
                admit_returning_voter(1, from_disk, Some(true), false),
                Err(OlderVersion { node: 1 })
            );
        }
    }
}
