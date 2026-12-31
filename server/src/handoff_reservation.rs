//! The requester's durable leadership hand-off reservation (#3479 review):
//! which promotion epoch a hand-off may name, and recording it before the vote
//! can transfer. Moved out of `main.rs` (line ratchet #3380).

use crate::{ServerImpl, record_assigned_promotion_epoch, restart_safe_formed_epoch};

/// The hand-off epoch a requester reserves (#3479 review): the incumbent's
/// `offered` epoch (`incumbent + 1`), unless the requester's retained
/// formed-epoch watermark already reaches it. Then the requester formed that
/// lineage itself (a fresh promotion before a restart), so it steps past it,
/// except when the watermark is its own earlier reservation for this hand-off
/// (an idempotent retry reuses it).
pub(crate) fn handoff_reservation_epoch(
    offered: u64,
    retained: Option<u64>,
    prior: Option<u64>,
) -> u64 {
    match retained {
        Some(w) if w >= offered => {
            if prior == Some(w) {
                w
            } else {
                w.saturating_add(1)
            }
        }
        _ => offered,
    }
}

/// A requester's durable hand-off reservation (#3479 review), tagged with the
/// hand-off it belongs to: the incumbent's `offered` epoch and node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HandoffReservation {
    pub(crate) offered: u64,
    pub(crate) incumbent_node: Option<u64>,
    pub(crate) epoch: u64,
}

/// The epoch of `prior` if it was reserved for the SAME hand-off as `current`
/// (same offer from the same incumbent), else `None` (#3479 review). Only an
/// idempotent retry may reuse a reservation; a different incumbent offering
/// the same epoch is a different inherited log and must step past it.
pub(crate) fn same_handoff_reservation(
    prior: Option<HandoffReservation>,
    current: HandoffReservation,
) -> Option<u64> {
    match prior {
        Some(p)
            if p.offered == current.offered
                && p.incumbent_node.is_some()
                && p.incumbent_node == current.incumbent_node =>
        {
            Some(p.epoch)
        }
        _ => None,
    }
}

/// The hand-off an ACK handler acts for (#4303, R9232): the incumbent's
/// offer and the promotion register the handler saw when it reserved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HandoffOffer {
    pub(crate) incumbent_node: Option<u64>,
    pub(crate) offered: u64,
    pub(crate) seen_register: Option<(u64, u64)>,
}

/// Whether an accepted hand-off ACK offering promotion epoch `offered` may
/// reserve at all (#4303 review). Refused when the authoritative register
/// already holds an epoch at or past the offer: a delayed ACK from
/// a former incumbent arriving after a newer hand-off finished would otherwise
/// create a fresh intent whose rebuild deletes the current voter's log.
/// Also refused when the register holds another promotion at the
/// incumbent's own epoch that wins the full fence ordering
/// ([`crate::fence::wins`]: the lower node id).
pub(crate) fn handoff_ack_admissible(
    register: Option<(u64, u64)>,
    offered: u64,
    incumbent_node: Option<u64>,
) -> bool {
    crate::handoff_teardown_guard::register_admits(register, offered, incumbent_node)
}

/// The pure classification behind [`committed_durable_role`]: `logged`
/// whether a committed membership exists, `voters` its voters, `members` its
/// voter and learner count.
fn committed_role(
    logged: bool,
    voters: &[u64],
    members: usize,
    me: u64,
) -> crate::handoff_teardown_guard::DurableRole {
    use crate::handoff_teardown_guard::DurableRole;
    if !logged || members == 0 {
        DurableRole::Unknown
    } else if voters.contains(&me) {
        DurableRole::CommittedVoter
    } else {
        DurableRole::CommittedNonVoter
    }
}

/// This node's role in `part`'s COMMITTED membership (#4303, R9238), read
/// only through `with_raft_state` (never the effective membership in the
/// metrics). No committed membership yet, an empty one, a failed or timed-out
/// read and a shut-down core are all [`DurableRole::Unknown`].
///
/// [`DurableRole::Unknown`]: crate::handoff_teardown_guard::DurableRole::Unknown
async fn committed_durable_role(
    part: &crate::raft::RaftPartition,
    me: u64,
) -> crate::handoff_teardown_guard::DurableRole {
    use crate::handoff_teardown_guard::DurableRole;
    if part.is_shutdown() {
        return DurableRole::Unknown;
    }
    let read = part.raft.with_raft_state(move |s| {
        let committed = s.membership_state.committed();
        let m = committed.membership();
        let voters: Vec<u64> = m.voter_ids().collect();
        let members = voters.len() + m.non_write_voter_ids().count();
        committed_role(committed.log_id().is_some(), &voters, members, me)
    });
    match tokio::time::timeout(std::time::Duration::from_secs(2), read).await {
        Ok(Ok(role)) => role,
        _ => DurableRole::Unknown,
    }
}

impl ServerImpl {
    /// `partition`'s authoritative promotion register `(epoch, leader)`.
    pub(crate) fn promotion_register(&self, partition: u64) -> Option<(u64, u64)> {
        self.promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&partition)
            .copied()
    }

    /// The collector of [`crate::handoff_teardown_guard::handoff_teardown_decision`]
    /// (#4303, R9232): re-reads the in-memory reservation, the promotion
    /// register, the persisted adoption/intent record and the installed core
    /// of `partition`, then decides whether the hand-off `incumbent_node`
    /// offered at `offered` may still retire the receiver core, delete the
    /// member directory or confirm. Call under the partition's rebuild lock,
    /// immediately before the destructive step. `seen` is the register the
    /// ACK observed when it reserved.
    pub(crate) async fn handoff_teardown_decision(
        &self,
        step: crate::handoff_teardown_guard::Step,
        partition: u64,
        offered: u64,
        incumbent_node: Option<u64>,
        seen: Option<(u64, u64)>,
    ) -> Result<(), crate::handoff_teardown_guard::Refusal> {
        use crate::handoff_teardown_guard::{InstalledCore, RecordView, TeardownView};
        // #4303 (R9238): the committed role is read FIRST, before any std
        // mutex is taken; the caller holds the rebuild lock across it.
        let installed_core = self.raft.get(partition);
        let role = match installed_core.as_ref() {
            Some(c) if c.has_durable_log() => {
                Some(committed_durable_role(c, u64::from(self.engine.topology().node_id)).await)
            }
            _ => None,
        };
        let reserved = self
            .handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&partition)
            .map(|h| (h.incumbent_node, h.offered));
        let root = self.observer_promotion_root();
        let record = match root.as_deref().map(crate::adopted_lineage::read_record) {
            None | Some(Ok(None)) => RecordView::NoEntry,
            Some(Err(_)) => RecordView::Unreadable,
            Some(Ok(Some(r))) => match r.of(partition) {
                None => RecordView::NoEntry,
                Some(e) if e.handoff_reserved => RecordView::Reserved {
                    incumbent: e.leader,
                    offered: e.offered_handoff_epoch(),
                    preparing: e.handoff_preparing,
                },
                Some(_) => RecordView::Adopted,
            },
        };
        let installed = match installed_core {
            None => InstalledCore::Absent,
            Some(c) if self.is_durable_handoff_receiver(partition, &c) => {
                let (incumbent, offered) = self.durable_handoff_receiver_binding(partition);
                InstalledCore::Receiver { incumbent, offered }
            }
            Some(_) => match role {
                Some(role) => InstalledCore::Durable { role },
                None => InstalledCore::Volatile,
            },
        };
        let view = TeardownView {
            reserved,
            seen_register: seen,
            register: self.promotion_register(partition),
            record_required: root.is_some()
                && self.replication_mode == crate::ReplicationMode::LeaderDurable,
            record,
            installed,
        };
        crate::handoff_teardown_guard::handoff_teardown_decision(
            step,
            incumbent_node,
            offered,
            &view,
        )
    }

    /// Requester side: durably reserve the hand-off promotion epoch, at least
    /// `offered` but above any lineage this node already formed (#3479 review;
    /// see [`handoff_reservation_epoch`]), and return it (a test hook can force
    /// the failure path).
    pub(crate) fn reserve_handoff_epoch(
        &self,
        partition: u64,
        offered: u64,
        incumbent_node: Option<u64>,
    ) -> std::io::Result<u64> {
        #[cfg(test)]
        if self
            .fail_handoff_reservation
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(std::io::Error::other("injected reservation failure"));
        }
        let mut prior = self
            .handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut formed = self
            .promotion_formed_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let marker = self.formed_epoch_marker(partition);
        let retained =
            restart_safe_formed_epoch(formed.get(&partition).copied(), marker.as_deref())?;
        let key = HandoffReservation {
            offered,
            incumbent_node,
            epoch: 0,
        };
        let own = same_handoff_reservation(prior.get(&partition).copied(), key);
        let epoch = handoff_reservation_epoch(offered, retained, own);
        record_assigned_promotion_epoch(&mut formed, partition, epoch, marker.as_deref())?;
        // #4280: supersede the adoption only once the reservation is durable.
        self.supersede_adoption_for_handoff(partition, offered, incumbent_node)?;
        prior.insert(partition, HandoffReservation { epoch, ..key });
        Ok(epoch)
    }
}

#[cfg(test)]
mod offer_currency_tests {
    use super::*;

    /// R9238: only a logged, non-empty COMMITTED membership classifies; a
    /// missing or empty one is Unknown (decided like a voter).
    #[test]
    fn committed_role_is_unknown_until_a_committed_membership_exists() {
        use crate::handoff_teardown_guard::DurableRole::*;
        assert_eq!(committed_role(false, &[], 0, 1), Unknown);
        assert_eq!(committed_role(false, &[1], 1, 1), Unknown);
        assert_eq!(committed_role(true, &[], 0, 1), Unknown);
        assert_eq!(committed_role(true, &[1], 1, 1), CommittedVoter);
        assert_eq!(committed_role(true, &[2], 2, 1), CommittedNonVoter);
    }

    /// #4303 review: the newer hand-off at (13, me) finished before the former incumbent's epoch-10 ACK (offer 11)
    /// arrives; it must be refused before anything is reserved.
    #[test]
    fn a_stale_ack_after_a_newer_handoff_finished_is_not_admissible() {
        assert!(!handoff_ack_admissible(Some((13, 1)), 11, Some(2)));
        assert!(!handoff_ack_admissible(Some((11, 1)), 11, Some(2)));
        assert!(handoff_ack_admissible(Some((10, 2)), 11, Some(2)));
        assert!(handoff_ack_admissible(None, 11, Some(2)));
        // #4303 review: this node completed a hand-off at (10, 1); a delayed
        // epoch-10 ACK from node 3 loses the fence ordering.
        assert!(!handoff_ack_admissible(Some((10, 1)), 11, Some(3)));
        // R9236: the full fence ordering. Register (10, 3): an epoch-10 ACK
        // from node 1 wins the tie (1 < 3) and is admissible.
        assert!(handoff_ack_admissible(Some((10, 3)), 11, Some(1)));
        assert!(handoff_ack_admissible(Some((10, 3)), 11, Some(3)));
    }
}
