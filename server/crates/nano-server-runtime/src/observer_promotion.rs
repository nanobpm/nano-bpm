//! Manual promotion of an observer for disaster recovery (ADR 0072, #3590).
//!
//! The pure kernel that decides whether an operator's promotion request is
//! allowed. The server gathers the inputs (its own role, the voters'
//! reachability) and executes the decision; this module only decides, so it
//! has no I/O and is total.
//!
//! Promotion is all-or-nothing: an observer may take over only when **every**
//! voter is unreachable. If any voter answers, the voting cluster can still
//! recover on its own (failover, or an operator restoring the lost voters),
//! and a second single-voter lineage next to it would be a split brain.

use crate::takeover::{TakeoverRefusal, TakeoverTrigger, decide_takeover};

/// Why an observer promotion request was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromotionRefusal {
    /// The node asked to promote itself is not an observer.
    NotAnObserver,
    /// A voter is still reachable: the voting cluster is not lost.
    VoterReachable(u32),
    /// The cluster has no partitions to promote.
    NoPartitions,
    /// This observer hosts no replica of the partition, so it has no state to
    /// recover it from.
    PartitionNotHosted(u64),
    /// This observer's replica of the partition is latched on a divergence
    /// (#1664): it must never lead from its own diverged lineage.
    PartitionDiverged(u64),
    /// This observer's replica of the partition holds no promotable state:
    /// its engine is dead or journal-fenced, or it was rebuilt empty and no
    /// leader has reseeded it. Leading it would lose its applied data.
    PartitionUnseeded(u64),
    /// Another configured observer answered but did not report the lineages
    /// it knows (#3782): it may have adopted a promoted observer's lineage
    /// this node missed, so the witnesses cannot be selected safely.
    LineageDiscoveryInconclusive(u32),
}

impl std::fmt::Display for PromotionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAnObserver => write!(
                f,
                "this node is not an observer (NANOBPMN_OBSERVERS); only an observer can be \
                 promoted"
            ),
            Self::VoterReachable(n) => write!(
                f,
                "voter node {n} is still reachable; promotion is only allowed when every voter \
                 is lost"
            ),
            Self::NoPartitions => write!(f, "the cluster has no partitions"),
            Self::PartitionNotHosted(p) => write!(
                f,
                "this observer hosts no replica of partition {p}; nothing was promoted"
            ),
            Self::PartitionDiverged(p) => write!(
                f,
                "this observer's replica of partition {p} has diverged and cannot lead; nothing \
                 was promoted"
            ),
            Self::PartitionUnseeded(p) => write!(
                f,
                "this observer's replica of partition {p} holds no promotable state (its engine \
                 is dead or fenced, or it was rebuilt empty and not yet resynchronized); nothing \
                 was promoted"
            ),
            Self::LineageDiscoveryInconclusive(n) => write!(
                f,
                "observer node {n} answers but did not report the lineages it knows; it may \
                 follow a promoted observer this node has not seen, so nothing was promoted \
                 (retry once it responds)"
            ),
        }
    }
}

/// Folds the lineage discovery of the other configured observers (#3782)
/// into the incumbents that gate a promotion. `answered[i]` is whether
/// observer `i` answers at all, `reported[i]` the incumbents it reported
/// (`None` when it answered but its report failed). An observer that does
/// not answer is lost like a voter and adds nothing; one that answers
/// without a report fails closed. A missing `answered` flag counts as
/// answered, a missing report as failed. Every reporting observer is itself
/// an incumbent witness candidate only through what it reports.
pub fn discovered_incumbents(
    observer_ids: &[u32],
    answered: &[bool],
    reported: &[Option<Vec<u32>>],
) -> Result<Vec<u32>, PromotionRefusal> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < observer_ids.len() {
        if let Some(&id) = observer_ids.get(i) {
            let ans = match answered.get(i) {
                Some(a) => *a,
                None => true,
            };
            if ans {
                match reported.get(i) {
                    Some(Some(list)) => {
                        let mut j = 0usize;
                        while j < list.len() {
                            if let Some(&n) = list.get(j) {
                                out.push(n);
                            }
                            j += 1;
                        }
                    }
                    _ => return Err(PromotionRefusal::LineageDiscoveryInconclusive(id)),
                }
            }
        }
        i += 1;
    }
    Ok(out)
}

/// Decides an observer promotion. `voter_ids[i]` is a voting node and
/// `voter_reachable[i]` whether it currently answers (a missing flag counts as
/// reachable, failing closed). Returns the number of partitions to promote
/// (every partition `0..num_partitions`), or why the request is refused.
///
/// This is the `Disaster` input of the shared takeover kernel
/// [`crate::takeover::decide_takeover`] (ADR 0074 section 7, #4328).
pub fn decide_promotion(
    is_observer: bool,
    voter_ids: &[u32],
    voter_reachable: &[bool],
    num_partitions: u64,
) -> Result<u64, PromotionRefusal> {
    let trigger = TakeoverTrigger::Disaster {
        is_observer,
        witness_ids: voter_ids,
        witness_reachable: voter_reachable,
        num_partitions,
    };
    match decide_takeover(trigger) {
        Ok(n) => Ok(n),
        Err(TakeoverRefusal::Promotion(r)) => Err(r),
        // A disaster decision only refuses with a promotion refusal; fail
        // closed if that ever changes.
        Err(TakeoverRefusal::NoFenceProof | TakeoverRefusal::NotAppliedThroughFence) => {
            Err(PromotionRefusal::NotAnObserver)
        }
    }
}

/// The nodes whose reachability gates a promotion (#3590): the configured
/// `voters` plus every `incumbents` node this observer knows leads or votes
/// in a partition's CURRENT lineage (a promoted observer, or a member of a
/// lineage this node now follows), deduplicated, excluding this node `me`.
/// An earlier promoted observer is not a configured voter, so without it a
/// second observer would replace a healthy, reachable lineage.
pub fn promotion_witnesses(voters: &[u32], incumbents: &[u32], me: u32) -> Vec<u32> {
    let mut out: Vec<u32> = Vec::with_capacity(voters.len() + incumbents.len());
    for list in [voters, incumbents] {
        let mut i = 0usize;
        while i < list.len() {
            if let Some(&n) = list.get(i)
                && n != me
                && !out.contains(&n)
            {
                out.push(n);
            }
            i += 1;
        }
    }
    out
}

/// Preflight of an allowed promotion, run before ANY partition's lineage is
/// changed, so a partition that could never be promoted refuses the whole
/// request instead of failing half-way (all-or-nothing). `hosted[p]` is
/// whether this observer hosts a replica of partition `p`, `diverged[p]`
/// whether that replica is latched on a divergence, `unseeded[p]` whether it
/// holds no promotable state. A missing flag fails closed (not hosted,
/// diverged, unseeded).
pub fn preflight_partitions(
    hosted: &[bool],
    diverged: &[bool],
    unseeded: &[bool],
    num_partitions: u64,
) -> Result<(), PromotionRefusal> {
    let mut p = 0u64;
    while p < num_partitions {
        let i = match usize::try_from(p) {
            Ok(i) => i,
            Err(_) => return Err(PromotionRefusal::PartitionNotHosted(p)),
        };
        let is_hosted = match hosted.get(i) {
            Some(h) => *h,
            None => false,
        };
        if !is_hosted {
            return Err(PromotionRefusal::PartitionNotHosted(p));
        }
        let is_diverged = match diverged.get(i) {
            Some(d) => *d,
            None => true,
        };
        if is_diverged {
            return Err(PromotionRefusal::PartitionDiverged(p));
        }
        let is_unseeded = match unseeded.get(i) {
            Some(u) => *u,
            None => true,
        };
        if is_unseeded {
            return Err(PromotionRefusal::PartitionUnseeded(p));
        }
        p += 1;
    }
    Ok(())
}

/// Whether an empty-rebuilt replica of a partition has been reseeded, so its
/// unseeded mark may clear (#3774). `bound_is_current` is whether the raft
/// member registered now is the one the empty rebuild installed;
/// `awaiting_leader_state` is whether that member has not yet applied
/// through a leader-confirmed commit position. Having applied *something*
/// is deliberately not an input: Blank and Membership entries advance
/// `last_applied` without restoring workflow state, so only an
/// authoritative baseline (a confirmed catch-up boundary) reseeds.
pub fn replica_reseeded(bound_is_current: bool, awaiting_leader_state: bool) -> bool {
    bound_is_current && !awaiting_leader_state
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reseed_requires_the_bound_member_past_a_confirmed_catch_up() {
        // Membership-only (or Blank) catch-up: the member applied entries
        // but has not reached a leader-confirmed commit; stays unseeded.
        assert!(!replica_reseeded(true, true));
        // A predecessor or other member never carries reseeding evidence.
        assert!(!replica_reseeded(false, false));
        assert!(!replica_reseeded(false, true));
        // Caught up with the leader: authoritative baseline installed.
        assert!(replica_reseeded(true, false));
    }

    #[test]
    fn preflight_refuses_an_unhosted_or_diverged_partition() {
        assert_eq!(
            preflight_partitions(&[true, true], &[false, false], &[false, false], 2),
            Ok(())
        );
        assert_eq!(
            preflight_partitions(&[true, false], &[false, false], &[false, false], 2),
            Err(PromotionRefusal::PartitionNotHosted(1))
        );
        assert_eq!(
            preflight_partitions(&[true, true], &[false, true], &[false, false], 2),
            Err(PromotionRefusal::PartitionDiverged(1))
        );
        // Missing flags fail closed.
        assert_eq!(
            preflight_partitions(&[true], &[false], &[false], 2),
            Err(PromotionRefusal::PartitionNotHosted(1))
        );
        assert_eq!(
            preflight_partitions(&[true, true], &[false], &[false, false], 2),
            Err(PromotionRefusal::PartitionDiverged(1))
        );
        // A dead, fenced or empty-rebuilt replica is never promoted.
        assert_eq!(
            preflight_partitions(&[true, true], &[false, false], &[false, true], 2),
            Err(PromotionRefusal::PartitionUnseeded(1))
        );
        assert_eq!(
            preflight_partitions(&[true, true], &[false, false], &[false], 2),
            Err(PromotionRefusal::PartitionUnseeded(1))
        );
    }

    /// Exhaustive over 3 partitions: allowed iff every partition is hosted and
    /// none diverged or unseeded.
    #[test]
    fn preflight_exhaustive_three_partitions() {
        for h in 0u8..8 {
            for d in 0u8..8 {
                for u in 0u8..8 {
                    let hosted = [h & 1 != 0, h & 2 != 0, h & 4 != 0];
                    let div = [d & 1 != 0, d & 2 != 0, d & 4 != 0];
                    let uns = [u & 1 != 0, u & 2 != 0, u & 4 != 0];
                    let ok = preflight_partitions(&hosted, &div, &uns, 3).is_ok();
                    assert_eq!(ok, h == 7 && d == 0 && u == 0);
                }
            }
        }
    }

    #[test]
    fn witnesses_include_promoted_incumbents_once_and_never_self() {
        assert_eq!(promotion_witnesses(&[0, 1, 2], &[], 4), vec![0, 1, 2]);
        // A promoted observer (3) gates a second observer's (4) promotion.
        assert_eq!(
            promotion_witnesses(&[0, 1, 2], &[3, 3, 0, 4], 4),
            vec![0, 1, 2, 3]
        );
        // So a reachable incumbent refuses it even with every voter lost.
        let w = promotion_witnesses(&[0, 1, 2], &[3], 4);
        assert_eq!(
            decide_promotion(true, &w, &[false, false, false, true], 3),
            Err(PromotionRefusal::VoterReachable(3))
        );
    }

    #[test]
    fn discovery_adds_reported_incumbents_and_fails_closed() {
        // An unreachable observer adds nothing; a reporting one adds its view.
        assert_eq!(
            discovered_incumbents(&[3, 5], &[false, true], &[None, Some(vec![3, 0])]),
            Ok(vec![3, 0])
        );
        // Answered without a report: inconclusive.
        assert_eq!(
            discovered_incumbents(&[3, 5], &[true, true], &[Some(vec![]), None]),
            Err(PromotionRefusal::LineageDiscoveryInconclusive(5))
        );
        // Missing flags fail closed.
        assert_eq!(
            discovered_incumbents(&[3], &[], &[]),
            Err(PromotionRefusal::LineageDiscoveryInconclusive(3))
        );
        assert_eq!(discovered_incumbents(&[], &[], &[]), Ok(vec![]));
    }

    #[test]
    fn a_voter_is_never_promoted() {
        assert_eq!(
            decide_promotion(false, &[0, 1, 2], &[false, false, false], 3),
            Err(PromotionRefusal::NotAnObserver)
        );
    }

    #[test]
    fn any_reachable_voter_refuses() {
        assert_eq!(
            decide_promotion(true, &[0, 1, 2], &[false, true, false], 3),
            Err(PromotionRefusal::VoterReachable(1))
        );
        // A missing reachability flag fails closed.
        assert_eq!(
            decide_promotion(true, &[0, 1, 2], &[false, false], 3),
            Err(PromotionRefusal::VoterReachable(2))
        );
    }

    #[test]
    fn every_voter_lost_promotes_every_partition() {
        assert_eq!(
            decide_promotion(true, &[0, 1, 2], &[false, false, false], 3),
            Ok(3)
        );
        assert_eq!(
            decide_promotion(true, &[0], &[false], 0),
            Err(PromotionRefusal::NoPartitions)
        );
    }

    /// Exhaustive over 3 voters: allowed iff observer and no voter reachable.
    #[test]
    fn exhaustive_three_voters() {
        for mask in 0u8..8 {
            let r = [mask & 1 != 0, mask & 2 != 0, mask & 4 != 0];
            for obs in [false, true] {
                let ok = decide_promotion(obs, &[0, 1, 2], &r, 2).is_ok();
                assert_eq!(ok, obs && mask == 0);
            }
        }
    }
}
