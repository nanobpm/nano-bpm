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

/// Why an observer promotion request was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromotionRefusal {
    /// The node asked to promote itself is not an observer.
    NotAnObserver,
    /// A voter is still reachable: the voting cluster is not lost.
    VoterReachable(u32),
    /// The cluster has no partitions to promote.
    NoPartitions,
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
        }
    }
}

/// Decides an observer promotion. `voter_ids[i]` is a voting node and
/// `voter_reachable[i]` whether it currently answers (a missing flag counts as
/// reachable, failing closed). Returns the number of partitions to promote
/// (every partition `0..num_partitions`), or why the request is refused.
pub fn decide_promotion(
    is_observer: bool,
    voter_ids: &[u32],
    voter_reachable: &[bool],
    num_partitions: u64,
) -> Result<u64, PromotionRefusal> {
    if !is_observer {
        return Err(PromotionRefusal::NotAnObserver);
    }
    let mut i = 0usize;
    while i < voter_ids.len() {
        let reachable = match voter_reachable.get(i) {
            Some(r) => *r,
            None => true,
        };
        if reachable {
            return Err(PromotionRefusal::VoterReachable(voter_ids[i]));
        }
        i += 1;
    }
    if num_partitions == 0 {
        return Err(PromotionRefusal::NoPartitions);
    }
    Ok(num_partitions)
}

#[cfg(test)]
mod tests {
    use super::*;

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
