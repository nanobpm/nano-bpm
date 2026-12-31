//! The leader a Raft member's metrics vouch for right now.
//!
//! openraft's `current_leader` is the leader the member last FOLLOWED: it is
//! derived from the stored vote. A stopped core keeps it, and since openraft
//! 0.10 a follower that lost its leader keeps it too, because a pre-vote does not
//! change the vote (0.9 raised the term, which cleared it). Whoever routes a
//! request or reports the cluster's state needs the leader that is still there,
//! so it asks [`RaftPartition::current_leader`](super::RaftPartition::current_leader).

use std::time::Duration;

use openraft::{Instant as _, RaftMetrics, ServerState};

use crate::raft::RaftConfig;

/// How long a voter may hear nothing from its leader before the leader counts as
/// gone, in units of the maximum election timeout. A voter campaigns within that
/// time: after the leader's lease and one election timeout.
const SILENT_AFTER_ELECTION_TIMEOUTS: u32 = 2;

/// See [`SILENT_AFTER_ELECTION_TIMEOUTS`].
pub(crate) fn silent_after(election_timeout_max_ms: u64) -> Duration {
    Duration::from_millis(election_timeout_max_ms).saturating_mul(SILENT_AFTER_ELECTION_TIMEOUTS)
}

/// The leader `m` names, unless its core has shut down or failed.
pub fn running_leader(m: &RaftMetrics<RaftConfig>) -> Option<u64> {
    if m.state == ServerState::Shutdown || m.running_state.is_err() {
        return None;
    }
    m.current_leader
}

/// [`running_leader`], unless this member is a voter that has not heard from it
/// for `silent_after`. A learner never campaigns, so it keeps the leader it knows.
pub(crate) fn heard_leader(m: &RaftMetrics<RaftConfig>, silent_after: Duration) -> Option<u64> {
    let leader = running_leader(m)?;
    if leader == m.id || !m.membership_config.voter_ids().any(|id| id == m.id) {
        return Some(leader);
    }
    m.last_leader_contact
        .is_some_and(|at| at.elapsed() <= silent_after)
        .then_some(leader)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use openraft::BasicNode;

    use super::*;
    use crate::oraft::{Membership, StoredMembership};

    /// Member `id` of a group with voters 0 and 1 and learner 2, led by `leader`,
    /// last heard from at the start of the test.
    fn metrics(id: u64, leader: Option<u64>) -> RaftMetrics<RaftConfig> {
        let nodes: BTreeMap<_, _> = (0..3).map(|n| (n, BasicNode::new("n"))).collect();
        let voters = vec![BTreeSet::from([0, 1])];
        let membership = Membership::new(voters, nodes).expect("membership");
        let mut m = RaftMetrics::new_initial(id);
        m.membership_config = Arc::new(StoredMembership::new(None, membership));
        m.current_leader = leader;
        m.last_leader_contact = Some(openraft::alias::InstantOf::<RaftConfig>::now().into());
        m
    }

    #[test]
    fn only_a_voter_drops_a_leader_it_no_longer_hears() {
        let (long, none) = (Duration::from_secs(3_600), Duration::ZERO);
        let voter = metrics(1, Some(0));
        std::thread::sleep(Duration::from_millis(1));
        assert_eq!(heard_leader(&voter, long), Some(0));
        assert_eq!(heard_leader(&voter, none), None);
        assert_eq!(heard_leader(&metrics(1, None), long), None);

        let mut never = metrics(1, Some(0));
        never.last_leader_contact = None;
        assert_eq!(heard_leader(&never, long), None);

        // The leader itself hears nobody, and a learner cannot elect another.
        for id in [0, 2] {
            let mut m = metrics(id, Some(0));
            m.last_leader_contact = None;
            assert_eq!(heard_leader(&m, none), Some(0), "member {id}");
            m.state = ServerState::Shutdown;
            assert_eq!(heard_leader(&m, long), None, "member {id}");
        }
    }
}
