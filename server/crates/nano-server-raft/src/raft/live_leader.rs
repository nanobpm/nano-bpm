//! The leader a Raft member's metrics vouch for right now.
//!
//! openraft's `current_leader` is the leader the member last FOLLOWED: it is
//! derived from the stored vote. A stopped core keeps it, and since openraft
//! 0.10 a follower that lost its leader keeps it too, because a pre-vote does not
//! change the vote (0.9 raised the term, which cleared it). Whoever routes a
//! request or reports the cluster's state needs the leader that is still there,
//! so it asks [`RaftPartition::current_leader`](super::RaftPartition::current_leader).

use std::time::Duration;

use openraft::{Instant as _, RaftMetrics, RaftTypeConfig, ServerState};

use crate::raft::RaftConfig;

/// How long a voter may hear nothing from its leader before the leader counts as
/// gone, in units of the maximum election timeout. A voter campaigns within that
/// time: after the leader's lease and one election timeout.
const SILENT_AFTER_ELECTION_TIMEOUTS: u32 = 2;

/// See [`SILENT_AFTER_ELECTION_TIMEOUTS`].
pub(crate) fn silent_after(election_timeout_max_ms: u64) -> Duration {
    Duration::from_millis(election_timeout_max_ms).saturating_mul(SILENT_AFTER_ELECTION_TIMEOUTS)
}

/// The leader `m` names, if it votes in the latest logged membership.
///
/// openraft 0.9 applied the voter check itself. 0.10 does not: a leader that handed
/// its vote to another member still names itself leader, and every follower names
/// it, until the new leader contacts them. A caller that announces or claims
/// leadership must not act on that, so nothing reads the `current_leader` field
/// of the metrics directly.
pub fn named_leader<C: RaftTypeConfig>(m: &RaftMetrics<C>) -> Option<C::NodeId> {
    let leader = m.current_leader.clone()?;
    m.membership_config
        .voter_ids()
        .any(|id| id == leader)
        .then_some(leader)
}

/// [`named_leader`], unless this member's core has shut down or failed.
pub fn running_leader(m: &RaftMetrics<RaftConfig>) -> Option<u64> {
    if m.state == ServerState::Shutdown || m.running_state.is_err() {
        return None;
    }
    named_leader(m)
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

    /// The observer hand-back: the leader keeps its seat as a learner while the
    /// vote is already with another member.
    #[test]
    fn a_leader_that_handed_its_vote_away_is_not_named() {
        for id in 0..3 {
            let mut m = metrics(id, Some(2));
            m.state = ServerState::Leader;
            assert_eq!(named_leader(&m), None, "member {id}");
            assert_eq!(running_leader(&m), None, "member {id}");
            m.current_leader = Some(0);
            assert_eq!(named_leader(&m), Some(0), "member {id}");
        }
    }

    /// Whether `line` reads the metrics field `current_leader` (not a method call,
    /// an assignment or a comment).
    fn reads_the_field(line: &str) -> bool {
        let code = line.split("//").next().unwrap_or_default();
        code.match_indices(".current_leader").any(|(at, name)| {
            let rest = code[at + name.len()..].trim_start();
            let assigns = rest.starts_with('=') && !rest.starts_with("==");
            let longer = rest.starts_with(|c: char| c == '(' || c == '_' || c.is_alphanumeric());
            !assigns && !longer
        })
    }

    fn production_sources(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("source directory") {
            let path = entry.expect("entry").path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.contains("test") {
                continue;
            }
            if path.is_dir() {
                production_sources(&path, out);
            } else if name.ends_with(".rs") {
                out.push(path);
            }
        }
    }

    /// Production code asks this module, never the raw metrics field.
    #[test]
    fn only_this_module_reads_the_raw_leader() {
        assert!(reads_the_field("if m.current_leader == Some(me) {"));
        assert!(reads_the_field("m.current_leader"));
        assert!(!reads_the_field("part.current_leader() == Some(me)"));
        assert!(!reads_the_field("m.current_leader = Some(1);"));

        let krate = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = Vec::new();
        for dir in [krate.join("src"), krate.join("../../src")] {
            production_sources(&dir, &mut files);
        }
        assert!(files.iter().any(|f| f.ends_with("src/main.rs")));
        let mut raw = Vec::new();
        for file in files.iter().filter(|f| !f.ends_with("live_leader.rs")) {
            let text = std::fs::read_to_string(file).expect("source file");
            for (i, line) in text.lines().enumerate() {
                if reads_the_field(line) {
                    raw.push(format!("{}:{}", file.display(), i + 1));
                }
            }
        }
        assert!(
            raw.is_empty(),
            "use named_leader or running_leader: {raw:#?}"
        );
    }
}
