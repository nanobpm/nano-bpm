//! Lineage guard for inbound Raft RPCs (#4105).
//!
//! Leader-durable promotion and reclaim form a FRESH single-voter Raft group
//! (a new lineage) on the promoting node, while the incumbent of the previous
//! lineage may still lead, at a higher term, a group that lists this node as
//! a learner. Raft RPCs carry no lineage, so the incumbent's AppendEntries
//! reach the fresh group. Their higher vote makes the fresh leader step down
//! to a node outside its membership, and their log ids, from another lineage
//! at indexes the fresh group has committed, break openraft's
//! `has_log_id` invariant (`Some(log_id) <= committed`).
//!
//! A group whose only voter is this node can never be led by another node:
//! only a voter can win an election, and every membership change of the group
//! is written by its leader, which is this node. So an RPC that names another
//! node as leader or candidate came from another lineage, and the receiver
//! refuses it before openraft sees it. Groups with several voters, or none
//! (a fresh receiver), are not affected.
//!
//! One exception: during a same-lineage hand-off (`change_voters_to([me])`)
//! this node's *effective* membership becomes `[me]` as soon as it appends
//! the final membership entry, while the departing leader legitimately
//! leads until that entry commits. A sender that is a voter of the last
//! *committed* membership is therefore accepted, so a lost acknowledgement
//! cannot stall the hand-off. A fresh lineage has no committed membership
//! naming another node, so the incumbent of a superseded lineage is still
//! refused.
//!
//! [`refuses`] is the pure decision; [`crate::raft_net::dispatch`] gathers
//! its inputs.

/// Whether a member that is node `me`, whose effective voters are `voters`
/// and whose last committed membership's voters are `committed`, refuses a
/// Raft RPC sent by `sender` as leader or candidate.
pub fn refuses(me: u64, voters: &[u64], committed: &[u64], sender: Option<u64>) -> bool {
    if voters.len() != 1 || voters[0] != me {
        return false;
    }
    let s = match sender {
        Some(s) => s,
        None => return false,
    };
    if s == me {
        return false;
    }
    let mut i = 0;
    while i < committed.len() {
        if committed[i] == s {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::refuses;

    #[test]
    fn sole_voter_refuses_any_other_sender() {
        assert!(refuses(0, &[0], &[], Some(1)));
        assert!(refuses(0, &[0], &[0], Some(1)));
        assert!(!refuses(0, &[0], &[0], Some(0)));
        assert!(!refuses(0, &[0], &[0], None));
    }

    /// A hand-off to this node whose final membership entry is appended but
    /// not yet committed (its acknowledgement lost): the departing leader,
    /// still a committed voter, keeps reaching this node.
    #[test]
    fn departing_leader_of_an_uncommitted_hand_off_is_accepted() {
        assert!(!refuses(0, &[0], &[1, 0], Some(1)));
        assert!(!refuses(0, &[0], &[1], Some(1)));
        // A third node that is not in the committed membership is refused.
        assert!(refuses(0, &[0], &[1, 0], Some(2)));
    }

    #[test]
    fn other_memberships_accept_every_sender() {
        // A fresh receiver (no voters), a learner of another node's group,
        // a multi-voter group and a joint configuration during a hand-off.
        for voters in [&[][..], &[1][..], &[0, 1][..], &[0, 1, 2][..]] {
            for sender in [None, Some(0), Some(1), Some(2)] {
                assert!(!refuses(0, voters, &[], sender), "{voters:?} {sender:?}");
            }
        }
    }

    /// Exhaustive up to 3 nodes: refusal happens exactly when this node is
    /// the sole effective voter and the sender is another node that is not a
    /// committed voter.
    #[test]
    fn refuses_exactly_a_foreign_sender_to_a_sole_voter() {
        for me in 0..3u64 {
            for mask in 0u8..8 {
                let voters: Vec<u64> = (0..3u64).filter(|n| mask & (1 << n) != 0).collect();
                for cmask in 0u8..8 {
                    let committed: Vec<u64> = (0..3u64).filter(|n| cmask & (1 << n) != 0).collect();
                    for sender in [None, Some(0), Some(1), Some(2)] {
                        let expected = voters == [me]
                            && sender.is_some_and(|s| s != me && !committed.contains(&s));
                        assert_eq!(refuses(me, &voters, &committed, sender), expected);
                    }
                }
            }
        }
    }
}
