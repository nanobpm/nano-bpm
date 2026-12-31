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
//! The other exception is a member that is still copying its leader's log
//! (#5040). Restarted empty after it handed the group over, it is sent the log
//! from the start, and until the batches reach the hand-off that log names it
//! as the only voter. Such a replayed membership says nothing about the group
//! today, so the leader is accepted, and the Raft core does not campaign from
//! it. The core decides which membership is replayed
//! (`RaftState::is_replaying_own_sole_vote` in the vendored openraft).
//!
//! A snapshot is judged by the membership it carries (#4854). After a hand-off
//! the new leader's newest snapshot can still name the previous leader as the
//! only voter. Once that node restarts as an empty receiver, installing it
//! would make it elect itself beside the leader. [`refuses_snapshot`] refuses
//! it; the leader replaces such a snapshot
//! (`RaftPartition::refresh_superseded_snapshot`) and its retry succeeds.
//!
//! [`refuses`] and [`refuses_snapshot`] are the pure decisions;
//! [`crate::raft_net::dispatch`] gathers their inputs.

/// Whether a member that is node `me`, whose effective voters are `voters`
/// and whose last committed membership's voters are `committed`, refuses a
/// Raft RPC sent by `sender` as leader or candidate. `replayed`: `voters` is an
/// old membership from a log the member is still copying.
pub fn refuses(
    me: u64,
    voters: &[u64],
    committed: &[u64],
    replayed: bool,
    sender: Option<u64>,
) -> bool {
    if replayed || voters.len() != 1 || voters[0] != me {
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

/// Whether node `me` refuses a snapshot sent by `sender` whose membership has
/// the voters `voters`: it names `me` as the only voter, which no other node
/// can lead.
pub fn refuses_snapshot(me: u64, voters: &[u64], sender: Option<u64>) -> bool {
    refuses(me, voters, &[], false, sender)
}

/// Whether the leader of a group whose committed voters are `committed` must
/// replace its newest snapshot, whose membership has the voters `snapshot`
/// (none: there is no snapshot).
pub fn snapshot_is_superseded(snapshot: &[u64], committed: &[u64]) -> bool {
    !snapshot.is_empty() && !committed.is_empty() && snapshot != committed
}

#[cfg(test)]
mod tests {
    use super::{refuses, refuses_snapshot, snapshot_is_superseded};

    /// #4854: the snapshot the previous sole voter must not install is one the
    /// new sole voter replaces, so the refusal always ends.
    #[test]
    fn a_refused_snapshot_is_one_its_leader_replaces() {
        for me in 0..3u64 {
            for leader in 0..3u64 {
                for voter in 0..3u64 {
                    let refused = refuses_snapshot(me, &[voter], Some(leader));
                    assert_eq!(refused, voter == me && leader != me);
                    if refused {
                        assert!(snapshot_is_superseded(&[voter], &[leader]));
                    }
                }
            }
            assert!(!refuses_snapshot(me, &[], Some(1)));
            assert!(!refuses_snapshot(me, &[0, 1, 2], Some(1)));
            assert!(!snapshot_is_superseded(&[], &[me]));
            assert!(!snapshot_is_superseded(&[me], &[me]));
        }
    }

    #[test]
    fn sole_voter_refuses_any_other_sender() {
        assert!(refuses(0, &[0], &[], false, Some(1)));
        assert!(refuses(0, &[0], &[0], false, Some(1)));
        assert!(!refuses(0, &[0], &[0], false, Some(0)));
        assert!(!refuses(0, &[0], &[0], false, None));
    }

    /// A hand-off to this node whose final membership entry is appended but
    /// not yet committed (its acknowledgement lost): the departing leader,
    /// still a committed voter, keeps reaching this node.
    #[test]
    fn departing_leader_of_an_uncommitted_hand_off_is_accepted() {
        assert!(!refuses(0, &[0], &[1, 0], false, Some(1)));
        assert!(!refuses(0, &[0], &[1], false, Some(1)));
        // A third node that is not in the committed membership is refused.
        assert!(refuses(0, &[0], &[1, 0], false, Some(2)));
    }

    #[test]
    fn other_memberships_accept_every_sender() {
        // A fresh receiver (no voters), a learner of another node's group,
        // a multi-voter group and a joint configuration during a hand-off.
        for voters in [&[][..], &[1][..], &[0, 1][..], &[0, 1, 2][..]] {
            for sender in [None, Some(0), Some(1), Some(2)] {
                assert!(
                    !refuses(0, voters, &[], false, sender),
                    "{voters:?} {sender:?}"
                );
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
                        assert_eq!(refuses(me, &voters, &committed, false, sender), expected);
                        assert!(!refuses(me, &voters, &committed, true, sender));
                    }
                }
            }
        }
    }
}
