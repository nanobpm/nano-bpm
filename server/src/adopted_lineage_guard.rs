//! Inbound Raft RPC guard for a receiver of an adopted lineage (#3704).
//!
//! A node that stepped down to a promoted observer's lineage hosts the
//! partition as a fresh receiver: an empty log and an EMPTY membership. The
//! generic lineage guard (`nano_server_raft::lineage_guard`) accepts every
//! sender while the membership is empty, so an original leader that never
//! adopted the promotion could reach the receiver, hand it the old voting
//! membership and re-form the old quorum beside the promoted observer.
//!
//! A receiver pinned to an adopted lineage therefore accepts a leader or
//! candidate only when it is:
//!
//! - the leader of the promotion register (the adopted leader at the
//!   adopted epoch, or the leader of a later promotion this node adopted:
//!   adopting a higher epoch moves the register first), or
//! - a voter of the membership the receiver already holds, which only the
//!   accepted lineage can have written (the lineage's own successors).
//!
//! [`refuses`] is the pure decision; the server gathers its inputs.

/// Whether a receiver refuses a Raft RPC sent by `sender` as leader or
/// candidate. `pinned`: the partition follows an adopted lineage;
/// `register_leader`: the leader of its promotion register; `members`: the
/// voters of the receiver's effective and committed memberships.
pub(crate) fn refuses(
    pinned: bool,
    register_leader: Option<u64>,
    members: &[u64],
    sender: Option<u64>,
) -> bool {
    if !pinned {
        return false;
    }
    let s = match sender {
        Some(s) => s,
        None => return false,
    };
    if register_leader == Some(s) {
        return false;
    }
    let mut i = 0;
    while i < members.len() {
        if members[i] == s {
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
    fn unpinned_partitions_accept_every_sender() {
        assert!(!refuses(false, Some(3), &[], Some(2)));
        assert!(!refuses(false, None, &[], Some(2)));
    }

    /// The restarted receiver's case: empty membership, so only the adopted
    /// leader gets through; the original leader of the old group is refused.
    #[test]
    fn empty_membership_accepts_only_the_adopted_leader() {
        assert!(!refuses(true, Some(3), &[], Some(3)));
        assert!(refuses(true, Some(3), &[], Some(0)));
        assert!(refuses(true, Some(3), &[], Some(2)));
        assert!(!refuses(true, Some(3), &[], None));
    }

    /// A later promotion this node adopted moved the register: its leader
    /// is accepted, the earlier adopted leader no longer leads by right.
    #[test]
    fn a_later_adopted_promotion_is_accepted() {
        assert!(!refuses(true, Some(4), &[], Some(4)));
        assert!(refuses(true, Some(4), &[], Some(1)));
    }

    /// A voter of the lineage's own membership (a successor leader of the
    /// adopted lineage) is accepted; a node outside it is not.
    #[test]
    fn a_member_of_the_adopted_lineage_is_accepted() {
        assert!(!refuses(true, Some(3), &[3, 1], Some(1)));
        assert!(refuses(true, Some(3), &[3, 1], Some(2)));
    }

    /// Exhaustive up to 4 nodes: refusal happens exactly when pinned and the
    /// sender is neither the register leader nor a member.
    #[test]
    fn exhaustive_small() {
        let sets: [&[u64]; 4] = [&[], &[0], &[1, 3], &[0, 1, 2]];
        for pinned in [false, true] {
            for reg in [None, Some(0), Some(1), Some(3)] {
                for m in sets {
                    for s in [None, Some(0), Some(1), Some(2), Some(3)] {
                        let expect = pinned && s.is_some_and(|s| reg != Some(s) && !m.contains(&s));
                        assert_eq!(
                            refuses(pinned, reg, m, s),
                            expect,
                            "{pinned} {reg:?} {m:?} {s:?}"
                        );
                    }
                }
            }
        }
    }
}
