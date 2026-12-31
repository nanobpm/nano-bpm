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

/// Whether observer `me` refuses replicated state (a snapshot, or appended
/// entries) whose latest membership has the voters `voters` (#4104 review).
/// Only a manual promotion, which builds its own group, makes an observer the
/// sole voter, so another node that says so is replaying the past: after a
/// hand-back the new voter may still hold the snapshot of the time the
/// observer was the sole voter. Installed on an empty member it would elect
/// itself beside the new voter. Total.
pub(crate) fn refuses_replayed_sole_vote(is_observer: bool, me: u64, voters: &[u64]) -> bool {
    is_observer && voters.len() == 1 && voters.first() == Some(&me)
}

/// How the sender guard fences a partition (#4312). Pure. `pinned`: a
/// completed adoption pins the partition; `adoption_pending`: an adoption of
/// another node's lineage was decided but not completed (its record may be
/// unwritten). Returns `(fenced, trust_members)`:
///
/// - pinned: fenced, and the receiver's own members are trusted (only the
///   adopted lineage can have written them);
/// - pending with no pin: the old core may still be running with the OLD
///   voting membership, so its members are NOT trusted: only the admitted
///   leader may send Vote/AppendEntries. Without this, a failed record write
///   left the old core free to help an old leader commit beside the
///   promoted lineage. This holds although the register already names the
///   promoted observer, so it is decided before the next case;
/// - neither, but the register names a promoted observer (`names_observer`):
///   fenced, members trusted (#4104). While a hand-back is in flight neither
///   the old leader nor the new voter holds a pin, and the joint
///   configuration disarms the generic lineage guard;
/// - none of them: not fenced.
pub(crate) fn fence_mode(
    pinned: bool,
    adoption_pending: bool,
    names_observer: bool,
) -> (bool, bool) {
    if pinned {
        return (true, true);
    }
    if adoption_pending {
        return (true, false);
    }
    (names_observer, names_observer)
}

/// Whether a core still on the OLD lineage must be suspended (#4312): sending
/// no RPC and accepting no proposal. Pure. [`fence_mode`] refuses what the old
/// lineage sends IN; this stops the old core itself from campaigning or
/// committing. True while an adoption is pending and the register names
/// another node; a pending self-promotion is not an adoption.
pub(crate) fn old_core_must_suspend(
    adoption_pending: bool,
    register_leader: Option<u64>,
    me: u64,
    no_leader: u64,
) -> bool {
    match register_leader {
        Some(leader) => adoption_pending && leader != me && leader != no_leader,
        None => false,
    }
}

/// Whether an install advances `p`'s pin to the promotion register
/// (#3704 review): an install that completes the adoption (`token_completes`,
/// a non-zero adoption token, i.e. the register is durably recorded) always
/// does. A fresh rebuild of an adopted receiver with a 0 token (its newer
/// adoption is NOT recorded) pins the register only when nothing is pinned
/// yet; an existing pin is the last COMPLETED adoption and must be kept, or a
/// duplicate announcement of the unrecorded register would take the
/// completed-adoption fast path and acknowledge without persisting it.
pub(crate) fn pin_advances(
    token_completes: bool,
    adopted_receiver: bool,
    already_pinned: bool,
) -> bool {
    token_completes || (adopted_receiver && !already_pinned)
}

/// The pin an installer sets BEFORE it publishes a receiver that completes
/// a pending adoption (#3704 review): the promotion `register` `(epoch,
/// leader)` when the install completes an adoption (`completes`: a non-zero
/// adoption token) of another node's lineage. `None` leaves the pin as it
/// is. Setting it before publication closes the window in which the empty
/// receiver would accept the old lineage.
pub(crate) fn pin_before_publish(
    completes: bool,
    register: Option<(u64, u64)>,
    me: u64,
    no_leader: u64,
) -> Option<(u64, u64)> {
    if !completes {
        return None;
    }
    match register {
        Some((epoch, leader)) if leader != me && leader != no_leader => Some((epoch, leader)),
        _ => None,
    }
}

/// The single leader the sender guard admits besides the receiver's
/// members (#4303 review). Pure. The promotion register and the receiver's
/// own adoption pin each name a `(epoch, leader)`; a hand-off reserved with
/// no prior promotion announcement pins the incumbent while the register is
/// absent or names another leader. Exactly one is authoritative: the winner
/// under [`crate::fence::wins`] (higher epoch, then the lower node id), so a
/// defeated leader can never seed the receiver with the wrong lineage.
pub(crate) fn admitted_leader(
    register: Option<(u64, u64)>,
    pin: Option<(u64, u64)>,
    no_leader: u64,
) -> Option<u64> {
    let register = register.filter(|(_, l)| *l != no_leader);
    let pin = pin.filter(|(_, l)| *l != no_leader);
    match (register, pin) {
        (Some((re, rl)), Some((pe, pl))) => {
            if crate::fence::wins(pe, pl, re, rl) {
                Some(rl)
            } else {
                Some(pl)
            }
        }
        (Some((_, rl)), None) => Some(rl),
        (None, Some((_, pl))) => Some(pl),
        (None, None) => None,
    }
}

/// Whether a durable hand-off receiver registered for `registered` (`None`:
/// unknown) may serve a hand-off from `incumbent` (#4303 review). Pure. An
/// unbound registration is accepted (it is dropped on a clean failure).
/// Applied to both the incumbent node and the offered lineage epoch.
pub(crate) fn receiver_bound_to(registered: Option<u64>, incumbent: u64) -> bool {
    registered.is_none_or(|r| r == incumbent)
}

/// Whether a fresh receiver rebuilt for a reserved hand-off target goes onto
/// an EMPTY durable log (#4303 review). Pure. Always, unless the node is a
/// durable voter (whose log is resumed, never discarded): a volatile
/// replacement could receive the vote the incumbent still has confirmed.
pub(crate) fn fresh_receiver_goes_durable(fresh: bool, durable_voter: bool) -> bool {
    fresh && !durable_voter
}

/// Whether this node is a leader-durable hand-off target whose replacement
/// receivers must be durable (#4303 review). Pure. A target is one with a
/// reserved adoption (or an unreadable record, fail closed) OR one that
/// confirmed a hand-off this process lifetime (`handoff_confirmed`): a
/// confirmation without an adoption record leaves no reservation on disk,
/// yet the incumbent may still move the vote using it.
pub(crate) fn is_durable_handoff_target(
    leader_durable: bool,
    reservation_recorded: bool,
    handoff_confirmed: bool,
) -> bool {
    leader_durable && (reservation_recorded || handoff_confirmed)
}

/// Whether a publisher may discard the adopted member's old voting log after
/// publishing a replacement (#4303 review). Pure. Only when the adoption
/// retired that log AND the replacement is volatile: a durable replacement
/// LIVES in the member directory (its old contents were discarded before it
/// was built), so a post-publish discard would delete the successor's log.
pub(crate) fn discard_old_log_after_publish(adopted: bool, replacement_durable: bool) -> bool {
    adopted && !replacement_durable
}

/// How a shutdown recovery rebuilds a partition (#3704 review):
/// `(fresh_receiver, voter_must_resume)`. A node that adopted another
/// lineage (`adopted_receiver`) is a receiver of it in every mode: it is
/// always rebuilt fresh and never resumes its old voting log, which would
/// restore the original voting membership. Otherwise a quorum voter resumes
/// its durable log and a disposable learner (`disposable`) rebuilds fresh
/// when another node leads. A node holding a voting role on a DURABLE log
/// (`durable_voter`: a hand-off target, #4303) is never disposable: it is
/// the lineage's durability point, so it resumes its log.
pub(crate) fn recovery_rebuild(
    adopted_receiver: bool,
    disposable: bool,
    i_own: bool,
    peer_leads: bool,
    durable_voter: bool,
) -> (bool, bool) {
    if adopted_receiver {
        return (true, false);
    }
    if durable_voter {
        return (false, true);
    }
    (!i_own || peer_leads, !disposable)
}

/// Whether a shutdown recovery must leave `p` down (#4280 review): a
/// non-adopted node that holds a VOTING role in the dead core's committed
/// membership (`voter`), in the mode where a follower is a disposable
/// learner, while that core ran on a VOLATILE log (`volatile`: a receiver
/// the hand-off or failover made the voter). Rebuilding it as an empty
/// receiver drops the group's voter, and resuming the durable member
/// directory resumes an empty or older lineage: there is nothing of the
/// voter's lineage to resume, so recovery fails closed. Pure.
pub(crate) fn volatile_voter_refuses_recovery(
    adopted_receiver: bool,
    disposable: bool,
    volatile: bool,
    voter: bool,
) -> bool {
    !adopted_receiver && disposable && volatile && voter
}

/// What the adoption record says about a partition, for [`pin_release`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordState {
    /// No entry: nothing fences the partition durably.
    Absent,
    /// A standing adoption (no hand-off reserved).
    Adopted,
    /// A hand-off reservation from the adopted incumbent is in flight.
    HandoffReserved,
    /// A hand-off reservation whose receiver is still being prepared (#4303
    /// review): the competing core may not be replaced yet, so its voting
    /// membership is no evidence and the fence always stays.
    HandoffPreparing,
    /// The record cannot be read: fail closed, as if adopted.
    Unreadable,
}

/// What to do with a set adopted-lineage pin (#4280 review). Pure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PinRelease {
    /// Keep the pin (and the record).
    Keep,
    /// This node holds a voting role but the record cannot be read: keep
    /// the pin and report failure, so the caller never leads on it.
    Refuse,
    /// This node holds a voting role and the record is absent or reserved
    /// for a hand-off: retire the entry durably FIRST (an absent entry
    /// repeats the directory barrier, so a retry after a failed fsync never
    /// skips it), then clear the pin.
    RetireThenRelease,
}

/// Decides [`PinRelease`] from the record state and whether this node holds
/// a voting role in the receiver's membership. Only the voting role ever
/// releases the pin, and only a reserved hand-off (never a standing
/// adoption) is retired by it. While a manual observer promotion has
/// `staged` the partition's lineage (its marker not committed yet), nothing
/// is released: the hold stays until the commit retires the adoption, so a
/// failed staging never discards a lineage that acknowledged writes.
pub(crate) fn pin_release(record: RecordState, voter: bool, staged: bool) -> PinRelease {
    if staged || record == RecordState::HandoffPreparing {
        return PinRelease::Keep;
    }
    match (record, voter) {
        (RecordState::Absent | RecordState::HandoffReserved, true) => PinRelease::RetireThenRelease,
        (RecordState::Unreadable, true) => PinRelease::Refuse,
        _ => PinRelease::Keep,
    }
}

/// Whether a leader-durable sole-voter election of a partition must wait
/// (#4303 review): a hand-off still being prepared (or an unreadable record,
/// fail closed) may leave the competing OLD-lineage core installed, so no
/// election may supersede the reservation. Pure.
pub(crate) fn sole_voter_election_blocked(record: RecordState) -> bool {
    matches!(
        record,
        RecordState::HandoffPreparing | RecordState::Unreadable
    )
}

/// Whether a core rebuilt by shutdown recovery is the durable hand-off
/// receiver of its partition (#4303 review): a fresh durable receiver built
/// for a reserved target, or the resumed log of a core that already was the
/// registered receiver. Pure.
pub(crate) fn recovered_core_is_handoff_receiver(
    fresh_durable: bool,
    resumed_log: bool,
    predecessor_was_receiver: bool,
) -> bool {
    fresh_durable || (resumed_log && predecessor_was_receiver)
}

#[cfg(test)]
mod tests {
    /// #4312: a pending (unrecorded) adoption fences the old membership.
    #[test]
    fn a_pending_adoption_distrusts_the_old_membership() {
        assert_eq!(fence_mode(false, false, false), (false, false));
        // #4104: a hand-back in flight fences by the register alone ...
        assert_eq!(fence_mode(false, false, true), (true, true));
        for names_observer in [false, true] {
            // ... which never makes a pending adoption trust the old members.
            assert_eq!(fence_mode(false, true, names_observer), (true, false));
            assert_eq!(fence_mode(true, false, names_observer), (true, true));
            assert_eq!(fence_mode(true, true, names_observer), (true, true));
        }
        // The old leader, a member of the old core, is refused while pending.
        let (fenced, trust) = fence_mode(false, true, true);
        let members: &[u64] = if trust { &[0, 1, 2] } else { &[] };
        assert!(refuses(fenced, Some(3), members, Some(0)));
        assert!(!refuses(fenced, Some(3), members, Some(3)));
    }

    #[test]
    fn only_a_pending_peer_adoption_suspends_the_old_core() {
        const NONE: u64 = u64::MAX;
        assert!(old_core_must_suspend(true, Some(3), 1, NONE));
        assert!(!old_core_must_suspend(false, Some(3), 1, NONE));
        // A pending self-promotion is not an adoption.
        assert!(!old_core_must_suspend(true, Some(1), 1, NONE));
        assert!(!old_core_must_suspend(true, Some(NONE), 1, NONE));
        assert!(!old_core_must_suspend(true, None, 1, NONE));
    }

    use super::{
        PinRelease, RecordState, admitted_leader, discard_old_log_after_publish, fence_mode,
        fresh_receiver_goes_durable, is_durable_handoff_target, old_core_must_suspend,
        pin_advances, pin_before_publish, pin_release, receiver_bound_to,
        recovered_core_is_handoff_receiver, recovery_rebuild, refuses, sole_voter_election_blocked,
        volatile_voter_refuses_recovery,
    };

    #[test]
    fn only_an_observer_told_it_is_the_sole_voter_refuses() {
        use super::refuses_replayed_sole_vote;
        assert!(refuses_replayed_sole_vote(true, 3, &[3]));
        assert!(!refuses_replayed_sole_vote(false, 3, &[3]));
        for voters in [&[][..], &[0][..], &[0, 3][..], &[3, 0][..]] {
            assert!(!refuses_replayed_sole_vote(true, 3, voters), "{voters:?}");
        }
    }

    /// #4280 review: only a non-adopted disposable-mode voter whose core ran
    /// on a volatile log is left down; every other shape recovers.
    #[test]
    fn a_volatile_sole_voter_is_never_rebuilt_as_an_empty_receiver() {
        for a in [false, true] {
            for d in [false, true] {
                for o in [false, true] {
                    for v in [false, true] {
                        assert_eq!(
                            volatile_voter_refuses_recovery(a, d, o, v),
                            !a && d && o && v
                        );
                    }
                }
            }
        }
        assert!(volatile_voter_refuses_recovery(false, true, true, true));
    }

    /// #4280 review: an accepted hand-off reservation alone (record retired,
    /// membership still empty) keeps the pin; only the voting role releases
    /// it, and a standing record never does.
    #[test]
    fn the_pin_is_released_only_once_this_node_is_a_voter() {
        use PinRelease::{Keep, Refuse, RetireThenRelease};
        use RecordState::{Absent, Adopted, HandoffReserved, Unreadable};
        assert_eq!(pin_release(Absent, false, false), Keep);
        // An absent entry still runs the retirement (its directory barrier).
        assert_eq!(pin_release(Absent, true, false), RetireThenRelease);
        // A standing adoption is never released by a voting role.
        assert_eq!(pin_release(Adopted, true, false), Keep);
        assert_eq!(pin_release(Adopted, false, false), Keep);
        // A reserved hand-off keeps the fence until the vote arrives.
        assert_eq!(pin_release(HandoffReserved, false, false), Keep);
        assert_eq!(pin_release(HandoffReserved, true, false), RetireThenRelease);
        // Fail closed on an unreadable record.
        assert_eq!(pin_release(Unreadable, true, false), Refuse);
        assert_eq!(pin_release(Unreadable, false, false), Keep);
        // #4303 review: a hand-off still being prepared never releases,
        // whatever the (possibly competing) core's membership says.
        for v in [false, true] {
            for st in [false, true] {
                assert_eq!(pin_release(RecordState::HandoffPreparing, v, st), Keep);
            }
        }
    }

    /// #4246 review: an inbound RPC during a manual observer promotion's
    /// staging never releases the pin (and so the proposal hold) of a staged
    /// partition, whatever the record says.
    #[test]
    fn a_staged_partition_never_releases_its_pin() {
        use RecordState::{Absent, Adopted, HandoffReserved, Unreadable};
        for r in [Absent, Adopted, HandoffReserved, Unreadable] {
            for v in [false, true] {
                assert_eq!(pin_release(r, v, true), PinRelease::Keep);
            }
        }
    }

    const NL: u64 = u64::MAX;

    /// Only an install that completes an adoption of another node's lineage
    /// pins the receiver, and it pins the register's adoption.
    #[test]
    fn a_completing_install_pins_before_publication() {
        assert_eq!(pin_before_publish(true, Some((5, 3)), 1, NL), Some((5, 3)));
        assert_eq!(pin_before_publish(false, Some((5, 3)), 1, NL), None);
        assert_eq!(pin_before_publish(true, Some((5, 1)), 1, NL), None);
        assert_eq!(pin_before_publish(true, Some((5, NL)), 1, NL), None);
        assert_eq!(pin_before_publish(true, None, 1, NL), None);
    }

    #[test]
    fn unrecorded_adoption_never_replaces_a_completed_pin() {
        // A completed install always advances the pin.
        assert!(pin_advances(true, false, true));
        assert!(pin_advances(true, true, true));
        // An adopted receiver with nothing pinned pins the register (fencing).
        assert!(pin_advances(false, true, false));
        // A completed adoption A stays pinned when newer B is unrecorded.
        assert!(!pin_advances(false, true, true));
        assert!(!pin_advances(false, false, false));
    }

    /// An adopted receiver is rebuilt fresh even as a quorum voter that owns
    /// the partition: resuming its durable log would restore the old voting
    /// membership. Everyone else keeps the voter/learner policy.
    #[test]
    fn an_adopted_receiver_never_resumes_its_voting_log() {
        for disposable in [false, true] {
            for i_own in [false, true] {
                for peer in [false, true] {
                    for durable_voter in [false, true] {
                        assert_eq!(
                            recovery_rebuild(true, disposable, i_own, peer, durable_voter),
                            (true, false)
                        );
                    }
                    assert_eq!(
                        recovery_rebuild(false, disposable, i_own, peer, false),
                        (!i_own || peer, !disposable)
                    );
                }
            }
        }
    }

    /// #4303 review: a reserved hand-off target's fresh receiver is durable,
    /// and a durable voter's log is never discarded for one.
    #[test]
    fn a_reserved_targets_fresh_receiver_is_durable() {
        assert!(fresh_receiver_goes_durable(true, false));
        assert!(!fresh_receiver_goes_durable(true, true));
        assert!(!fresh_receiver_goes_durable(false, false));
        assert!(!fresh_receiver_goes_durable(false, true));
    }

    /// #4303 review: a confirmed hand-off with no adoption record is still a
    /// durable target; only leader-durable mode has targets.
    #[test]
    fn durable_handoff_target_covers_confirmation_without_record() {
        assert!(is_durable_handoff_target(true, false, true));
        assert!(is_durable_handoff_target(true, true, false));
        assert!(is_durable_handoff_target(true, true, true));
        assert!(!is_durable_handoff_target(true, false, false));
        assert!(!is_durable_handoff_target(false, true, true));
    }

    /// #4303 review: a durable replacement's directory is never discarded
    /// after it is published.
    #[test]
    fn durable_replacement_is_never_discarded_after_publish() {
        assert!(discard_old_log_after_publish(true, false));
        assert!(!discard_old_log_after_publish(true, true));
        assert!(!discard_old_log_after_publish(false, false));
        assert!(!discard_old_log_after_publish(false, true));
    }

    /// #4303: a voter on a durable log (a hand-off target) resumes it in
    /// every mode, never rebuilt as an empty receiver that drops the voter.
    #[test]
    fn a_durable_voter_always_resumes_its_log() {
        for disposable in [false, true] {
            for i_own in [false, true] {
                for peer in [false, true] {
                    assert_eq!(
                        recovery_rebuild(false, disposable, i_own, peer, true),
                        (false, true)
                    );
                }
            }
        }
    }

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

    /// #4303 review: a hand-off pin with no (or an older) register admits
    /// the incumbent it names; a newer register keeps fencing it.
    #[test]
    fn a_handoff_pin_admits_its_incumbent_unless_a_newer_register_fences_it() {
        const NL: u64 = u64::MAX;
        assert_eq!(admitted_leader(None, Some((6, 3)), NL), Some(3));
        // #4303 review: exactly one leader, the `fence::wins` winner.
        assert_eq!(admitted_leader(Some((4, 1)), Some((6, 3)), NL), Some(3));
        assert_eq!(admitted_leader(Some((6, 1)), Some((6, 3)), NL), Some(1));
        assert_eq!(admitted_leader(Some((6, 3)), Some((6, 1)), NL), Some(1));
        assert_eq!(admitted_leader(Some((7, 1)), Some((6, 3)), NL), Some(1));
        assert_eq!(admitted_leader(Some((6, 3)), Some((6, 3)), NL), Some(3));
        assert_eq!(admitted_leader(None, Some((6, NL)), NL), None);
        assert_eq!(admitted_leader(Some((1, 1)), None, NL), Some(1));
        assert_eq!(admitted_leader(Some((1, NL)), Some((0, 2)), NL), Some(2));
        assert!(receiver_bound_to(Some(3), 3));
        assert!(!receiver_bound_to(Some(3), 1));
        assert!(receiver_bound_to(None, 1));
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

    /// #4303 review: no sole-voter election supersedes a hand-off still
    /// being prepared (or an unreadable record).
    #[test]
    fn sole_voter_election_waits_for_handoff_preparation() {
        use RecordState::*;
        assert!(sole_voter_election_blocked(HandoffPreparing));
        assert!(sole_voter_election_blocked(Unreadable));
        assert!(!sole_voter_election_blocked(Absent));
        assert!(!sole_voter_election_blocked(Adopted));
        assert!(!sole_voter_election_blocked(HandoffReserved));
    }

    /// #4303 review: shutdown recovery registers a fresh durable receiver
    /// and a resumed registered receiver, never a resumed old-lineage core.
    #[test]
    fn recovered_receivers_keep_their_handoff_registration() {
        for f in [false, true] {
            for r in [false, true] {
                for w in [false, true] {
                    assert_eq!(recovered_core_is_handoff_receiver(f, r, w), f || (r && w));
                }
            }
        }
    }
}
