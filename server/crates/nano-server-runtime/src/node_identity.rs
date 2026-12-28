//! Data directory identity (#4713, ADR 0076 sections 1 and 2): the two pure
//! decisions about it. The gateway binary reads and writes the file.
//!
//! - [`identity_at_start`]: may a node with this member id use this data
//!   directory, and must the identity be written first?
//! - [`may_vote`]: the identity part of invariant M3. A member votes only from
//!   the data directory the layout knows.
//!
//! The start check cannot see an **emptied** directory: it holds no identity,
//! so the start looks like a first one and writes a new directory id. Only
//! [`may_vote`], which compares that id with the layout's, tells them apart.
//! Nothing calls it yet: the layout, which stores the known identity, is a
//! later part of #4655.
//!
//! Both kernels take plain scalars and are total, so Kani proves them for
//! every input (`proofs` below).

/// Who a data directory belongs to. The ids are opaque 128-bit values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataDirIdentity {
    /// The cluster the directory was first used in.
    pub cluster_id: u128,
    /// The member it was first used by.
    pub member_id: u32,
    /// Random, new for every directory: an emptied or replaced directory of
    /// the same member gets another one.
    pub directory_id: u128,
}

/// What a start does with the identity in its data directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityStart {
    /// The directory belongs to this member, or needs no identity.
    Run,
    /// A clustered node without a stored identity: write one, then run.
    Record,
    /// The directory belongs to another member.
    RefuseOtherMember,
}

/// Decides [`IdentityStart`] from the stored member id, if any, the member id
/// the settings give, and whether the node has peers. A stored identity is
/// checked on a single node too: a cluster member's directory does not become
/// another member's when `NANOBPMN_NODES` is left out. Pure and total.
pub fn identity_at_start(stored: Option<u32>, configured: u32, clustered: bool) -> IdentityStart {
    match stored {
        Some(member) if member != configured => IdentityStart::RefuseOtherMember,
        Some(_) => IdentityStart::Run,
        None if clustered => IdentityStart::Record,
        None => IdentityStart::Run,
    }
}

/// Whether a member may vote, as far as its identity goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VoteDecision {
    Vote,
    /// The data directory holds no identity.
    RefuseUnrecorded,
    /// The layout knows no data directory for this member.
    RefuseUnknown,
    /// The directory belongs to another cluster.
    RefuseOtherCluster,
    /// The directory belongs to another member.
    RefuseOtherMember,
    /// The member is right but the directory is not the one the layout knows:
    /// it was emptied or replaced, so it may have forgotten acknowledged
    /// writes.
    RefuseOtherDirectory,
}

/// The identity part of M3: votes only when the identity `stored` in the data
/// directory is exactly the one the layout has `known` for this member. A
/// missing identity on either side refuses.
///
/// Not covered: an older copy of the right directory, which carries the right
/// identity (ADR 0076, open questions), and the log and lag parts of M3. Pure
/// and total.
pub fn may_vote(stored: Option<DataDirIdentity>, known: Option<DataDirIdentity>) -> VoteDecision {
    let Some(stored) = stored else {
        return VoteDecision::RefuseUnrecorded;
    };
    let Some(known) = known else {
        return VoteDecision::RefuseUnknown;
    };
    if stored.cluster_id != known.cluster_id {
        VoteDecision::RefuseOtherCluster
    } else if stored.member_id != known.member_id {
        VoteDecision::RefuseOtherMember
    } else if stored.directory_id != known.directory_id {
        VoteDecision::RefuseOtherDirectory
    } else {
        VoteDecision::Vote
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No identity, and every identity over three values per field.
    fn identities() -> Vec<Option<DataDirIdentity>> {
        let mut out = vec![None];
        for cluster_id in 0..3 {
            for member_id in 0..3 {
                for directory_id in 0..3 {
                    out.push(Some(DataDirIdentity {
                        cluster_id,
                        member_id,
                        directory_id,
                    }));
                }
            }
        }
        out
    }

    /// Every pair of small identities: a vote needs both, and all three ids
    /// equal. Each refusal names the first thing that differs.
    #[test]
    fn may_vote_is_exact() {
        let all = identities();
        let mut votes = 0;
        for &stored in &all {
            for &known in &all {
                let want = match (stored, known) {
                    (None, _) => VoteDecision::RefuseUnrecorded,
                    (_, None) => VoteDecision::RefuseUnknown,
                    (Some(s), Some(k)) if s == k => VoteDecision::Vote,
                    (Some(s), Some(k)) if s.cluster_id != k.cluster_id => {
                        VoteDecision::RefuseOtherCluster
                    }
                    (Some(s), Some(k)) if s.member_id != k.member_id => {
                        VoteDecision::RefuseOtherMember
                    }
                    _ => VoteDecision::RefuseOtherDirectory,
                };
                assert_eq!(may_vote(stored, known), want, "{stored:?} {known:?}");
                votes += u32::from(want == VoteDecision::Vote);
            }
        }
        assert_eq!(votes, 27);
    }

    #[test]
    fn identity_at_start_is_exact() {
        for configured in 0..3 {
            for clustered in [false, true] {
                let absent = if clustered {
                    IdentityStart::Record
                } else {
                    IdentityStart::Run
                };
                assert_eq!(identity_at_start(None, configured, clustered), absent);
                for member in 0..3 {
                    let want = if member == configured {
                        IdentityStart::Run
                    } else {
                        IdentityStart::RefuseOtherMember
                    };
                    assert_eq!(identity_at_start(Some(member), configured, clustered), want);
                }
            }
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_identity() -> Option<DataDirIdentity> {
        kani::any::<bool>().then(|| DataDirIdentity {
            cluster_id: kani::any(),
            member_id: kani::any(),
            directory_id: kani::any(),
        })
    }

    /// M3, identity part: `may_vote` never panics, and says yes exactly when
    /// both identities exist and all three ids are equal.
    #[kani::proof]
    fn may_vote_only_from_the_known_directory() {
        let stored = any_identity();
        let known = any_identity();
        let d = may_vote(stored, known);
        let same = match (stored, known) {
            (Some(s), Some(k)) => {
                s.cluster_id == k.cluster_id
                    && s.member_id == k.member_id
                    && s.directory_id == k.directory_id
            }
            _ => false,
        };
        assert!((d == VoteDecision::Vote) == same);
        kani::cover!(d == VoteDecision::Vote);
        kani::cover!(d == VoteDecision::RefuseOtherDirectory);
    }

    /// `identity_at_start` never panics, never runs on or overwrites another
    /// member's directory, and writes an identity exactly for a clustered node
    /// without one.
    #[kani::proof]
    fn identity_at_start_never_takes_another_members_directory() {
        let stored: Option<u32> = kani::any();
        let configured: u32 = kani::any();
        let clustered: bool = kani::any();
        let d = identity_at_start(stored, configured, clustered);
        let other = stored.is_some_and(|m| m != configured);
        assert!((d == IdentityStart::RefuseOtherMember) == other);
        assert!((d == IdentityStart::Record) == (stored.is_none() && clustered));
        kani::cover!(d == IdentityStart::RefuseOtherMember);
        kani::cover!(d == IdentityStart::Record);
    }
}
