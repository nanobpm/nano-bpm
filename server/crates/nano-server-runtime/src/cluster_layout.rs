//! The persisted cluster layout of ADR 0076, slice 1(a) (#4712, part of #4655).
//!
//! ADR 0076 stores where each partition is, as a versioned layout, and
//! [`crate::cluster::Topology`] answers from it. This module holds the slice-1 shape of
//! that layout and three pure kernels:
//!
//! - [`genesis_placement`]: the placement that was computed before there was a
//!   layout becomes version 1 of generation 1. Nothing moves: an exhaustive test
//!   ties it to the old formula over every small cluster.
//! - [`may_start_on_layout`]: a node runs only on the first generation without an
//!   excluded member (ADR 0076 section 7).
//! - [`first_layout_voters`]: who votes first in the Raft group that stores the
//!   layout (#4714, `nano-server-raft::layout_group`).
//!
//! The kernels take plain, dense inputs (no `Topology`, no maps, no strings)
//! and are total, so Kani proves them directly (`proofs` below).

/// The generation of the first layout. A forced recovery (a later slice)
/// raises it; slice 1 never does.
pub const FIRST_GENERATION: u64 = 1;

/// The version `genesis_placement` produces: today's placement, unchanged.
pub const GENESIS_VERSION: u64 = 1;

/// Whether a member votes or only observes (ADR 0072).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemberRole {
    /// May be a voter of a partition.
    Voting,
    /// A non-voting learner of every partition.
    Observer,
}

/// A member's lifecycle state (ADR 0076 section 1). Slice 1 only produces
/// `Active`; the other states exist so the start check can refuse them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemberState {
    Joining,
    Active,
    Draining,
    Excluded,
    Removed,
}

/// One member of the layout. Its id is today's index into `NANOBPMN_NODES`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LayoutMember {
    pub id: u32,
    pub role: MemberRole,
    pub state: MemberState,
}

/// Where one partition lives. The preferred leader and the projectors are
/// separate (ADR 0076 section 1), even though version 1 makes them agree.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionPlacement {
    /// Members allowed to vote (in `leader-durable` mode: to take over).
    pub voters: Vec<u32>,
    /// Non-voting members that follow the partition (observers).
    pub learners: Vec<u32>,
    /// The member that should lead when it can. Only a hint: a node leads
    /// because it won an election.
    pub preferred_leader: u32,
    /// Members that keep a searchable copy.
    pub projectors: Vec<u32>,
}

/// The slice-1 layout: header, members and per-partition placement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    pub generation: u64,
    pub version: u64,
    pub members: Vec<LayoutMember>,
    /// Indexed by partition id.
    pub partitions: Vec<PartitionPlacement>,
}

/// Which voting member (an index into the voting members in ascending id order)
/// is voter number `k` of partition `partition` in version 1: consecutive
/// members from `partition mod num_voting`, wrapping. `None` when `k` is not
/// below `num_voting`. Pure and total, on scalars only.
fn genesis_voter_slot(partition: u32, k: u32, num_voting: u32) -> Option<u32> {
    if k >= num_voting {
        return None;
    }
    let start = partition.checked_rem(num_voting)?;
    // `start + k` wrapped at `num_voting`, without a sum that could overflow.
    let before_wrap = num_voting.saturating_sub(start);
    if k < before_wrap {
        start.checked_add(k)
    } else {
        k.checked_sub(before_wrap)
    }
}

/// Where version 1 puts partition `partition`: the `rf` voting members (clamped
/// to `[1, voting.len()]` as `Topology::effective_rf` does) picked by
/// [`genesis_voter_slot`]. The first is the preferred leader and the only
/// projector (today only the owner builds the read model); every observer is a
/// learner. `None` without a voting member. Pure and total.
fn genesis_partition(
    voting: &[u32],
    observers: &[u32],
    partition: u32,
    rf: u32,
) -> Option<PartitionPlacement> {
    let num_voting = u32::try_from(voting.len()).ok()?;
    if num_voting == 0 {
        return None;
    }
    let rf = rf.clamp(1, num_voting);
    let mut voters: Vec<u32> = Vec::with_capacity(usize::try_from(rf).ok()?);
    let mut k: u32 = 0;
    while k < rf {
        let slot = usize::try_from(genesis_voter_slot(partition, k, num_voting)?).ok()?;
        voters.push(*voting.get(slot)?);
        k += 1;
    }
    let preferred_leader = *voters.first()?;
    Some(PartitionPlacement {
        voters,
        learners: observers.to_vec(),
        preferred_leader,
        projectors: vec![preferred_leader],
    })
}

/// Version 1 of generation 1 from today's settings: member `i` is an observer
/// iff `is_observer[i]`, `num_partitions` partitions, each placed by
/// [`genesis_partition`] with replication factor `rf`.
///
/// Returns `None` when there is no voting member or no partition: settings a
/// layout can never describe. Pure and total.
pub fn genesis_placement(is_observer: &[bool], num_partitions: u32, rf: u32) -> Option<Layout> {
    let mut members: Vec<LayoutMember> = Vec::with_capacity(is_observer.len());
    let mut voting: Vec<u32> = Vec::with_capacity(is_observer.len());
    let mut observers: Vec<u32> = Vec::with_capacity(is_observer.len());
    let mut i: usize = 0;
    while i < is_observer.len() {
        let id = u32::try_from(i).ok()?;
        let observer = is_observer.get(i).copied().unwrap_or(false);
        if observer {
            observers.push(id);
        } else {
            voting.push(id);
        }
        members.push(LayoutMember {
            id,
            role: if observer {
                MemberRole::Observer
            } else {
                MemberRole::Voting
            },
            state: MemberState::Active,
        });
        i += 1;
    }
    if voting.is_empty() || num_partitions == 0 {
        return None;
    }
    let mut partitions: Vec<PartitionPlacement> = Vec::new();
    let mut p: u32 = 0;
    while p < num_partitions {
        partitions.push(genesis_partition(&voting, &observers, p, rf)?);
        p += 1;
    }
    Some(Layout {
        generation: FIRST_GENERATION,
        version: GENESIS_VERSION,
        members,
        partitions,
    })
}

/// The layout group has at most this many voters (ADR 0076 section 2). Every
/// other member is a learner of it.
pub const MAX_LAYOUT_VOTERS: usize = 5;

/// One member's part in forming the layout group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LayoutStance {
    /// An observer: never a voter, and not counted in the majority.
    Observer,
    /// A voting member that takes part in forming the group.
    Agreed,
    /// A voting member that has not agreed (it is down, or on an old release).
    Silent,
    /// A voting member the operator excluded (a later slice). It still counts in
    /// the majority, but never votes.
    Excluded,
}

/// The first voters of the layout group. A fixed array, not a `Vec`: the heap
/// model alone takes the proof past its time box.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FirstVoters {
    ids: [u32; MAX_LAYOUT_VOTERS],
    len: usize,
}

impl FirstVoters {
    /// The voters, in ascending id order.
    pub fn as_slice(&self) -> &[u32] {
        self.ids.get(..self.len).unwrap_or(&self.ids)
    }
}

/// Whether `count` of `total` is a majority. Any two majorities share a member.
/// Pure and total.
pub fn is_majority(count: usize, total: usize) -> bool {
    count > total / 2
}

/// The first voters of the layout group: the lowest [`MAX_LAYOUT_VOTERS`] ids of
/// the voting members that agreed. Member `i` has stance `stances[i]`.
///
/// `None` unless the members that agreed are a majority of **all** voting
/// members, the silent and excluded ones included, so two groups can never form
/// (V1). Pure and total.
pub fn first_layout_voters(stances: &[LayoutStance]) -> Option<FirstVoters> {
    let mut voters = FirstVoters {
        ids: [0; MAX_LAYOUT_VOTERS],
        len: 0,
    };
    let mut voting: usize = 0;
    let mut agreed: usize = 0;
    let mut i: usize = 0;
    while i < stances.len() {
        match stances.get(i).copied()? {
            LayoutStance::Observer => {}
            LayoutStance::Silent | LayoutStance::Excluded => voting = voting.saturating_add(1),
            LayoutStance::Agreed => {
                voting = voting.saturating_add(1);
                agreed = agreed.saturating_add(1);
                if let Some(slot) = voters.ids.get_mut(voters.len) {
                    *slot = u32::try_from(i).ok()?;
                    voters.len = voters.len.saturating_add(1);
                }
            }
        }
        i += 1;
    }
    if is_majority(agreed, voting) {
        Some(voters)
    } else {
        None
    }
}

/// Whether this release may run on a stored layout (ADR 0076 section 7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartDecision {
    /// The first generation, no exclusion: run.
    Run,
    /// A forced recovery started a later generation.
    RefuseGeneration,
    /// A member is excluded, which this release cannot enforce.
    RefuseExclusion,
}

/// The start check: this release runs on every version of the first generation
/// without an excluded member (#4337). It cannot enforce the other layouts, so it
/// refuses them. The release before it runs only on version 1. Pure and total.
pub fn may_start_on_layout(generation: u64, excluded_members: usize) -> StartDecision {
    if generation != FIRST_GENERATION {
        StartDecision::RefuseGeneration
    } else if excluded_members != 0 {
        StartDecision::RefuseExclusion
    } else {
        StartDecision::Run
    }
}

impl Layout {
    /// Where the partitions are, with each joining member (#4337) as a learner of
    /// every partition it does not vote in: it hosts a member of each, so that a
    /// later step of the change opens nothing new on it.
    pub fn hosted_placement(&self) -> Vec<PartitionPlacement> {
        let mut partitions = self.partitions.clone();
        let joining = || {
            self.members
                .iter()
                .filter(|m| m.state == MemberState::Joining)
        };
        for place in &mut partitions {
            for m in joining() {
                if !place.voters.contains(&m.id) && !place.learners.contains(&m.id) {
                    place.learners.push(m.id);
                }
            }
            place.learners.sort_unstable();
        }
        partitions
    }

    /// Gathers the inputs of [`may_start_on_layout`] from this layout.
    pub fn start_decision(&self) -> StartDecision {
        let excluded = self
            .members
            .iter()
            .filter(|m| m.state == MemberState::Excluded)
            .count();
        may_start_on_layout(self.generation, excluded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{ClusterSettings, Topology};

    fn topology(
        node_id: u32,
        num_nodes: u32,
        observers: Vec<u32>,
        parts: u64,
        rf: u32,
    ) -> Topology {
        Topology::genesis(ClusterSettings {
            node_id,
            peers: (0..num_nodes)
                .map(|i| format!("http://n{i}.example.com"))
                .collect(),
            num_partitions: parts,
            replication_factor: rf,
            observers,
        })
    }

    /// The formula that placed partitions before there was a layout. Existing
    /// clusters have their data where it says, so version 1 must agree with it.
    fn old_replicas(num_nodes: u32, observers: &[u32], p: u64, rf: u32) -> Vec<u32> {
        let voters: Vec<u32> = (0..num_nodes).filter(|n| !observers.contains(n)).collect();
        let count = voters.len() as u64;
        (0..u64::from(rf).clamp(1, count))
            .map(|k| voters[((p + k) % count) as usize])
            .collect()
    }

    /// The evidence ADR 0076 assigns to `genesis_placement`: for every cluster
    /// of up to 5 nodes, every observer set that leaves a voter, 1..=6
    /// partitions and RF 0..=6, version 1 is exactly the old computed
    /// placement, and every node's `Topology` says the same.
    #[test]
    fn genesis_placement_equals_topology_for_all_small_clusters() {
        let mut checked = 0u32;
        for n in 1u32..=5 {
            for mask in 0u32..(1 << n) {
                let observers: Vec<u32> = (0..n).filter(|i| mask & (1 << i) != 0).collect();
                if observers.len() as u32 == n {
                    continue;
                }
                let is_observer: Vec<bool> = (0..n).map(|i| mask & (1 << i) != 0).collect();
                for parts in 1u32..=6 {
                    for rf in 0u32..=6 {
                        let layout = genesis_placement(&is_observer, parts, rf)
                            .unwrap_or_else(|| panic!("n={n} mask={mask} p={parts} rf={rf}"));
                        assert_eq!(layout.generation, FIRST_GENERATION);
                        assert_eq!(layout.version, GENESIS_VERSION);
                        assert_eq!(layout.start_decision(), StartDecision::Run);
                        assert_eq!(layout.partitions.len(), parts as usize);
                        for node in 0..n {
                            let t = topology(node, n, observers.clone(), u64::from(parts), rf);
                            for (m, member) in layout.members.iter().enumerate() {
                                assert_eq!(member.id, m as u32);
                                assert_eq!(
                                    member.role == MemberRole::Observer,
                                    t.is_observer(member.id)
                                );
                            }
                            for (p, pl) in layout.partitions.iter().enumerate() {
                                let p = p as u64;
                                let old = old_replicas(n, &observers, p, rf);
                                assert_eq!(pl.voters, old, "voters n={n} p={p}");
                                assert_eq!(pl.preferred_leader, old[0]);
                                assert_eq!(pl.learners, observers);
                                assert_eq!(pl.voters, t.replicas_of(p));
                                assert_eq!(pl.learners, t.learners_of(p));
                                assert_eq!(pl.preferred_leader, t.owner_of(p));
                                assert_eq!(pl.preferred_leader, t.leader_of(p));
                                assert_eq!(pl.projectors, vec![t.owner_of(p)]);
                            }
                            let hosted: Vec<u64> = (0..u64::from(parts))
                                .filter(|&p| {
                                    let pl = &layout.partitions[p as usize];
                                    pl.voters.contains(&node) || pl.learners.contains(&node)
                                })
                                .collect();
                            assert_eq!(hosted, t.hosted_partitions());
                            checked += 1;
                        }
                    }
                }
            }
        }
        assert!(checked > 0);
    }

    /// A single node (today `Topology::single`) maps to one voting member
    /// holding every partition.
    #[test]
    fn genesis_placement_of_a_single_node() {
        let t = Topology::single(3);
        let layout = genesis_placement(&[false], 3, 1).unwrap_or_else(|| panic!("single"));
        for p in 0..3u64 {
            assert_eq!(layout.partitions[p as usize].voters, t.replicas_of(p));
        }
    }

    #[test]
    fn genesis_placement_refuses_settings_no_layout_describes() {
        assert_eq!(genesis_placement(&[], 1, 1), None);
        assert_eq!(genesis_placement(&[true, true], 1, 1), None);
        assert_eq!(genesis_placement(&[false], 0, 1), None);
    }

    const STANCES: [LayoutStance; 4] = [
        LayoutStance::Observer,
        LayoutStance::Agreed,
        LayoutStance::Silent,
        LayoutStance::Excluded,
    ];

    fn voters_of(stances: &[LayoutStance]) -> Option<Vec<u32>> {
        first_layout_voters(stances).map(|v| v.as_slice().to_vec())
    }

    /// Every cluster of up to 7 members with every combination of stances.
    #[test]
    fn first_layout_voters_is_exact_for_all_small_clusters() {
        let mut formed = 0u32;
        for n in 0u32..=7 {
            for code in 0..4usize.pow(n) {
                let stances: Vec<LayoutStance> =
                    (0..n).map(|i| STANCES[code / 4usize.pow(i) % 4]).collect();
                let agreed: Vec<u32> = (0..n)
                    .filter(|&i| stances[i as usize] == LayoutStance::Agreed)
                    .collect();
                let voting = stances
                    .iter()
                    .filter(|&&s| s != LayoutStance::Observer)
                    .count();
                let want = (2 * agreed.len() > voting)
                    .then(|| agreed.iter().copied().take(5).collect::<Vec<_>>());
                assert_eq!(voters_of(&stances), want, "{stances:?}");
                formed += u32::from(want.is_some());
            }
        }
        assert!(formed > 0);
    }

    /// The example of ADR 0076 section 7: nine voting members, four of them dead.
    #[test]
    fn dead_members_never_take_a_layout_vote() {
        let mut stances = vec![LayoutStance::Excluded; 4];
        stances.extend([LayoutStance::Agreed; 5]);
        assert_eq!(voters_of(&stances), Some(vec![4, 5, 6, 7, 8]));
        stances[8] = LayoutStance::Silent;
        assert_eq!(voters_of(&stances), None);
    }

    #[test]
    fn may_start_on_layout_is_exact() {
        for generation in 0u64..=3 {
            for excluded in 0usize..=2 {
                let d = may_start_on_layout(generation, excluded);
                assert_eq!(d == StartDecision::Run, generation == 1 && excluded == 0);
            }
        }
        assert_eq!(may_start_on_layout(2, 0), StartDecision::RefuseGeneration);
        assert_eq!(may_start_on_layout(1, 1), StartDecision::RefuseExclusion);
    }

    #[test]
    fn an_excluded_member_refuses_the_start() {
        let mut layout =
            genesis_placement(&[false, false, false], 1, 3).unwrap_or_else(|| panic!("layout"));
        layout.members[2].state = MemberState::Excluded;
        assert_eq!(layout.start_decision(), StartDecision::RefuseExclusion);
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// `genesis_voter_slot` is total on all inputs, and for ANY partition id over
    /// up to 16 voting members: every `k` below the member count gives a member
    /// in range, two different `k` give different members (so a partition never
    /// lists a voter twice), and `k = 0`, the preferred leader, is `partition
    /// mod members`.
    #[kani::proof]
    fn genesis_voter_slots_are_distinct() {
        let partition: u32 = kani::any();
        let n: u32 = kani::any();
        let a: u32 = kani::any();
        let b: u32 = kani::any();
        let slot = genesis_voter_slot(partition, a, n);
        assert!(slot.is_some() == (a < n));
        kani::assume(n <= 16 && a < b && b < n);
        let (Some(sa), Some(sb)) = (slot, genesis_voter_slot(partition, b, n)) else {
            panic!("refused a voter below the member count");
        };
        assert!(sa < n && sb < n && sa != sb);
        assert!(a != 0 || sa == partition % n);
        kani::cover!(sb < sa);
        kani::cover!(sa < sb);
    }

    /// `genesis_placement` is total on any cluster of 2 members (any
    /// observer set), up to 2 partitions and any RF, and returns `None` exactly
    /// without a voting member or a partition. Which
    /// voters a partition gets is `genesis_voter_slots_are_distinct`.
    #[kani::proof]
    #[kani::unwind(4)]
    fn genesis_placement_is_total() {
        // One branch per partition count, as above.
        match kani::any::<u8>() {
            0 => check_genesis_placement(0),
            1 => check_genesis_placement(1),
            _ => check_genesis_placement(2),
        }
    }

    fn check_genesis_placement(parts: u32) {
        let flags: [bool; 2] = kani::any();
        let has_voter = !flags[0] || !flags[1];
        let layout = genesis_placement(&flags, parts, kani::any());
        assert!(layout.is_some() == (has_voter && parts > 0));
        if let Some(l) = &layout {
            assert!(l.generation == FIRST_GENERATION && l.version == GENESIS_VERSION);
            assert!(l.members.len() == 2 && l.partitions.len() == parts as usize);
        }
        kani::cover!(parts == 0 || layout.is_some());
        // Dropping the nested vectors adds nothing to the property.
        core::mem::forget(layout);
    }

    fn any_stance() -> LayoutStance {
        match kani::any::<u8>() {
            0 => LayoutStance::Observer,
            1 => LayoutStance::Agreed,
            2 => LayoutStance::Silent,
            _ => LayoutStance::Excluded,
        }
    }

    /// `first_layout_voters` on any cluster of 7 members: a voter is always a
    /// member that agreed (never an excluded, silent or observing one), listed
    /// once and in ascending order, at most five, and there is an answer exactly
    /// when those that agreed are a majority of all voting members (V1).
    #[kani::proof]
    #[kani::unwind(9)]
    fn first_layout_voters_only_from_an_agreeing_majority() {
        const N: usize = 7;
        let stances: [LayoutStance; N] = core::array::from_fn(|_| any_stance());
        let mut agreed = 0usize;
        let mut voting = 0usize;
        for s in stances {
            agreed += usize::from(s == LayoutStance::Agreed);
            voting += usize::from(s != LayoutStance::Observer);
        }
        let voters = first_layout_voters(&stances);
        assert!(voters.is_some() == (2 * agreed > voting));
        if let Some(v) = &voters {
            let v = v.as_slice();
            assert!(v.len() == agreed.min(MAX_LAYOUT_VOTERS));
            let i: usize = kani::any();
            kani::assume(i < v.len());
            assert!((v[i] as usize) < N && stances[v[i] as usize] == LayoutStance::Agreed);
            assert!(i == 0 || v[i - 1] < v[i]);
            kani::cover!(agreed > MAX_LAYOUT_VOTERS);
            kani::cover!(agreed < voting);
        } else {
            kani::cover!(agreed > 0);
        }
    }

    /// `may_start_on_layout` runs exactly on the first generation with no
    /// excluded member.
    #[kani::proof]
    fn may_start_on_layout_runs_only_on_the_first_generation() {
        let g: u64 = kani::any();
        let x: usize = kani::any();
        let d = may_start_on_layout(g, x);
        assert!((d == StartDecision::Run) == (g == 1 && x == 0));
        kani::cover!(d == StartDecision::Run);
        kani::cover!(d == StartDecision::RefuseExclusion);
    }
}
