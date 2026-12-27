//! The persisted cluster layout of ADR 0076, slice 1(a) (#4712, part of #4655).
//!
//! Placement is computed today ([`crate::cluster::Topology`]). ADR 0076 stores
//! it instead, as a versioned layout. This module holds the slice-1 shape of
//! that layout and two pure kernels:
//!
//! - [`genesis_placement`]: today's computed placement becomes version 1 of
//!   generation 1. Nothing moves. It is tied to `Topology` by an exhaustive
//!   equivalence test over every small cluster.
//! - [`may_start_on_layout`]: a node runs only on version 1 of the first
//!   generation without an excluded member (ADR 0076 section 7). This refusal
//!   must ship one release before the first layout change is possible.
//!
//! Both kernels take plain, dense inputs (no `Topology`, no maps, no strings)
//! and are total, so Kani proves them directly (`proofs` below). Nothing is
//! persisted or wired into startup yet: the layout group and the switch of
//! every placement question to the layout are later parts of #4655.

/// The generation of the first layout. A forced recovery (a later slice)
/// raises it; slice 1 never does.
pub const FIRST_GENERATION: u64 = 1;

/// The version `genesis_placement` produces: today's placement, unchanged.
pub const GENESIS_VERSION: u64 = 1;

/// Whether a member votes or only observes (ADR 0072).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberRole {
    /// May be a voter of a partition.
    Voting,
    /// A non-voting learner of every partition.
    Observer,
}

/// A member's lifecycle state (ADR 0076 section 1). Slice 1 only produces
/// `Active`; the other states exist so the start check can refuse them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[derive(Clone, Debug, PartialEq, Eq)]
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

/// Version 1 of generation 1 from today's settings: member `i` is an observer
/// iff `is_observer[i]`, `num_partitions` partitions, replication factor `rf`
/// (clamped to `[1, voters]` as `Topology::effective_rf` does).
///
/// Partition `p` gets the `rf` voting members starting at the
/// `p mod voters`-th one, in ascending id order and wrapping; the first is the
/// preferred leader and the only projector (today only the owner builds the
/// read model). Every observer is a learner of every partition.
///
/// Returns `None` when there is no voting member or no partition: settings a
/// layout can never describe. Pure and total.
pub fn genesis_placement(is_observer: &[bool], num_partitions: u32, rf: u32) -> Option<Layout> {
    let mut members: Vec<LayoutMember> = Vec::with_capacity(is_observer.len());
    let mut voting: Vec<u32> = Vec::new();
    let mut observers: Vec<u32> = Vec::new();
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
    let num_voting = voting.len();
    if num_voting == 0 || num_partitions == 0 {
        return None;
    }
    let rf = usize::try_from(rf)
        .unwrap_or(usize::MAX)
        .clamp(1, num_voting);
    let mut partitions: Vec<PartitionPlacement> = Vec::new();
    let mut p: u32 = 0;
    while p < num_partitions {
        let start = usize::try_from(p).ok()? % num_voting;
        let mut voters: Vec<u32> = Vec::with_capacity(rf);
        let mut k: usize = 0;
        while k < rf {
            // `start < num_voting` and `k < rf <= num_voting`, so the sum
            // cannot overflow; `checked_add` keeps the kernel total anyway.
            let idx = start.checked_add(k)? % num_voting;
            voters.push(*voting.get(idx)?);
            k += 1;
        }
        let preferred_leader = *voters.first()?;
        partitions.push(PartitionPlacement {
            voters,
            learners: observers.clone(),
            preferred_leader,
            projectors: vec![preferred_leader],
        });
        p += 1;
    }
    Some(Layout {
        generation: FIRST_GENERATION,
        version: GENESIS_VERSION,
        members,
        partitions,
    })
}

/// Whether this release may run on a stored layout (ADR 0076 section 7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartDecision {
    /// Version 1 of the first generation, no exclusion: run.
    Run,
    /// A forced recovery started a later generation.
    RefuseGeneration,
    /// The layout changed after version 1.
    RefuseChangedLayout,
    /// A member is excluded, which this release cannot enforce.
    RefuseExclusion,
}

/// The start check of slice 1: this release knows only version 1 of the first
/// generation without an excluded member, so it refuses any other layout
/// rather than compute a placement that may disagree with it. Pure and total.
pub fn may_start_on_layout(
    generation: u64,
    version: u64,
    excluded_members: usize,
) -> StartDecision {
    if generation != FIRST_GENERATION {
        StartDecision::RefuseGeneration
    } else if version != GENESIS_VERSION {
        StartDecision::RefuseChangedLayout
    } else if excluded_members != 0 {
        StartDecision::RefuseExclusion
    } else {
        StartDecision::Run
    }
}

impl Layout {
    /// Gathers the inputs of [`may_start_on_layout`] from this layout.
    pub fn start_decision(&self) -> StartDecision {
        let excluded = self
            .members
            .iter()
            .filter(|m| m.state == MemberState::Excluded)
            .count();
        may_start_on_layout(self.generation, self.version, excluded)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::Topology;

    fn topology(
        node_id: u32,
        num_nodes: u32,
        observers: Vec<u32>,
        parts: u64,
        rf: u32,
    ) -> Topology {
        Topology {
            node_id,
            peers: (0..num_nodes)
                .map(|i| format!("http://n{i}.example.com"))
                .collect(),
            num_partitions: parts,
            replication_factor: rf,
            observers,
        }
    }

    /// The evidence ADR 0076 assigns to `genesis_placement`: for every cluster
    /// of up to 5 nodes, every observer set that leaves a voter, 1..=6
    /// partitions and RF 0..=6, version 1 is exactly today's computed
    /// placement, on every node.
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
                                assert_eq!(pl.voters, t.replicas_of(p), "voters n={n} p={p}");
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

    #[test]
    fn may_start_on_layout_is_exact() {
        for generation in 0u64..=3 {
            for version in 0u64..=3 {
                for excluded in 0usize..=2 {
                    let d = may_start_on_layout(generation, version, excluded);
                    assert_eq!(
                        d == StartDecision::Run,
                        generation == 1 && version == 1 && excluded == 0
                    );
                }
            }
        }
        assert_eq!(
            may_start_on_layout(2, 1, 0),
            StartDecision::RefuseGeneration
        );
        assert_eq!(
            may_start_on_layout(1, 2, 0),
            StartDecision::RefuseChangedLayout
        );
        assert_eq!(may_start_on_layout(1, 1, 1), StartDecision::RefuseExclusion);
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

    /// `genesis_placement` is total and well formed on any cluster of up to 3
    /// members (any observer set), up to 3 partitions and any RF: every
    /// partition has `clamp(rf, 1, voters)` distinct voting voters, its
    /// preferred leader is its first voter and only projector, and its learners
    /// are exactly the observers. `None` only without a voter or a partition.
    #[kani::proof]
    #[kani::unwind(5)]
    fn genesis_placement_total_and_well_formed() {
        let n: usize = kani::any();
        kani::assume(n <= 3);
        let flags: [bool; 3] = kani::any();
        let is_observer = &flags[..n];
        let parts: u32 = kani::any();
        kani::assume(parts <= 3);
        let rf: u32 = kani::any();
        let num_voting = is_observer.iter().filter(|o| !**o).count();
        match genesis_placement(is_observer, parts, rf) {
            None => assert!(num_voting == 0 || parts == 0),
            Some(layout) => {
                assert!(num_voting > 0 && parts > 0);
                assert!(layout.start_decision() == StartDecision::Run);
                assert!(layout.partitions.len() == parts as usize);
                let want = (rf as usize).clamp(1, num_voting);
                for pl in &layout.partitions {
                    assert!(pl.voters.len() == want);
                    assert!(pl.voters.first() == Some(&pl.preferred_leader));
                    assert!(pl.projectors.len() == 1 && pl.projectors[0] == pl.preferred_leader);
                    for (a, v) in pl.voters.iter().enumerate() {
                        assert!((*v as usize) < n && !is_observer[*v as usize]);
                        for w in &pl.voters[a + 1..] {
                            assert!(v != w);
                        }
                    }
                    for l in &pl.learners {
                        assert!((*l as usize) < n && is_observer[*l as usize]);
                    }
                }
                kani::cover!(want == 2 && layout.partitions.len() == 2);
            }
        }
    }

    /// `may_start_on_layout` runs exactly on version 1 of the first generation
    /// with no excluded member.
    #[kani::proof]
    fn may_start_on_layout_runs_only_on_genesis() {
        let g: u64 = kani::any();
        let v: u64 = kani::any();
        let x: usize = kani::any();
        let d = may_start_on_layout(g, v, x);
        assert!((d == StartDecision::Run) == (g == 1 && v == 1 && x == 0));
        kani::cover!(d == StartDecision::Run);
        kani::cover!(d == StartDecision::RefuseExclusion);
    }
}
