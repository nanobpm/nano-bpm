//! Which step a layout change does next (#4337, ADR 0076 sections 3 and 5).
//!
//! A grow adds voting members to a running cluster. Its steps are never stored as
//! a list: [`next_grow_step`] derives the next one from what the layout says is
//! finished. So a runner that takes over after a crash continues at the same
//! step (C2), and the order is in one place.
//!
//! The kernels take dense inputs and are total. An exhaustive test covers every
//! input for two members and two partitions.

/// One step of a grow. `member` is an index into the members the change adds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum GrowStep {
    /// The member follows the layout group.
    FollowLayout { member: usize },
    /// All new members vote in the layout group.
    VoteLayout,
    /// The member has the partition's engine and follows its log (S1-S3).
    Follow { partition: usize, member: usize },
    /// All new members vote in the partition, in one change (S4). Never one by
    /// one: two voters stop when either is lost (M6).
    Vote { partition: usize },
    /// The member has a complete searchable copy of the partition (S5).
    Project { partition: usize, member: usize },
    /// After a cancel: the partition commits a newer membership entry, so a
    /// request that is still under way is refused (C3).
    Settle { partition: usize },
    /// After a cancel: the member no longer follows the partition.
    Unfollow { partition: usize, member: usize },
    /// Nothing is left: the change is closed.
    Close,
}

/// What of a grow is finished. `follows` and `projects` have one entry per
/// partition and new member, in rows of `members`.
#[derive(Clone, Copy, Debug)]
pub struct GrowProgress<'a> {
    /// How many members the change adds.
    pub members: usize,
    pub follows_layout: &'a [bool],
    pub votes_layout: bool,
    pub follows: &'a [bool],
    /// Per partition: whether all new members vote.
    pub votes: &'a [bool],
    pub projects: &'a [bool],
}

fn is_set(flags: &[bool], members: usize, partition: usize, member: usize) -> bool {
    partition
        .checked_mul(members)
        .and_then(|row| row.checked_add(member))
        .and_then(|i| flags.get(i))
        .copied()
        .unwrap_or(false)
}

/// The next step of a grow that was not cancelled. The layout group grows first,
/// so that the later steps can continue without the first node. Every partition
/// then gets its voters before any gets a searchable copy: from the vote on, a
/// lost disk loses no acknowledged write. Pure and total.
pub fn next_grow_step(done: &GrowProgress<'_>) -> GrowStep {
    let mut member = 0;
    while !done.votes_layout && member < done.members {
        if !is_set(done.follows_layout, done.members, 0, member) {
            return GrowStep::FollowLayout { member };
        }
        member += 1;
    }
    if !done.votes_layout {
        return GrowStep::VoteLayout;
    }
    let mut partition = 0;
    while partition < done.votes.len() {
        if !done.votes.get(partition).copied().unwrap_or(false) {
            let mut member = 0;
            while member < done.members {
                if !is_set(done.follows, done.members, partition, member) {
                    return GrowStep::Follow { partition, member };
                }
                member += 1;
            }
            return GrowStep::Vote { partition };
        }
        partition += 1;
    }
    let mut partition = 0;
    while partition < done.votes.len() {
        let mut member = 0;
        while member < done.members {
            if !is_set(done.projects, done.members, partition, member) {
                return GrowStep::Project { partition, member };
            }
            member += 1;
        }
        partition += 1;
    }
    GrowStep::Close
}

/// The next step of a cancelled grow. `unsettled` is the partition whose
/// membership a started step may still change. A partition that votes stays as it
/// is; the others lose the followers this change added. Pure and total.
pub fn next_cancel_step(done: &GrowProgress<'_>, unsettled: Option<usize>) -> GrowStep {
    if let Some(partition) = unsettled {
        return GrowStep::Settle { partition };
    }
    let mut partition = 0;
    while partition < done.votes.len() {
        if !done.votes.get(partition).copied().unwrap_or(false) {
            let mut member = 0;
            while member < done.members {
                if is_set(done.follows, done.members, partition, member) {
                    return GrowStep::Unfollow { partition, member };
                }
                member += 1;
            }
        }
        partition += 1;
    }
    GrowStep::Close
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct Done {
        members: usize,
        follows_layout: Vec<bool>,
        votes_layout: bool,
        follows: Vec<bool>,
        votes: Vec<bool>,
        projects: Vec<bool>,
    }

    impl Done {
        fn new(members: usize, partitions: usize) -> Self {
            Self {
                members,
                follows_layout: vec![false; members],
                votes_layout: false,
                follows: vec![false; members * partitions],
                votes: vec![false; partitions],
                projects: vec![false; members * partitions],
            }
        }

        fn view(&self) -> GrowProgress<'_> {
            GrowProgress {
                members: self.members,
                follows_layout: &self.follows_layout,
                votes_layout: self.votes_layout,
                follows: &self.follows,
                votes: &self.votes,
                projects: &self.projects,
            }
        }

        fn finish(&mut self, step: GrowStep) {
            let n = self.members;
            match step {
                GrowStep::FollowLayout { member } => self.follows_layout[member] = true,
                GrowStep::VoteLayout => {
                    assert!(self.follows_layout.iter().all(|f| *f));
                    self.votes_layout = true;
                }
                GrowStep::Follow { partition, member } => {
                    assert!(self.votes_layout, "the layout group grows first");
                    self.follows[partition * n + member] = true;
                }
                GrowStep::Vote { partition } => {
                    let row = &self.follows[partition * n..][..n];
                    assert!(row.iter().all(|f| *f), "a voter must follow first");
                    self.votes[partition] = true;
                }
                GrowStep::Project { partition, member } => {
                    assert!(self.votes.iter().all(|v| *v), "writes are safe first");
                    self.projects[partition * n + member] = true;
                }
                GrowStep::Unfollow { partition, member } => {
                    assert!(!self.votes[partition], "a voter is never removed");
                    self.follows[partition * n + member] = false;
                }
                GrowStep::Settle { .. } | GrowStep::Close => {}
            }
        }
    }

    /// Every small grow ends with all copies, and a cancel at any point ends too,
    /// with each partition either fully grown or without followers.
    #[test]
    fn every_grow_ends_and_can_be_cancelled_at_every_step() {
        for members in 1..=4 {
            for partitions in 1..=4 {
                let mut done = Done::new(members, partitions);
                let steps = 1 + members + partitions * (2 * members + 1);
                for left in (0..=steps).rev() {
                    let step = next_grow_step(&done.view());
                    let mut cancelled = done.clone();
                    let mut unsettled = match step {
                        GrowStep::Follow { partition, .. } | GrowStep::Vote { partition } => {
                            Some(partition)
                        }
                        _ => None,
                    };
                    for _ in 0..=1 + members * partitions {
                        match next_cancel_step(&cancelled.view(), unsettled) {
                            GrowStep::Settle { .. } => unsettled = None,
                            GrowStep::Close => break,
                            undo => cancelled.finish(undo),
                        }
                    }
                    let end = next_cancel_step(&cancelled.view(), unsettled);
                    assert_eq!(end, GrowStep::Close);
                    for (p, votes) in cancelled.votes.iter().enumerate() {
                        let row = &cancelled.follows[p * members..][..members];
                        assert!(row.iter().all(|f| f == votes));
                    }
                    assert_eq!(step == GrowStep::Close, left == 0);
                    done.finish(step);
                }
                assert!(done.projects.iter().all(|p| *p));
            }
        }
    }

    /// For two new members and two partitions, whatever is finished: no partition
    /// votes before its members follow, none projects before all vote, and a
    /// cancel never removes a voter. All 2^13 inputs.
    #[test]
    fn every_step_is_safe_whatever_is_finished() {
        for bits in 0u32..1 << 13 {
            let flags = |from: usize, n: usize| -> Vec<bool> {
                (from..from + n).map(|i| bits & (1 << i) != 0).collect()
            };
            let done = Done {
                members: 2,
                follows_layout: flags(0, 2),
                votes_layout: bits & (1 << 12) != 0,
                follows: flags(2, 4),
                votes: flags(6, 2),
                projects: flags(8, 4),
            };
            // `finish` checks the order.
            done.clone().finish(next_grow_step(&done.view()));
            if next_grow_step(&done.view()) == GrowStep::Close {
                assert!(done.votes.iter().chain(&done.projects).all(|d| *d));
            }
            done.clone().finish(next_cancel_step(&done.view(), None));
        }
    }
}
