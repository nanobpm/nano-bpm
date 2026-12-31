//! The stored layout change (#4337, ADR 0076 section 3): what a grow keeps in the
//! layout, and how each entry of the layout log changes it.
//!
//! Every member computes the same layout from the same entries. An entry that no
//! longer fits is refused and changes nothing: that is how a request of a deposed
//! runner, or one based on an old version, has no effect.

use nano_server_runtime::cluster_layout::{MemberRole, MemberState};
use nano_server_runtime::layout_change::{
    GrowProgress, GrowStep, next_cancel_step, next_grow_step,
};
use openraft::LogId;
use serde::{Deserialize, Serialize};

use super::{ClusterLayout, ClusterMember, GenesisMember, LayoutEntry};
use crate::raft::NodeId;

/// How many voting members a grow ends with.
pub(super) const GROWN_VOTERS: usize = 3;

/// The change in progress. There is at most one (C1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LayoutChange {
    /// The version of the layout that stored it. No other change has the same.
    pub id: u64,
    /// The members it adds.
    pub members: Vec<u32>,
    /// Those of them that follow the layout group.
    pub layout_followers: Vec<u32>,
    /// The step that may have sent requests, until it is finished.
    pub started: Option<StartedStep>,
    pub cancelled: bool,
    /// Whether each new member also gets a searchable copy.
    pub searchable: bool,
}

/// The start record of a step.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartedStep {
    pub step: GrowStep,
    /// The membership entry that the step's request expects to replace.
    pub expected: Option<LogId<NodeId>>,
}

/// The copies of a partition, as its Raft group has them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Copies {
    pub voters: Vec<u32>,
    pub learners: Vec<u32>,
}

fn add(ids: &mut Vec<u32>, id: u32) {
    if !ids.contains(&id) {
        ids.push(id);
        ids.sort_unstable();
    }
}

fn contains_all(ids: &[u32], wanted: &[u32]) -> bool {
    wanted.iter().all(|id| ids.contains(id))
}

/// The partition whose membership `step` may change.
fn membership_of(step: GrowStep) -> Option<usize> {
    match step {
        GrowStep::Follow { partition, .. }
        | GrowStep::Vote { partition }
        | GrowStep::Settle { partition }
        | GrowStep::Unfollow { partition, .. } => Some(partition),
        GrowStep::FollowLayout { .. }
        | GrowStep::VoteLayout
        | GrowStep::Project { .. }
        | GrowStep::Close => None,
    }
}

impl ClusterLayout {
    /// The next step of the change in progress, `None` without one.
    pub fn next_step(&self) -> Option<GrowStep> {
        let change = self.change.as_ref()?;
        let new = &change.members;
        let per_copy = |has: &dyn Fn(usize, u32) -> bool| -> Vec<bool> {
            (0..self.partitions.len())
                .flat_map(|p| new.iter().map(move |&m| (p, m)))
                .map(|(p, m)| has(p, m))
                .collect()
        };
        let place = |p: usize| self.partitions.get(p);
        let follows = per_copy(&|p, m| {
            place(p).is_some_and(|c| c.learners.contains(&m) || c.voters.contains(&m))
        });
        let projects = per_copy(&|p, m| {
            !change.searchable || place(p).is_some_and(|c| c.projectors.contains(&m))
        });
        let votes: Vec<bool> = self
            .partitions
            .iter()
            .map(|c| contains_all(&c.voters, new))
            .collect();
        let follows_layout: Vec<bool> = new
            .iter()
            .map(|m| change.layout_followers.contains(m))
            .collect();
        let done = GrowProgress {
            members: new.len(),
            follows_layout: &follows_layout,
            votes_layout: contains_all(&self.layout_voters, new),
            follows: &follows,
            votes: &votes,
            projects: &projects,
        };
        Some(if change.cancelled {
            // An unfollow belongs to the cancel, and its own entry closes it.
            let unsettled = change
                .started
                .filter(|s| !matches!(s.step, GrowStep::Unfollow { .. }))
                .and_then(|s| membership_of(s.step));
            next_cancel_step(&done, unsettled)
        } else {
            next_grow_step(&done)
        })
    }

    /// This layout after `entry`, as the next version. `Err` says why the entry
    /// changes nothing.
    pub(super) fn after(&self, entry: &LayoutEntry) -> Result<Self, String> {
        let mut next = self.clone();
        next.version = self
            .version
            .checked_add(1)
            .ok_or("the layout has no next version")?;
        match entry {
            LayoutEntry::Genesis(_) => return Err("the cluster has a layout already".into()),
            LayoutEntry::StartGrow {
                base_version,
                members,
                searchable,
            } => next.start_grow(*base_version, members, *searchable)?,
            LayoutEntry::StepStarted {
                change,
                started,
                replaces,
            } => {
                self.expect_step(*change, started.step)?;
                let running = next.running(*change)?;
                if running.started != *replaces {
                    return Err("another runner started the step meanwhile".into());
                }
                running.started = Some(*started);
            }
            LayoutEntry::StepFinished {
                change,
                step,
                copies,
            } => {
                self.expect_step(*change, *step)?;
                next.finish(*change, *step, copies.as_ref())?;
            }
            LayoutEntry::Cancel { change } => {
                let running = next.running(*change)?;
                if running.cancelled {
                    return Err("the change is cancelled already".into());
                }
                running.cancelled = true;
            }
        }
        Ok(next)
    }

    /// The members of a cancelled grow stay in the layout as joining ones, so a
    /// later grow must name the same ones.
    fn start_grow(
        &mut self,
        base_version: u64,
        new: &[GenesisMember],
        searchable: bool,
    ) -> Result<(), String> {
        if self.change.is_some() {
            return Err("another layout change is in progress".into());
        }
        if self.version.checked_sub(1) != Some(base_version) {
            return Err(format!(
                "the request is based on layout version {base_version}, and the layout is newer"
            ));
        }
        let first = |m: &ClusterMember| m.state != MemberState::Joining;
        let kept = self.members.split_off(self.members.partition_point(first));
        if self.members.len() != 1 || new.len().checked_add(1) != Some(GROWN_VOTERS) {
            return Err("only a cluster of one member can grow, and only to three".into());
        }
        let same = kept.len() == new.len()
            && kept
                .iter()
                .zip(new)
                .all(|(k, n)| k.directory_id == n.directory_id && k.address == n.address);
        if !kept.is_empty() && !same {
            return Err(
                "a new try to grow needs the same members, with the same data directories".into(),
            );
        }
        let mut ids = Vec::new();
        for member in new {
            let taken = self
                .members
                .iter()
                .any(|m| m.directory_id == member.directory_id || m.address == member.address);
            if taken || member.role != MemberRole::Voting {
                return Err(
                    "each new member needs its own address and data directory, and a \
                            vote"
                        .into(),
                );
            }
            let id = u32::try_from(self.members.len()).map_err(|e| e.to_string())?;
            ids.push(id);
            self.members.push(ClusterMember {
                id,
                address: member.address.clone(),
                role: member.role,
                state: MemberState::Joining,
                directory_id: member.directory_id.clone(),
            });
        }
        self.change = Some(LayoutChange {
            id: self.version,
            members: ids,
            layout_followers: Vec::new(),
            started: None,
            cancelled: false,
            searchable,
        });
        Ok(())
    }

    fn running(&mut self, id: u64) -> Result<&mut LayoutChange, String> {
        self.change
            .as_mut()
            .filter(|c| c.id == id)
            .ok_or_else(|| format!("layout change {id} is not in progress"))
    }

    fn expect_step(&self, change: u64, step: GrowStep) -> Result<(), String> {
        let current = self.change.as_ref().filter(|c| c.id == change);
        if current.is_some() && self.next_step() == Some(step) {
            Ok(())
        } else {
            Err(format!("{step:?} is not the next step of change {change}"))
        }
    }

    fn finish(
        &mut self,
        change: u64,
        step: GrowStep,
        copies: Option<&Copies>,
    ) -> Result<(), String> {
        let running = self.running(change)?;
        running.started = None;
        let new = running.members.clone();
        let cancelled = running.cancelled;
        let id_of = |member: usize| new.get(member).copied().ok_or("no such member");
        match step {
            GrowStep::FollowLayout { member } => {
                add(&mut running.layout_followers, id_of(member)?);
            }
            GrowStep::VoteLayout => {
                for &id in &new {
                    add(&mut self.layout_voters, id);
                }
            }
            GrowStep::Follow { partition, .. }
            | GrowStep::Vote { partition }
            | GrowStep::Settle { partition }
            | GrowStep::Unfollow { partition, .. } => {
                let copies = copies.ok_or("the step needs the copies of its partition")?;
                let place = self
                    .partitions
                    .get_mut(partition)
                    .ok_or("no such partition")?;
                if !copies.voters.contains(&place.preferred_leader) {
                    return Err("the preferred leader is no voter".into());
                }
                place.voters.clone_from(&copies.voters);
                place.learners.clone_from(&copies.learners);
                // The partition must show what the step was for, or the same step
                // would come next again.
                let holds = |id: u32| place.learners.contains(&id) || place.voters.contains(&id);
                let done = match step {
                    GrowStep::Follow { member, .. } => holds(id_of(member)?),
                    GrowStep::Vote { .. } => contains_all(&place.voters, &new),
                    GrowStep::Unfollow { member, .. } => !holds(id_of(member)?),
                    _ => true,
                };
                if !done {
                    return Err("the partition does not have the result of the step".into());
                }
            }
            GrowStep::Project { partition, member } => {
                let id = id_of(member)?;
                let place = self
                    .partitions
                    .get_mut(partition)
                    .ok_or("no such partition")?;
                add(&mut place.projectors, id);
            }
            GrowStep::Close => {
                if !cancelled {
                    for member in self.members.iter_mut().filter(|m| new.contains(&m.id)) {
                        member.state = MemberState::Active;
                    }
                    self.replication_factor =
                        u32::try_from(GROWN_VOTERS).map_err(|e| e.to_string())?;
                }
                self.change = None;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::record;
    use super::*;

    fn single() -> ClusterLayout {
        record(1).layout().unwrap()
    }

    fn start(base_version: u64) -> LayoutEntry {
        LayoutEntry::StartGrow {
            base_version,
            members: record(3).members[1..].to_vec(),
            searchable: true,
        }
    }

    fn started(change: u64, step: GrowStep) -> LayoutEntry {
        LayoutEntry::StepStarted {
            change,
            started: StartedStep {
                step,
                expected: None,
            },
            replaces: None,
        }
    }

    fn finished(layout: &ClusterLayout, step: GrowStep) -> LayoutEntry {
        let copies = membership_of(step).map(|p| {
            let place = &layout.partitions[p];
            let mut copies = Copies {
                voters: place.voters.clone(),
                learners: place.learners.clone(),
            };
            match step {
                GrowStep::Follow { member, .. } => add(&mut copies.learners, member as u32 + 1),
                GrowStep::Vote { .. } => {
                    copies.voters = vec![0, 1, 2];
                    copies.learners.clear();
                }
                GrowStep::Unfollow { member, .. } => {
                    copies.learners.retain(|id| *id != member as u32 + 1);
                }
                _ => {}
            }
            copies
        });
        LayoutEntry::StepFinished {
            change: layout.change.as_ref().unwrap().id,
            step,
            copies,
        }
    }

    #[test]
    fn a_grow_ends_with_three_of_everything() {
        let mut layout = single().after(&start(1)).unwrap();
        assert_eq!(layout.members[2].state, MemberState::Joining);
        while let Some(step) = layout.next_step() {
            layout = layout.after(&started(2, step)).unwrap();
            layout = layout.after(&finished(&layout, step)).unwrap();
        }
        assert_eq!(layout.replication_factor, 3);
        assert_eq!(layout.layout_voters, [0, 1, 2]);
        for m in &layout.members {
            assert_eq!(m.state, MemberState::Active);
        }
        for p in &layout.partitions {
            assert_eq!((p.voters.as_slice(), p.learners.len()), (&[0, 1, 2][..], 0));
            assert_eq!(
                (p.projectors.as_slice(), p.preferred_leader),
                (&[0, 1, 2][..], 0)
            );
        }
    }

    /// C1 and C3: only one change, from the current version, and nothing of a
    /// change that ended or of a step that is not next.
    #[test]
    fn an_entry_that_no_longer_fits_changes_nothing() {
        let first = single();
        first.after(&start(0)).unwrap_err();
        first.after(&LayoutEntry::Genesis(record(1))).unwrap_err();
        let layout = first.after(&start(1)).unwrap();
        layout.after(&start(2)).unwrap_err();
        let step = layout.next_step().unwrap();
        layout.after(&started(7, step)).unwrap_err();
        layout
            .after(&started(2, GrowStep::Vote { partition: 0 }))
            .unwrap_err();
        // A result the partition does not have is not a result.
        let mut at_follow = layout;
        while !matches!(at_follow.next_step(), Some(GrowStep::Follow { .. })) {
            let step = at_follow.next_step().unwrap();
            at_follow = at_follow.after(&finished(&at_follow, step)).unwrap();
        }
        let LayoutEntry::StepFinished { change, step, .. } =
            finished(&at_follow, at_follow.next_step().unwrap())
        else {
            unreachable!()
        };
        let copies = Some(Copies {
            voters: vec![0],
            learners: vec![],
        });
        at_follow
            .after(&LayoutEntry::StepFinished {
                change,
                step,
                copies,
            })
            .unwrap_err();
    }

    /// C3: a runner that was away must not put its old start record over a newer
    /// one. A cancel would then wait for the wrong request (`BlindStart` in
    /// formal/tla/raft/LayoutGrow.tla).
    #[test]
    fn a_start_record_replaces_only_the_one_its_runner_saw() {
        let layout = single().after(&start(1)).unwrap();
        let step = layout.next_step().unwrap();
        let newer = StartedStep {
            step,
            expected: Some(LogId::new(openraft::CommittedLeaderId::new(1, 0), 4)),
        };
        let begun = layout
            .after(&LayoutEntry::StepStarted {
                change: 2,
                started: newer,
                replaces: None,
            })
            .unwrap();
        begun.after(&started(2, step)).unwrap_err();
        assert_eq!(begun.change.unwrap().started, Some(newer));
    }

    /// From every step a cancel settles the partition of a started step first,
    /// keeps what votes, and leaves a layout from which nothing old applies.
    #[test]
    fn a_cancel_settles_the_started_step_and_closes() {
        let mut layout = single().after(&start(1)).unwrap();
        while let Some(step) = layout.next_step() {
            let begun = layout.after(&started(2, step)).unwrap();
            let mut ended = begun.after(&LayoutEntry::Cancel { change: 2 }).unwrap();
            ended.after(&LayoutEntry::Cancel { change: 2 }).unwrap_err();
            if let Some(partition) = membership_of(step) {
                assert_eq!(ended.next_step(), Some(GrowStep::Settle { partition }));
            }
            while let Some(undo) = ended.next_step() {
                let mut entry = started(2, undo);
                if let LayoutEntry::StepStarted { replaces, .. } = &mut entry {
                    *replaces = ended.change.as_ref().unwrap().started;
                }
                ended = ended.after(&entry).unwrap();
                assert_eq!(ended.next_step(), Some(undo));
                ended = ended.after(&finished(&ended, undo)).unwrap();
            }
            for p in &ended.partitions {
                assert!(p.learners.is_empty());
                assert!(p.voters == [0] || p.voters == [0, 1, 2]);
            }
            ended.after(&started(2, step)).unwrap_err();
            // The same members can try again, others cannot.
            let mut others = record(3).members[1..].to_vec();
            others[0].directory_id = "emptied".into();
            let other = LayoutEntry::StartGrow {
                base_version: ended.version,
                members: others,
                searchable: true,
            };
            ended.after(&other).unwrap_err();
            let mut again = ended.after(&start(ended.version)).unwrap();
            let id = again.change.as_ref().unwrap().id;
            while let Some(step) = again.next_step() {
                again = again.after(&started(id, step)).unwrap();
                again = again.after(&finished(&again, step)).unwrap();
            }
            assert_eq!((again.members.len(), again.replication_factor), (3, 3));
            layout = layout.after(&finished(&layout, step)).unwrap();
        }
    }
}
