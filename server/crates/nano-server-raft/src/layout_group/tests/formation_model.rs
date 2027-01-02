//! Every order of agree, empty and deliver steps while the group forms (#4840).
//!
//! The members are a few plain values, but each decision is the production one:
//! [`LayoutSettings::propose`], [`LayoutSettings::objection`] and
//! [`Genesis::majority_in`]. What the model adds is the rest, and it always allows
//! at least as much as the real group does:
//!
//! - **Agree.** A member that holds no record takes any it has no objection to.
//! - **Deliver.** A record that was ever made can reach any member at any time and
//!   any number of times, as an old `Hello` or an old answer to one. The proposer
//!   uses any answer that its present process got, however old, and asks again
//!   once it has them all (`LayoutGroup::make_record`).
//! - **Empty.** A member loses its directory and starts again with a new one.
//! - **Commit.** A member can start its Raft node once a majority has *ever* held
//!   the record, since what it knows can be that old. From then on each present
//!   holder acknowledges the record, and an acknowledgement counts even after its
//!   disk is lost. The record is committed when a majority of its voters
//!   acknowledged it.

use std::collections::{HashMap, HashSet};

use super::*;

/// How often a member was emptied. It names the member's present directory.
type Life = u8;

#[derive(Clone, PartialEq, Eq, Hash)]
struct State {
    lives: Vec<Life>,
    /// The record each member holds, an index into [`Model::records`].
    holds: Vec<Option<usize>>,
    /// The directory in which each member told the present process of the proposer
    /// that it holds no record.
    answers: Vec<Option<Life>>,
    /// Who gave the same answer again after all of `answers` were there.
    confirmed: BTreeSet<usize>,
    /// By record made so far: who ever held it, and who acknowledged it.
    made: BTreeMap<usize, (BTreeSet<u32>, BTreeSet<u32>)>,
}

struct Model {
    nodes: u32,
    observers: Vec<u32>,
    /// The lowest voting member.
    proposer: usize,
    /// All records made in any order.
    records: Vec<Genesis>,
    /// The record made from these directories.
    by_lives: HashMap<Vec<Life>, usize>,
    /// Whether a member with this directory agrees to this record.
    agrees: HashMap<(usize, usize, Life), bool>,
}

#[derive(Debug)]
struct Explored {
    records: usize,
    /// The most records committed in one order.
    committed: usize,
}

impl Model {
    fn new(nodes: u32, observers: &[u32]) -> Self {
        let proposer = (0..nodes).find(|m| !observers.contains(m)).unwrap();
        Self {
            nodes,
            observers: observers.to_vec(),
            proposer: proposer as usize,
            records: Vec::new(),
            by_lives: HashMap::new(),
            agrees: HashMap::new(),
        }
    }

    fn settings(&self, member: usize, life: Life) -> LayoutSettings {
        let mut settings = settings(self.nodes, &self.observers, member as u32);
        settings.directory_id = format!("dir-{member}-{life}");
        settings
    }

    fn agrees(&mut self, record: usize, member: usize, life: Life) -> bool {
        if let Some(&known) = self.agrees.get(&(record, member, life)) {
            return known;
        }
        let settings = self.settings(member, life);
        let agrees = settings.objection(&self.records[record]).is_none();
        self.agrees.insert((record, member, life), agrees);
        agrees
    }

    fn has_answers(&self, state: &State) -> bool {
        let mut others = state.answers.iter().enumerate();
        others.all(|(m, answer)| m == self.proposer || answer.is_some())
    }

    /// The record the proposer makes from the answers it has.
    fn propose(&mut self, state: &State) -> Option<usize> {
        let mut answers = state.answers.clone();
        answers[self.proposer] = Some(state.lives[self.proposer]);
        let complete: Option<Vec<Life>> = answers.iter().copied().collect();
        if let Some(&known) = complete.as_ref().and_then(|lives| self.by_lives.get(lives)) {
            return Some(known);
        }
        let hello = |member: usize, life| self.settings(member, life).hello(None, None);
        let hellos: Vec<Hello> = (0..answers.len())
            .filter(|&m| m != self.proposer)
            .filter_map(|m| Some(hello(m, answers[m]?)))
            .collect();
        let life = state.lives[self.proposer];
        let made = self
            .settings(self.proposer, life)
            .propose(&hello(self.proposer, life), &hellos);
        assert_eq!(made.is_ok(), complete.is_some(), "it needs every answer");
        self.records.push(made.ok()?);
        self.by_lives.insert(complete?, self.records.len() - 1);
        Some(self.records.len() - 1)
    }

    /// Everything that can happen next in `state`.
    fn next(&mut self, state: &State, losses: usize) -> Vec<State> {
        let mut all = Vec::new();
        let lost: usize = state.lives.iter().map(|&l| usize::from(l)).sum();
        let proposer_waits = state.holds[self.proposer].is_none();
        for m in 0..state.lives.len() {
            if state.holds[m].is_none() {
                for &record in state.made.keys() {
                    if self.agrees(record, m, state.lives[m]) {
                        let mut next = state.clone();
                        next.holds[m] = Some(record);
                        all.push(next);
                    }
                }
                if proposer_waits && m != self.proposer {
                    let mut next = state.clone();
                    if self.has_answers(state) && state.answers[m] == Some(state.lives[m]) {
                        next.confirmed.insert(m);
                    } else {
                        next.answers[m] = Some(state.lives[m]);
                        next.confirmed.clear();
                    }
                    all.push(next);
                }
            }
            if lost < losses {
                let mut next = state.clone();
                next.lives[m] += 1;
                next.holds[m] = None;
                if m == self.proposer {
                    next.answers.fill(None);
                    next.confirmed.clear();
                }
                all.push(next);
            }
        }
        if proposer_waits
            && let Some(record) = self.propose(state)
            && state.confirmed.len() + 1 == state.lives.len()
        {
            let mut next = state.clone();
            next.holds[self.proposer] = Some(record);
            all.push(next);
        }
        for next in &mut all {
            self.acknowledge(next);
        }
        all
    }

    /// Lets every member acknowledge what it can. Nothing depends on an
    /// acknowledgement but the commit, so giving each at once misses no order.
    fn acknowledge(&self, state: &mut State) {
        for (m, record) in (0u32..).zip(&state.holds) {
            if let Some(record) = record {
                state.made.entry(*record).or_default().0.insert(m);
            }
        }
        for (record, (ever, acknowledged)) in &mut state.made {
            if self.records[*record].majority_in(ever) {
                let holders = (0u32..).zip(&state.holds);
                acknowledged.extend(holders.filter(|(_, r)| **r == Some(*record)).map(|h| h.0));
            }
        }
        if state.holds[self.proposer].is_some() {
            // It asks nobody any more.
            state.answers.fill(None);
            state.confirmed.clear();
        }
    }

    fn committed(&self, state: &State) -> usize {
        let is_committed = |record: &usize, acknowledged: &BTreeSet<u32>| {
            let voters = &self.records[*record].layout_voters;
            let count = voters.iter().filter(|v| acknowledged.contains(v)).count();
            is_majority(count, voters.len())
        };
        let made = state.made.iter();
        made.filter(|(r, (_, acknowledged))| is_committed(r, acknowledged))
            .count()
    }

    /// Visits every state that at most `losses` emptied directories can give.
    fn explore(mut self, losses: usize) -> Explored {
        let n = self.nodes as usize;
        let start = State {
            lives: vec![0; n],
            holds: vec![None; n],
            answers: vec![None; n],
            confirmed: BTreeSet::new(),
            made: BTreeMap::new(),
        };
        let mut seen = HashSet::from([start.clone()]);
        let mut pending = vec![start];
        let mut committed = 0;
        while let Some(state) = pending.pop() {
            committed = committed.max(self.committed(&state));
            for next in self.next(&state, losses) {
                if seen.insert(next.clone()) {
                    pending.push(next);
                }
            }
        }
        Explored {
            records: self.records.len(),
            committed,
        }
    }
}

/// At most one record is committed in every order, while no more disks are lost
/// than the voters of the group can lose.
#[test]
fn at_most_one_record_is_committed_in_every_order() {
    for (nodes, observers, losses) in [
        (3, &[][..], 1),
        (4, &[0], 1),
        (4, &[], 1),
        (5, &[], 2),
        (6, &[], 2),
    ] {
        let explored = Model::new(nodes, observers).explore(losses);
        // More than one is made, so there was something to get wrong.
        assert!(explored.records > 1, "{nodes} members: {explored:?}");
        assert_eq!(explored.committed, 1, "{nodes} members: {explored:?}");
    }
}

/// The model can see a second commit: it takes the disks of a majority.
#[test]
fn losing_a_majority_of_the_disks_can_commit_a_second_record() {
    assert_eq!(Model::new(3, &[]).explore(2).committed, 2);
}
