//! Element instances that ended but are not projected yet
//! (<https://github.com/nanobpm/nano-bpm/issues/4957>).
//!
//! Hot state drops an element instance the moment it ends: only the read model
//! keeps it, built from the journal. A replica that installs a Raft snapshot
//! never sees the records in the gap, so the snapshot has to carry what ended
//! there. Only one member projects a partition, and any other may write the
//! snapshot, so the history travels in engine state rather than in a read model.
//!
//! Each replica of a Raft partition appends here from the applied events and
//! drops a record once the projecting member projected the Raft entry that ended
//! it, the same mark that lets it drop an ended instance's shell. A member whose
//! own read model is in memory keeps projected records too, since a restart
//! rebuilds that read model from this state. Dropping is replica-local in
//! timing, so this is no part of the state's identity: equality and the
//! consistency digests ignore it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::model::ElementId;
use crate::shared_map::{SharedMap, SharedQueue};
use crate::state::types::Key;

/// Most records kept, projected or not. Past it the oldest go, and a replica
/// that catches up from the snapshot falls back to what it knew without them.
pub const ENDED_ELEMENTS_CAP: usize = 1 << 18;

/// Most applied entries kept. Thinning them out leaves at most one per record
/// plus the [`RECENT_MARKS`] newest, so it runs once in many entries.
const MARKS_CAP: usize = 2 * ENDED_ELEMENTS_CAP;

/// Newest applied entries kept whether they ended anything or not: the
/// projecting member acknowledges the last entry it projected, by its identity.
const RECENT_MARKS: usize = ENDED_ELEMENTS_CAP / 2;

/// Most ended process instances kept before the first applied entry. They may
/// have ended in that entry, or the partition may never be replicated.
const UNREPLICATED_ENDS_CAP: usize = 1 << 12;

/// One ended element instance, as the read model reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EndedElement {
    pub instance_key: Key,
    /// The process instance that called this one, `0` for a root: deleting a
    /// tree's history finds the records of children that left hot state.
    #[cfg_attr(feature = "serde", serde(default))]
    pub parent_instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: ElementId,
    /// The enclosing scope's element instance, `0` for the root scope.
    #[cfg_attr(feature = "serde", serde(default))]
    pub scope: Key,
    /// The definition the instance ran when the element ended: a later
    /// migration does not move an ended element.
    pub process_id: String,
    #[cfg_attr(feature = "serde", serde(default))]
    pub process_definition_key: Key,
    /// `0` when the log does not say.
    #[cfg_attr(feature = "serde", serde(default))]
    pub started_at: u64,
    /// `0` when the log does not say.
    #[cfg_attr(feature = "serde", serde(default))]
    pub ended_at: u64,
    /// Completed, as opposed to terminated.
    pub completed: bool,
}

/// Identifies one applied Raft entry within this process. The index alone does
/// not: a partition that restarts on a new log, or adopts another log's
/// snapshot, counts other entries by the same index. The replication state
/// recorded with the entry names its term and chains its history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftEntryId {
    index: u64,
    state: u64,
}

impl RaftEntryId {
    /// The entry an [`Event::RaftEntryApplied`](crate::Event::RaftEntryApplied)
    /// record with this `index` and `raft_state` completes.
    pub fn new(index: u64, raft_state: &str) -> Self {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        raft_state.hash(&mut hasher);
        Self {
            index,
            state: hasher.finish(),
        }
    }
}

/// One applied entry, kept while records of it or an earlier one are here.
#[derive(Clone, Copy, Debug)]
struct Mark {
    entry: RaftEntryId,
    /// The entry's index, or, once the partition restarted on a new log, the
    /// index that log started at.
    index: u64,
    /// Records ever appended once the entry was applied.
    appended: u64,
}

/// The ended element instances kept here, oldest first. Serializes
/// as the plain sequence of its records.
#[derive(Clone, Debug, Default)]
pub struct EndedElements {
    /// By position: how many were appended before it.
    by_position: SharedMap<u64, EndedElement>,
    /// Records ever appended.
    appended: u64,
    /// Every record below this position is projected. Such a record is only
    /// here on a member that keeps them.
    projected: u64,
    /// The entries applied since the oldest unprojected record, oldest first.
    /// Past [`MARKS_CAP`], only those the records and new entries need.
    marks: SharedQueue<Mark>,
    last: Option<RaftEntryId>,
    /// Off until a Raft entry was applied: a partition that is not replicated
    /// installs no snapshots.
    recording: bool,
    /// The process instances that ended in the Raft entry being applied, until
    /// its instant is known (#4791). Before the first entry, the newest
    /// [`UNREPLICATED_ENDS_CAP`] that ended; after it, empty between entries.
    ended_instances: VecDeque<Key>,
}

impl EndedElements {
    /// The records, oldest first.
    pub fn iter(&self) -> impl Iterator<Item = &EndedElement> {
        self.by_position.values()
    }

    pub fn len(&self) -> usize {
        self.by_position.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_position.is_empty()
    }

    /// The position of the oldest record, or the next record's if there is none.
    pub fn start_position(&self) -> u64 {
        self.by_position
            .first_key_value()
            .map_or(self.appended, |(position, _)| *position)
    }

    /// The position the next record gets: every record is below it.
    pub fn end_position(&self) -> u64 {
        self.appended
    }

    pub(crate) fn is_recording(&self) -> bool {
        self.recording
    }

    /// A Raft entry begins. Before the first one, nothing noted so far ended in
    /// an entry: the partition was not replicated.
    pub(crate) fn begin_entry(&mut self) {
        if !self.recording {
            self.ended_instances.clear();
        }
    }

    /// The Raft entry being applied ended `instance`.
    pub(crate) fn note_ended_instance(&mut self, instance: Key) {
        if !self.recording && self.ended_instances.len() >= UNREPLICATED_ENDS_CAP {
            self.ended_instances.pop_front();
        }
        self.ended_instances.push_back(instance);
    }

    /// The process instances noted since the last call.
    pub(crate) fn take_ended_instances(&mut self) -> VecDeque<Key> {
        std::mem::take(&mut self.ended_instances)
    }

    pub(crate) fn push(&mut self, record: EndedElement) {
        if !self.recording {
            return;
        }
        self.by_position.insert(self.appended, record);
        self.appended = self.appended.saturating_add(1);
        if self.by_position.len() > ENDED_ELEMENTS_CAP {
            self.by_position.pop_first();
            self.settle();
        }
    }

    /// Attributes the records appended since the last call to the Raft entry
    /// `entry`. An index below the last one means the partition restarted on a
    /// new log, whose indices do not compare with the old ones: every record
    /// then counts as ended at that index, but keeps its entry's identity.
    pub(crate) fn applied(&mut self, entry: RaftEntryId) {
        self.recording = true;
        if self.last.is_some_and(|last| entry.index < last.index) {
            self.marks = self
                .marks
                .iter()
                .map(|mark| Mark {
                    index: entry.index,
                    ..*mark
                })
                .collect();
        }
        self.last = Some(entry);
        let appended = self.appended;
        let marked = self
            .marks
            .last()
            .is_some_and(|m| m.entry == entry && m.appended == appended);
        if self.projected == appended || marked {
            return;
        }
        self.marks.push_back(Mark {
            entry,
            index: entry.index,
            appended,
        });
        if self.marks.len() > MARKS_CAP {
            self.thin_marks();
        }
    }

    /// Forgets the entries that ended none of the records here, except the
    /// newest. Drops no record: only an exporter's acknowledgement says that
    /// one is projected. An acknowledgement of a forgotten entry is ignored, and
    /// a later one covers its records.
    fn thin_marks(&mut self) {
        let recent = self.marks.len().saturating_sub(RECENT_MARKS);
        let mut records = self.by_position.range(self.projected..).peekable();
        let mut kept = SharedQueue::default();
        for (at, mark) in self.marks.iter().enumerate() {
            let mut ended_some = false;
            while records.next_if(|(p, _)| **p < mark.appended).is_some() {
                ended_some = true;
            }
            if ended_some || at >= recent {
                kept.push_back(*mark);
            }
        }
        self.marks = kept;
    }

    /// Drops the records of the entries up to index `projected` of the current
    /// log, and any projected before.
    pub(crate) fn projected_through(&mut self, projected: u64) {
        let to = self
            .marks
            .iter()
            .take_while(|mark| mark.index <= projected)
            .last()
            .map_or(self.projected, |mark| mark.appended);
        self.project_to(to, false);
    }

    /// The records of `entry` and of every entry applied before it are
    /// projected: drops them, unless `keep`. Ignored for an entry not applied
    /// here since the oldest unprojected record.
    pub(crate) fn projected_entry(&mut self, entry: RaftEntryId, keep: bool) {
        let to = self
            .marks
            .iter()
            .find(|mark| mark.entry == entry)
            .map(|mark| mark.appended);
        if let Some(to) = to {
            self.project_to(to, keep);
        }
    }

    /// Every record is projected, and all are kept.
    pub(crate) fn all_projected(&mut self) {
        self.project_to(self.appended, true);
    }

    /// Drops the records of `instances` and of the instances they called:
    /// their history is deleted.
    pub(crate) fn delete_instances(&mut self, instances: &BTreeSet<Key>) {
        if self.by_position.is_empty() {
            return;
        }
        let mut called: BTreeMap<Key, BTreeSet<Key>> = BTreeMap::new();
        for record in self.by_position.values() {
            if record.parent_instance_key != 0 {
                called
                    .entry(record.parent_instance_key)
                    .or_default()
                    .insert(record.instance_key);
            }
        }
        let mut deleted = instances.clone();
        let mut open: Vec<Key> = instances.iter().copied().collect();
        while let Some(instance) = open.pop() {
            for child in called.remove(&instance).unwrap_or_default() {
                if deleted.insert(child) {
                    open.push(child);
                }
            }
        }
        self.by_position
            .retain(|_, record| !deleted.contains(&record.instance_key));
        self.settle();
    }

    /// Drops every record.
    pub(crate) fn clear(&mut self) {
        self.projected = self.appended;
        self.by_position.clear();
        self.marks.clear();
    }

    /// The Raft index of the oldest entry with an unprojected record.
    pub fn first_pending_index(&self) -> Option<u64> {
        self.marks.iter().next().map(|mark| mark.index)
    }

    /// The last entry applied: the records all belong to it or an earlier one.
    pub fn applied_entry(&self) -> Option<RaftEntryId> {
        self.last
    }

    /// The records below position `to` are projected. Drops every projected
    /// record, unless `keep`.
    fn project_to(&mut self, to: u64, keep: bool) {
        self.projected = self.projected.max(to);
        while !keep
            && self
                .by_position
                .first_key_value()
                .is_some_and(|(position, _)| *position < self.projected)
        {
            self.by_position.pop_first();
        }
        self.settle();
    }

    /// Moves the projected position to the oldest unprojected record, and drops
    /// the entries before it: they await nothing.
    fn settle(&mut self) {
        self.projected = self
            .by_position
            .range(self.projected..)
            .next()
            .map_or(self.appended, |(position, _)| *position);
        while self
            .marks
            .iter()
            .next()
            .is_some_and(|mark| mark.appended <= self.projected)
        {
            self.marks.pop_front();
        }
    }
}

/// Always equal: see the module documentation.
impl PartialEq for EndedElements {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for EndedElements {}

#[cfg(feature = "serde")]
impl serde::Serialize for EndedElements {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.by_position.values())
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for EndedElements {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let records: Vec<EndedElement> = serde::Deserialize::deserialize(d)?;
        Ok(Self {
            appended: records.len() as u64,
            by_position: (0..).zip(records).collect(),
            ..Self::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ended(key: Key) -> EndedElement {
        EndedElement {
            instance_key: 1,
            parent_instance_key: 0,
            element_instance_key: key,
            element_id: "t".into(),
            scope: 0,
            process_id: "p".into(),
            process_definition_key: 9,
            started_at: 1,
            ended_at: 2,
            completed: true,
        }
    }

    fn entry(index: u64) -> RaftEntryId {
        RaftEntryId::new(index, "")
    }

    fn keys(q: &EndedElements) -> Vec<Key> {
        q.iter().map(|r| r.element_instance_key).collect()
    }

    #[test]
    fn records_leave_with_the_entry_that_ended_them() {
        let mut q = EndedElements::default();
        q.push(ended(1));
        assert!(q.is_empty(), "not replicated: nothing is recorded");
        q.applied(entry(1));
        assert_eq!(q.first_pending_index(), None);
        q.push(ended(2));
        q.push(ended(3));
        q.applied(entry(4));
        q.applied(entry(5));
        q.push(ended(4));
        q.applied(entry(6));
        assert_eq!(q.first_pending_index(), Some(4));
        q.projected_through(3);
        assert_eq!(keys(&q), [2, 3, 4]);
        q.projected_through(5);
        assert_eq!(keys(&q), [4]);
        assert_eq!(q.first_pending_index(), Some(6));
        q.push(ended(5));
        q.projected_through(6);
        assert_eq!(keys(&q), [5], "its entry is not applied yet");
        q.applied(entry(7));
        assert_eq!(q.first_pending_index(), Some(7));
        q.clear();
        assert!(q.is_empty());
        q.push(ended(6));
        q.applied(entry(8));
        assert_eq!(q.first_pending_index(), Some(8));
    }

    /// #4791 review: the first entry may have ended instances, but a partition
    /// that never applies one must not pile them up.
    #[test]
    fn ended_instances_are_bounded_until_the_first_entry() {
        let many = UNREPLICATED_ENDS_CAP as Key + 2;
        let mut q = EndedElements::default();
        (0..many).for_each(|key| q.note_ended_instance(key));
        assert!(q.take_ended_instances().into_iter().eq(2..many));
        q.note_ended_instance(1);
        q.begin_entry();
        assert!(q.take_ended_instances().is_empty(), "ended unreplicated");
        q.applied(entry(1));
        q.begin_entry();
        (0..many).for_each(|key| q.note_ended_instance(key));
        assert!(q.take_ended_instances().into_iter().eq(0..many));
    }

    #[test]
    fn a_restarted_log_restamps_older_records() {
        let mut q = EndedElements::default();
        q.applied(entry(50));
        q.push(ended(1));
        q.applied(entry(51));
        q.applied(entry(2));
        assert_eq!(q.first_pending_index(), Some(2));
        q.projected_through(1);
        assert_eq!(keys(&q), [1]);
        q.projected_through(2);
        assert!(q.is_empty());
    }

    /// #5018 review: a late acknowledgement of the old log's entry 2 says
    /// nothing about the new log's entry 2, nor about the old entry 50.
    #[test]
    fn a_late_acknowledgement_from_the_old_log_keeps_newer_records() {
        let old = |index| RaftEntryId::new(index, "old");
        let new = |index| RaftEntryId::new(index, "new");
        let mut q = EndedElements::default();
        q.applied(old(1));
        q.push(ended(1));
        q.applied(old(2));
        q.projected_entry(old(2), false);
        assert!(q.is_empty());
        q.push(ended(2));
        q.applied(old(50));
        q.push(ended(3));
        q.applied(new(2));
        q.projected_entry(old(2), false);
        assert_eq!(keys(&q), [2, 3]);
        assert_eq!(q.first_pending_index(), Some(2));
        q.projected_entry(old(50), false);
        assert_eq!(keys(&q), [3], "the old log's own records still leave");
        q.projected_entry(new(2), false);
        assert!(q.is_empty());
    }

    /// #5018 review: a kept record is projected, so it holds no entry back, and
    /// it leaves once a member that does not keep them learns the mark.
    #[test]
    fn a_kept_record_holds_no_entry_back() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(1));
        q.applied(entry(2));
        q.all_projected();
        assert_eq!((keys(&q), q.first_pending_index()), (vec![1], None));
        q.applied(entry(3));
        assert_eq!(q.first_pending_index(), None, "entry 3 ended nothing");
        q.push(ended(2));
        q.applied(entry(4));
        assert_eq!(q.first_pending_index(), Some(4));
        q.projected_entry(entry(4), true);
        assert_eq!((keys(&q), q.first_pending_index()), (vec![1, 2], None));
        q.push(ended(3));
        q.applied(entry(5));
        q.projected_through(4);
        assert_eq!((keys(&q), q.first_pending_index()), (vec![3], Some(5)));
    }

    /// #5018 review: the records left keep the entry that ended them, and an
    /// entry left without any holds nothing back. A called instance goes with
    /// its caller even once neither is in hot state.
    #[test]
    fn a_deleted_tree_leaves_the_other_records_and_their_entries() {
        let of = |instance_key, parent_instance_key, key| EndedElement {
            instance_key,
            parent_instance_key,
            ..ended(key)
        };
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(of(12, 11, 1));
        q.push(of(11, 10, 2));
        q.applied(entry(2));
        q.push(of(20, 0, 3));
        q.push(of(10, 0, 4));
        q.applied(entry(3));
        q.push(of(21, 20, 5));
        q.applied(entry(4));
        q.delete_instances(&[10].into());
        assert_eq!((keys(&q), q.first_pending_index()), (vec![3, 5], Some(3)));
        q.projected_entry(entry(3), false);
        assert_eq!((keys(&q), q.first_pending_index()), (vec![5], Some(4)));
        q.delete_instances(&[20].into());
        assert_eq!((keys(&q), q.first_pending_index()), (vec![], None));
        q.push(of(30, 0, 6));
        q.applied(entry(5));
        assert_eq!(q.first_pending_index(), Some(5));
    }

    /// The exporter acknowledges its last entry, which may have ended nothing.
    #[test]
    fn an_entry_without_records_acknowledges_the_earlier_ones() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(1));
        q.applied(entry(2));
        q.applied(entry(3));
        q.projected_entry(entry(3), false);
        assert!(q.is_empty());
        assert_eq!(q.first_pending_index(), None);
    }

    /// #5018 review: entries that end nothing neither pile up behind a stalled
    /// projection nor drop what it has not projected.
    #[test]
    fn a_stalled_projection_keeps_its_records_and_bounds_the_entries() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(1));
        q.applied(entry(2));
        let second = 2 * ENDED_ELEMENTS_CAP as u64;
        let last = 2 * second;
        for index in 3..=last {
            if index == second {
                q.push(ended(2));
            }
            q.applied(entry(index));
            assert!(q.marks.len() <= MARKS_CAP);
        }
        assert_eq!(keys(&q), [1, 2]);
        assert_eq!(q.first_pending_index(), Some(2));
        let mut other = q.clone();
        other.projected_through(1);
        assert_eq!(keys(&other), [1, 2]);
        other.projected_through(second - 1);
        assert_eq!(keys(&other), [2]);
        assert_eq!(other.first_pending_index(), Some(second));
        other.projected_through(second);
        assert!(other.is_empty() && other.marks.is_empty());

        q.projected_entry(entry(2), false);
        assert_eq!(keys(&q), [2], "the entry that ended it is still known");
        q.projected_entry(entry(last - 1), false);
        assert!(q.is_empty() && q.marks.is_empty());
    }

    /// The entries whose records were all deleted are not needed either.
    #[test]
    fn entries_without_remaining_records_are_thinned_out() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(1));
        q.applied(entry(2));
        for index in 3..=MARKS_CAP as u64 + 2 {
            q.push(EndedElement {
                instance_key: 2,
                ..ended(index)
            });
            q.applied(entry(index));
            q.delete_instances(&[2].into());
        }
        assert!(q.marks.len() < MARKS_CAP);
        assert_eq!((keys(&q), q.first_pending_index()), (vec![1], Some(2)));
    }

    #[test]
    fn the_oldest_records_go_past_the_cap() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(0));
        q.applied(entry(2));
        for key in 1..=ENDED_ELEMENTS_CAP as Key {
            q.push(ended(key));
        }
        q.applied(entry(3));
        assert_eq!(q.len(), ENDED_ELEMENTS_CAP);
        assert_eq!(keys(&q)[0], 1);
        assert_eq!(q.first_pending_index(), Some(3), "entry 2 has none left");
        q.projected_through(3);
        assert!(q.is_empty());
    }

    /// A loaded snapshot does not name the entries: its own applied index
    /// covers them all.
    #[cfg(feature = "serde")]
    #[test]
    fn loaded_records_belong_to_the_snapshots_index() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(1));
        q.applied(entry(2));
        let json = serde_json::to_string(&q).unwrap();
        assert!(json.starts_with('['), "a plain sequence: {json}");
        let mut back: EndedElements = serde_json::from_str(&json).unwrap();
        back.applied(entry(9));
        assert_eq!(keys(&back), [1]);
        back.projected_through(8);
        assert_eq!(keys(&back), [1]);
        back.projected_through(9);
        assert!(back.is_empty());
    }
}
