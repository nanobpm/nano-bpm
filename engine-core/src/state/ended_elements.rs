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
//! it, the same mark that lets it drop an ended instance's shell. Dropping is
//! replica-local in timing, so this is no part of the state's identity: equality
//! and the consistency digests ignore it.

use crate::model::ElementId;
use crate::shared_map::SharedQueue;
use crate::state::types::Key;

/// Most records kept while the projecting member does not advance. Past it the
/// oldest go, and a replica that catches up from the snapshot falls back to
/// what it knew without them.
pub const ENDED_ELEMENTS_CAP: usize = 1 << 18;

/// One ended element instance, as the read model reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EndedElement {
    pub instance_key: Key,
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

/// The ended element instances awaiting projection, oldest first. Serializes
/// as the plain sequence of its records.
#[derive(Clone, Debug, Default)]
pub struct EndedElements {
    records: SharedQueue<EndedElement>,
    /// Records dropped from the front so far.
    dropped: u64,
    /// The entries applied since the oldest record here, oldest first.
    marks: SharedQueue<Mark>,
    last: Option<RaftEntryId>,
    /// Off until a Raft entry was applied: a partition that is not replicated
    /// installs no snapshots.
    recording: bool,
}

impl EndedElements {
    /// The records, oldest first.
    pub fn iter(&self) -> impl Iterator<Item = &EndedElement> {
        self.records.iter()
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub(crate) fn is_recording(&self) -> bool {
        self.recording
    }

    pub(crate) fn push(&mut self, record: EndedElement) {
        if !self.recording {
            return;
        }
        self.records.push_back(record);
        if self.records.len() > ENDED_ELEMENTS_CAP {
            self.drop_to(self.dropped.saturating_add(1));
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
        let appended = self.appended();
        let marked = self
            .marks
            .last()
            .is_some_and(|m| m.entry == entry && m.appended == appended);
        if self.records.is_empty() || marked {
            return;
        }
        self.marks.push_back(Mark {
            entry,
            index: entry.index,
            appended,
        });
        if self.marks.len() > ENDED_ELEMENTS_CAP {
            if let Some(oldest) = self.marks.pop_front() {
                self.drop_to(oldest.appended);
            }
        }
    }

    /// Drops the records of the entries up to index `projected` of the current
    /// log.
    pub(crate) fn projected_through(&mut self, projected: u64) {
        let mut to = self.dropped;
        while let Some(mark) = self.marks.iter().next().copied() {
            if mark.index > projected {
                break;
            }
            to = mark.appended;
            self.marks.pop_front();
        }
        self.drop_to(to);
    }

    /// Drops the records of `entry` and of every entry applied before it.
    /// Ignored for an entry not applied here since the oldest record.
    pub(crate) fn projected_entry(&mut self, entry: RaftEntryId) {
        let to = self
            .marks
            .iter()
            .find(|mark| mark.entry == entry)
            .map(|mark| mark.appended);
        if let Some(to) = to {
            self.drop_to(to);
        }
    }

    /// Drops every record.
    pub(crate) fn clear(&mut self) {
        self.dropped = self.appended();
        self.records.clear();
        self.marks.clear();
    }

    /// The Raft index of the oldest entry with a record left.
    pub fn first_pending_index(&self) -> Option<u64> {
        self.marks.iter().next().map(|mark| mark.index)
    }

    /// The last entry applied: the records all belong to it or an earlier one.
    pub fn applied_entry(&self) -> Option<RaftEntryId> {
        self.last
    }

    fn appended(&self) -> u64 {
        self.dropped.saturating_add(self.records.len() as u64)
    }

    fn drop_to(&mut self, to: u64) {
        while self.dropped < to && self.records.pop_front().is_some() {
            self.dropped = self.dropped.saturating_add(1);
        }
        while self
            .marks
            .iter()
            .next()
            .is_some_and(|mark| mark.appended <= self.dropped)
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
        self.records.serialize(s)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for EndedElements {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self {
            records: serde::Deserialize::deserialize(d)?,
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
        q.projected_entry(old(2));
        assert!(q.is_empty());
        q.push(ended(2));
        q.applied(old(50));
        q.push(ended(3));
        q.applied(new(2));
        q.projected_entry(old(2));
        assert_eq!(keys(&q), [2, 3]);
        assert_eq!(q.first_pending_index(), Some(2));
        q.projected_entry(old(50));
        assert_eq!(keys(&q), [3], "the old log's own records still leave");
        q.projected_entry(new(2));
        assert!(q.is_empty());
    }

    /// The exporter acknowledges its last entry, which may have ended nothing.
    #[test]
    fn an_entry_without_records_acknowledges_the_earlier_ones() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(1));
        q.applied(entry(2));
        q.applied(entry(3));
        q.projected_entry(entry(3));
        assert!(q.is_empty());
        assert_eq!(q.first_pending_index(), None);
    }

    /// Entries that end nothing do not pile up behind a stalled projection.
    #[test]
    fn the_applied_entries_are_bounded() {
        let mut q = EndedElements::default();
        q.applied(entry(1));
        q.push(ended(1));
        for index in 2..=ENDED_ELEMENTS_CAP as u64 + 2 {
            q.applied(entry(index));
        }
        assert!(q.is_empty());
        assert!(q.marks.is_empty());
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
