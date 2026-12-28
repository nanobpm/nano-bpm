//! Projects a voter's committed Raft entries into its own read-model store
//! (#4603, ADR 0075 §7).
//!
//! The store's cursor moves in the transaction that projects an entry, so a
//! restart resumes exactly after the last entry the store holds. An entry
//! that does not follow the cursor is never projected: the projector stops
//! there, keeps the entry, and reports its store incomplete until the missing
//! part arrives with another store ([`VoterProjector::replace_store`]).

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use nanobpmn_engine_core::Event;
use nanobpmn_read_model::ReadStore;

use crate::voter_tap::{Follows, TapItem, VoterTap, follows};

/// Why a store does not hold everything up to its partition's applied entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingEntries {
    /// The last entry the store holds (`None`: it holds none).
    pub cursor: Option<u64>,
    /// The entry the store must reach before the projection can continue.
    pub needed: u64,
}

/// One partition's projection. Owned by a single projector thread.
pub struct VoterProjector {
    store: Arc<ReadStore>,
    cursor: Option<u64>,
    /// Taken from the tap and not projected yet.
    pending: VecDeque<TapItem>,
    missing: Option<MissingEntries>,
}

impl VoterProjector {
    pub fn new(store: Arc<ReadStore>) -> rusqlite::Result<Self> {
        let cursor = store.raft_cursor()?;
        Ok(Self {
            store,
            cursor,
            pending: VecDeque::new(),
            missing: None,
        })
    }

    pub fn store(&self) -> &Arc<ReadStore> {
        &self.store
    }

    /// The last entry the store holds.
    pub fn cursor(&self) -> Option<u64> {
        self.cursor
    }

    /// The gap the projection stopped at, if any.
    pub fn missing(&self) -> Option<MissingEntries> {
        self.missing
    }

    /// Continues on `store` (a copy of a complete voter's), from the entries
    /// kept since the gap.
    pub fn replace_store(&mut self, store: Arc<ReadStore>) -> rusqlite::Result<()> {
        self.cursor = store.raft_cursor()?;
        self.store = store;
        self.missing = None;
        Ok(())
    }

    /// Projects up to about `max_events` events, waiting up to `wait` for the
    /// first, and returns how many entries were projected. While the store
    /// misses entries this takes nothing: the tap keeps the newest entries
    /// for the store that replaces it. After an error the same items are
    /// tried again by the next call.
    pub fn step(
        &mut self,
        tap: &VoterTap,
        max_events: usize,
        wait: Duration,
    ) -> rusqlite::Result<usize> {
        if self.missing.is_some() {
            return Ok(0);
        }
        if self.pending.is_empty() {
            self.pending.extend(tap.take(max_events, wait));
        }
        let mut projected = 0;
        while self.missing.is_none() && !self.pending.is_empty() {
            projected += self.project_run()?;
        }
        Ok(projected)
    }

    /// Projects the longest run of pending items one transaction can take.
    fn project_run(&mut self) -> rusqlite::Result<usize> {
        let mut cursor = self.cursor;
        let mut batches: Vec<Arc<Vec<Event>>> = Vec::new();
        let mut entries = 0usize;
        let mut taken = 0usize;
        let mut missing = None;
        for item in &self.pending {
            match item {
                TapItem::Definitions(events) => batches.push(Arc::clone(events)),
                TapItem::Adopted(index) => {
                    if let Some(needed) = index.filter(|_| *index > cursor) {
                        missing = Some(MissingEntries { cursor, needed });
                    }
                }
                TapItem::Entry(e) => match follows(cursor, e.prev, e.index) {
                    Follows::Projected => {}
                    Follows::Next => {
                        batches.push(Arc::clone(&e.events));
                        cursor = Some(e.index);
                        entries += 1;
                    }
                    Follows::Gap => {
                        missing = Some(MissingEntries {
                            cursor,
                            needed: e.prev.unwrap_or(e.index),
                        });
                    }
                },
            }
            if missing.is_some() {
                break;
            }
            taken += 1;
        }
        let events: Vec<&Event> = batches.iter().flat_map(|b| b.iter()).collect();
        if !events.is_empty() {
            self.store.export(&events)?;
        }
        self.pending.drain(..taken);
        self.cursor = cursor;
        self.missing = missing;
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Arc<ReadStore> {
        Arc::new(ReadStore::open(None).expect("an in-memory store opens"))
    }

    fn entry(index: u64) -> Arc<Vec<Event>> {
        Arc::new(vec![Event::RaftEntryApplied {
            index,
            raft_state: String::new(),
            start_dispatch_rr: Default::default(),
            at_ms: index * 10,
        }])
    }

    fn step(p: &mut VoterProjector, tap: &VoterTap) -> usize {
        p.step(tap, usize::MAX, Duration::ZERO)
            .expect("the step projects")
    }

    #[test]
    fn entries_are_projected_once_and_the_cursor_is_in_the_store() {
        let tap = VoterTap::new(100);
        let store = store();
        let mut p = VoterProjector::new(Arc::clone(&store)).expect("opens");
        tap.push_entry(None, 1, entry(1));
        tap.push_entry(Some(1), 4, entry(4));
        assert_eq!(step(&mut p, &tap), 2);
        assert_eq!(store.raft_cursor().expect("reads"), Some(4));

        // A restarted replica applies its log again from its snapshot.
        let mut p = VoterProjector::new(Arc::clone(&store)).expect("opens");
        tap.push_adopted(Some(1));
        tap.push_entry(Some(1), 4, entry(4));
        tap.push_entry(Some(4), 5, entry(5));
        assert_eq!(step(&mut p, &tap), 1);
        assert_eq!((p.cursor(), p.missing()), (Some(5), None));
        assert_eq!(store.exported_position(), 3, "entry 4 is projected once");
    }

    #[test]
    fn a_gap_stops_the_projection_until_a_store_that_covers_it_arrives() {
        let tap = VoterTap::new(100);
        let mut p = VoterProjector::new(store()).expect("opens");
        tap.push_entry(None, 1, entry(1));
        tap.push_entry(Some(7), 8, entry(8));
        assert_eq!(step(&mut p, &tap), 1);
        let gap = Some(MissingEntries {
            cursor: Some(1),
            needed: 7,
        });
        assert_eq!((p.cursor(), p.missing()), (Some(1), gap));
        tap.push_entry(Some(8), 9, entry(9));
        assert_eq!(step(&mut p, &tap), 0);
        assert_eq!(p.cursor(), Some(1), "nothing is projected past a gap");

        // A copy that is still too old leaves the gap open.
        let old = store();
        old.export(&entry(5).iter().collect::<Vec<_>>())
            .expect("exports");
        p.replace_store(old).expect("replaces");
        assert_eq!(step(&mut p, &tap), 0);
        assert_eq!(p.missing().map(|m| m.needed), Some(7));

        let copy = store();
        copy.export(&entry(8).iter().collect::<Vec<_>>())
            .expect("exports");
        p.replace_store(copy).expect("replaces");
        while p.cursor() != Some(9) {
            assert_eq!(p.missing(), None);
            step(&mut p, &tap);
        }
    }

    #[test]
    fn an_adopted_snapshot_past_the_cursor_is_a_gap() {
        let tap = VoterTap::new(100);
        let mut p = VoterProjector::new(store()).expect("opens");
        tap.push_adopted(None);
        assert_eq!(step(&mut p, &tap), 0);
        assert_eq!(p.missing(), None);
        tap.push_adopted(Some(3));
        step(&mut p, &tap);
        assert_eq!(p.missing().map(|m| m.needed), Some(3));
    }
}
