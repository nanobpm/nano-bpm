//! Projects a voter's committed Raft entries into its own read-model store
//! (#4603, ADR 0075 §7).
//!
//! The store's cursor moves in the transaction that projects an entry, so a
//! restart resumes exactly after the last entry the store holds. An entry
//! that does not follow the cursor is never projected: the projector stops
//! there, keeps the entry, and reports its store incomplete until the missing
//! part arrives with another store ([`VoterProjector::replace_store`]).
//!
//! A hard exporting pause holds the projection as it holds the exporters
//! (`docs/exporting-pause.md`): the entry that carries the pause is the last
//! one projected until exporting is resumed. The tap knows the pause from the
//! engine, so it also covers a reopened or a copied store.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use nanobpmn_engine_core::Event;
use nanobpmn_read_model::ReadStore;

use crate::voter_tap::{Durable, Follows, TapItem, VoterTap, follows};

/// Store values: the newest hard pause the store stopped at (the request's
/// revision) and the last entry before it. A snapshot taken during the pause
/// has only the revision.
const PAUSE_REVISION: &str = "voter_pause_revision";
const PAUSE_INDEX: &str = "voter_pause_index";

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
    /// The entry a hard pause keeps from being projected.
    held: Option<u64>,
    /// The pause last recorded in the store: revision and boundary.
    recorded_pause: Option<(u64, u64)>,
    /// What the store holds since its last sync. Nothing is assumed of a
    /// store that was just opened.
    durable: Durable,
}

impl VoterProjector {
    pub fn new(store: Arc<ReadStore>) -> rusqlite::Result<Self> {
        let cursor = store.raft_cursor()?;
        Ok(Self {
            store,
            cursor,
            pending: VecDeque::new(),
            missing: None,
            held: None,
            recorded_pause: None,
            durable: Durable::default(),
        })
    }

    /// Tells `tap` where the pause this store stopped at began. Call before
    /// the engine's phase reaches the tap.
    pub fn restore_pause(&mut self, tap: &VoterTap) -> rusqlite::Result<()> {
        let read = |key| -> rusqlite::Result<Option<u64>> {
            Ok(self
                .store
                .voter_meta(key)?
                .and_then(|v| u64::try_from(v).ok()))
        };
        if let (Some(revision), Some(index)) = (read(PAUSE_REVISION)?, read(PAUSE_INDEX)?) {
            tap.restore_pause(index, revision);
            self.recorded_pause = Some((revision, index));
        }
        Ok(())
    }

    /// Records in the store the pause it stopped at, for a restart. A pause
    /// from an older release has no revision (0) and cannot be recognized.
    pub fn record_pause(&mut self, tap: &VoterTap) -> rusqlite::Result<()> {
        let Some((revision, Some(index))) = tap.reached_pause(self.cursor) else {
            return Ok(());
        };
        if self.missing.is_some() || revision == 0 || self.recorded_pause == Some((revision, index))
        {
            return Ok(());
        }
        let as_value = |v| i64::try_from(v).unwrap_or(i64::MAX);
        self.store.set_voter_meta(&[
            (PAUSE_REVISION, as_value(revision)),
            (PAUSE_INDEX, as_value(index)),
        ])?;
        self.recorded_pause = Some((revision, index));
        Ok(())
    }

    /// Reports the progress to `tap`. When log cleanup waits for this store,
    /// syncs it first: the log is the only place to get entries from that a
    /// power loss takes out of the store. After an error the log stays held.
    pub fn report(&mut self, tap: &VoterTap) -> std::io::Result<()> {
        let synced = if tap.take_sync_request(self.cursor) {
            self.store.sync_exported_position().map(|_| {
                self.durable = Durable {
                    cursor: self.cursor,
                    pause: self.recorded_pause,
                };
            })
        } else {
            Ok(())
        };
        tap.note_projected(self.durable, self.missing.is_some());
        synced
    }

    pub fn store(&self) -> &Arc<ReadStore> {
        &self.store
    }

    /// Projects nothing until a copy of a complete voter's store arrives, if
    /// this store is empty. The log alone does not rebuild what others hold: a
    /// store projected by an earlier release keeps dates it took from its own
    /// clock, and another date here would break a cursor of a paged search.
    pub fn await_copy_if_empty(&mut self) {
        if self.cursor.is_none() {
            self.missing = Some(MissingEntries {
                cursor: None,
                needed: 0,
            });
        }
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
    /// kept since the gap. Returns the store it had.
    pub fn replace_store(&mut self, store: Arc<ReadStore>) -> rusqlite::Result<Arc<ReadStore>> {
        self.cursor = store.raft_cursor()?;
        let before = std::mem::replace(&mut self.store, store);
        self.missing = None;
        self.held = None;
        self.recorded_pause = None;
        self.durable = Durable::default();
        Ok(before)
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
        if let Some(held) = self.held {
            tap.wait_released(held, wait);
            if tap.is_held(held) {
                return Ok(0);
            }
            self.held = None;
        }
        if self.pending.is_empty() {
            self.pending.extend(tap.take(max_events, wait));
        }
        let mut projected = 0;
        while self.missing.is_none() && self.held.is_none() && !self.pending.is_empty() {
            projected += self.project_run(tap)?;
        }
        Ok(projected)
    }

    /// Projects the longest run of pending items one transaction can take.
    fn project_run(&mut self, tap: &VoterTap) -> rusqlite::Result<usize> {
        let mut cursor = self.cursor;
        let mut batches: Vec<Arc<Vec<Event>>> = Vec::new();
        let mut entries = 0usize;
        let mut taken = 0usize;
        let mut missing = None;
        let mut held = None;
        // What a pause holds back is not missing before the resume: a store
        // that ends at the pause still answers as of it.
        let holds = |cursor, index| tap.is_held(index) && tap.pause_reached(cursor).is_some();
        for item in &self.pending {
            match item {
                TapItem::Adopted(index) => {
                    if let Some(needed) = index.filter(|_| *index > cursor) {
                        if holds(cursor, needed) {
                            held = Some(needed);
                        } else {
                            missing = Some(MissingEntries { cursor, needed });
                        }
                    }
                }
                TapItem::Entry(e) => match follows(cursor, e.prev, e.index) {
                    Follows::Projected => {}
                    Follows::Next if tap.is_held(e.index) => held = Some(e.index),
                    Follows::Next => {
                        batches.push(Arc::clone(&e.events));
                        cursor = Some(e.index);
                        entries += 1;
                    }
                    Follows::Gap if holds(cursor, e.index) => held = Some(e.index),
                    Follows::Gap => {
                        missing = Some(MissingEntries {
                            cursor,
                            needed: e.prev.unwrap_or(e.index),
                        });
                    }
                },
            }
            if missing.is_some() || held.is_some() {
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
        self.held = held;
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::ExportingPhase;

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

    /// Under Raft every partition takes its deployments through its own log
    /// (#2284). An install outside the log is no committed entry, so no other
    /// voter has it at the same index, no pause covers it and nothing bounds
    /// it: it must never reach a voter's store.
    #[test]
    fn a_definition_installed_outside_the_log_never_reaches_the_store() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        let process = ProcessBuilder::new("p")
            .start_event("start")
            .end_event("end")
            .connect("start", "end")
            .build()
            .expect("valid process");
        let deployed = Engine::new()
            .apply_command(Command::DeployProcess(process))
            .expect("deploys");
        for paused in [false, true] {
            let mut journal = crate::journal::Journal::in_memory_partition(1);
            let tap = Arc::new(VoterTap::new(100));
            journal.set_voter_tap(Arc::clone(&tap));
            let mut p = VoterProjector::new(store()).expect("opens");
            if paused {
                tap.push_entry(
                    None,
                    1,
                    Arc::new(vec![Event::ExportingPhaseSet {
                        phase: ExportingPhase::Paused,
                        revision: 7,
                    }]),
                );
                assert_eq!(step(&mut p, &tap), 1);
            }
            let before = p.store().exported_position();
            journal.install_deployment(&deployed).expect("installs");
            journal
                .install_deployment_if_newer(&deployed)
                .expect("installs");
            let _ = journal
                .install_deployment_durable(&deployed)
                .expect("installs");
            step(&mut p, &tap);
            assert_eq!(p.store().exported_position(), before, "paused: {paused}");
        }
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
        tap.push_adopted(Some(1), ExportingPhase::Exporting, 0);
        tap.push_entry(Some(1), 4, entry(4));
        tap.push_entry(Some(4), 5, entry(5));
        assert_eq!(step(&mut p, &tap), 1);
        assert_eq!((p.cursor(), p.missing()), (Some(5), None));
        assert_eq!(store.exported_position(), 3, "entry 4 is projected once");
    }

    /// The store commits without a sync, so only a synced cursor may release
    /// the log: a power loss can take back everything after it.
    #[test]
    fn the_log_is_released_only_by_a_synced_store() {
        let dir = crate::basecopy::tests::temp_dir("voter-sync");
        std::fs::create_dir_all(&dir).expect("a directory");
        let open = |name: &str| {
            let path = dir.join(name);
            let store = Arc::new(ReadStore::open(Some(&path)).expect("opens"));
            (store, dir.join(format!("{name}-wal")))
        };
        let tap = VoterTap::new(100);
        let (first, wal) = open("first.sqlite");
        let mut p = VoterProjector::new(first).expect("opens");
        tap.push_entry(None, 1, entry(1));
        assert_eq!(step(&mut p, &tap), 1);
        p.report(&tap).expect("no sync is asked for");
        assert!(tap.holds_log(1), "entry 1 is projected but not synced");
        p.report(&tap).expect("syncs");
        assert!(!tap.holds_log(1));

        // A failed sync keeps the log.
        tap.push_entry(Some(1), 2, entry(2));
        assert_eq!(step(&mut p, &tap), 1);
        assert!(tap.holds_log(2));
        std::fs::remove_file(wal).expect("removes the write-ahead log");
        assert!(p.report(&tap).is_err());
        assert!(tap.holds_log(2) && !tap.holds_log(1));

        // Neither a copy nor a reopened store counts as synced.
        let (copy, _) = open("copy.sqlite");
        copy.export(&entry(2).iter().collect::<Vec<_>>())
            .expect("exports");
        p.replace_store(Arc::clone(&copy)).expect("replaces");
        p.report(&tap).expect("reports");
        assert!(tap.holds_log(1), "the copy is another file");
        p.report(&tap).expect("syncs");
        assert!(!tap.holds_log(2));
        let mut p = VoterProjector::new(copy).expect("opens");
        p.report(&tap).expect("reports");
        assert!(tap.holds_log(2));
        p.report(&tap).expect("syncs");
        assert!(!tap.holds_log(2));
        drop(p);
        let _ = std::fs::remove_dir_all(dir);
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
        tap.push_adopted(None, ExportingPhase::Exporting, 0);
        assert_eq!(step(&mut p, &tap), 0);
        assert_eq!(p.missing(), None);
        tap.push_adopted(Some(3), ExportingPhase::Exporting, 0);
        step(&mut p, &tap);
        assert_eq!(p.missing().map(|m| m.needed), Some(3));
    }

    fn phase_entry(index: u64, phase: ExportingPhase, revision: u64) -> Arc<Vec<Event>> {
        let mut events = vec![Event::ExportingPhaseSet { phase, revision }];
        events.extend(entry(index).iter().cloned());
        Arc::new(events)
    }

    #[test]
    fn a_hard_pause_holds_the_projection_until_resume() {
        let tap = VoterTap::new(100);
        let store = store();
        let mut p = VoterProjector::new(Arc::clone(&store)).expect("opens");
        tap.push_entry(None, 1, entry(1));
        tap.push_entry(Some(1), 2, phase_entry(2, ExportingPhase::Paused, 7));
        for i in 3..=6 {
            tap.push_entry(Some(i - 1), i, entry(i));
        }
        assert_eq!(step(&mut p, &tap), 2, "up to the pause");
        assert_eq!(step(&mut p, &tap), 0);
        assert_eq!(store.raft_cursor().expect("reads"), Some(2));

        tap.push_entry(Some(6), 7, phase_entry(7, ExportingPhase::Exporting, 8));
        tap.push_entry(Some(7), 8, phase_entry(8, ExportingPhase::Paused, 9));
        tap.push_entry(Some(8), 9, entry(9));
        while p.cursor() != Some(8) {
            assert!(step(&mut p, &tap) > 0, "the held entries were kept");
        }
        step(&mut p, &tap);
        assert_eq!((p.cursor(), p.missing()), (Some(8), None));
    }

    /// Past the queue's bound the held entries are lost, which must show.
    #[test]
    fn a_pause_longer_than_the_queue_ends_in_a_gap() {
        let tap = VoterTap::new(2);
        let mut p = VoterProjector::new(store()).expect("opens");
        tap.push_entry(None, 1, phase_entry(1, ExportingPhase::Paused, 7));
        step(&mut p, &tap);
        for i in 2..=9 {
            tap.push_entry(Some(i - 1), i, entry(i));
        }
        step(&mut p, &tap);
        assert_eq!((p.cursor(), p.missing()), (Some(1), None));
        tap.push_entry(Some(9), 10, phase_entry(10, ExportingPhase::Exporting, 8));
        step(&mut p, &tap);
        step(&mut p, &tap);
        assert!(p.missing().is_some());
    }

    #[test]
    fn an_empty_store_waits_for_a_copy_and_a_filled_one_does_not() {
        let tap = VoterTap::new(100);
        let mut p = VoterProjector::new(store()).expect("opens");
        p.await_copy_if_empty();
        tap.push_entry(None, 1, entry(1));
        tap.push_entry(Some(1), 2, entry(2));
        assert_eq!(step(&mut p, &tap), 0);
        assert_eq!(p.missing().map(|m| m.needed), Some(0));
        let copy = store();
        copy.export(&entry(1).iter().collect::<Vec<_>>())
            .expect("exports");
        p.replace_store(copy).expect("replaces");
        p.await_copy_if_empty();
        assert_eq!(step(&mut p, &tap), 1);
        assert_eq!((p.cursor(), p.missing()), (Some(2), None));
    }

    /// A soft pause keeps exporting.
    #[test]
    fn a_soft_pause_does_not_hold_the_projection() {
        let tap = VoterTap::new(100);
        let mut p = VoterProjector::new(store()).expect("opens");
        tap.push_entry(None, 1, phase_entry(1, ExportingPhase::SoftPaused, 7));
        tap.push_entry(Some(1), 2, entry(2));
        assert_eq!(step(&mut p, &tap), 2);
    }

    /// A restart, or a copy, stays paused, also when the entry with the pause
    /// does not come again.
    #[test]
    fn a_reopened_or_copied_store_stays_paused() {
        let filled = || {
            let store = store();
            store
                .export(&entry(1).iter().collect::<Vec<_>>())
                .expect("exports");
            store
        };
        let mut replaced = VoterProjector::new(store()).expect("opens");
        replaced.replace_store(filled()).expect("replaces");
        for mut p in [VoterProjector::new(filled()).expect("opens"), replaced] {
            let tap = VoterTap::new(100);
            tap.sync_phase(Some(1), ExportingPhase::Paused, 7);
            tap.push_entry(Some(1), 2, entry(2));
            assert_eq!(step(&mut p, &tap), 0);
            tap.push_entry(Some(2), 3, phase_entry(3, ExportingPhase::Exporting, 8));
            assert_eq!(step(&mut p, &tap) + step(&mut p, &tap), 2);
        }
    }

    /// Entries lost before the pause are missing during it too.
    #[test]
    fn a_gap_before_the_pause_is_reported_during_the_pause() {
        let tap = VoterTap::new(100);
        let mut p = VoterProjector::new(store()).expect("opens");
        tap.push_entry(None, 1, entry(1));
        tap.sync_phase(Some(5), ExportingPhase::Paused, 7);
        tap.push_entry(Some(5), 6, entry(6));
        step(&mut p, &tap);
        assert_eq!(p.missing().map(|m| m.needed), Some(5));
    }

    /// A snapshot adopted during the pause is held like the entries in it.
    #[test]
    fn a_snapshot_adopted_during_the_pause_is_a_gap_only_after_it() {
        let tap = VoterTap::new(100);
        let mut p = VoterProjector::new(store()).expect("opens");
        tap.push_entry(None, 1, phase_entry(1, ExportingPhase::Paused, 7));
        step(&mut p, &tap);
        tap.push_adopted(Some(9), ExportingPhase::Paused, 7);
        step(&mut p, &tap);
        assert_eq!((p.cursor(), p.missing()), (Some(1), None));
        tap.push_entry(Some(9), 10, phase_entry(10, ExportingPhase::Exporting, 8));
        step(&mut p, &tap);
        assert_eq!(p.missing().map(|m| m.needed), Some(9));
    }

    /// A snapshot taken during the pause, at entry 9, says that exporting is
    /// paused but not since when: the store itself knows (entry 1).
    #[test]
    fn a_restart_from_a_snapshot_taken_during_the_pause_keeps_the_boundary() {
        let restarted = |revision| {
            let store = store();
            let tap = VoterTap::new(100);
            let mut p = VoterProjector::new(Arc::clone(&store)).expect("opens");
            tap.push_entry(None, 1, phase_entry(1, ExportingPhase::Paused, 7));
            step(&mut p, &tap);
            p.record_pause(&tap).expect("records");
            // Paused again while paused.
            tap.push_entry(Some(1), 2, phase_entry(2, ExportingPhase::Paused, 8));
            step(&mut p, &tap);
            p.record_pause(&tap).expect("records");

            let tap = VoterTap::new(100);
            let mut p = VoterProjector::new(store).expect("opens");
            p.restore_pause(&tap).expect("reads");
            tap.push_adopted(Some(9), ExportingPhase::Paused, revision);
            tap.push_entry(Some(9), 10, entry(10));
            step(&mut p, &tap);
            (p, tap)
        };
        let (mut p, tap) = restarted(8);
        assert_eq!((p.cursor(), p.missing()), (Some(1), None));
        assert_eq!(tap.pause_reached(p.cursor()), Some(8));
        tap.push_entry(Some(10), 11, phase_entry(11, ExportingPhase::Exporting, 9));
        step(&mut p, &tap);
        assert_eq!(p.missing().map(|m| m.needed), Some(9));

        // A later request: exporting may have been resumed in between.
        let (p, tap) = restarted(12);
        assert_eq!(p.missing().map(|m| m.needed), Some(9));
        assert_eq!(tap.pause_reached(p.cursor()), None);
    }

    /// The resume can be inside a snapshot instead of an entry.
    #[test]
    fn a_snapshot_taken_after_the_resume_releases_the_projection() {
        let tap = VoterTap::new(100);
        let mut p = VoterProjector::new(store()).expect("opens");
        tap.push_entry(None, 1, phase_entry(1, ExportingPhase::Paused, 7));
        tap.push_entry(Some(1), 2, entry(2));
        step(&mut p, &tap);
        assert_eq!((p.cursor(), p.missing()), (Some(1), None));
        tap.push_adopted(Some(9), ExportingPhase::Exporting, 8);
        step(&mut p, &tap);
        step(&mut p, &tap);
        assert_eq!(p.missing().map(|m| m.needed), Some(9));
    }
}
