//! Dates a projected batch from the log instead of the projector's clock
//! (#4603).
//!
//! A Raft entry is journaled as one frame that ends with an
//! [`Event::RaftEntryApplied`] record, and that record carries the instant its
//! proposers put in the log. Every voter applies the same entries, so dating
//! an entry's events with it gives every voter the same dates, however late or
//! often each one projects.

use nanobpmn_engine_core::Event;
use rusqlite::{Connection, OptionalExtension, params};

use super::ReadStore;

/// `meta` key: the last Raft entry the store holds (#4603).
const RAFT_CURSOR_KEY: &str = "raft_cursor";

/// Moves the Raft cursor to `index`, never back.
pub(super) fn advance_raft_cursor(conn: &Connection, index: u64) -> rusqlite::Result<()> {
    let index = i64::try_from(index).unwrap_or(i64::MAX);
    conn.execute(
        "INSERT INTO meta (k, v) VALUES (?1, ?2) \
         ON CONFLICT(k) DO UPDATE SET v = MAX(v, excluded.v)",
        params![RAFT_CURSOR_KEY, index],
    )
    .map(|_| ())
}

/// The last Raft entry the store behind `conn` holds.
pub(super) fn raft_cursor(conn: &Connection) -> rusqlite::Result<Option<u64>> {
    let index: Option<i64> = conn
        .query_row("SELECT v FROM meta WHERE k = ?1", [RAFT_CURSOR_KEY], |r| {
            r.get(0)
        })
        .optional()?;
    Ok(index.and_then(|v| u64::try_from(v).ok()))
}

impl ReadStore {
    /// The last Raft entry this store holds, `None` before the first one. It
    /// moves in the transaction that projects the entry.
    pub fn raft_cursor(&self) -> rusqlite::Result<Option<u64>> {
        raft_cursor(&self.conn.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Records that the store also covers every entry up to `index`, because
    /// the ones after its cursor carry no events.
    pub fn cover_raft_index(&self, index: u64) -> rusqlite::Result<()> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        advance_raft_cursor(&conn, index)
    }

    /// An integer this store keeps about itself.
    pub fn voter_meta(&self, key: &str) -> rusqlite::Result<Option<i64>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.query_row("SELECT v FROM meta WHERE k = ?1", params![key], |r| {
            r.get(0)
        })
        .optional()
    }

    /// Sets [`Self::voter_meta`] values, all or none.
    pub fn set_voter_meta(&self, pairs: &[(&str, i64)]) -> rusqlite::Result<()> {
        let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        for (key, value) in pairs {
            tx.execute(
                "INSERT INTO meta (k, v) VALUES (?1, ?2) \
                 ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                params![key, value],
            )?;
        }
        tx.commit()
    }

    /// Writes the committed content of this file-backed store to `dst`, a new
    /// file, on a connection of its own: neither readers nor the projection
    /// wait for it. `false` when the store has no file.
    pub fn copy_to(&self, dst: &std::path::Path) -> rusqlite::Result<bool> {
        let Some(path) = self.path.as_deref() else {
            return Ok(false);
        };
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute("VACUUM INTO ?1", params![dst.to_string_lossy()])?;
        Ok(true)
    }
}

/// The instant of each event in `events`: that of the Raft entry that closes
/// after it, or `fallback` when no entry does (a single node, a leader-local
/// record behind the last entry) or the entry carries none (`at_ms == 0`).
pub(super) fn entry_instants(events: &[&Event], fallback: u64) -> Vec<u64> {
    let mut at = fallback;
    let mut instants: Vec<u64> = events
        .iter()
        .rev()
        .map(|event| {
            if let Event::RaftEntryApplied { at_ms, .. } = event {
                at = if *at_ms == 0 { fallback } else { *at_ms };
            }
            at
        })
        .collect();
    instants.reverse();
    instants
}

/// Whether `events` hold records of a Raft entry without an instant: a journal
/// an earlier release wrote. Projecting them takes their dates from this
/// node's clock, so the result differs from a store that projected them before.
pub fn has_undated_entry(events: &[&Event]) -> bool {
    let mut records = false;
    for event in events {
        match event {
            Event::RaftEntryApplied { at_ms: 0, .. } if records => return true,
            Event::RaftEntryApplied { .. } => records = false,
            _ => records = true,
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: u64, at_ms: u64) -> Event {
        Event::RaftEntryApplied {
            index,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms,
        }
    }

    fn other() -> Event {
        Event::DeploymentInstallStagingCleared {}
    }

    #[test]
    fn each_event_takes_the_instant_of_the_entry_that_closes_it() {
        let log = [
            other(),
            other(),
            entry(1, 100),
            other(),
            entry(2, 0),
            other(),
            entry(3, 300),
            other(),
        ];
        let refs: Vec<&Event> = log.iter().collect();
        assert_eq!(entry_instants(&refs, 7), [100, 100, 100, 7, 7, 300, 300, 7]);
        assert!(entry_instants(&[], 7).is_empty());
    }

    /// The defect class, not one column: two voters that project the same log
    /// at different times, in different batches, must store the same rows.
    #[test]
    fn two_voters_projecting_one_log_at_different_times_store_the_same_history() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        let mut engine = Engine::new();
        let process = ProcessBuilder::new("p")
            .start_event("start")
            .service_task("work", "work")
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .expect("valid process");
        let mut log = Vec::new();
        let mut index = 0;
        let mut run = |engine: &mut Engine, command: Command, now: u64| {
            log.extend(engine.apply_command_at(command, now).expect("applies"));
            index += 1;
            log.push(entry(index, now));
        };
        run(&mut engine, Command::DeployProcess(process), 1_000);
        run(&mut engine, Command::create_instance("p"), 2_000);
        let instance = *engine.state().instances.keys().next().expect("created");
        run(
            &mut engine,
            Command::CancelInstance {
                instance_key: instance,
                terminate_suspended: false,
            },
            3_000,
        );

        let project = |name: &str, clock: u64, batch: usize| {
            let path = std::env::temp_dir()
                .join(format!("nano-entry-instant-{}-{name}", std::process::id()));
            let _ = std::fs::remove_file(&path);
            let store = crate::store::ReadStore::open(Some(&path)).expect("opens");
            let refs: Vec<&Event> = log.iter().collect();
            // Whole entries only: an entry is one frame and is never split.
            let mut from = 0;
            let ends: Vec<usize> = refs
                .iter()
                .enumerate()
                .filter(|(_, e)| matches!(e, Event::RaftEntryApplied { .. }))
                .map(|(i, _)| i + 1)
                .collect();
            for chunk in ends.chunks(batch) {
                let to = *chunk.last().expect("non-empty chunk");
                store
                    .export_at_time(Some(from as u64), &refs[from..to], clock)
                    .expect("projects");
                from = to;
            }
            assert_eq!(
                store.process_instance(instance).expect("row").end_date_ms,
                Some(3_000),
                "endDate is the entry's instant"
            );
            drop(store);
            path
        };
        let a = project("a.db", 50_000, 1);
        let b = project("b.db", 90_000, 3);
        let digest = |path: &std::path::Path| {
            let schema =
                crate::digest::schema_info(&rusqlite::Connection::open(path).expect("opens"))
                    .expect("schema");
            let digest =
                crate::digest::digest_file(path, &crate::digest::DigestPlan::full(&schema))
                    .expect("digest");
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
            }
            digest
        };
        assert_eq!(digest(&a), digest(&b));
    }

    /// #4791: a member that answers from its engine reports the end date the
    /// projecting member stored, and so does a store seeded from that engine.
    #[test]
    fn the_engine_the_projection_and_a_seed_agree_on_the_end_date() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        let process = ProcessBuilder::new("p")
            .start_event("start")
            .service_task("work", "work")
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .expect("valid process");
        let mut engine = Engine::new();
        let store = ReadStore::open(None).expect("opens");
        let mut index = 0;
        let mut run = |engine: &mut Engine, command: Command, now: u64| {
            let mut events = engine.apply_command_at(command, now).expect("applies");
            index += 1;
            // The entry's instant is the latest of its commands', so it is not
            // always the clock of the command that ended the instance.
            engine.set_raft_applied(index, String::new(), now + 5);
            events.push(entry(index, now + 5));
            let refs: Vec<&Event> = events.iter().collect();
            store.export(&refs).expect("projects");
        };
        run(&mut engine, Command::DeployProcess(process), 1_000);
        run(&mut engine, Command::create_instance("p"), 2_000);
        let key = *engine.state().instances.keys().next().expect("created");
        run(&mut engine, Command::cancel_instance(key), 3_000);

        let projected = store.process_instance(key).expect("row").end_date_ms;
        assert_eq!(projected, Some(3_005));
        let answered =
            crate::store::process_instance_row_from_state(engine.state(), key).expect("row");
        assert_eq!(answered.end_date_ms, projected);

        let seeded = ReadStore::open(None).expect("opens");
        seeded
            .seed_from_engine_state(engine.state())
            .expect("seeds");
        assert_eq!(
            seeded.process_instance(key).expect("row").end_date_ms,
            projected
        );
    }

    /// #5222 review: a snapshot without the end instant (from a member on the
    /// previous release) dates the row with the reconciliation time. A later
    /// snapshot that has the instant must replace that date, and one without it
    /// must not undo it.
    #[test]
    fn a_dated_snapshot_replaces_the_fallback_end_date_of_an_undated_one() {
        use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

        let process = ProcessBuilder::new("p")
            .start_event("start")
            .service_task("work", "work")
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .expect("valid process");
        let mut engine = Engine::new();
        for (command, now) in [
            (Command::DeployProcess(process), 1_000),
            (Command::create_instance("p"), 2_000),
        ] {
            engine.apply_command_at(command, now).expect("applies");
        }
        let key = *engine.state().instances.keys().next().expect("created");
        let store = ReadStore::open(None).expect("opens");
        let reconciled = |state: &nanobpmn_engine_core::State| {
            store.reconcile_from_engine_state(state).expect("adopts");
            store.process_instance(key).expect("row").end_date_ms
        };
        assert_eq!(reconciled(engine.state()), None, "a running instance");

        engine
            .apply_command_at(Command::cancel_instance(key), 3_000)
            .expect("applies");
        let with_end = |ended_at: Option<u64>| {
            let mut state = engine.state().clone();
            state
                .instances
                .get_mut(&key)
                .expect("the ended instance is retained")
                .ended_at = ended_at;
            state
        };
        let undated = with_end(None);
        let dated = with_end(Some(3_005));

        let fallback = reconciled(&undated).expect("a terminal row has an end date");
        assert!(fallback > 3_005, "dated by the clock: {fallback}");
        assert_eq!(reconciled(&undated), Some(fallback), "the date is kept");

        assert_eq!(reconciled(&dated), Some(3_005));
        assert_eq!(
            crate::store::process_instance_row_from_state(&dated, key)
                .expect("row")
                .end_date_ms,
            Some(3_005),
            "a member answering from its engine agrees"
        );
        assert_eq!(reconciled(&undated), Some(3_005));
    }
}
