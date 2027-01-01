//! The age limit (<https://github.com/nanobpm/nano-bpm/issues/4770>).

use super::*;
use crate::store::history::retention::RetentionSummary;

const HOUR: u64 = 3_600_000;
const LIMIT: u64 = 100 * HOUR;
/// What one file may span: a tenth of the limit.
const SPAN: u64 = LIMIT / 10;
const START: u64 = 1_800_000_000_000;

/// A rig whose clocks the test sets.
struct Aged {
    rig: Rig,
    wall: u64,
    ran: u64,
}

fn config(mode: RetentionMode) -> SplitConfig {
    SplitConfig {
        retention: mode,
        max_bytes: u64::MAX,
        max_age_ms: LIMIT,
        ..SplitConfig::default()
    }
}

impl Aged {
    fn new(config: SplitConfig) -> Self {
        let aged = Self {
            rig: Rig::with(config),
            wall: START,
            ran: 0,
        };
        aged.set_clocks();
        aged.rig.store().move_completed().unwrap();
        aged
    }

    fn set_clocks(&self) {
        let split = self.rig.store().split.as_ref().unwrap();
        *split.test_clocks.lock().unwrap() = Some((self.wall, self.ran));
    }

    /// The node runs for `ms`.
    fn run_for(&mut self, ms: u64) {
        self.wall += ms;
        self.ran += ms;
        self.set_clocks();
    }

    /// The wall clock is set.
    fn set_wall(&mut self, wall: u64) {
        self.wall = wall;
        self.set_clocks();
        self.rig.drain();
    }

    /// The process starts again; `down` later by a right clock.
    fn restart(&mut self, down: u64) {
        self.rig.store = None;
        self.wall += down;
        self.ran = 7;
        // Before the first pass: `open` does not read the clock.
        self.rig.open().unwrap();
        self.set_clocks();
    }

    /// `keys` end now, and move.
    fn complete(&mut self, keys: std::ops::RangeInclusive<Key>) {
        for k in keys {
            self.export(created(k, None));
            self.export(completed(k));
        }
        self.rig.drain();
    }

    fn export(&mut self, e: Event) {
        let store = self.rig.store();
        store.export_at_time(None, &[&e], self.wall).unwrap();
        self.rig.log.push(e);
    }

    /// `key` ended at `end`, and is known only now.
    fn late(&mut self, key: Key, end: u64) {
        let now = std::mem::replace(&mut self.wall, end);
        self.export(created(key, None));
        self.export(completed(key));
        self.wall = now;
    }

    fn sql(&self, sql: &str) {
        let conn = self.rig.store().conn.lock().unwrap();
        conn.execute_batch(sql).unwrap();
    }

    fn retain(&self) -> RetentionSummary {
        self.rig.store().enforce_retention(None).unwrap()
    }

    fn keys(&self) -> Vec<Key> {
        self.rig.places().keys().copied().collect()
    }
}

#[test]
fn without_a_limit_or_with_retention_off_nothing_goes_by_age() {
    for (mode, max_age_ms) in [
        (RetentionMode::Drop, 0),
        (RetentionMode::Off, 0),
        (RetentionMode::Off, LIMIT),
    ] {
        let mut a = Aged::new(SplitConfig {
            max_age_ms,
            ..config(mode)
        });
        a.complete(1..=2);
        a.run_for(1_000 * LIMIT);
        assert_eq!(a.retain(), RetentionSummary::default());
        assert_eq!(a.keys(), [1, 2]);
    }
}

#[test]
fn a_file_goes_when_its_newest_instance_is_past_the_limit() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.export(created(9, None));
    a.complete(1..=1);
    a.run_for(SPAN - 1);
    a.complete(2..=2);
    assert_eq!(a.rig.files("segment").len(), 1);
    // The first is past the limit, the second is just inside.
    a.run_for(LIMIT - 1);
    assert_eq!(a.retain().segments, 0);
    assert_eq!(a.keys(), [1, 2, 9]);
    a.run_for(1);
    let done = a.retain();
    assert_eq!(
        (
            done.segments,
            done.instances,
            done.aged_segments,
            done.aged_instances
        ),
        (1, 2, 1, 2)
    );
    assert_eq!(a.keys(), [9], "the running instance stays");
}

#[test]
fn a_file_takes_only_what_ended_within_the_span() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.complete(1..=1);
    a.run_for(SPAN + 1);
    a.complete(2..=2);
    assert_eq!(a.rig.files("segment").len(), 2);
    // A backlog that moves in one go is divided too.
    a.run_for(LIMIT / 2);
    for k in 3..=5 {
        a.export(created(k, None));
        a.export(completed(k));
        a.run_for(SPAN * 3 / 4);
    }
    a.rig.drain();
    assert_eq!(a.rig.files("segment").len(), 4);
    assert_eq!(a.keys(), [1, 2, 3, 4, 5]);
}

#[test]
fn the_first_limit_reached_applies() {
    let mut a = Aged::new(SplitConfig {
        max_age_ms: LIMIT,
        max_instances: 2,
        segment_instances: 1,
        batch_units: 1,
        ..SplitConfig::default()
    });
    a.complete(1..=3);
    let done = a.retain();
    assert_eq!((done.instances, done.aged_instances), (1, 0), "by count");
    a.run_for(LIMIT);
    let done = a.retain();
    assert_eq!((done.instances, done.aged_instances), (2, 2), "by age");

    let mut a = Aged::new(SplitConfig {
        max_bytes: 0,
        ..config(RetentionMode::Drop)
    });
    a.complete(1..=1);
    let done = a.retain();
    assert_eq!((done.instances, done.aged_instances), (1, 0), "by size");
}

#[test]
fn nothing_goes_by_age_before_the_archive_has_it() {
    let mut a = Aged::new(config(RetentionMode::Archive));
    a.complete(1..=2);
    a.run_for(LIMIT);
    let store = a.rig.store();
    assert!(
        store
            .enforce_retention(Some(&mut |_| Err(std::io::Error::other("unreachable"))))
            .is_err()
    );
    assert_eq!(store.enforce_retention(None).unwrap().segments, 0);
    assert_eq!(a.keys(), [1, 2]);
    let mut taken = 0;
    let done = store
        .enforce_retention(Some(&mut |lines| {
            taken += lines.len();
            Ok(())
        }))
        .unwrap();
    assert_eq!((done.archived, done.aged_instances, taken), (2, 2, 2));
    assert_eq!(a.keys(), [0; 0]);
}

/// Unlike the budget, the age limit does not stop at a file that must stay.
#[test]
fn a_file_the_archive_cannot_take_does_not_keep_the_others() {
    let rig = only_correlations(config(RetentionMode::Archive), 1);
    let mut a = Aged {
        rig,
        wall: START,
        ran: 0,
    };
    a.set_clocks();
    a.rig.store().move_completed().unwrap();
    let key = compose_key(a.rig.config.partition, 900);
    a.complete(key..=key);
    // The rig ran by the real clock before, so setting it was a jump.
    a.run_for(2 * LIMIT);
    for gone in [1, 0] {
        let done = a.rig.store().enforce_retention(Some(&mut |_| Ok(())));
        assert_eq!(done.unwrap().segments, gone);
        assert_eq!(correlations(&a.rig), 1);
    }
}

#[test]
fn a_clock_that_jumps_forwards_removes_nothing_early() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.complete(1..=1);
    a.set_wall(START + 50 * LIMIT);
    assert_eq!(a.retain().segments, 0);
    a.restart(0);
    assert_eq!(a.retain().segments, 0, "the restart forgot the jump");
    a.run_for(LIMIT - 1);
    assert_eq!(a.retain().segments, 0);
    // The jump may be recorded a sixteenth of the limit late.
    a.run_for(LIMIT / 16 + 1);
    assert_eq!(a.retain().segments, 1, "a real age counts in the end");
}

#[test]
fn history_that_ended_while_the_clock_was_behind_is_not_removed_early() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.set_wall(START - 50 * LIMIT);
    a.complete(1..=1);
    a.set_wall(START);
    assert_eq!(a.retain().segments, 0);
    a.run_for(LIMIT - 1);
    assert_eq!(a.retain().segments, 0);
}

#[test]
fn a_restart_with_a_wrong_clock_removes_nothing_early() {
    for down in [0, 50 * LIMIT] {
        let mut a = Aged::new(config(RetentionMode::Drop));
        a.complete(1..=1);
        a.restart(down);
        assert_eq!(a.retain().segments, 0);
        a.run_for(LIMIT - 1);
        assert_eq!(a.retain().segments, 0);
    }
    // The read model is lost, and with it the clock: the history dates it.
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.complete(1..=1);
    a.rig.lose_hot();
    a.restart(50 * LIMIT);
    assert_eq!(a.retain().segments, 0);
}

/// Existing history is not deleted by a clock that is wrong when the limit is
/// first set.
#[test]
fn a_limit_that_is_new_starts_from_the_newest_history() {
    let mut a = Aged::new(SplitConfig {
        max_age_ms: 0,
        ..config(RetentionMode::Drop)
    });
    a.complete(1..=1);
    a.run_for(2 * LIMIT);
    a.complete(2..=2);
    a.wall += 50 * LIMIT;
    a.rig.config.max_age_ms = LIMIT;
    a.restart(0);
    // Files from before the limit hold any span of time.
    assert_eq!(a.retain().segments, 0);
    assert_eq!(a.keys(), [1, 2]);
}

/// H3: the late change comes at any step of the file's removal.
#[test]
fn a_late_change_to_an_expiring_file_loses_and_revives_nothing() {
    let mut kept = 0;
    for step in 0.. {
        let mut a = Aged::new(config(RetentionMode::Drop));
        a.complete(1..=2);
        a.run_for(LIMIT);
        let (weak, wall) = (Arc::downgrade(a.rig.store()), a.wall);
        let mut n = 0;
        let reached = Arc::new(AtomicUsize::new(0));
        let hit = reached.clone();
        a.rig.on_step(move |_| {
            if n == step {
                hit.store(1, Ordering::Relaxed);
                let s = weak.upgrade().unwrap();
                s.export_at_time(None, &[&updated(1, 9)], wall).unwrap();
            }
            n += 1;
        });
        a.retain();
        a.rig.no_hook();
        if reached.load(Ordering::Relaxed) == 0 {
            break;
        }
        a.rig.log.push(updated(1, 9));
        let keys = a.keys();
        assert!(keys.is_empty() || keys == [1, 2], "step {step}: {keys:?}");
        if !keys.is_empty() {
            kept += 1;
            assert!(
                a.rig.var(1).contains('9'),
                "step {step}: the change is lost"
            );
        }
        // Once more after a restart, then it expires for good.
        a.rig.drain();
        a.restart(0);
        a.rig.drain();
        assert_eq!(a.keys(), keys, "step {step}: changed by a restart");
        // The change moved it again, which starts the wait again. The restart
        // may have lost a sixteenth of the limit.
        a.run_for(2 * LIMIT);
        a.retain();
        assert_eq!(a.keys(), [0; 0], "step {step}");
        a.rig.push([updated(1, 10)]);
        a.rig.drain();
        assert_eq!(
            a.keys(),
            [0; 0],
            "step {step}: an expired instance came back"
        );
    }
    assert!(kept > 0, "the change never came first");
}

#[test]
fn the_incomplete_records_go_by_age_only_where_history_is_deleted() {
    for (mode, gone) in [(RetentionMode::Drop, 2), (RetentionMode::Archive, 0)] {
        let mut a = Aged {
            rig: with_archive(config(mode)),
            wall: START,
            ran: 0,
        };
        a.rig.open().unwrap();
        // They ended at 1 s by the clock of the log.
        a.wall = 1_000;
        a.set_clocks();
        a.rig.drain();
        assert_eq!(incomplete(&a.rig), 2);
        a.run_for(LIMIT - 1);
        assert_eq!(a.retain().incomplete, 0);
        a.run_for(2);
        assert_eq!(a.retain().incomplete, gone);
        assert_eq!(incomplete(&a.rig), 2 - gone);
    }
}

/// An archive that was away while a short limit released the jump.
#[test]
fn a_longer_limit_does_not_trust_a_jump_a_shorter_one_released() {
    let mut a = Aged::new(SplitConfig {
        max_age_ms: HOUR,
        ..config(RetentionMode::Archive)
    });
    a.complete(1..=1);
    a.set_wall(START + 50 * LIMIT);
    a.run_for(2 * HOUR);
    assert_eq!(a.retain().segments, 0, "no archive");
    a.rig.config.max_age_ms = LIMIT;
    a.restart(0);
    let store = a.rig.store();
    let done = store.enforce_retention(Some(&mut |_| Ok(()))).unwrap();
    assert_eq!(done.segments, 0, "two hours old");
}

/// The clock is wrong only between two readings of it.
#[test]
fn an_instance_that_ended_during_an_unseen_jump_is_not_removed_early() {
    for restart in [false, true] {
        let mut a = Aged::new(config(RetentionMode::Drop));
        a.wall = START - 50 * LIMIT;
        a.export(created(1, None));
        a.export(completed(1));
        a.wall = START;
        a.set_clocks();
        a.rig.drain();
        if restart {
            a.restart(0);
        }
        assert_eq!(a.retain().segments, 0);
        a.run_for(LIMIT - 1);
        assert_eq!(a.retain().segments, 0);
        a.run_for(LIMIT / 16 + 1);
        assert_eq!(a.retain().segments, 1);
    }
}

#[test]
fn a_limit_that_is_new_also_starts_from_the_old_archive() {
    let mut a = Aged {
        rig: with_archive(config(RetentionMode::Drop)),
        wall: 1_000 + 50 * LIMIT,
        ran: 0,
    };
    a.rig.open().unwrap();
    // Nothing else is dated.
    let conn = a.rig.store().conn.lock().unwrap();
    codec::delete_rows(&conn, UnitId::Instance(1)).unwrap();
    drop(conn);
    a.set_clocks();
    a.rig.drain();
    assert_eq!(incomplete(&a.rig), 2);
    assert_eq!(a.retain().incomplete, 0);
    a.run_for(LIMIT / 2);
    assert_eq!(a.retain().incomplete, 0);
}

/// This partition does not know when the instance that consumed it ended.
#[test]
fn a_correlation_of_another_partition_does_not_go_by_age() {
    let mut a = Aged {
        rig: only_correlations(config(RetentionMode::Drop), 1),
        wall: START,
        ran: 0,
    };
    a.set_clocks();
    a.rig.drain();
    let key = compose_key(a.rig.config.partition, 900);
    a.complete(key..=key);
    a.run_for(3 * LIMIT);
    assert_eq!(a.retain().aged_instances, 1);
    assert_eq!(correlations(&a.rig), 1);
}

/// As after an audit entry that settled late.
#[test]
fn an_instance_that_moves_late_does_not_join_a_newer_file() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    let now = a.wall;
    a.complete(1..=1);
    a.wall = now - 5 * SPAN;
    a.export(created(2, None));
    a.export(completed(2));
    a.wall = now;
    a.rig.drain();
    assert_eq!(a.rig.files("segment").len(), 1, "it waits");
    a.run_for(HOUR);
    a.rig.drain();
    assert_eq!(a.rig.files("segment").len(), 2);
    assert_eq!(a.keys(), [1, 2]);
}

/// What was learned about a row does not outlive it.
#[test]
fn history_goes_once_the_undated_row_beside_it_is_deleted() {
    let mut a = Aged::new(SplitConfig {
        max_age_ms: 0,
        ..config(RetentionMode::Drop)
    });
    for k in [1, 2] {
        a.export(created(k, None));
        a.export(completed(k));
    }
    let conn = a.rig.store().conn.lock().unwrap();
    conn.execute(
        "UPDATE process_instances SET end_date_ms = NULL WHERE key = 2",
        [],
    )
    .unwrap();
    drop(conn);
    a.rig.drain();
    a.rig.config.max_age_ms = LIMIT;
    a.restart(0);
    a.rig.drain();
    a.run_for(2 * LIMIT);
    assert_eq!(a.retain().segments, 0, "one never gets too old");
    a.export(deleted(2));
    a.rig.drain();
    assert_eq!(a.retain().aged_segments, 1);

    // The same for the old archive.
    let mut a = Aged {
        rig: with_archive(config(RetentionMode::Drop)),
        wall: 1_000,
        ran: 0,
    };
    a.rig.open().unwrap();
    a.set_clocks();
    a.rig.drain();
    let file = a.rig.dir.join("shard.incomplete.sqlite");
    let conn = rusqlite::Connection::open(file).unwrap();
    conn.execute(
        "UPDATE process_instances SET end_date_ms = NULL WHERE key = 9",
        [],
    )
    .unwrap();
    drop(conn);
    a.run_for(2 * LIMIT);
    assert_eq!(a.retain().incomplete, 0);
    a.export(deleted(9));
    a.rig.drain();
    assert_eq!(a.retain().incomplete, 1);
}

/// The same while the limit was off, when nothing watched the clock.
#[test]
fn a_limit_that_is_set_again_does_not_trust_what_ended_without_it() {
    // The instance joins the file from before, or gets one of its own.
    for segment_instances in [100, 1] {
        let mut a = Aged::new(SplitConfig {
            segment_instances,
            ..config(RetentionMode::Drop)
        });
        a.complete(1..=1);
        a.run_for(3 * LIMIT);
        a.rig.drain();
        a.rig.config.max_age_ms = 0;
        a.restart(0);
        a.rig.drain();
        let right = a.wall;
        a.wall -= 50 * LIMIT;
        a.export(created(2, None));
        a.export(completed(2));
        a.wall = right;
        a.set_clocks();
        a.rig.drain();
        a.rig.config.max_age_ms = LIMIT;
        a.restart(0);
        a.retain();
        assert!(a.keys().contains(&2), "{segment_instances}");
        a.run_for(LIMIT - 1);
        a.retain();
        assert!(a.keys().contains(&2), "{segment_instances}");
        a.run_for(LIMIT / 16 + 1);
        a.retain();
        assert_eq!(a.keys(), [0; 0]);
    }
}

/// As after an upgrade, or after the hot store was lost.
#[test]
fn a_file_of_an_unknown_window_takes_no_more_units() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.complete(1..=1);
    a.export(created(2, None));
    a.export(completed(2));
    let conn = a.rig.store().conn.lock().unwrap();
    conn.execute_batch(
        "DELETE FROM split_control WHERE k LIKE 'opened_%';
         UPDATE process_instances SET end_date_ms = NULL WHERE key = 2",
    )
    .unwrap();
    drop(conn);
    a.rig.drain();
    assert_eq!(a.rig.files("segment").len(), 2);
    a.run_for(2 * LIMIT);
    assert_eq!(a.retain().aged_segments, 1);
    assert_eq!(a.keys(), [2]);
}

#[test]
fn a_file_of_another_span_takes_no_more_units() {
    for (before, after) in [(LIMIT, 10 * LIMIT), (10 * LIMIT, LIMIT)] {
        let mut a = Aged::new(SplitConfig {
            max_age_ms: before,
            ..config(RetentionMode::Drop)
        });
        a.complete(1..=1);
        a.rig.config.max_age_ms = after;
        a.restart(0);
        a.complete(2..=2);
        assert_eq!(a.rig.files("segment").len(), 2, "{before} {after}");
    }
}

/// Neither a file that opens meanwhile nor newer units make the wait longer.
#[test]
fn a_late_instance_waits_an_hour_at_most_on_a_busy_node() {
    let minute = HOUR / 60;
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.run_for(SPAN - 30 * minute);
    let now = a.wall;
    a.complete(1..=1);
    a.wall = now - 5 * SPAN;
    a.export(created(2, None));
    a.export(completed(2));
    a.wall = now;
    a.rig.drain();
    a.run_for(59 * minute);
    a.complete(3..=3);
    assert_eq!(a.rig.files("segment").len(), 2);
    assert_eq!(a.rig.places()[&2], Place::Hot, "it waits");
    a.run_for(minute);
    a.complete(4..=4);
    assert_eq!(a.rig.places()[&2], Place::History);
    assert_eq!(a.rig.places()[&4], Place::History);
    assert_eq!(a.rig.files("segment").len(), 4);
}

#[test]
fn a_file_that_stays_is_not_read_for_a_later_one() {
    let mut a = Aged {
        rig: only_correlations(config(RetentionMode::Archive), 3),
        wall: START,
        ran: 0,
    };
    a.set_clocks();
    a.rig.drain();
    let opened = Arc::new(AtomicUsize::new(0));
    for round in [0, 1] {
        let key = compose_key(a.rig.config.partition, 900 + round);
        a.complete(key..=key);
        a.run_for(3 * LIMIT);
        opened.store(0, Ordering::Relaxed);
        let seen = opened.clone();
        a.rig.on_step(move |name| {
            seen.fetch_add(usize::from(name == "archive view opens"), Ordering::Relaxed);
        });
        let done = a.rig.store().enforce_retention(Some(&mut |_| Ok(())));
        assert_eq!(done.unwrap().segments, 1);
        a.rig.no_hook();
        assert_eq!(opened.load(Ordering::Relaxed), 1, "round {round}");
    }
    assert_eq!(correlations(&a.rig), 3);
}

/// A release without the age limit ran in between: it knows neither the clock
/// nor the record of hand-offs, so it leaves both as they were.
#[test]
fn what_an_older_release_handed_off_waits_a_whole_limit() {
    // The instance joins the file from before, or gets one of its own.
    for segment_instances in [100, 1] {
        let mut a = Aged::new(SplitConfig {
            segment_instances,
            ..config(RetentionMode::Drop)
        });
        a.complete(1..=1);
        a.run_for(3 * LIMIT);
        a.rig.drain();
        let table = |a: &Aged| -> Vec<(i64, i64, i64)> {
            let conn = a.rig.store().conn.lock().unwrap();
            conn.prepare("SELECT segment, seq, ran FROM split_segment_ran")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        let before = table(&a);
        a.rig.config.max_age_ms = 0;
        a.restart(0);
        let right = a.wall;
        a.wall -= 50 * LIMIT;
        a.export(created(2, None));
        a.export(completed(2));
        a.wall = right;
        a.set_clocks();
        a.rig.drain();
        assert_eq!(table(&a), before, "as an older release leaves it");
        a.rig.config.max_age_ms = LIMIT;
        a.restart(0);
        a.retain();
        a.run_for(LIMIT - 1);
        a.retain();
        assert!(a.keys().contains(&2), "{segment_instances}");
        a.run_for(LIMIT / 16 + 1);
        a.retain();
        assert_eq!(a.keys(), [0; 0]);
    }
}

/// An earlier release drops a file and leaves the record of its hand-off.
#[test]
fn what_an_older_release_dropped_leaves_no_record() {
    // Opened again with an age limit, and without one.
    for limit in [LIMIT, 0] {
        let mut a = Aged::new(config(RetentionMode::Drop));
        let records = |a: &Aged| -> i64 {
            let conn = a.rig.store().conn.lock().unwrap();
            conn.query_row("SELECT COUNT(*) FROM split_segment_ran", [], |r| r.get(0))
                .unwrap()
        };
        for key in 1..=3 {
            a.rig.config.max_age_ms = LIMIT;
            a.restart(0);
            a.complete(key..=key);
            a.sql("DELETE FROM split_segments");
            assert_eq!(records(&a), 1, "as an older release leaves it");
            a.rig.config.max_age_ms = limit;
            a.restart(0);
            assert_eq!(records(&a), 0);
            assert_eq!(a.rig.files("segment").len(), 0);
        }
        // The record of a file that is still there stays.
        a.rig.config.max_age_ms = LIMIT;
        a.restart(0);
        a.complete(4..=4);
        a.restart(0);
        assert_eq!(records(&a), 1);
    }
}

#[test]
fn a_limit_that_is_new_removes_nothing_before_the_node_ran_for_it() {
    let mut a = Aged::new(SplitConfig {
        max_age_ms: 0,
        ..config(RetentionMode::Drop)
    });
    a.complete(1..=1);
    a.run_for(3 * LIMIT);
    a.complete(2..=2);
    a.rig.config.max_age_ms = LIMIT;
    a.restart(0);
    a.retain();
    a.run_for(LIMIT - 1);
    assert_eq!(a.retain().segments, 0);
    a.run_for(1);
    assert_eq!(a.retain().segments, 1);
}

/// Each pass finds new units of both kinds, so no file is ever left without
/// more to take.
#[test]
fn units_with_and_without_an_end_both_move_under_a_steady_load() {
    let minute = HOUR / 60;
    let mut a = Aged::new(config(RetentionMode::Drop));
    let mut arrived = BTreeMap::new();
    for pass in 0..300 {
        let (undated, dated) = (1_000 + pass, 2_000 + pass);
        for k in [undated, dated] {
            a.export(created(k, None));
            a.export(completed(k));
            arrived.insert(k, a.ran);
        }
        let conn = a.rig.store().conn.lock().unwrap();
        conn.execute(
            "UPDATE process_instances SET end_date_ms = NULL WHERE key = ?1",
            [undated as i64],
        )
        .unwrap();
        drop(conn);
        a.rig.store().move_completed().unwrap();
        for (k, place) in a.rig.places() {
            let waited = a.ran - arrived[&k];
            // One pass more, when both kinds are overdue.
            assert!(
                place == Place::History || waited <= HOUR + minute,
                "{k} waits for {waited} ms"
            );
        }
        a.run_for(minute);
    }
    // They take turns by the hour, not by the pass.
    let files = a.rig.files("segment").len();
    assert!((4..=7).contains(&files), "{files}");
}

/// The file before it is not past the limit, and the archive refuses it.
#[test]
fn a_file_the_archive_refuses_does_not_keep_a_later_one() {
    let mut a = Aged::new(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        ..config(RetentionMode::Archive)
    });
    a.export(created(1, None));
    a.export(completed(1));
    let conn = a.rig.store().conn.lock().unwrap();
    conn.execute("UPDATE process_instances SET end_date_ms = NULL", [])
        .unwrap();
    drop(conn);
    a.rig.drain();
    a.complete(2..=3);
    a.run_for(LIMIT);
    let mut taken = Vec::new();
    let mut sink = |lines: &[String]| {
        if lines.iter().any(|l| l.contains("\"instanceKey\":1,")) {
            return Err(std::io::Error::other("too large"));
        }
        taken.extend_from_slice(lines);
        Ok(())
    };
    let done = a.rig.store().enforce_retention(Some(&mut sink)).unwrap();
    assert_eq!((done.aged_segments, done.archived), (2, 2));
    assert_eq!(taken.len(), 2);
    assert_eq!(a.keys(), [1]);
}

#[test]
fn a_pass_looks_once_at_each_file() {
    let mut a = Aged::new(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        ..config(RetentionMode::Drop)
    });
    for k in 1..=3 {
        a.export(created(k, None));
        a.export(completed(k));
    }
    let conn = a.rig.store().conn.lock().unwrap();
    conn.execute("UPDATE process_instances SET end_date_ms = NULL", [])
        .unwrap();
    drop(conn);
    a.rig.drain();
    a.complete(4..=8);
    a.run_for(LIMIT);
    let looked = Arc::new(AtomicUsize::new(0));
    let seen = looked.clone();
    a.rig.on_step(move |name| {
        let is = name == "age of a segment checked";
        seen.fetch_add(usize::from(is), Ordering::Relaxed);
    });
    assert_eq!(a.retain().segments, 5);
    a.rig.no_hook();
    assert_eq!(looked.load(Ordering::Relaxed), 8);
    assert_eq!(a.keys(), [1, 2, 3]);
}

/// How often `body` did each kind of work.
fn work(body: impl FnOnce()) -> BTreeMap<&'static str, usize> {
    crate::store::history::split::WORK.take();
    body();
    crate::store::history::split::WORK.take()
}

/// A release without the age limit does not know the record of the window, so
/// it leaves that as it was when it adds to the file.
#[test]
fn a_file_an_older_release_added_to_takes_no_more_units() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.complete(1..=1);
    a.sql("CREATE TEMP TABLE kept AS SELECT k, v FROM split_control WHERE k LIKE 'opened_%'");
    let kept: Vec<(String, i64)> = {
        let conn = a.rig.store().conn.lock().unwrap();
        let mut rows = conn.prepare("SELECT k, v FROM kept").unwrap();
        rows.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    a.rig.config.max_age_ms = 0;
    a.restart(0);
    // Like a correlation of another partition, it never gets too old.
    a.export(created(2, None));
    a.export(completed(2));
    a.sql("UPDATE process_instances SET end_date_ms = NULL WHERE key = 2");
    a.rig.drain();
    assert_eq!(a.rig.files("segment").len(), 1);
    for (k, v) in kept {
        a.sql(&format!(
            "INSERT OR REPLACE INTO split_control (k, v) VALUES ('{k}', {v})"
        ));
    }
    a.rig.config.max_age_ms = LIMIT;
    a.restart(0);
    a.complete(3..=3);
    assert_eq!(a.rig.files("segment").len(), 2);
    a.run_for(2 * LIMIT);
    assert_eq!(a.retain().aged_instances, 1);
    assert_eq!(a.keys(), [1, 2]);
}

/// Each window waits for itself: what keeps arriving for one does not keep
/// another in the hot store.
#[test]
fn a_steady_stream_into_one_window_does_not_starve_another() {
    let minute = HOUR / 60;
    // The stream is for an older window than the one that waits, and the open
    // file is of a newer one than both, or of the stream's.
    for newest_is_open in [true, false] {
        let mut a = Aged::new(config(RetentionMode::Drop));
        let (older, newer) = (START - 5 * SPAN, START - 3 * SPAN);
        if newest_is_open {
            a.complete(1..=1);
        } else {
            a.late(1, older);
            a.rig.drain();
        }
        a.late(2, newer);
        for pass in 0..130 {
            a.late(1_000 + pass, older);
            a.rig.store().move_completed().unwrap();
            a.run_for(minute);
            if pass > 62 {
                assert_eq!(a.rig.places()[&2], Place::History, "pass {pass}");
            }
        }
        // They take turns by the hour, not by the pass.
        let files = a.rig.files("segment").len();
        assert!(files <= 6, "{files}");
    }
}

/// A backlog of many windows reads each instance to copy it and to check it,
/// not once more for every window before its own.
#[test]
fn a_backlog_of_many_windows_reads_only_what_moves() {
    const N: u64 = 30;
    let mut a = Aged::new(config(RetentionMode::Drop));
    for k in 1..=N {
        a.late(k, START - (N - k) * SPAN);
    }
    let done = work(|| while a.rig.store().move_completed().unwrap().moved > 0 {});
    assert_eq!(a.rig.files("segment").len() as u64, N);
    assert_eq!(done["unit read from hot"] as u64, 2 * N);
    // Nor does a new file look at the sizes of all others.
    assert!(done["file size read"] as u64 <= 3 * N, "{done:?}");
}

/// Many files that get too old together: the mover and queued changes get their
/// turn in between, and no file is looked at again for each one that goes.
#[test]
fn files_that_expire_together_go_in_bounded_passes() {
    let most = crate::store::history::retention::MAX_DROPS;
    let files = most + 5;
    let mut a = Aged::new(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        ..config(RetentionMode::Drop)
    });
    a.complete(1..=files as u64);
    a.run_for(LIMIT);
    let mut gone = 0;
    for expected in [most, 5, 0] {
        let done = work(|| assert_eq!(a.retain().segments, expected));
        assert_eq!(done["directory listed"], 1);
        let sizes = done.get("file size read").copied().unwrap_or(0);
        // The last one is still open, and its size is recorded when it closes.
        assert!(sizes <= files - gone + 1, "{sizes} sizes read");
        gone += expected;
        assert_eq!(a.rig.files("segment").len(), files - gone);
    }
}

/// The only instance of a new file is deleted while it is copied, and the next
/// one is of another window: the file stays empty.
#[test]
fn a_file_that_never_took_a_unit_goes_by_age() {
    let mut a = Aged::new(config(RetentionMode::Drop));
    a.export(created(1, None));
    a.export(completed(1));
    let store = Arc::downgrade(a.rig.store());
    let mut done = false;
    a.rig.on_step(move |name| {
        if name == "copy synced, hot still owns" && !std::mem::replace(&mut done, true) {
            let s = store.upgrade().unwrap();
            s.export_at_time(None, &[&deleted(1)], START).unwrap();
        }
    });
    assert!(a.rig.store().move_completed().unwrap().refused);
    a.rig.no_hook();
    a.rig.log.push(deleted(1));
    // Still open, it is there for the next batch.
    assert_eq!(a.retain().segments, 0);
    a.run_for(LIMIT);
    a.complete(2..=2);
    assert_eq!(a.rig.files("segment").len(), 2);
    let gone = a.retain();
    assert_eq!((gone.segments, gone.instances), (1, 0));
    assert_eq!(a.rig.files("segment").len(), 1);
    assert_eq!(a.keys(), [2]);
}

/// What retention remembers about a file goes with the file.
#[test]
fn nothing_is_remembered_about_files_that_are_gone() {
    const N: u64 = 3;
    for max_age_ms in [0, LIMIT] {
        let mut a = Aged {
            rig: only_correlations(
                SplitConfig {
                    max_bytes: 0,
                    max_age_ms,
                    ..config(RetentionMode::Archive)
                },
                N,
            ),
            wall: START,
            ran: 0,
        };
        a.set_clocks();
        let retain = |a: &Aged| {
            let mut sink = |_: &[String]| Ok(());
            a.rig.store().enforce_retention(Some(&mut sink)).unwrap()
        };
        assert_eq!(retain(&a).segments, 0, "the archive cannot take them");
        for i in 0..N {
            a.export(deleted(compose_key(1, 10 * (i + 1))));
            assert_eq!(retain(&a).segments, 1);
            // The pass that drops a file may leave that to the next one.
            retain(&a);
            let split = a.rig.store().split.as_ref().unwrap();
            let live = split.live.lock().unwrap();
            let files = a.rig.files("segment").len();
            assert_eq!(files as u64, N - i - 1);
            assert!(live.remembered() <= files, "{max_age_ms}");
        }
    }
}
