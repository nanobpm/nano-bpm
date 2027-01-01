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
    a.run_for(SPAN);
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
