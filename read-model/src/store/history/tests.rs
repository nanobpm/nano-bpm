//! The invariants of ADR 0075 for the embedded store. Every test compares the
//! split pair with a store that projected the same log without a split.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nanobpmn_engine_core::{Event, Key, MessageSubscriptionKind, Value, compose_key};

use super::split::{LogRange, Place, RetentionMode, Split, SplitConfig};
use super::{
    ArchiveProgress, ArchiveTo, HistoryError, RetentionSummary, Scope, TableRows, UnitId, codec,
    hot, sqlite,
};
use crate::store::ReadStore;

mod age_limit;
mod failure_cases;
mod reads;
mod watch;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A log and the pair of stores that project it.
struct Rig {
    dir: PathBuf,
    log: Vec<Event>,
    floor: u64,
    config: SplitConfig,
    store: Option<Arc<ReadStore>>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.store = None;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn created(key: Key, parent: Option<Key>) -> Event {
    Event::ProcessInstanceCreated {
        instance_key: key,
        process_id: "p".to_string(),
        variables: BTreeMap::from([("a".to_string(), Value::Int(1))]),
        created_at: 5,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 42,
        version: 1,
        parent_process_instance_key: parent,
        parent_element_instance_key: None,
    }
}

fn completed(key: Key) -> Event {
    Event::ProcessInstanceCompleted { instance_key: key }
}

fn deleted(key: Key) -> Event {
    Event::ProcessInstanceHistoryDeleted { instance_key: key }
}

fn updated(key: Key, to: i64) -> Event {
    Event::VariablesUpdated {
        instance_key: key,
        variables: BTreeMap::from([("a".to_string(), Value::Int(to))]),
    }
}

impl Rig {
    fn with(config: SplitConfig) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "nano-split-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut rig = Self {
            dir,
            log: Vec::new(),
            floor: 0,
            config,
            store: None,
        };
        rig.open().unwrap();
        rig
    }

    /// A copy of the closed pair, to start many cases from one state.
    fn fork(&self) -> Self {
        let mut to = self.fork_closed();
        to.open().unwrap();
        to
    }

    fn fork_closed(&self) -> Self {
        assert!(self.store.is_none());
        let to = Self {
            dir: self
                .dir
                .with_extension(format!("{}", NEXT.fetch_add(1, Ordering::Relaxed))),
            log: self.log.clone(),
            floor: self.floor,
            config: self.config.clone(),
            store: None,
        };
        std::fs::create_dir_all(&to.dir).unwrap();
        for f in std::fs::read_dir(&self.dir).unwrap() {
            let f = f.unwrap().path();
            std::fs::copy(&f, to.dir.join(f.file_name().unwrap())).unwrap();
        }
        to
    }

    fn new() -> Self {
        Self::with(SplitConfig::default())
    }

    fn path(&self) -> PathBuf {
        self.dir.join("shard.sqlite")
    }

    fn range(&self) -> LogRange {
        LogRange {
            floor: self.floor,
            end: self.log.len() as u64,
        }
    }

    fn store(&self) -> &Arc<ReadStore> {
        self.store.as_ref().unwrap()
    }

    /// Opens the pair the way the server does: open, rebuild if asked, catch up.
    fn open(&mut self) -> Result<(), HistoryError> {
        self.store = None;
        let store = ReadStore::open_split(
            &self.path(),
            self.config.clone(),
            self.range(),
            0,
            Box::new(|| None),
        )?;
        self.store = Some(Arc::new(store));
        if self.store().split_rebuilding()? {
            self.replay()?;
        } else {
            self.catch_up();
        }
        Ok(())
    }

    fn replay(&self) -> Result<(), HistoryError> {
        self.store().set_split_log_range(self.range());
        self.store().begin_split_rebuild()?;
        self.catch_up();
        self.store().finish_split_rebuild()
    }

    fn rebuild(&self) -> Result<(), HistoryError> {
        self.store().set_split_log_range(self.range());
        self.store().reset()?;
        self.replay()
    }

    fn catch_up(&self) {
        let exported = || {
            let conn = self.store().conn.lock().unwrap();
            hot::exported(&conn).unwrap()
        };
        let skip = self.floor.saturating_sub(exported());
        self.store().advance_exported(skip as usize).unwrap();
        let base = exported();
        let rest: Vec<&Event> = self.log.iter().skip(base as usize).collect();
        if !rest.is_empty() {
            self.store().export_at_time(None, &rest, 1_000).unwrap();
        }
    }

    fn push(&mut self, events: impl IntoIterator<Item = Event>) {
        for e in events {
            self.log.push(e);
            self.catch_up();
        }
    }

    fn drain(&self) {
        while self.store().move_completed().unwrap().moved > 0 {}
    }

    fn crash(&mut self) {
        self.open().unwrap();
    }

    fn lose_hot(&mut self) {
        self.store = None;
        for end in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(self.dir.join(format!("shard.sqlite{end}")));
        }
    }

    /// A copy of the hot store as a backup takes it.
    fn back_up_hot(&self) -> PathBuf {
        let copy = self.dir.join("backup");
        let src = rusqlite::Connection::open(self.path()).unwrap();
        src.execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
            .unwrap();
        copy
    }

    fn restore_hot(&mut self, copy: &std::path::Path) {
        self.lose_hot();
        std::fs::rename(copy, self.path()).unwrap();
    }

    fn files(&self, part: &str) -> Vec<PathBuf> {
        let mut out: Vec<PathBuf> = std::fs::read_dir(&self.dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                let name = p.file_name().unwrap().to_string_lossy().into_owned();
                name.ends_with(".sqlite")
                    && name != "shard.sqlite"
                    && name.contains("ledger") == (part == "ledger")
            })
            .collect();
        out.sort();
        out
    }

    fn places(&self) -> BTreeMap<Key, Place> {
        let list = self
            .store()
            .split_view(Scope::All)
            .unwrap()
            .instances()
            .unwrap();
        let map: BTreeMap<_, _> = list.iter().copied().collect();
        assert_eq!(
            map.len(),
            list.len(),
            "an instance is in both stores: {list:?}"
        );
        map
    }

    /// Stops the store at the `n`th step with an error; counts all of them.
    fn crash_at(&self, n: usize) -> Arc<AtomicUsize> {
        let seen = Arc::new(AtomicUsize::new(0));
        let count = seen.clone();
        *self.store().split.as_ref().unwrap().on_step.lock().unwrap() =
            Some(Box::new(move |name| {
                if count.fetch_add(1, Ordering::Relaxed) == n {
                    return Err(HistoryError::Database(format!("crash: {name}")));
                }
                Ok(())
            }));
        seen
    }

    fn on_step(&self, mut f: impl FnMut(&'static str) + Send + 'static) {
        *self.store().split.as_ref().unwrap().on_step.lock().unwrap() =
            Some(Box::new(move |name| {
                f(name);
                Ok(())
            }));
    }

    fn no_hook(&self) {
        *self.store().split.as_ref().unwrap().on_step.lock().unwrap() = None;
    }

    /// Every instance is there once, with exactly the rows of an unsplit store.
    fn check(&self, context: &str) {
        self.check_against(&plain(&self.log), context);
    }

    fn check_against(&self, plain: &ReadStore, context: &str) {
        let conn = plain.conn.lock().unwrap();
        let want: BTreeMap<Key, Vec<TableRows>> = conn
            .prepare("SELECT key FROM process_instances")
            .unwrap()
            .query_map([], |r| r.get::<_, i64>(0))
            .unwrap()
            .map(|k| k.unwrap() as Key)
            .map(|k| (k, codec::read_rows(&conn, UnitId::Instance(k)).unwrap()))
            .collect();
        let view = self.store().split_view(Scope::All).unwrap();
        let got: BTreeMap<Key, Vec<TableRows>> = self
            .places()
            .keys()
            .map(|k| {
                let unit = view.read(UnitId::Instance(*k)).unwrap().unwrap().1;
                (*k, unit.rows)
            })
            .collect();
        assert_eq!(got, want, "{context}");
    }

    fn query(&self, sql: &str) -> i64 {
        let conn = self.store().conn.lock().unwrap();
        conn.query_row(sql, [], |r| r.get(0)).unwrap()
    }

    fn var(&self, key: Key) -> String {
        let view = self.store().split_view(Scope::Instance(key)).unwrap();
        format!("{:?}", view.read(UnitId::Instance(key)).unwrap().unwrap().1)
    }
}

fn run(rig: &mut Rig, keys: std::ops::RangeInclusive<Key>) {
    for k in keys {
        rig.push([created(k, None), completed(k)]);
    }
}

#[test]
fn completed_instances_move_and_running_ones_stay() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=3);
    rig.push([created(9, None)]);
    rig.drain();
    let p = rig.places();
    assert_eq!(p[&1], Place::History);
    assert_eq!(p[&9], Place::Hot);
    rig.check("after a move");
    rig.crash();
    rig.check("after a restart");
}

/// #4974: the mover rests three times as long as the projection waited for a
/// lock, once, and not at all when the projection did not wait.
#[test]
fn the_mover_rests_in_proportion_to_what_the_projection_waited() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    let store = rig.store().clone();
    let _ = store.mover_rest().unwrap();
    assert_eq!(store.mover_rest().unwrap(), Duration::ZERO);

    let hold = Duration::from_millis(20);
    let (more, base) = ([created(3, None), completed(3)], rig.log.len() as u64);
    std::thread::scope(|s| {
        let held = store.write_lock.lock().unwrap();
        let before = store.write_lock.blocked();
        let projection = s.spawn(|| {
            let refs: Vec<&Event> = more.iter().collect();
            store.export_at_time(Some(base), &refs, 1_000).unwrap();
        });
        while store.write_lock.blocked() == before {
            std::thread::yield_now();
        }
        std::thread::sleep(hold);
        drop(held);
        projection.join().unwrap();
    });
    let waited = store.last_export_stages().lock_wait;
    assert!(waited >= hold);
    let rest = store.mover_rest().unwrap();
    // A slow machine may make the projection wait long enough to reach the cap.
    let longest = Duration::from_secs(5);
    // The counter keeps whole microseconds.
    let lost = (waited * 3).min(longest) - rest;
    assert!(lost < Duration::from_micros(4), "{waited:?} {rest:?}");
    assert_eq!(store.mover_rest().unwrap(), Duration::ZERO, "owed once");

    // However long the wait was, the mover goes on.
    let split = store.split.as_ref().unwrap();
    split.projection_waited(Duration::from_secs(3600));
    assert_eq!(store.mover_rest().unwrap(), longest);
    assert!(store.move_completed_sharing().unwrap().moved > 0);
}

/// Stops the mover at each of its steps, then does `after`.
fn at_every_step(late_change: bool, after: fn(&mut Rig)) {
    let mut start = Rig::with(SplitConfig {
        batch_units: 2,
        segment_instances: 2,
        ..SplitConfig::default()
    });
    run(&mut start, 1..=2);
    start.drain();
    // Work of every kind is pending: moves, a recall and a deletion.
    start.push([updated(1, 7), deleted(2)]);
    run(&mut start, 3..=5);
    start.store = None;
    for n in 0.. {
        let mut rig = start.fork();
        let seen = rig.crash_at(n);
        while matches!(rig.store().move_completed(), Ok(m) if m.moved > 0) {}
        let finished = seen.load(Ordering::Relaxed) <= n;
        rig.no_hook();
        if late_change {
            // Only the hot store and the log have it.
            rig.push([updated(3, 8)]);
        }
        after(&mut rig);
        rig.check(&format!("stopped at step {n}"));
        rig.drain();
        rig.crash();
        rig.check(&format!("stopped at step {n}, drained, restarted"));
        if finished {
            assert!(n > 20, "only {n} steps");
            return;
        }
    }
}

fn lose_and_open(rig: &mut Rig) {
    rig.lose_hot();
    rig.open().unwrap();
}

#[test]
fn a_crash_at_every_step_of_a_move() {
    at_every_step(false, Rig::crash);
}

#[test]
fn a_crash_at_every_step_of_a_move_with_a_late_change() {
    at_every_step(true, Rig::crash);
}

#[test]
fn the_loss_of_the_hot_store_at_every_step_of_a_move() {
    at_every_step(false, lose_and_open);
}

#[test]
fn the_loss_of_the_hot_store_at_every_step_of_a_move_with_a_late_change() {
    at_every_step(true, lose_and_open);
}

#[test]
fn a_rebuild_at_every_step_of_a_move() {
    at_every_step(false, |rig| rig.rebuild().unwrap());
}

#[test]
fn a_read_at_every_step_and_across_every_step_sees_each_instance_once() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 2,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=2);
    rig.drain();
    rig.push([updated(1, 7)]);
    run(&mut rig, 3..=5);
    let store = Arc::downgrade(rig.store());
    let old = Arc::new(Mutex::new(Vec::new()));
    let views = old.clone();
    let steps = Arc::new(AtomicUsize::new(0));
    let count = steps.clone();
    rig.on_step(move |name| {
        let store = store.upgrade().unwrap();
        let view = store.split_view(Scope::All).unwrap();
        let keys: Vec<Key> = view.instances().unwrap().iter().map(|i| i.0).collect();
        assert_eq!(keys, [1, 2, 3, 4, 5], "at {name}");
        views.lock().unwrap().push((name, view));
        count.fetch_add(1, Ordering::Relaxed);
    });
    rig.drain();
    rig.no_hook();
    assert!(steps.load(Ordering::Relaxed) > 10);
    for (name, view) in old.lock().unwrap().drain(..) {
        let keys: Vec<Key> = view.instances().unwrap().iter().map(|i| i.0).collect();
        assert_eq!(keys, [1, 2, 3, 4, 5], "a view from {name}, read at the end");
    }
}

/// Runs `between` after a read took its hot snapshot, before it opens the
/// history, and returns what the read then sees.
fn read_around(rig: &Rig, between: impl Fn(&ReadStore) + Send + 'static) -> Vec<Key> {
    let store = Arc::downgrade(rig.store());
    let mut done = false;
    rig.on_step(move |name| {
        if name == "view: hot snapshot open" && !std::mem::replace(&mut done, true) {
            between(&store.upgrade().unwrap());
        }
    });
    let view = rig.store().split_view(Scope::All).unwrap();
    rig.no_hook();
    view.instances().unwrap().iter().map(|i| i.0).collect()
}

#[test]
fn a_batch_a_recall_or_an_expiry_between_the_two_snapshots_is_harmless() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    let moved = |s: &ReadStore| assert_eq!(s.move_completed().unwrap().moved, 2);
    assert_eq!(read_around(&rig, moved), [1, 2]);
    // The recall and the second hand-off remove the copy the read would use.
    rig.log.push(updated(1, 9));
    let seen = read_around(&rig, |s| {
        s.export_at_time(None, &[&updated(1, 9)], 1_000).unwrap();
        assert_eq!(s.move_completed().unwrap().moved, 1);
    });
    assert_eq!(seen, [1, 2]);
    rig.check("after the recall");

    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        max_instances: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=2);
    rig.drain();
    let seen = read_around(&rig, |s| {
        assert_eq!(s.enforce_retention(None).unwrap().instances, 1);
    });
    assert_eq!(seen, [2], "expiry is not an error");
}

#[test]
fn an_instance_that_changes_while_it_is_copied_is_not_handed_off() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    let store = Arc::downgrade(rig.store());
    let mut done = false;
    rig.on_step(move |name| {
        if name == "copy synced, hot still owns" && !std::mem::replace(&mut done, true) {
            let s = store.upgrade().unwrap();
            s.export_at_time(None, &[&updated(1, 9)], 1_000).unwrap();
        }
    });
    assert!(rig.store().move_completed().unwrap().refused);
    rig.no_hook();
    rig.log.push(updated(1, 9));
    rig.check("refused");
    rig.drain();
    rig.check("moved with the change");
}

#[test]
fn a_late_change_is_applied_once_and_never_leaves_a_fragment() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        max_instances: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=2);
    rig.drain();
    rig.push([updated(2, 7)]);
    assert_eq!(rig.places()[&2], Place::Hot);
    rig.check("recalled");
    // The old copy is still needed: retention waits.
    assert_eq!(rig.store().enforce_retention(None).unwrap().segments, 0);
    rig.drain();
    rig.check("handed off again");
    rig.store().enforce_retention(None).unwrap();
    assert!(!rig.places().contains_key(&1));
    rig.push([updated(1, 8)]);
    assert!(
        !rig.places().contains_key(&1),
        "an expired instance came back"
    );
}

#[test]
fn a_replica_that_moved_at_another_time_has_the_same_rows_and_revision() {
    let mut early = Rig::new();
    run(&mut early, 1..=1);
    early.drain();
    early.push([updated(1, 7)]);
    early.drain();
    let mut late = Rig::new();
    late.push(early.log.clone());
    late.drain();
    assert_eq!(early.var(1), late.var(1));
}

#[test]
fn a_change_waits_for_a_missing_file_and_reads_name_it() {
    // `Off` with a count is the fixed cap.
    for (mode, max_instances) in [
        (RetentionMode::Off, 0),
        (RetentionMode::Off, 1),
        (RetentionMode::Drop, 0),
        (RetentionMode::Archive, 0),
    ] {
        let mut rig = Rig::with(SplitConfig {
            retention: mode,
            max_instances,
            ..SplitConfig::default()
        });
        run(&mut rig, 1..=1);
        rig.drain();
        let file = rig.files("segment").pop().unwrap();
        let aside = file.with_extension("aside");
        rig.store = None;
        std::fs::rename(&file, &aside).unwrap();
        rig.open().unwrap();
        rig.push([updated(1, 7), updated(1, 8)]);
        let err = rig
            .store()
            .split_view(Scope::All)
            .err()
            .unwrap()
            .to_string();
        let name = file.file_name().unwrap().to_string_lossy().into_owned();
        assert!(err.contains(&name), "{err}");
        // The mover stops, and never makes an empty file in its place.
        run(&mut rig, 2..=2);
        assert!(rig.store().move_completed().is_err());
        assert!(!file.exists());
        rig.store = None;
        std::fs::rename(&aside, &file).unwrap();
        rig.open().unwrap();
        rig.drain();
        rig.check("the file is back");
    }
}

#[test]
fn deleting_a_tree_reaches_descendants_after_the_middle_expired() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        max_instances: 2,
        ..SplitConfig::default()
    });
    rig.push([created(1, None), created(2, Some(1)), created(3, Some(2))]);
    // The middle one and the root expire; the leaf is still held.
    for k in [2, 1, 3] {
        rig.push([completed(k)]);
        rig.drain();
    }
    run(&mut rig, 4..=4);
    rig.drain();
    rig.store().enforce_retention(None).unwrap();
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [3, 4]);
    rig.push([deleted(1)]);
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [4]);
    rig.drain();
    rig.crash();
    rig.lose_hot();
    rig.open().unwrap();
    assert!(!rig.places().contains_key(&3), "the deletion was forgotten");
}

#[test]
fn a_rebuild_does_not_undo_a_pending_deletion() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.drain();
    rig.push([deleted(1)]);
    rig.rebuild().unwrap();
    rig.check("rebuilt");
    rig.drain();
    rig.check("removed");
}

#[test]
fn lost_events_are_withdrawn_and_reused_positions_are_newer() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.push([updated(1, 7), created(3, None), completed(3)]);
    rig.drain();
    rig.check("before the loss");
    // The log lost the update and all of instance 3.
    rig.log.truncate(4);
    rig.rebuild().unwrap();
    rig.check("after the loss");
    rig.push([updated(1, 8), created(3, None), completed(3)]);
    rig.drain();
    rig.check("new lineage");
    rig.crash();
    rig.check("new lineage, restarted");
}

/// A pair that took over an unsplit store holding `log`.
fn taken_over(config: SplitConfig, log: Vec<Event>) -> Rig {
    let mut rig = Rig::with(config);
    rig.lose_hot();
    for f in rig.files("ledger").into_iter().chain(rig.files("segment")) {
        std::fs::remove_file(f).unwrap();
    }
    rig.log = log;
    let plain = ReadStore::open(Some(&rig.path())).unwrap();
    let all: Vec<&Event> = rig.log.iter().collect();
    plain.export_at_time(None, &all, 1_000).unwrap();
    drop(plain);
    rig.open().unwrap();
    rig
}

/// List, by-key and count reads each find `key` once, as the log now has it.
fn found_once(rig: &Rig, key: Key, context: &str) {
    use crate::store::{ProcessInstanceState, RowPushdown};
    let plain = plain(&rig.log);
    let want = plain.try_process_instances_any().unwrap();
    let store = rig.store();
    assert_eq!(
        format!("{:?}", store.try_process_instances_any().unwrap()),
        format!("{want:?}"),
        "{context}, list"
    );
    let with = |state| RowPushdown {
        states: Some(vec![state]),
        ..RowPushdown::default()
    };
    for state in [
        ProcessInstanceState::Active,
        ProcessInstanceState::Completed,
    ] {
        let count = |s: &ReadStore| {
            let rows = s.try_process_instances_any_matching(&with(state)).unwrap();
            rows.len()
        };
        assert_eq!(count(store), count(&plain), "{context}, count by state");
    }
    let one = store.try_process_instance_any(key).unwrap();
    assert!(one.is_some(), "{context}, by key");
    assert_eq!(
        format!("{one:?}"),
        format!("{:?}", plain.try_process_instance_any(key).unwrap()),
        "{context}, by key"
    );
    assert_eq!(store.instance_count(), want.len(), "{context}, count");
    // Places and every row.
    rig.check_against(&plain, context);
}

/// create, complete, maybe delete, lose all of it, and use the key again. The
/// copy of the lost instance was moved by the split or taken over from an
/// unsplit store, and is still in its file or removed; the hot store is lost
/// after that, or not.
#[test]
fn nothing_of_a_lost_instance_remains_when_its_key_is_used_again() {
    // Each case has stores of its own and mostly waits for the disk.
    std::thread::scope(|threads| {
        for case in 0..16 {
            let [gone, removed, lost_hot, adopted] = [1, 2, 4, 8].map(|bit| case & bit != 0);
            // Only a deletion leaves something to remove.
            if gone || !removed {
                threads.spawn(move || use_a_key_again(gone, removed, lost_hot, adopted));
            }
        }
    });
}

fn use_a_key_again(gone: bool, removed: bool, lost_hot: bool, adopted: bool) {
    // The log loses the instance twice in half of the cases.
    let twice = lost_hot;
    let context = format!(
        "deleted: {gone}, removed: {removed}, hot store lost: {lost_hot}, twice: {twice}, \
             taken over: {adopted}"
    );
    let lost = |value| [created(3, None), updated(3, 7 + value), completed(3)];
    let mut log = vec![
        created(1, None),
        completed(1),
        created(2, None),
        completed(2),
        deleted(2),
    ];
    let kept = log.len();
    let mut rig = if adopted {
        log.extend(lost(0));
        taken_over(SplitConfig::default(), log)
    } else {
        let mut rig = Rig::new();
        rig.push(log);
        rig.push(lost(0));
        rig
    };
    for value in 0..=i64::from(twice) {
        if value > 0 {
            rig.push(lost(value));
        }
        rig.drain();
        assert_eq!(rig.places()[&3], Place::History, "{context}");
        if gone {
            rig.push([deleted(3)]);
        }
        if removed {
            rig.drain();
        }
        rig.log.truncate(kept);
        rig.rebuild().unwrap();
        // Whether the log ever had a taken over instance is not known.
        if gone || !adopted || value > 0 {
            rig.check(&format!("{context}, after the loss"));
        }
    }
    rig.push([created(3, None), updated(3, 9)]);
    found_once(&rig, 3, &format!("{context}, running again"));
    if removed {
        rig.drain();
    }
    if lost_hot {
        rig.lose_hot();
    }
    rig.crash();
    found_once(&rig, 3, &format!("{context}, running, restarted"));
    rig.push([completed(3)]);
    found_once(&rig, 3, &format!("{context}, completed"));
    rig.rebuild().unwrap();
    found_once(&rig, 3, &format!("{context}, completed, rebuilt"));
    rig.drain();
    assert_eq!(rig.places()[&3], Place::History, "{context}");
    found_once(&rig, 3, &format!("{context}, moved"));
    if lost_hot {
        rig.lose_hot();
    }
    rig.crash();
    rig.drain();
    // Instance 2 stays deleted: the log still has that.
    found_once(&rig, 3, &format!("{context}, moved, restarted"));
    rig.rebuild().unwrap();
    found_once(&rig, 3, &format!("{context}, moved, rebuilt"));
    // The new instance can be deleted like any other.
    rig.push([deleted(3)]);
    rig.drain();
    if lost_hot {
        rig.lose_hot();
    }
    rig.crash();
    rig.check(&format!("{context}, deleted again"));
}

/// The same when retention dropped the copy: a rebuild must not take the new
/// instance for the expired one.
#[test]
fn the_expiry_of_a_lost_instance_does_not_reach_the_next_one_with_its_key() {
    let config = SplitConfig {
        retention: RetentionMode::Drop,
        max_bytes: 0,
        ..SplitConfig::default()
    };
    let mut rig = taken_over(config, vec![created(3, None), completed(3)]);
    rig.drain();
    assert_eq!(rig.store().enforce_retention(None).unwrap().instances, 1);
    rig.log.clear();
    rig.rebuild().unwrap();
    rig.push([created(3, None), updated(3, 9)]);
    found_once(&rig, 3, "running again");
    rig.rebuild().unwrap();
    found_once(&rig, 3, "rebuilt");
    rig.push([completed(3)]);
    rig.drain();
    rig.lose_hot();
    rig.crash();
    found_once(&rig, 3, "hot store lost");
}

#[test]
fn an_intact_log_keeps_the_epoch_and_history_older_than_the_log() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.drain();
    let epoch = |rig: &Rig| {
        let conn = rig.store().conn.lock().unwrap();
        hot::control(&conn, "epoch").unwrap()
    };
    let before = epoch(&rig);
    rig.rebuild().unwrap();
    assert_eq!(epoch(&rig), before);
    rig.check("rebuilt");
}

#[test]
fn a_wipe_stops_when_the_log_cannot_replace_what_is_not_moved() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.floor = 4;
    rig.store().set_split_log_range(rig.range());
    rig.crash_at(0);
    let err = rig.store().reset().unwrap_err().to_string();
    assert!(err.contains("not wiped"), "{err}");
    rig.no_hook();
    rig.check("nothing was lost");
}

#[test]
fn recovery_stops_when_ownership_cannot_be_proven() {
    // The log no longer holds what only the lost store had.
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.drain();
    run(&mut rig, 2..=2);
    rig.lose_hot();
    rig.floor = 4;
    let err = rig.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");

    // Both records are gone; only the operator can go on.
    rig.floor = 0;
    for f in rig.files("ledger") {
        std::fs::remove_file(f).unwrap();
    }
    let err = rig.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
    rig.config.accept_loss = true;
    rig.open().unwrap();
    rig.check("the loss was accepted");
}

#[test]
fn an_older_hot_store_is_refused() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.crash();
    rig.store = None;
    let copy = rig.back_up_hot();
    rig.open().unwrap();
    rig.drain();
    rig.restore_hot(&copy);
    let err = rig.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
}

#[test]
fn every_step_of_retention_survives_a_crash_and_a_loss() {
    let mut start = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        max_instances: 1,
        ..SplitConfig::default()
    });
    run(&mut start, 1..=3);
    start.drain();
    start.store = None;
    for loss in [false, true] {
        for n in 0.. {
            let mut rig = start.fork();
            let seen = rig.crash_at(n);
            let _ = rig.store().enforce_retention(None);
            let finished = seen.load(Ordering::Relaxed) <= n;
            rig.no_hook();
            if loss {
                rig.lose_hot();
                rig.floor = rig.log.len() as u64;
            }
            rig.open().unwrap();
            rig.store().enforce_retention(None).unwrap();
            assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [3]);
            assert_eq!(rig.files("segment").len(), 1);
            // No number is used twice.
            run(&mut rig, 4..=4);
            rig.drain();
            assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [3, 4]);
            if finished {
                assert!(n > 2, "only {n} steps");
                break;
            }
        }
    }
}

/// A file goes only after the archive that is open now took all of it. Nothing
/// stored says what an archive holds: after a restart the same address can lead
/// to another store. This also holds for what an earlier release recorded.
#[test]
fn a_newly_opened_archive_is_sent_the_whole_file() {
    let n = 150;
    let mut rig = Rig::with(SplitConfig {
        segment_instances: n,
        batch_units: 2,
        retention: RetentionMode::Archive,
        max_bytes: 0,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=n);
    rig.drain();
    let cursor = |rig: &Rig| {
        let conn = rig.store().conn.lock().unwrap();
        hot::control(&conn, "archived_seq").unwrap()
    };
    // Sends to `taken`, which fails after `calls` calls.
    let send = |rig: &Rig, progress: &mut ArchiveProgress, calls: usize| {
        let (mut taken, mut left) = (Vec::new(), calls);
        let mut sink = |l: &[String]| {
            left = left
                .checked_sub(1)
                .ok_or_else(|| std::io::Error::other("down"))?;
            taken.extend_from_slice(l);
            Ok(())
        };
        let mut out = RetentionSummary::default();
        let to = ArchiveTo {
            sink: &mut sink,
            progress,
        };
        let done = rig.store().enforce_retention_into(Some(to), &mut out);
        assert_eq!(done.is_err(), out.segments == 0, "{done:?} {out:?}");
        (taken.len() as u64, out.instances)
    };
    let mut a = ArchiveProgress::default();
    let (first, gone) = send(&rig, &mut a, 1);
    assert!(0 < first && first < n && gone == 0, "{first} {gone}");

    // A rollback: the earlier release recorded what its archive took.
    {
        let conn = rig.store().conn.lock().unwrap();
        hot::set(&conn, "archived_seq", 1_000).unwrap();
    }
    // Gone once this release opened the store, with or without an archive. So
    // the next rollback, perhaps to another archive, sends the file from its
    // beginning.
    rig.open().unwrap();
    assert_eq!(cursor(&rig), 0);
    let mut b = ArchiveProgress::default();
    assert_eq!(send(&rig, &mut b, 1), (first, 0));
    // While it stays open it goes on where it was.
    assert_eq!(send(&rig, &mut b, usize::MAX), (n - first, n));

    // The file is gone, and so is what was known of it.
    assert_eq!(send_nothing(&rig, &mut b), 0);
}

/// One pass with nothing left to send. How many files `progress` is about.
fn send_nothing(rig: &Rig, progress: &mut ArchiveProgress) -> usize {
    let to = ArchiveTo {
        sink: &mut |_| unreachable!("nothing is left to send"),
        progress,
    };
    let mut out = RetentionSummary::default();
    rig.store()
        .enforce_retention_into(Some(to), &mut out)
        .unwrap();
    progress.files()
}

#[test]
fn archive_mode_drops_only_what_the_sink_took() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 2,
        batch_units: 2,
        retention: RetentionMode::Archive,
        max_bytes: 0,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=2);
    rig.drain();
    assert_eq!(rig.store().enforce_retention(None).unwrap().segments, 0);
    let mut refuse = |_: &[String]| Err(std::io::Error::other("down"));
    assert!(rig.store().enforce_retention(Some(&mut refuse)).is_err());
    rig.check("nothing was dropped");
    let mut lines = Vec::new();
    let mut take = |l: &[String]| {
        lines.extend_from_slice(l);
        Ok(())
    };
    let done = rig.store().enforce_retention(Some(&mut take)).unwrap();
    assert_eq!((done.archived, done.instances), (2, 2));
    assert!(lines[0].contains("\"instanceKey\":1"), "{}", lines[0]);
    assert!(rig.places().is_empty());
}

#[test]
fn a_full_disk_stops_the_move_and_loses_nothing() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.store = None;
    let full = ReadStore::open_split(
        &rig.path(),
        rig.config.clone(),
        rig.range(),
        1 << 20,
        Box::new(|| Some(1 << 20)),
    )
    .unwrap();
    assert!(matches!(full.move_completed(), Err(HistoryError::NoRoom)));
    rig.store = Some(Arc::new(full));
    rig.check("not moved");
}

fn open_with_space(rig: &mut Rig, space: Arc<AtomicU64>) {
    rig.store = None;
    let store = ReadStore::open_split(
        &rig.path(),
        rig.config.clone(),
        rig.range(),
        1 << 20,
        Box::new(move || Some(space.load(Ordering::Relaxed))),
    )
    .unwrap();
    rig.store = Some(Arc::new(store));
}

#[test]
fn a_new_file_counts_against_the_reserve() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=1);
    // Room for the rows, not for the empty file they go into.
    let space = Arc::new(AtomicU64::new((1 << 20) + (64 << 10)));
    open_with_space(&mut rig, space.clone());
    for (n, files) in [(1, 0), (2, 1)] {
        assert!(matches!(
            rig.store().move_completed(),
            Err(HistoryError::NoRoom)
        ));
        assert_eq!(rig.files("segment").len(), files, "no file was begun");
        space.store(u64::MAX, Ordering::Relaxed);
        assert_eq!(rig.store().move_completed().unwrap().moved, 1);
        space.store((1 << 20) + (64 << 10), Ordering::Relaxed);
        run(&mut rig, n + 1..=n + 1);
    }
    // What was announced covers what an empty file takes.
    let split = rig.store().split_on().unwrap().0;
    let announced = split.store.new_segment_bytes().unwrap();
    let taken: u64 = std::fs::read_dir(&rig.dir)
        .unwrap()
        .map(|f| f.unwrap())
        .filter(|f| f.file_name().to_string_lossy().contains("history.1."))
        .map(|f| f.metadata().unwrap().len())
        .sum();
    assert!(taken > 0 && announced >= taken, "{announced} < {taken}");
}

/// Retention frees space, so it must not need any for a new file.
#[test]
fn retention_drops_the_only_file_of_a_full_disk() {
    let mut rig = Rig::with(SplitConfig {
        retention: RetentionMode::Drop,
        max_bytes: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=2);
    rig.drain();
    let space = Arc::new(AtomicU64::new(0));
    open_with_space(&mut rig, space.clone());
    let done = rig.store().enforce_retention(None).unwrap();
    assert_eq!((done.segments, done.instances), (1, 2));
    assert!(rig.files("segment").is_empty());
    space.store(u64::MAX, Ordering::Relaxed);
    run(&mut rig, 3..=3);
    rig.drain();
    assert_eq!(rig.places(), BTreeMap::from([(3, Place::History)]));
    // Also without the hot store, whose log is still whole.
    rig.lose_hot();
    rig.open().unwrap();
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [3]);
}

#[test]
fn a_split_store_is_refused_without_the_split() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.drain();
    rig.store = None;
    let err = ReadStore::open(Some(&rig.path()))
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("split"), "{err}");
}

#[test]
fn a_store_from_before_the_split_is_taken_over() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.lose_hot();
    for f in rig.files("ledger").into_iter().chain(rig.files("segment")) {
        std::fs::remove_file(f).unwrap();
    }
    let plain = ReadStore::open(Some(&rig.path())).unwrap();
    rig.log = vec![
        created(1, None),
        created(2, Some(1)),
        completed(2),
        completed(1),
        created(3, None),
    ];
    let all: Vec<&Event> = rig.log.iter().collect();
    plain.export_at_time(None, &all, 1_000).unwrap();
    drop(plain);
    rig.open().unwrap();
    rig.drain();
    rig.check("migrated");
    rig.push([deleted(1)]);
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [3]);
}

/// An instance from before the split has no known start in the log. It must not
/// hide that another completed instance still needs the log.
#[test]
fn an_unknown_pin_does_not_release_the_log_of_a_known_one() {
    let mut rig = Rig::new();
    rig.lose_hot();
    for f in rig.files("ledger").into_iter().chain(rig.files("segment")) {
        std::fs::remove_file(f).unwrap();
    }
    let plain = ReadStore::open(Some(&rig.path())).unwrap();
    rig.log = vec![created(1, None), completed(1)];
    let all: Vec<&Event> = rig.log.iter().collect();
    plain.export_at_time(None, &all, 1_000).unwrap();
    drop(plain);
    rig.open().unwrap();
    let bounds = |rig: &Rig| {
        rig.store().refresh_split_log_bound().unwrap();
        let conn = rig.store().conn.lock().unwrap();
        let own = super::hot::ownership(&conn, None).unwrap();
        drop(conn);
        assert_eq!(rig.store().split_log_bound().unwrap(), Some(own.log_bound));
        (own.safe_position, own.log_bound)
    };
    assert_eq!(bounds(&rig), (0, 2), "an unknown pin cannot hold the log");
    rig.push([created(2, None), completed(2), created(3, None)]);
    assert_eq!(bounds(&rig), (0, 2), "instance 2 starts after position 2");
    rig.drain();
    assert_eq!(bounds(&rig), (5, 5), "nothing completed is left");
}

/// Both positions the journal is compacted up to keep what a completed
/// instance needs that is not in the history yet (H5).
#[test]
fn the_journal_is_not_compacted_past_what_the_history_needs() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.drain();
    let moved = rig.log.len() as u64;
    rig.push([created(2, None), completed(2)]);
    let compactable = |rig: &Rig| {
        rig.store().refresh_split_log_bound().unwrap();
        (
            rig.store().sync_exported_position().unwrap() as u64,
            rig.store().sync_compaction_watermark().unwrap(),
        )
    };
    assert_eq!(compactable(&rig), (moved, moved), "instance 2 is only hot");
    rig.drain();
    let end = rig.log.len() as u64;
    assert_eq!(compactable(&rig), (end, end));

    for ledger in rig.files("ledger") {
        std::fs::write(ledger, [b'x'; 8192]).unwrap();
    }
    assert!(rig.store().sync_exported_position().is_err());
    assert!(rig.store().sync_compaction_watermark().is_err());
}

/// Partition 0 holds the message, partition 1 the instance.
fn remote(instance: Key, message: Key) -> (Event, Event) {
    let subscription_key = compose_key(0, 700);
    (
        Event::RemoteMessageCorrelation {
            subscription_key,
            message_key: message,
            instance_key: instance,
            element_instance_key: instance + 1,
            element_id: "e".into(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            variables: BTreeMap::new(),
            delivery_key: 0,
            ack_partition: None,
        },
        Event::MessageCorrelated {
            subscription_key,
            message_key: message,
            instance_key: instance,
            element_instance_key: instance + 1,
            element_id: "e".into(),
            variables: BTreeMap::new(),
            boundary_element_id: None,
        },
    )
}

fn exchange(from: &Rig, to: &Rig, times: usize) {
    let peer = to.config.partition;
    while let Some(u) = from.store().split_update_for(peer, 10, 1 << 20).unwrap() {
        for _ in 0..times {
            to.store().split_receive(&u).unwrap();
        }
        from.store().split_acknowledged(peer, &u).unwrap();
    }
}

#[test]
fn a_remote_correlation_outlives_its_instance_but_not_its_deletion() {
    // The answer comes before or after the correlation, once or repeated.
    for (answer_first, times) in [(false, 1), (false, 2), (true, 1), (true, 2)] {
        let mut messages = Rig::new();
        let mut instances = Rig::with(SplitConfig {
            partition: 1,
            segment_instances: 1,
            batch_units: 1,
            max_instances: 1,
            ..SplitConfig::default()
        });
        let key = compose_key(1, 10);
        let (sent, consumed) = remote(key, compose_key(0, 500));
        instances.push([created(key, None), consumed, completed(key)]);
        if answer_first {
            exchange(&instances, &messages, times);
        }
        messages.push([
            Event::MessageSubscriptionCreated {
                subscription_key: compose_key(0, 700),
                instance_key: key,
                element_instance_key: key + 1,
                element_id: "e".into(),
                message_name: "m".to_string(),
                correlation_key: "c".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
                start_message_key: None,
                process_id: None,
            },
            sent.clone(),
        ]);
        let found = |r: &Rig| {
            r.store()
                .split_view(Scope::All)
                .unwrap()
                .correlations()
                .unwrap()
        };
        if !answer_first {
            assert!(found(&messages).is_empty(), "no definition yet");
            // The instance waits until its answer is stored elsewhere.
            assert_eq!(instances.store().move_completed().unwrap().moved, 0);
            exchange(&instances, &messages, times);
        }
        messages.drain();
        let held = found(&messages);
        assert_eq!(held.len(), 1);
        assert_eq!((held[0].1, held[0].2.as_str()), (Place::History, "42"));
        // The instance expires, which is no deletion.
        instances.drain();
        instances.push([
            created(compose_key(1, 20), None),
            completed(compose_key(1, 20)),
        ]);
        instances.drain();
        instances.store().enforce_retention(None).unwrap();
        exchange(&instances, &messages, times);
        assert_eq!(found(&messages).len(), 1);
        // A deletion reaches it although the instance is no longer held.
        instances.push([deleted(key)]);
        exchange(&instances, &messages, times);
        assert!(found(&messages).is_empty());
        // A delivery still in flight brings nothing back.
        messages.push([sent]);
        assert!(found(&messages).is_empty());
        messages.crash();
        messages.lose_hot();
        messages.open().unwrap();
        assert!(found(&messages).is_empty());
    }
}

/// A store from before the split that holds one remote correlation and no
/// instance, not opened yet, and the partition of the correlation's instance.
fn correlation_from_before_the_split(accept_loss: bool) -> (Rig, Rig, Key) {
    let key = compose_key(1, 10);
    let (sent, consumed) = remote(key, compose_key(0, 500));
    let mut instances = Rig::with(SplitConfig {
        partition: 1,
        ..SplitConfig::default()
    });
    instances.push([created(key, None), consumed, completed(key)]);
    let mut messages = Rig::with(SplitConfig {
        accept_loss,
        ..SplitConfig::default()
    });
    messages.lose_hot();
    for f in messages.files("ledger") {
        std::fs::remove_file(f).unwrap();
    }
    messages.log = vec![
        Event::MessageSubscriptionCreated {
            subscription_key: compose_key(0, 700),
            instance_key: key,
            element_instance_key: key + 1,
            element_id: "e".into(),
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            start_message_key: None,
            process_id: None,
        },
        sent,
    ];
    let plain = ReadStore::open(Some(&messages.path())).unwrap();
    let all: Vec<&Event> = messages.log.iter().collect();
    plain.export_at_time(None, &all, 1_000).unwrap();
    (messages, instances, key)
}

const CORRELATIONS: &str = "SELECT COUNT(*) FROM correlated_message_subscriptions";

/// Nothing says where the log brought a correlation from before the split, so
/// until it moves only the hot store has it.
#[test]
fn a_taken_over_correlation_is_not_lost_with_the_hot_store() {
    // Lost before or after the correlation moved; the log compacted or not.
    for (moved, compacted) in [(false, true), (false, false), (true, true)] {
        let context = format!("moved {moved}, compacted {compacted}");
        let (mut messages, instances, _) = correlation_from_before_the_split(false);
        if compacted {
            messages.floor = messages.log.len() as u64;
        }
        messages.open().unwrap();
        messages.drain();
        assert_eq!(messages.query(CORRELATIONS), 1, "{context}: no answer yet");
        assert_eq!(
            messages.store().drain_before_wipe().is_err(),
            compacted,
            "{context}"
        );
        if moved {
            exchange(&instances, &messages, 1);
            messages.drain();
            assert_eq!(messages.query(CORRELATIONS), 0, "{context}");
            messages.store().drain_before_wipe().unwrap();
        }
        messages.lose_hot();
        let opened = messages.open();
        if compacted && !moved {
            let err = opened.unwrap_err().to_string();
            assert!(err.contains("the hot store is lost"), "{context}: {err}");
            continue;
        }
        opened.unwrap();
        exchange(&instances, &messages, 1);
        assert_eq!(correlations(&messages), 1, "{context}");
    }
}

#[test]
fn a_taken_over_correlation_goes_with_its_deleted_instance() {
    let (mut messages, _, key) = correlation_from_before_the_split(false);
    messages.open().unwrap();
    // The deletion alone: the definition never came.
    let update = super::exchange::PeerUpdate {
        deleted: vec![key],
        version: 1,
        ..Default::default()
    };
    messages.store().split_receive(&update).unwrap();
    assert_eq!(messages.query(CORRELATIONS), 0);
    let conn = messages.store().conn.lock().unwrap();
    let own = hot::ownership(&conn, None).unwrap();
    assert_eq!(own.safe_position, own.cursor, "nothing waits any more");
}

#[test]
fn a_takeover_does_not_wipe_correlations_the_log_cannot_bring_back() {
    for (compacted, accept_loss) in [(false, false), (true, false), (true, true)] {
        let context = format!("{compacted} {accept_loss}");
        let (mut messages, _, _) = correlation_from_before_the_split(accept_loss);
        let conn = rusqlite::Connection::open(messages.path()).unwrap();
        break_schema(&conn);
        if compacted {
            messages.floor = messages.log.len() as u64;
        }
        let opened = messages.open();
        if accept_loss || !compacted {
            opened.unwrap();
            continue;
        }
        let err = opened.unwrap_err().to_string();
        assert!(err.contains("not wiped"), "{context}: {err}");
        let left: i64 = conn.query_row(CORRELATIONS, [], |r| r.get(0)).unwrap();
        assert_eq!(left, 1, "{context}");
    }
}

/// The message partition, holding `n` remote correlations in files of their own
/// and no instance.
fn only_correlations(config: SplitConfig, n: u64) -> Rig {
    let mut messages = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        ..config
    });
    let mut instances = Rig::with(SplitConfig {
        partition: 1,
        ..SplitConfig::default()
    });
    for i in 0..n {
        let key = compose_key(1, 10 * (i + 1));
        let (sent, consumed) = remote(key, compose_key(0, 500 + i));
        instances.push([created(key, None), consumed, completed(key)]);
        messages.push([
            Event::MessageSubscriptionCreated {
                subscription_key: compose_key(0, 700),
                instance_key: key,
                element_instance_key: key + 1,
                element_id: "e".into(),
                message_name: "m".to_string(),
                correlation_key: "c".to_string(),
                kind: MessageSubscriptionKind::IntermediateCatch,
                start_message_key: None,
                process_id: None,
            },
            sent,
        ]);
        exchange(&instances, &messages, 1);
        messages.drain();
    }
    assert_eq!(correlations(&messages), n as usize);
    messages
}

fn correlations(rig: &Rig) -> usize {
    let view = rig.store().split_view(Scope::All).unwrap();
    view.correlations().unwrap().len()
}

/// The cap is what stays: the oldest segment goes only when the newer ones hold
/// that many without it.
#[test]
fn a_fixed_cap_never_retains_fewer_instances_than_configured() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 2,
        max_instances: 2,
        ..SplitConfig::default()
    });
    // (instances so far, those that stay)
    for (upto, kept) in [(2, 1..=2), (3, 1..=3), (4, 3..=4)] {
        for k in 1..=upto {
            if !rig.places().contains_key(&k) && k + 1 >= upto {
                run(&mut rig, k..=k);
                rig.drain();
            }
        }
        rig.store().enforce_retention(None).unwrap();
        let places: Vec<Key> = rig.places().keys().copied().collect();
        assert_eq!(places, kept.collect::<Vec<_>>(), "after {upto}");
    }
}

#[test]
fn a_fixed_cap_counts_the_instances_of_correlations() {
    let config = SplitConfig {
        max_instances: 1,
        ..SplitConfig::default()
    };
    let rig = only_correlations(config, 3);
    let done = rig.store().enforce_retention(None).unwrap();
    assert_eq!((done.segments, done.instances), (2, 0));
    assert_eq!(correlations(&rig), 1);
}

#[test]
fn archive_mode_keeps_correlations_the_archive_cannot_take() {
    let config = SplitConfig {
        retention: RetentionMode::Archive,
        max_bytes: 0,
        ..SplitConfig::default()
    };
    let rig = only_correlations(config, 1);
    let mut take = |_: &[String]| Ok(());
    // The second pass answers from what the first one learned.
    for _ in 0..2 {
        let done = rig.store().enforce_retention(Some(&mut take)).unwrap();
        assert_eq!((done.segments, done.archived), (0, 0));
        assert_eq!(correlations(&rig), 1);
    }
}

/// An archive with one instance the hot store also has, and a tree it has not.
fn with_archive(config: SplitConfig) -> Rig {
    let mut rig = Rig::with(config);
    rig.lose_hot();
    for f in rig.files("ledger").into_iter().chain(rig.files("segment")) {
        std::fs::remove_file(f).unwrap();
    }
    let plain = ReadStore::open(Some(&rig.path())).unwrap();
    rig.log = vec![
        created(1, None),
        completed(1),
        created(8, None),
        created(9, Some(8)),
        completed(9),
        completed(8),
    ];
    let all: Vec<&Event> = rig.log.iter().collect();
    plain.export_at_time(None, &all, 1_000).unwrap();
    // As after an eviction, or an archive recovery that was interrupted.
    let conn = plain.conn.lock().unwrap();
    for k in [8, 9] {
        codec::delete_rows(&conn, UnitId::Instance(k)).unwrap();
    }
    drop(conn);
    drop(plain);
    rig
}

fn incomplete(rig: &Rig) -> u64 {
    rig.store().incomplete_records().unwrap().0
}

/// The store of `start` after a takeover that stopped at its `n`th step, and
/// whether it finished before that.
fn stopped_takeover(start: &Rig, n: usize) -> (Rig, bool) {
    let mut rig = Rig::with(start.config.clone());
    rig.lose_hot();
    for f in rig.files("ledger") {
        std::fs::remove_file(f).unwrap();
    }
    for f in std::fs::read_dir(&start.dir).unwrap() {
        let f = f.unwrap().path();
        std::fs::copy(&f, rig.dir.join(f.file_name().unwrap())).unwrap();
    }
    rig.log = start.log.clone();
    rig.floor = start.floor;
    let history = sqlite::SqliteHistory::beside(&rig.path(), 0, Box::new(|| None));
    let split = Split::new(Box::new(history), rig.config.clone(), rig.range());
    let mut left = n;
    *split.on_step.lock().unwrap() = Some(Box::new(move |name| {
        if left == 0 {
            return Err(HistoryError::Database(format!("crash: {name}")));
        }
        left -= 1;
        Ok(())
    }));
    let finished = ReadStore::open_with_split(&rig.path(), split).is_ok();
    (rig, finished)
}

/// Until an ownership record is durable, the archive keeps its copies; after
/// that, the recovery stops.
#[test]
fn a_hot_store_lost_during_the_takeover_is_never_lost_in_silence() {
    let mut start = with_archive(SplitConfig::default());
    // The log cannot bring anything back.
    start.floor = start.log.len() as u64;
    let (mut kept, mut refused) = (0, 0);
    for n in 0.. {
        let (mut rig, finished) = stopped_takeover(&start, n);
        rig.lose_hot();
        let mut whole_log = rig.fork_closed();
        whole_log.floor = 0;
        whole_log.open().unwrap();
        whole_log.check(&format!("step {n}, with the whole log"));
        match rig.open() {
            Ok(()) => {
                assert_eq!(incomplete(&rig), 3, "step {n}");
                kept += 1;
            }
            Err(HistoryError::OwnershipUnproven(_)) => refused += 1,
            Err(e) => panic!("step {n}: {e}"),
        }
        if finished {
            break;
        }
    }
    assert!(kept >= 2 && refused >= 4, "{kept} {refused}");
}

#[test]
fn what_only_the_archive_holds_is_kept_apart_until_a_user_deletes_it() {
    let start = with_archive(SplitConfig::default());
    let archive = |rig: &Rig| ReadStore::terminal_archive_path(&rig.path());
    let mut renamed = 0;
    // A restart at every step of the takeover.
    for n in 0.. {
        let (mut rig, finished) = stopped_takeover(&start, n);
        if !archive(&rig).exists() {
            // Without the split these records would be ignored in silence, also
            // when nothing else says that there was one.
            renamed += 1;
            let err = ReadStore::open(Some(&rig.path())).err().unwrap();
            assert!(
                err.to_string().contains("switch the split on again"),
                "{n}: {err}"
            );
        }
        rig.open().unwrap();
        assert!(!archive(&rig).exists());
        assert_eq!(incomplete(&rig), 2);
        rig.drain();
        assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [1]);
        // A deletion reaches the tree, also when a crash comes between.
        rig.push([deleted(8)]);
        rig.crash_at(0);
        assert!(rig.store().move_completed().is_err());
        rig.crash();
        rig.drain();
        assert_eq!(incomplete(&rig), 0);
        if finished {
            assert!(n >= 4, "only {n} steps");
            assert_eq!(renamed, 2, "stopped after the rename, and not at all");
            break;
        }
    }
}

#[test]
fn lost_incomplete_records_never_look_like_none() {
    let mut start = with_archive(SplitConfig::default());
    start.open().unwrap();
    start.drain();
    start.store = None;
    let file = |rig: &Rig| super::incomplete::path_beside(&rig.path());
    // The mirror says so too when the hot store is lost as well.
    for lost_hot in [false, true] {
        let mut rig = start.fork_closed();
        std::fs::remove_file(file(&rig)).unwrap();
        if lost_hot {
            rig.lose_hot();
        }
        // Refusing changes nothing: the next start refuses too.
        for _ in 0..2 {
            match rig.open() {
                Err(HistoryError::OwnershipUnproven(why)) => {
                    assert!(why.contains(".incomplete.sqlite is missing"), "{why}");
                }
                other => panic!("hot store lost: {lost_hot}: {other:?}"),
            }
        }
        rig.config.accept_loss = true;
        rig.open().unwrap();
        assert_eq!(incomplete(&rig), 0);
        // Accepted once is enough.
        rig.config.accept_loss = false;
        rig.open().unwrap();
    }
    // While the store is open, whatever needs the file says so.
    let rig = start.fork();
    std::fs::remove_file(file(&rig)).unwrap();
    assert!(matches!(
        rig.store().incomplete_records(),
        Err(HistoryError::Unreadable { .. })
    ));
    let barrier = rig.store().copy_barrier();
    assert!(rig.store().split_files(&barrier).is_err());
}

#[test]
fn a_crash_while_the_incomplete_records_expire_is_not_a_loss() {
    let config = SplitConfig {
        retention: RetentionMode::Drop,
        max_bytes: 0,
        ..SplitConfig::default()
    };
    let mut start = with_archive(config);
    start.open().unwrap();
    start.drain();
    start.store = None;
    for lost_hot in [false, true] {
        for n in 0.. {
            let mut rig = start.fork();
            rig.crash_at(n);
            let finished = rig.store().enforce_retention(None).is_ok();
            rig.store = None;
            if lost_hot {
                rig.lose_hot();
            }
            rig.open().unwrap();
            let there = super::incomplete::path_beside(&rig.path()).exists();
            assert_eq!(incomplete(&rig), if there { 2 } else { 0 }, "step {n}");
            rig.store().enforce_retention(None).unwrap();
            assert_eq!(incomplete(&rig), 0, "step {n}");
            if finished {
                assert!(!there && n >= 3, "only {n} steps");
                break;
            }
        }
    }
}

#[test]
fn incomplete_records_outlive_every_budget_unless_history_may_be_deleted() {
    let limits = |retention, max_instances| SplitConfig {
        retention,
        max_bytes: 0,
        max_instances,
        ..SplitConfig::default()
    };
    // A budget of 0 bytes also drops the one complete instance, archived
    // first in `Archive` mode. The fixed cap of 1 has room for it once the
    // incomplete records went.
    for (config, kept, complete) in [
        (limits(RetentionMode::Off, 0), 2, 1),
        (limits(RetentionMode::Archive, 0), 2, 0),
        (limits(RetentionMode::Archive, 1), 2, 0),
        (limits(RetentionMode::Drop, 0), 0, 0),
        (limits(RetentionMode::Off, 1), 0, 1),
    ] {
        let mut rig = with_archive(config.clone());
        rig.open().unwrap();
        rig.drain();
        let mut take = |_: &[String]| Ok(());
        let done = rig.store().enforce_retention(Some(&mut take)).unwrap();
        assert_eq!(incomplete(&rig), kept, "{config:?}");
        assert_eq!(done.incomplete, 2 - kept, "{config:?}");
        assert_eq!(rig.places().len(), complete, "{config:?}");
    }
}

#[test]
fn a_disk_that_fills_during_the_move_loses_nothing() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=3);
    rig.store = None;
    let asked = AtomicUsize::new(0);
    let space = move || {
        Some(if asked.fetch_add(1, Ordering::Relaxed) == 0 {
            u64::MAX
        } else {
            0
        })
    };
    let store = ReadStore::open_split(
        &rig.path(),
        rig.config.clone(),
        rig.range(),
        1 << 20,
        Box::new(space),
    )
    .unwrap();
    assert_eq!(store.move_completed().unwrap().moved, 1);
    assert!(matches!(store.move_completed(), Err(HistoryError::NoRoom)));
    rig.store = Some(Arc::new(store));
    rig.check("one moved");
    rig.open().unwrap();
    rig.drain();
    rig.check("room again");
}

fn plain(log: &[Event]) -> ReadStore {
    let plain = ReadStore::open(None).unwrap();
    let all: Vec<&Event> = log.iter().collect();
    plain.export_at_time(None, &all, 1_000).unwrap();
    plain
}

fn digest_of(rig: &Rig) -> crate::digest::HistoryDigest {
    let schema = crate::digest::schema_info(&rig.store().conn.lock().unwrap()).unwrap();
    let plan = crate::digest::DigestPlan::full(&schema);
    super::copy::digest_files(&rig.path(), &plan).unwrap()
}

/// L3: the digest says the same wherever the instances are, and at every step
/// of a move, a recall and a deletion, when void copies are in the files too.
#[test]
fn the_digest_does_not_depend_on_where_an_instance_is() {
    let mut start = Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 2,
        ..SplitConfig::default()
    });
    run(&mut start, 1..=4);
    // A tree, whose deletion is recorded for each instance of it.
    start.push([created(7, None), created(8, Some(7))]);
    start.push([completed(8), completed(7)]);
    start.drain();
    start.push([updated(1, 7), deleted(2), deleted(7), created(9, None)]);
    run(&mut start, 5..=6);
    let want = {
        let plain = plain(&start.log);
        let conn = plain.conn.lock().unwrap();
        let schema = crate::digest::schema_info(&conn).unwrap();
        crate::digest::digest(&conn, &crate::digest::DigestPlan::full(&schema)).unwrap()
    };
    start.store = None;
    for n in 0.. {
        let rig = start.fork();
        let seen = rig.crash_at(n);
        while matches!(rig.store().move_completed(), Ok(m) if m.moved > 0) {}
        rig.no_hook();
        assert_eq!(digest_of(&rig), want, "stopped at step {n}");
        if seen.load(Ordering::Relaxed) <= n {
            assert!(n > 20, "only {n} steps");
            break;
        }
    }
    // And it does notice a changed value in the history.
    let rig = start.fork();
    rig.drain();
    let changed: usize = rig
        .files("segment")
        .iter()
        .map(|file| {
            rusqlite::Connection::open(file)
                .unwrap()
                .execute(
                    "UPDATE process_instances SET end_date_ms = end_date_ms + 1",
                    [],
                )
                .unwrap()
        })
        .sum();
    assert!(changed > 0);
    assert_ne!(digest_of(&rig), want);
}

/// L3: nothing changes the history while a copy pins its files.
#[test]
fn the_copy_barrier_stops_the_mover() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    let store = rig.store();
    let barrier = store.copy_barrier();
    std::thread::scope(|s| {
        let mover = s.spawn(|| store.move_completed().unwrap().moved);
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!mover.is_finished());
        assert_eq!(store.split_files(&barrier).unwrap().len(), 1, "the ledger");
        drop(barrier);
        assert_eq!(mover.join().unwrap(), 2);
    });
    assert_eq!(store.split_files(&store.copy_barrier()).unwrap().len(), 2);
}

/// L3: with several partitions the copy asks while the journal writer is
/// paused, so neither the mover nor a query may keep it waiting.
#[test]
fn a_copy_of_several_partitions_does_not_wait_for_the_mover_or_a_query() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    let store = rig.store();
    {
        let _moving = store.split_on().unwrap().0.mover.lock().unwrap();
        assert!(store.try_copy_barrier().is_none());
    }
    let barrier = store.try_copy_barrier().expect("idle");
    std::thread::scope(|s| {
        let mover = s.spawn(|| store.move_completed().unwrap().moved);
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!mover.is_finished());
        // A query that ends once the files are listed, or after 10 s.
        let (started, running) = std::sync::mpsc::channel();
        let (listed, end) = std::sync::mpsc::channel();
        let query = s.spawn(move || {
            let _conn = store.conn.lock().unwrap();
            started.send(()).unwrap();
            end.recv_timeout(std::time::Duration::from_secs(10)).is_ok()
        });
        running.recv().unwrap();
        assert_eq!(store.split_files(&barrier).unwrap().len(), 1, "the ledger");
        let _ = listed.send(());
        assert!(query.join().unwrap(), "the listing waited for the query");
        assert!(!mover.is_finished());
        drop(barrier);
        assert_eq!(mover.join().unwrap(), 2);
    });
}

#[test]
fn a_store_that_is_being_rebuilt_is_not_copied() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.store().set_split_log_range(rig.range());
    rig.store().reset().unwrap();
    let store = rig.store();
    assert!(matches!(
        store.split_files(&store.copy_barrier()),
        Err(HistoryError::Rebuilding)
    ));
}

#[test]
fn an_adopted_snapshot_does_not_bring_back_what_the_history_or_a_deletion_owns() {
    use nanobpmn_engine_core::Engine;
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.push([deleted(2), created(3, None)]);
    rig.drain();
    // The snapshot is older: it still holds both, one of them as terminal.
    let engine = Engine::replay(
        rig.log
            .iter()
            .filter(|e| !matches!(e, Event::ProcessInstanceHistoryDeleted { .. }))
            .cloned(),
    );
    assert!(engine.instance(2).is_some());
    rig.store()
        .reconcile_from_engine_state(engine.state())
        .unwrap();
    assert_eq!(
        rig.places(),
        BTreeMap::from([(1, Place::History), (3, Place::Hot)])
    );
}

#[test]
fn recovery_stops_when_the_log_lost_the_start_of_a_completed_instance() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.push([created(2, None)]);
    rig.drain();
    // Confirmed while instance 2 ran, compacted, then 2 completes.
    rig.store().refresh_split_log_bound().unwrap();
    rig.floor = rig.log.len() as u64;
    assert_eq!(rig.store().split_log_bound().unwrap(), Some(rig.floor));
    rig.push([completed(2)]);
    rig.lose_hot();
    let store = ReadStore::open_split(
        &rig.path(),
        rig.config.clone(),
        rig.range(),
        0,
        Box::new(|| None),
    )
    .unwrap();
    rig.store = Some(Arc::new(store));
    assert!(rig.store().split_rebuilding().unwrap());
    rig.catch_up();
    let err = rig
        .store()
        .check_split_replay([1, 2].into_iter())
        .unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
}

/// A batch must not pay for the backlog that waits behind it.
#[test]
fn choosing_a_batch_walks_an_index() {
    let rig = Rig::new();
    let conn = rig.store().conn.lock().unwrap();
    let plan: Vec<String> = conn
        .prepare(&format!(
            "EXPLAIN QUERY PLAN {}",
            super::mover::completed_sql()
        ))
        .unwrap()
        .query_map([200], |r| r.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        plan.iter().any(|l| l.contains("idx_split_completed")),
        "{plan:?}"
    );
    for l in &plan {
        assert!(
            !l.contains("TEMP B-TREE") && (!l.starts_with("SCAN") || l.contains("USING")),
            "{plan:?}"
        );
    }
}

/// The same for the log bound, which every ownership record computes.
#[test]
fn the_log_bound_seeks_in_an_index() {
    let rig = Rig::new();
    let conn = rig.store().conn.lock().unwrap();
    let plan: Vec<String> = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {}", super::hot::TERMINAL_PINS))
        .unwrap()
        .query_map([], |r| r.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let seeks = plan
        .iter()
        .filter(|l| l.starts_with("SEARCH") && l.contains("idx_split_instances_done (pin"))
        .count();
    assert_eq!(seeks, 2, "{plan:?}");
    assert!(!plan.iter().any(|l| l.contains("TEMP B-TREE")), "{plan:?}");
}

/// So does the bound of the correlations, however many wait for an answer. The
/// plan calls an unindexed minimum a search too, so the index must be named.
#[test]
fn the_correlation_bound_seeks_in_an_index() {
    let rig = Rig::new();
    let conn = rig.store().conn.lock().unwrap();
    let sql = super::hot::CORRELATION_PINS;
    let plan: Vec<String> = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map([], |r| r.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let seeks = plan
        .iter()
        .filter(|l| l.starts_with("SEARCH") && l.contains("idx_split_correlation_pins (pin"))
        .count();
    assert_eq!(seeks, 2, "{plan:?}");
    assert!(!plan.iter().any(|l| l.contains("TEMP B-TREE")), "{plan:?}");
}

/// The hot store holds what runs, so neither its size nor the pages one
/// completion writes to it may depend on how many instances completed before.
#[test]
fn the_cost_of_a_completion_does_not_grow_with_the_history() {
    const ROUNDS: u64 = 40;
    const PER_ROUND: u64 = 50;
    let mut rig = Rig::new();
    let wal = {
        let mut p = rig.path().into_os_string();
        p.push("-wal");
        PathBuf::from(p)
    };
    let query = |rig: &Rig, sql: &str| -> i64 {
        let conn = rig.store().conn.lock().unwrap();
        conn.query_row(sql, [], |r| r.get(0)).unwrap()
    };
    rig.store()
        .conn
        .lock()
        .unwrap()
        .pragma_update(None, "wal_autocheckpoint", 0)
        .unwrap();
    let mut used = Vec::new();
    let mut written = Vec::new();
    for round in 0..ROUNDS {
        query(&rig, "PRAGMA wal_checkpoint(TRUNCATE)");
        let keys = (1..=PER_ROUND).map(|i| round * PER_ROUND + i);
        let events: Vec<Event> = keys
            .flat_map(|k| [created(k, None), completed(k)])
            .collect();
        rig.push(events);
        while rig.store().move_completed().unwrap().moved > 0 {}
        assert_eq!(query(&rig, "SELECT COUNT(*) FROM process_instances"), 0);
        written.push(std::fs::metadata(&wal).unwrap().len());
        used.push(query(&rig, "PRAGMA page_count") - query(&rig, "PRAGMA freelist_count"));
    }
    // The first rounds fill the empty tables.
    let (early, late) = (5, ROUNDS as usize - 1);
    assert!(
        used[late] <= used[early] + used[early] / 20,
        "hot pages in use grew: {used:?}"
    );
    assert!(
        written[late] <= written[early] + written[early] / 5,
        "bytes written to the hot store per round grew: {written:?}"
    );
}

#[test]
fn a_deletion_in_a_batch_keeps_the_bookkeeping_of_the_others() {
    let mut rig = Rig::new();
    run(&mut rig, 2..=2);
    // One batch.
    rig.log.extend([
        created(1, None),
        completed(1),
        created(3, Some(2)),
        deleted(2),
        created(4, None),
        completed(4),
    ]);
    rig.catch_up();
    let pins: Vec<(i64, Option<i64>)> = {
        let conn = rig.store().conn.lock().unwrap();
        conn.prepare("SELECT key, pin FROM split_instances ORDER BY key")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    assert_eq!(pins, [(1, Some(2)), (4, Some(6))]);
    rig.drain();
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [1, 4]);
}

#[test]
fn a_missing_instance_is_no_expired_one() {
    // The keys of the upper half of the partitions are negative in SQLite.
    for partition in [0, 5_000] {
        let key = |n| compose_key(partition, n);
        let mut rig = Rig::with(SplitConfig {
            partition,
            segment_instances: 1,
            batch_units: 1,
            max_instances: 1,
            ..SplitConfig::default()
        });
        // The younger one expires first; the older one still runs.
        rig.push([created(key(1), None), created(key(2), None)]);
        rig.push([completed(key(2))]);
        rig.drain();
        run(&mut rig, key(3)..=key(3));
        rig.drain();
        rig.store().enforce_retention(None).unwrap();
        assert_eq!(
            rig.places().keys().copied().collect::<Vec<_>>(),
            [key(1), key(3)]
        );
        // A replay brings back neither the expired one nor its creation.
        rig.lose_hot();
        rig.open().unwrap();
        assert_eq!(
            rig.places().keys().copied().collect::<Vec<_>>(),
            [key(1), key(3)]
        );
        // The log lost where the older one started: that is no expiry.
        let check = |k| rig.store().check_split_replay([k].into_iter());
        check(key(2)).unwrap();
        {
            let conn = rig.store().conn.lock().unwrap();
            conn.execute(
                "DELETE FROM process_instances WHERE key = ?1",
                [key(1) as i64],
            )
            .unwrap();
            hot::set(&conn, "recovering", 1).unwrap();
        }
        assert!(check(key(1)).is_err());
    }
}

#[test]
fn a_hot_store_from_before_a_deletion_is_refused() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=2);
    rig.drain();
    rig.crash();
    rig.store = None;
    let copy = rig.back_up_hot();
    rig.open().unwrap();
    // Nothing is handed off after it.
    rig.push([deleted(1)]);
    rig.drain();
    rig.restore_hot(&copy);
    let err = rig.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
}

#[test]
fn an_instance_that_moved_twice_counts_once() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 2,
        batch_units: 2,
        max_instances: 2,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=2);
    rig.drain();
    rig.push([updated(1, 9)]);
    rig.drain();
    let done = rig.store().enforce_retention(None).unwrap();
    assert_eq!(done.segments, 0);
    rig.check("both are held");
}

/// Makes a store that no additive migration can bring up to date.
fn break_schema(conn: &rusqlite::Connection) {
    conn.execute_batch(
        "UPDATE meta SET v = v - 1 WHERE k = 'schema_version';
         DROP TABLE jobs;
         CREATE TABLE jobs (key INTEGER PRIMARY KEY, job_type TEXT NOT NULL);
         INSERT INTO jobs VALUES (1, 'stale');",
    )
    .unwrap();
}

#[test]
fn a_takeover_wipes_nothing_the_log_cannot_bring_back() {
    let count = |path: &std::path::Path| -> i64 {
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
            .unwrap()
    };
    // The hot store, or the archive, is the one that cannot be migrated.
    for of_archive in [false, true] {
        for (compacted, accept_loss) in [(false, false), (true, false), (true, true)] {
            let context = format!("{of_archive} {compacted} {accept_loss}");
            let mut rig = with_archive(SplitConfig {
                accept_loss,
                ..SplitConfig::default()
            });
            let archive = ReadStore::terminal_archive_path(&rig.path());
            let broken = if of_archive { &archive } else { &rig.path() };
            break_schema(&rusqlite::Connection::open(broken).unwrap());
            if compacted {
                rig.floor = rig.log.len() as u64;
            }
            // The archive is the only copy whatever the log still has.
            if accept_loss || !(compacted || of_archive) {
                rig.open().unwrap();
                assert!(!archive.exists(), "{context}");
                continue;
            }
            let err = rig.open().unwrap_err().to_string();
            assert!(err.contains("not wiped"), "{context}: {err}");
            assert_eq!(count(&rig.path()), 1, "{context}");
            assert_eq!(count(&archive), 3, "{context}");
        }
    }
}

#[test]
fn a_schema_that_cannot_be_migrated_wipes_only_what_the_log_has() {
    // The log still has everything, or lost the start of what is only in hot,
    // or that moved already.
    for (compacted, moved) in [(false, false), (true, false), (true, true)] {
        let mut rig = Rig::new();
        run(&mut rig, 1..=2);
        if moved {
            rig.drain();
        }
        rig.store = None;
        let conn = rusqlite::Connection::open(rig.path()).unwrap();
        break_schema(&conn);
        if compacted {
            rig.floor = 4;
        }
        let opened = rig.open();
        if compacted && !moved {
            let err = opened.unwrap_err().to_string();
            assert!(err.contains("not wiped"), "{err}");
            let left: i64 = conn
                .query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
                .unwrap();
            assert_eq!(left, 2);
        } else {
            opened.unwrap();
            rig.check("rebuilt");
        }
    }
}

#[test]
fn history_without_its_hot_store_is_refused_without_the_split() {
    for ledger in [true, false] {
        let mut rig = Rig::new();
        run(&mut rig, 1..=1);
        rig.drain();
        rig.lose_hot();
        if !ledger {
            for f in rig.files("ledger") {
                std::fs::remove_file(f).unwrap();
            }
        }
        let err = ReadStore::open(Some(&rig.path()))
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("holds history"), "{err}");
        assert!(!rig.path().exists(), "no empty store was left behind");
    }
}

#[test]
fn a_change_of_an_unknown_instance_may_follow_a_completion_in_one_batch() {
    for moved in [false, true] {
        let mut rig = Rig::new();
        run(&mut rig, 2..=2);
        if moved {
            rig.drain();
        }
        rig.log
            .extend([created(1, None), completed(1), updated(2, 7), updated(9, 7)]);
        rig.catch_up();
        rig.drain();
        assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [1, 2]);
    }
}

/// An event of a deleted instance's descendant finds it deleted, whether the
/// descendant's copy is still in the history or removed, and after a rebuild.
#[test]
fn a_late_event_of_a_deleted_descendant_brings_nothing_back() {
    for removed in [false, true] {
        for rebuilt in [false, true] {
            let mut rig = Rig::new();
            rig.push([created(1, None), created(2, Some(1)), created(3, Some(2))]);
            rig.push([completed(3), completed(2), completed(1)]);
            rig.drain();
            assert_eq!(rig.places()[&3], Place::History);
            rig.push([deleted(1)]);
            if removed {
                rig.drain();
            }
            if rebuilt {
                rig.rebuild().unwrap();
            }
            rig.push([updated(3, 9), updated(2, 9)]);
            rig.drain();
            assert!(rig.places().is_empty());
            let conn = rig.store().conn.lock().unwrap();
            for k in [2, 3] {
                assert_eq!(
                    codec::read_rows(&conn, UnitId::Instance(k)).unwrap(),
                    Vec::new(),
                    "removed {removed}, rebuilt {rebuilt}"
                );
            }
        }
    }
}

/// An answer its peer has not acknowledged survives the loss of the hot store,
/// although the instance runs on and the log before the loss is compacted.
#[test]
fn an_unacknowledged_answer_survives_the_loss_of_the_hot_store() {
    let mut rig = Rig::with(SplitConfig {
        partition: 1,
        ..SplitConfig::default()
    });
    let key = compose_key(1, 10);
    let (_, consumed) = remote(key, compose_key(0, 500));
    rig.push([created(key, None), consumed]);
    let update = rig
        .store()
        .split_update_for(0, 10, 1 << 20)
        .unwrap()
        .unwrap();
    assert_eq!(update.answers.len(), 1);
    let store = rig.store().clone();
    store.confirm_split(store.split.as_ref().unwrap()).unwrap();
    drop(store);
    rig.floor = rig.store().split_log_bound().unwrap().unwrap();
    assert_eq!(rig.floor, 2, "nothing holds the log");
    rig.lose_hot();
    rig.open().unwrap();
    let again = rig
        .store()
        .split_update_for(0, 10, 1 << 20)
        .unwrap()
        .unwrap();
    assert_eq!(again.answers, update.answers);
}

/// A correlation whose event the log lost leaves the history; its answer stays
/// for the one that may come again.
#[test]
fn a_moved_correlation_the_log_lost_is_withdrawn() {
    let mut rig = only_correlations(SplitConfig::default(), 2);
    let view = rig.store().split_view(Scope::All).unwrap();
    let mut revisions: Vec<(u64, u64)> = view
        .correlations()
        .unwrap()
        .iter()
        .map(|(id, ..)| {
            let u = view.read(*id).unwrap().unwrap().1;
            (u.created, u.revision)
        })
        .collect();
    drop(view);
    revisions.sort_unstable();
    assert_eq!(revisions, [(2, 2), (4, 4)]);
    let lost = rig.log.split_off(3);
    rig.rebuild().unwrap();
    assert_eq!(correlations(&rig), 1);
    rig.push(lost);
    rig.drain();
    assert_eq!(correlations(&rig), 2, "the answer was kept");
}

/// A replay writes an attributed command's audit entry again. The instance that
/// moved with it can still change, and the entry is there once.
fn attributed(records: u64) -> Event {
    Event::CallerAttributed {
        command: "create_instance".to_string(),
        caller: Default::default(),
        records,
    }
}

/// The audit entries in the hot store: instance and records still expected.
fn audit(rig: &Rig) -> Vec<(Option<i64>, i64)> {
    let conn = rig.store().conn.lock().unwrap();
    conn.prepare("SELECT process_instance_key, remaining FROM audit_logs ORDER BY key")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn an_instance_stays_while_its_audit_entry_waits_for_records() {
    let mut rig = Rig::new();
    // The command completes 2, then changes its parent in a later batch.
    rig.push([
        created(1, None),
        attributed(3),
        created(2, Some(1)),
        completed(2),
    ]);
    rig.drain();
    assert_eq!(audit(&rig), [(Some(2), 1)]);
    assert_eq!(rig.places()[&2], Place::Hot);
    rig.push([updated(1, 7)]);
    assert_eq!(audit(&rig), [(Some(2), 0)]);
    rig.drain();
    assert_eq!(rig.places()[&2], Place::History);
    assert_eq!(audit(&rig), []);
    rig.check("the entry moved complete");
    // A command that was cut short holds its instance only until the next one.
    rig.push([attributed(3), created(3, None), completed(3)]);
    rig.drain();
    assert_eq!(rig.places()[&3], Place::Hot);
    rig.push([attributed(1), created(4, None)]);
    rig.drain();
    assert_eq!(rig.places()[&3], Place::History);
}

#[test]
fn a_change_that_waited_for_a_file_is_audited_once() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.drain();
    let file = rig.files("segment").pop().unwrap();
    let aside = file.with_extension("aside");
    rig.store = None;
    std::fs::rename(&file, &aside).unwrap();
    rig.open().unwrap();
    rig.push([updated(1, 7), attributed(2)]);
    rig.store = None;
    std::fs::rename(&aside, &file).unwrap();
    rig.open().unwrap();
    // The queue is applied in the middle of the later command.
    rig.store().move_completed().unwrap();
    assert!(rig.var(1).contains('7'));
    assert_eq!(audit(&rig), [(None, 2)]);
    rig.push([created(2, None), updated(2, 3)]);
    assert_eq!(audit(&rig), [(Some(2), 0)]);
    rig.check("applied");
}

#[test]
fn a_replayed_audit_entry_is_not_there_twice() {
    // The rebuild ends before the change, or the change is replayed as well.
    for late in [false, true] {
        let mut rig = Rig::new();
        rig.push([attributed(1), created(1, None), completed(1)]);
        rig.drain();
        assert_eq!(rig.places()[&1], Place::History);
        if late {
            rig.log.push(updated(1, 7));
        }
        rig.rebuild().unwrap();
        let entries = |rig: &Rig| -> i64 {
            let conn = rig.store().conn.lock().unwrap();
            conn.query_row("SELECT COUNT(*) FROM audit_logs", [], |r| r.get(0))
                .unwrap()
        };
        if !late {
            assert_eq!(entries(&rig), 0, "it is in the history");
            rig.push([updated(1, 7)]);
        }
        assert_eq!(entries(&rig), 1);
        assert!(rig.var(1).contains('7'));
        rig.check("after the change");
        rig.drain();
        rig.check("after it moved again");
    }
}

/// The parent of a hot instance may be an incomplete record: the deletion of
/// that record's own parent still reaches the hot one.
#[test]
fn a_takeover_finds_ancestors_in_the_old_archive() {
    let mut rig = Rig::new();
    rig.lose_hot();
    for f in rig.files("ledger") {
        std::fs::remove_file(f).unwrap();
    }
    rig.log = vec![
        created(1, None),
        created(2, Some(1)),
        created(3, Some(2)),
        completed(3),
        completed(2),
        completed(1),
    ];
    {
        let all: Vec<&Event> = rig.log.iter().collect();
        let old = ReadStore::open(Some(&rig.path())).unwrap();
        old.export_at_time(None, &all, 1_000).unwrap();
        drop(old);
        // The hot store evicted 1 and 2 already.
        let conn = rusqlite::Connection::open(rig.path()).unwrap();
        for k in [1, 2] {
            codec::delete_rows(&conn, UnitId::Instance(k)).unwrap();
        }
    }
    rig.open().unwrap();
    rig.drain();
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [3]);
    rig.push([deleted(1)]);
    assert!(rig.places().is_empty());
}

fn evaluated(instance: Key, evaluation: Key) -> Event {
    serde_json::from_value(serde_json::json!({"DecisionEvaluated": {
        "instance_key": instance,
        "element_instance_key": 0,
        "element_id": "rule",
        "decision_key": 70,
        "decision_id": "d",
        "decision_output": {"Int": 1},
        "evaluated_decisions": [{
            "decision_key": 70,
            "decision_id": "d",
            "decision_name": "D",
            "decision_version": 1,
            "decision_type": "DecisionTable",
            "decision_output": {"Int": 1},
            "evaluated_inputs": [],
            "matched_rules": []
        }],
        "evaluated_at": 5,
        "decision_evaluation_key": evaluation,
        "decision_requirements_key": 60,
        "decision_requirements_id": "g"
    }}))
    .unwrap()
}

/// The answers of every lookup a deletion makes before it deletes.
fn deletable(store: &ReadStore) -> String {
    use crate::store::{ProcessInstanceState, RowPushdown};
    let ended = |definition: &str| RowPushdown {
        definition_keys: Some(vec![definition.to_string()]),
        states: Some(vec![ProcessInstanceState::Completed]),
        ..RowPushdown::default()
    };
    let mut all = store.try_decision_instances_with_archive().unwrap();
    all.sort_by_key(|r| r.decision_evaluation_key);
    let of = |key| {
        (
            store.try_process_instance_any(key).unwrap(),
            store.try_parent_process_instance_key_any(key).unwrap(),
            store
                .try_decision_instances_by_evaluation_key(100 + key)
                .unwrap(),
        )
    };
    let requirements = |key| {
        store
            .try_decision_evaluation_keys_by_requirements(key)
            .unwrap()
    };
    format!(
        "{:#?}",
        (
            (1..=5).map(of).collect::<Vec<_>>(),
            store.try_process_instances_any().unwrap(),
            store
                .try_process_instances_any_matching(&ended("42"))
                .unwrap(),
            store
                .try_process_instances_any_matching(&ended("43"))
                .unwrap(),
            all,
            (requirements(60), requirements(61)),
        )
    )
}

#[test]
fn a_deletion_finds_what_moved() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 2,
        ..SplitConfig::default()
    });
    let same = |rig: &Rig, context: &str| {
        assert_eq!(
            deletable(rig.store()),
            deletable(&plain(&rig.log)),
            "{context}"
        );
    };
    for (key, parent) in [(1, None), (2, Some(1)), (3, None), (4, None)] {
        rig.push([created(key, parent), evaluated(key, 100 + key)]);
    }
    rig.push([evaluated(3, 113)]);
    for key in [2, 1, 3] {
        rig.push([completed(key)]);
    }
    same(&rig, "before");
    rig.drain();
    assert_eq!(rig.places()[&3], Place::History);
    assert!(rig.store().try_process_instance(3).unwrap().is_some());
    same(&rig, "moved");
    // Deleting one evaluation takes its instance back; it moves again.
    rig.push([Event::DecisionInstanceDeleted {
        decision_evaluation_key: 103,
        instance_key: 3,
    }]);
    same(&rig, "one evaluation deleted");
    rig.drain();
    same(&rig, "moved again");
    // Hidden from the commit on, not only once the files are rewritten.
    rig.push([deleted(1)]);
    same(&rig, "tree deleted");
    rig.drain();
    rig.crash();
    same(&rig, "restarted");
    let file = rig.files("segment").pop().unwrap();
    rig.store = None;
    std::fs::remove_file(file).unwrap();
    rig.open().unwrap();
    // No answer is not "not found".
    assert!(rig.store().try_process_instances_any().is_err());
    assert!(
        rig.store()
            .try_decision_instances_by_evaluation_key(113)
            .is_err()
    );
}

#[test]
fn a_deletion_finds_the_incomplete_records() {
    let mut rig = with_archive(SplitConfig::default());
    rig.open().unwrap();
    rig.drain();
    let keys = |rig: &Rig| -> Vec<Key> {
        let rows = rig.store().try_process_instances_any().unwrap();
        rows.iter().map(|r| r.key).collect()
    };
    let all = keys(&rig);
    assert_eq!(all.len(), 3, "{all:?}");
    assert!(all.contains(&1) && all.contains(&8));
    assert!(rig.store().try_process_instance_any(8).unwrap().is_some());
    rig.push([deleted(8)]);
    // The file still has them.
    assert_eq!(incomplete(&rig), 2);
    assert_eq!(keys(&rig), [1]);
    assert!(rig.store().try_process_instance_any(8).unwrap().is_none());
}

/// An instance can end with tokens parked at a join. Their keys are used again
/// after a reseed, so they must not come back with the instance.
#[test]
fn a_late_change_brings_no_parked_tokens_back() {
    let mut rig = Rig::with(SplitConfig::default());
    let park = |rig: &Rig, instance: Key| {
        let conn = rig.store().conn.lock().unwrap();
        conn.execute(
            "INSERT INTO join_waiting_flows VALUES (-1, ?1, ?1, 'join', 'a', 0, 'f', '42', 0)",
            [instance as i64],
        )
        .unwrap();
    };
    rig.push([created(1, None), evaluated(1, 101), created(2, None)]);
    park(&rig, 1);
    rig.push([completed(1)]);
    rig.drain();
    assert_eq!(rig.places()[&1], Place::History);
    park(&rig, 2);
    rig.push([Event::DecisionInstanceDeleted {
        decision_evaluation_key: 101,
        instance_key: 1,
    }]);
    assert_eq!(rig.places()[&1], Place::Hot);
    let conn = rig.store().conn.lock().unwrap();
    let parked: Vec<i64> = conn
        .prepare("SELECT instance_key FROM join_waiting_flows")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(parked, [2]);
}

/// An older hot store is refused although nothing was handed off or deleted
/// since: only the mirror still has the answer, and the log is compacted.
#[test]
fn a_hot_store_from_before_an_unsent_answer_is_refused() {
    let mut rig = Rig::with(SplitConfig {
        partition: 1,
        ..SplitConfig::default()
    });
    let key = compose_key(1, 10);
    let (_, consumed) = remote(key, compose_key(0, 500));
    rig.push([created(key, None)]);
    let copy = rig.back_up_hot();
    rig.push([consumed]);
    rig.store().refresh_split_log_bound().unwrap();
    rig.floor = rig.store().split_log_bound().unwrap().unwrap();
    assert_eq!(rig.floor, 2, "nothing holds the log");
    rig.restore_hot(&copy);
    let err = rig.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
    // The mirror was not overwritten: without the old copy it recovers.
    rig.lose_hot();
    rig.open().unwrap();
    let update = rig
        .store()
        .split_update_for(0, 10, 1 << 20)
        .unwrap()
        .unwrap();
    assert_eq!(update.answers.len(), 1);
}

/// The definitions `rig` still has to send to partition 0.
fn unsent(rig: &Rig) -> Vec<Option<String>> {
    rig.store()
        .split_update_for(0, 10, 1 << 20)
        .unwrap()
        .map_or_else(Vec::new, |u| {
            u.answers.into_iter().map(|a| a.definition).collect()
        })
}

fn created_from(key: Key, definition: Key) -> Event {
    let mut event = created(key, None);
    if let Event::ProcessInstanceCreated {
        process_definition_key,
        ..
    } = &mut event
    {
        *process_definition_key = definition;
    }
    event
}

/// Both ways an instance consumes a message of partition 0.
fn consumptions(key: Key) -> [Event; 2] {
    let message = compose_key(0, 500);
    [
        remote(key, message).1,
        Event::MessageStartEventCorrelated {
            message_key: message,
            subscription_key: 42,
            process_definition_key: 42,
            process_id: "p".to_string(),
            instance_key: key,
            element_id: "s".into(),
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            lock_partition: None,
        },
    ]
}

/// The log lost a consumption that was not sent yet: its definition must not
/// be sent, nor stand in for the one of a consumption that reuses the keys.
#[test]
fn an_unsent_answer_goes_with_its_lost_consumption() {
    let key = compose_key(1, 10);
    for (kind, consumed) in consumptions(key).into_iter().enumerate() {
        for lose_hot in [false, true] {
            let context = format!("kind {kind}, hot store lost: {lose_hot}");
            let mut rig = Rig::with(SplitConfig {
                partition: 1,
                ..SplitConfig::default()
            });
            rig.push([
                created(compose_key(1, 5), None),
                created(key, None),
                consumed.clone(),
            ]);
            assert_eq!(unsent(&rig), [Some("42".to_string())], "{context}");
            rig.store().refresh_split_log_bound().unwrap();
            rig.log.truncate(1);
            if lose_hot {
                rig.lose_hot();
                rig.open().unwrap();
            } else {
                rig.rebuild().unwrap();
            }
            assert!(unsent(&rig).is_empty(), "{context}");
            let mut again = consumed.clone();
            if let Event::MessageStartEventCorrelated {
                process_definition_key,
                ..
            } = &mut again
            {
                // The start subscription's key is derived from the definition.
                *process_definition_key = 43;
            }
            rig.push([created_from(key, 43), again]);
            assert_eq!(unsent(&rig), [Some("43".to_string())], "{context}");
        }
    }
}

/// The log lost only later events, and no longer has the consumption itself:
/// nothing but the record can repeat the answer.
#[test]
fn an_unsent_answer_outlives_the_loss_of_later_events() {
    let key = compose_key(1, 10);
    for consumed in consumptions(key) {
        for lose_hot in [false, true] {
            let mut rig = Rig::with(SplitConfig {
                partition: 1,
                ..SplitConfig::default()
            });
            rig.push([created(key, None), consumed.clone()]);
            rig.store().refresh_split_log_bound().unwrap();
            rig.floor = 2;
            rig.push([updated(key, 7)]);
            rig.store().refresh_split_log_bound().unwrap();
            rig.log.truncate(2);
            if lose_hot {
                rig.lose_hot();
                rig.open().unwrap();
            } else {
                rig.rebuild().unwrap();
            }
            assert_eq!(unsent(&rig), [Some("42".to_string())], "{lose_hot}");
        }
    }
}

/// Nothing says where the log has a consumption from before the split, only
/// that it is not after the takeover.
#[test]
fn a_taken_over_unsent_answer_is_withdrawn_kept_or_refused() {
    let key = compose_key(1, 10);
    // The log's floor and end afterwards, the operator's choice, and what is
    // left to send; `None`: refused.
    for (floor, end, accept_loss, left) in [
        // The log has everything that survived.
        (0, 1, false, Some(0)),
        (0, 2, false, Some(1)),
        // It lost only what came after the takeover.
        (3, 3, false, Some(1)),
        // The consumption is lost, or it is below the floor.
        (1, 2, false, None),
        (1, 2, true, Some(0)),
        (2, 2, false, None),
        (2, 2, true, Some(0)),
    ] {
        let context = format!("floor {floor}, end {end}, accept loss: {accept_loss}");
        let mut rig = Rig::with(SplitConfig {
            partition: 1,
            accept_loss,
            ..SplitConfig::default()
        });
        rig.lose_hot();
        for f in rig.files("ledger") {
            std::fs::remove_file(f).unwrap();
        }
        rig.log = vec![
            created(key, None),
            remote(key, compose_key(0, 500)).1,
            updated(key, 7),
        ];
        let plain = ReadStore::open(Some(&rig.path())).unwrap();
        let all: Vec<&Event> = rig.log.iter().collect();
        plain.export_at_time(None, &all, 1_000).unwrap();
        drop(plain);
        rig.open().unwrap();
        rig.push([updated(key, 8)]);
        assert_eq!(unsent(&rig).len(), 1, "{context}");
        rig.log.truncate(end);
        rig.floor = floor;
        match (rig.rebuild(), left) {
            (Ok(()), Some(n)) => assert_eq!(unsent(&rig).len(), n, "{context}"),
            (Err(HistoryError::OwnershipUnproven(_)), None) => {}
            (got, _) => panic!("{context}: {got:?}"),
        }
    }
}

/// A crash at any step of a rebuild leaves a hot store that is not older than
/// the mirror.
#[test]
fn a_rebuild_interrupted_anywhere_is_not_taken_for_an_older_hot_store() {
    for n in 0.. {
        let mut rig = Rig::new();
        run(&mut rig, 1..=2);
        rig.drain();
        let seen = rig.crash_at(n);
        let done = rig.rebuild().is_ok();
        rig.crash();
        rig.check("rebuilt after the crash");
        if done {
            assert!(seen.load(Ordering::Relaxed) >= 2);
            break;
        }
    }
}

/// Two shards number their files alike, so only the owner in a file tells them
/// apart. A swapped one is refused before it is read, migrated or deleted.
#[test]
fn a_history_file_of_another_shard_is_refused() {
    let shard = |instances: std::ops::RangeInclusive<Key>| {
        let mut rig = Rig::new();
        run(&mut rig, instances);
        rig.drain();
        rig
    };
    let (mut ours, mut theirs) = (shard(1..=2), shard(3..=4));
    ours.crash();
    theirs.store = None;
    let own = ours.files("segment")[0].clone();
    let foreign = theirs.files("segment")[0].clone();
    assert_eq!(own.file_name(), foreign.file_name());

    // While the shard is open.
    let kept = ours.dir.join("kept");
    std::fs::rename(&own, &kept).unwrap();
    for end in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{end}", own.display()));
    }
    std::fs::copy(&foreign, &own).unwrap();
    let view = ours.store().split_view(Scope::All);
    assert!(matches!(view, Err(HistoryError::Unreadable { .. })));

    // At startup, with or without the hot store.
    ours.store = None;
    let content = std::fs::read(&own).unwrap();
    let err = ours.open().unwrap_err();
    assert!(matches!(err, HistoryError::Unreadable { .. }), "{err}");
    let hot = ours.back_up_hot();
    ours.lose_hot();
    let err = ours.open().unwrap_err();
    assert!(matches!(err, HistoryError::Unreadable { .. }), "{err}");
    ours.restore_hot(&hot);
    assert_eq!(std::fs::read(&own).unwrap(), content, "it was changed");

    // Under a number the shard does not list, it is not a leftover to delete.
    std::fs::rename(&kept, &own).unwrap();
    let extra = ours.dir.join("shard.history.9.sqlite");
    let conn = rusqlite::Connection::open(&foreign).unwrap();
    conn.execute("UPDATE split_meta SET v = 9 WHERE k = 'segment'", [])
        .unwrap();
    drop(conn);
    std::fs::copy(&foreign, &extra).unwrap();
    let err = ours.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
    assert!(extra.exists());

    // Nor may the operator's acceptance merge the two.
    let hot = ours.back_up_hot();
    ours.lose_hot();
    for f in ours.files("ledger") {
        std::fs::remove_file(f).unwrap();
    }
    ours.config.accept_loss = true;
    let err = ours.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
    std::fs::remove_file(&extra).unwrap();
    ours.open().unwrap();
    ours.check("adopted");
    // What was lost cannot come back over what was adopted.
    ours.config.accept_loss = false;
    ours.restore_hot(&hot);
    let err = ours.open().unwrap_err();
    assert!(matches!(err, HistoryError::OwnershipUnproven(_)), "{err}");
}

/// A recalled instance needs the log from the change that took it back, not
/// from where its copy in the history ends.
#[test]
fn a_recall_after_compaction_survives_the_loss_of_the_hot_store() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.drain();
    run(&mut rig, 2..=5);
    rig.drain();
    rig.store().refresh_split_log_bound().unwrap();
    rig.floor = rig.store().split_log_bound().unwrap().unwrap();
    assert_eq!(rig.floor, rig.log.len() as u64);
    let before = rig.floor;
    rig.push([updated(1, 7)]);
    assert_eq!(rig.places()[&1], Place::Hot);
    rig.store().refresh_split_log_bound().unwrap();
    assert_eq!(rig.store().split_log_bound().unwrap(), Some(before));
    rig.lose_hot();
    rig.open().unwrap();
    rig.check("recalled again");
    rig.drain();
    rig.check("handed off again");
}

/// The budget is one for both stores, and what is there fits a budget of the
/// same size.
#[test]
fn the_byte_budget_covers_the_hot_store_and_the_history() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=3);
    rig.drain();
    let store = rig.store();
    let history = store.split_history_bytes();
    let files = rig.files("segment").len();
    assert_eq!(files, 3);
    let used = store.db_page_stats().1 + history;
    let limit = |max_bytes| {
        store.set_split_limits(super::split::RetentionLimits {
            mode: RetentionMode::Drop,
            max_bytes,
            max_instances: 0,
            max_age_ms: 0,
        });
        store.enforce_retention(None).unwrap().segments
    };
    assert_eq!(limit(used), 0);
    // The history alone is far below this.
    assert_eq!(limit(used - 1), 1);
}

/// The log of a file goes when its last reader ends, also between two drops of
/// one pass. The next file must not go for space that is free by then.
#[test]
fn a_log_that_goes_during_a_pass_does_not_cost_another_file() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 2,
        batch_units: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=5);
    rig.drain();
    let reader = rig.store().split_view(Scope::All).unwrap();
    // Into the last file, which has a reader: its log stays.
    run(&mut rig, 6..=6);
    rig.drain();
    let store = rig.store();
    let split = store.split.as_ref().unwrap();
    assert_eq!(rig.files("segment").len(), 3);
    let log = split.store.segment_size(3).unwrap().log;
    assert!(log > 0);
    let first = split.store.segment_bytes(1).unwrap();
    // Enough without the first file and that log, and not without the log.
    let used = store.db_page_stats().1 + store.split_history_bytes();
    store.set_split_limits(super::split::RetentionLimits {
        mode: RetentionMode::Drop,
        max_bytes: used - first - log / 2,
        max_instances: 0,
        max_age_ms: 0,
    });
    let mut reader = Some(reader);
    rig.on_step(move |name| {
        if name == "drop announced" {
            drop(reader.take());
        }
    });
    let gone = store.enforce_retention(None).unwrap();
    rig.no_hook();
    assert_eq!(split.store.segment_size(3).unwrap().log, 0);
    assert_eq!(gone.segments, 1);
    assert_eq!(
        rig.places().keys().copied().collect::<Vec<_>>(),
        [3, 4, 5, 6]
    );
}

/// Partition 1 of a store from before the split that deleted `n` instances.
fn taken_over_with_deletions(n: u64) -> Rig {
    let mut rig = Rig::with(SplitConfig {
        partition: 1,
        ..SplitConfig::default()
    });
    rig.lose_hot();
    for f in rig.files("ledger").into_iter().chain(rig.files("segment")) {
        std::fs::remove_file(f).unwrap();
    }
    let plain = ReadStore::open(Some(&rig.path())).unwrap();
    for i in 1..=n {
        let key = compose_key(1, i);
        rig.log
            .extend([created(key, None), completed(key), deleted(key)]);
    }
    let all: Vec<&Event> = rig.log.iter().collect();
    plain.export_at_time(None, &all, 1_000).unwrap();
    drop(plain);
    rig.open().unwrap();
    rig
}

/// A takeover brings any number of deletions at once. They still go out in
/// pages, and an acknowledged page skips none that was not sent.
#[test]
fn the_deletions_of_a_taken_over_store_go_out_in_pages() {
    let mut rig = taken_over_with_deletions(25);
    let mut sent = Vec::new();
    let mut pages = 0;
    while let Some(u) = rig.store().split_update_for(0, 10, 1 << 20).unwrap() {
        assert!(u.deleted.len() <= 10, "a page of {}", u.deleted.len());
        rig.store().split_acknowledged(0, &u).unwrap();
        sent.extend(u.deleted);
        pages += 1;
        rig.crash();
    }
    sent.sort_unstable();
    let all: Vec<Key> = (1..=25).map(|i| compose_key(1, i)).collect();
    assert_eq!((sent, pages), (all, 3));
    // A later deletion has a later number than all of them.
    let key = compose_key(1, 90);
    rig.push([created(key, None), completed(key), deleted(key)]);
    let next = rig.store().split_update_for(0, 10, 1 << 20).unwrap();
    assert_eq!(next.unwrap().deleted, [key]);
}

/// An update stays below its size in bytes, whatever its rows hold, and the
/// answers do not keep the deletions waiting.
#[test]
fn an_update_for_another_partition_has_a_size_limit() {
    const MAX: usize = 2_000;
    let mut rig = taken_over_with_deletions(200);
    let mut parent = None;
    for i in 1..=30 {
        let key = compose_key(1, 1_000 + 10 * i);
        let (_, consumed) = remote(key, compose_key(0, 500 + i));
        rig.push([created(key, parent), consumed]);
        parent = Some(key);
    }
    let (mut answers, mut deletions) = (0, 0);
    while let Some(u) = rig.store().split_update_for(0, 500, MAX).unwrap() {
        let size = serde_json::to_vec(&u).unwrap().len();
        assert!(size <= MAX, "{size} bytes");
        assert!(deletions == 200 || !u.deleted.is_empty());
        answers += u.answers.len();
        deletions += u.deleted.len();
        rig.store().split_acknowledged(0, &u).unwrap();
    }
    assert_eq!((answers, deletions), (30, 200));
    // One row above the limit goes alone; it must not stop the exchange.
    let key = compose_key(1, 5_000);
    rig.push([created(key, None), remote(key, compose_key(0, 900)).1]);
    let one = rig.store().split_update_for(0, 500, 1).unwrap().unwrap();
    assert_eq!(one.answers.len(), 1);
}

/// A crash can leave a file that only holds a batch nobody released. When it
/// is full the next batch starts another one, and retention must get past it.
#[test]
fn an_empty_file_left_by_a_crash_does_not_stop_retention() {
    for by_bytes in [false, true] {
        let mut rig = Rig::with(SplitConfig {
            batch_units: 1,
            segment_bytes: 1,
            max_instances: u64::from(!by_bytes),
            ..SplitConfig::default()
        });
        run(&mut rig, 1..=3);
        *rig.store().split.as_ref().unwrap().on_step.lock().unwrap() = Some(Box::new(|name| {
            if name == "copy synced, hot still owns" {
                return Err(HistoryError::Database("crash".into()));
            }
            Ok(())
        }));
        assert!(rig.store().move_completed().is_err());
        rig.crash();
        rig.drain();
        assert_eq!(rig.files("segment").len(), 4);
        rig.check("before retention");
        if by_bytes {
            rig.store().set_split_limits(super::split::RetentionLimits {
                mode: RetentionMode::Drop,
                max_bytes: 0,
                max_instances: 0,
                max_age_ms: 0,
            });
        }
        let done = rig.store().enforce_retention(None).unwrap();
        let (instances, left) = if by_bytes { (3, 0) } else { (2, 1) };
        assert_eq!(done.instances, instances);
        assert_eq!(rig.files("segment").len(), left);
        assert_eq!(rig.places().len(), left);
        // The mover does not look for the batch in the file that is gone.
        run(&mut rig, 4..=4);
        rig.drain();
        assert_eq!(rig.places()[&4], Place::History);
    }
}

/// Every other test here runs without disk syncs. This one creates, fills and
/// deletes history files as production does, with `synchronous=FULL`, and loses
/// the hot store in between.
#[test]
fn a_move_and_the_removal_of_a_file_work_with_the_sync_of_production() {
    let level = |conn: &rusqlite::Connection| -> i64 {
        conn.query_row("PRAGMA synchronous", [], |r| r.get(0))
            .unwrap()
    };
    sqlite::with_production_sync(|| {
        let mut rig = Rig::with(SplitConfig {
            batch_units: 1,
            segment_instances: 1,
            ..SplitConfig::default()
        });
        run(&mut rig, 1..=4);
        rig.drain();
        let files = rig.files("segment");
        assert_eq!(files.len(), 4);
        // Both sides of the hand-off commit with FULL (2).
        for file in files.iter().chain(&rig.files("ledger")) {
            assert_eq!(level(&sqlite::open_existing(file).unwrap()), 2);
        }
        let hot = hot::durably(&mut rig.store().conn.lock().unwrap(), |tx| Ok(level(tx)));
        assert_eq!(hot.unwrap(), 2);

        rig.push([updated(1, 7), deleted(2)]);
        rig.drain();
        rig.crash();
        rig.check("moved, changed and deleted");
        lose_and_open(&mut rig);
        rig.check("the hot store is lost");
        rig.drain();

        let before = rig.files("segment").len();
        rig.store().set_split_limits(super::split::RetentionLimits {
            mode: RetentionMode::Off,
            max_bytes: 0,
            max_instances: 1,
            max_age_ms: 0,
        });
        let done = rig.store().enforce_retention(None).unwrap();
        assert!(done.segments > 0);
        assert_eq!(rig.files("segment").len(), before - done.segments);
        assert_eq!(rig.places().len(), 1);
        rig.crash();
        assert_eq!(rig.places().len(), 1);
    });
}

/// Windows flushes a file only through a handle that may write. Here a file
/// that may only be written stands for it: a handle opened for reading fails.
/// Windows has no such mode, and needs no stand-in: there every other test that
/// creates a history file fails without a handle that may write.
#[cfg(unix)]
#[test]
fn a_file_is_synced_through_a_handle_that_may_write() {
    use std::os::unix::fs::PermissionsExt;
    let rig = Rig::new();
    let file = rig.dir.join("write-only");
    std::fs::write(&file, "x").unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o200)).unwrap();
    sqlite::sync_file(&file).unwrap();
}

/// A directory that cannot be synced is an error on every system. Windows once
/// took this for a success without doing anything.
#[test]
fn a_directory_that_cannot_be_synced_is_an_error() {
    let rig = Rig::new();
    sqlite::sync_parent(&rig.dir.join("file")).unwrap();
    assert!(sqlite::sync_parent(&rig.dir.join("missing").join("file")).is_err());
}

/// After a rollback of the log a key can name another instance. The copy of the
/// one before it says nothing about its ancestors, in the same file or another,
/// and whether or not that copy was removed before the ancestor's deletion.
#[test]
fn a_reused_key_does_not_inherit_the_ancestors_of_the_lost_instance() {
    for (segment_instances, removed) in [(100, true), (100, false), (1, true), (1, false)] {
        let context = format!("{segment_instances} per file, old copy removed: {removed}");
        let mut rig = Rig::with(SplitConfig {
            segment_instances,
            ..SplitConfig::default()
        });
        rig.push([created(1, None), created(2, Some(1)), completed(2)]);
        rig.drain();
        assert_eq!(rig.places()[&2], Place::History, "{context}");
        // The log lost the child. Its key goes to an instance without a parent.
        rig.log.truncate(1);
        rig.rebuild().unwrap();
        rig.push([created(2, None), completed(2)]);
        if !removed {
            *rig.store().split.as_ref().unwrap().on_step.lock().unwrap() = Some(Box::new(|name| {
                if name == "removals mirrored, not applied" {
                    return Err(HistoryError::Database("crash".into()));
                }
                Ok(())
            }));
            assert!(rig.store().move_completed().is_err());
            rig.crash();
        } else {
            rig.drain();
        }
        assert_eq!(rig.places()[&2], Place::History, "{context}");
        rig.push([completed(1), deleted(1)]);
        rig.check(&format!("{context}, deleted"));
        rig.drain();
        rig.check(&format!("{context}, drained"));
        rig.crash();
        rig.check(&format!("{context}, restarted"));
    }
}

/// The write lock is held meanwhile, so an exchange opens the files once and
/// not once per answer.
#[test]
fn an_exchange_opens_the_history_once() {
    let messages = only_correlations(SplitConfig::default(), 3);
    let answers = (0..20)
        .map(|i| super::CorrelationAnswer {
            message_key: compose_key(0, 900 + i),
            subscription_key: compose_key(0, 700),
            instance_key: compose_key(1, 9_000 + i),
            definition: Some("42".to_string()),
            ancestors: Vec::new(),
        })
        .collect();
    let opened = Arc::new(AtomicUsize::new(0));
    let count = opened.clone();
    messages.on_step(move |name| {
        if name == "history opened for an exchange" {
            count.fetch_add(1, Ordering::Relaxed);
        }
    });
    let update = super::exchange::PeerUpdate {
        answers,
        ..Default::default()
    };
    messages.store().split_receive(&update).unwrap();
    assert_eq!(opened.load(Ordering::Relaxed), 1);
    let taken = messages.query("SELECT COUNT(*) FROM split_answers_in");
    assert_eq!(taken, 20);
}

/// A file that cannot be deleted at first is deleted by a later pass, not only
/// at the next start. Until then it counts, and no other file goes for it.
#[test]
fn a_dropped_file_that_could_not_be_deleted_is_deleted_later() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        max_instances: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=3);
    rig.drain();
    let files = rig.files("segment");
    assert_eq!(files.len(), 3);
    let taken =
        |files: &[PathBuf]| -> u64 { files.iter().map(|f| f.metadata().unwrap().len()).sum() };
    // Nothing deletes a directory where a file is expected.
    let obstacle = PathBuf::from(format!("{}-wal", files[0].display()));
    let place = obstacle.clone();
    rig.on_step(move |name| {
        if name == "segment unlisted, file left" && !place.is_dir() {
            let _ = std::fs::remove_file(&place);
            std::fs::create_dir(&place).unwrap();
        }
    });
    assert!(rig.store().enforce_retention(None).is_err());
    rig.no_hook();
    for _ in 0..2 {
        assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [2, 3]);
        assert_eq!(rig.files("segment"), files);
        assert!(rig.store().split_history_bytes() >= taken(&files));
        assert!(rig.store().enforce_retention(None).is_err());
    }
    std::fs::remove_dir(&obstacle).unwrap();
    assert_eq!(rig.store().enforce_retention(None).unwrap().segments, 1);
    assert_eq!(rig.files("segment"), files[2..]);
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [3]);
}

/// Unix deletes a file that a reader has open, Windows refuses to. On both the
/// reader sees all it saw before, and the file is gone after it.
#[test]
fn a_file_dropped_under_a_reader_is_deleted_at_the_latest_after_it() {
    let mut rig = Rig::with(SplitConfig {
        segment_instances: 1,
        batch_units: 1,
        max_instances: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=2);
    rig.drain();
    let files = rig.files("segment");
    assert_eq!(files.len(), 2);
    let view = rig.store().split_view(Scope::All).unwrap();
    assert!(view.read(UnitId::Instance(1)).unwrap().is_some());
    let done = rig.store().enforce_retention(None);
    assert_eq!(done.is_err(), cfg!(windows), "{done:?}");
    assert_eq!(files[0].exists(), cfg!(windows));
    assert!(view.read(UnitId::Instance(1)).unwrap().is_some());
    // New readers do not see it any more, also while the file is still there.
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [2]);
    drop(view);
    rig.store().enforce_retention(None).unwrap();
    assert_eq!(rig.files("segment"), files[1..]);
    rig.crash();
    assert_eq!(rig.places().keys().copied().collect::<Vec<_>>(), [2]);
}

/// So is a file whose creation failed before it was listed.
#[test]
fn a_file_that_was_never_listed_is_deleted_without_a_restart() {
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    *rig.store().split.as_ref().unwrap().on_step.lock().unwrap() = Some(Box::new(|name| {
        if name == "segment created, not listed" {
            return Err(HistoryError::Database("failed".into()));
        }
        Ok(())
    }));
    assert!(rig.store().move_completed().is_err());
    rig.no_hook();
    assert_eq!(rig.files("segment").len(), 1);
    rig.store().enforce_retention(None).unwrap();
    assert!(rig.files("segment").is_empty());
    rig.drain();
    rig.check("moved into a new file");
}

/// Every attempt takes a new number, so what a failed one leaves unfinished
/// must not be kept per number.
#[test]
fn failed_creations_leave_at_most_one_unfinished_file() {
    let rig = Rig::new();
    let store = &rig.store().split_on().unwrap().0.store;
    let unfinished = || {
        std::fs::read_dir(&rig.dir)
            .unwrap()
            .filter(|f| {
                let name = f.as_ref().unwrap().file_name();
                name.to_string_lossy().ends_with(".new")
            })
            .count()
    };
    for id in [901, 902] {
        // The finished file cannot get its name.
        let name = rig.dir.join(format!("shard.history.{id}.sqlite"));
        std::fs::create_dir(name).unwrap();
        assert!(store.create_segment(id, 0).is_err());
        assert_eq!(unfinished(), 1);
    }
    store.create_segment(903, 0).unwrap();
    assert_eq!(unfinished(), 0);
}

/// #4680 review: an instance that was active when the record was mirrored needs
/// its creation again once it completed, and one that was handed off since does
/// until the mirror knows that. At every step of the hand-off the log may go
/// only as far as the loss of the hot store allows.
#[test]
fn a_completion_after_the_last_mirror_holds_the_log() {
    let after_mirror = || {
        let mut rig = Rig::with(SplitConfig {
            batch_units: 1,
            ..SplitConfig::default()
        });
        rig.push([created(1, None), created(2, None)]);
        rig.store().refresh_split_log_bound().unwrap();
        assert_eq!(rig.store().split_log_bound().unwrap(), Some(2));
        rig.push([completed(1), completed(2)]);
        rig
    };
    let rig = after_mirror();
    assert_eq!(rig.store().split_log_bound().unwrap(), Some(0));
    assert_eq!(rig.store().sync_exported_position().unwrap(), 0);
    assert_eq!(rig.store().sync_compaction_watermark().unwrap(), 0);
    for n in 0.. {
        let mut rig = after_mirror();
        let seen = rig.crash_at(n);
        while matches!(rig.store().move_completed(), Ok(m) if m.moved > 0) {}
        let finished = seen.load(Ordering::Relaxed) <= n;
        rig.no_hook();
        rig.floor = rig.store().split_log_bound().unwrap().unwrap();
        rig.lose_hot();
        rig.open()
            .unwrap_or_else(|e| panic!("step {n}, floor {}: {e}", rig.floor));
        rig.check(&format!("stopped at step {n}, compacted, hot store lost"));
        if finished {
            assert!(n > 5, "only {n} steps");
            assert_eq!(rig.floor, 4);
            return;
        }
    }
}

fn deployed(key: Key, version: i32) -> Event {
    let process = nanobpmn_engine_core::ProcessBuilder::new("p")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap();
    Event::ProcessDeployed {
        deployment_key: 1,
        process_definition_key: key,
        version,
        process,
    }
}

fn migrated(key: Key, to: Key) -> Event {
    Event::ProcessInstanceMigrated {
        instance_key: key,
        target_process_id: "p".to_string(),
        target_process_definition_key: to,
        element_mappings: Vec::new(),
        migrated_flow_scopes: Vec::new(),
        subscriptions: Vec::new(),
        child_instances: Vec::new(),
        join_scoped: true,
        compensation_subscriptions: Vec::new(),
        compensation_migrated: true,
    }
}

impl Rig {
    /// Starts to rebuild the lost hot store as the server does, with the
    /// engine's state; the replay ends in [`Self::end_with_engine`].
    fn begin_with_engine(&mut self) -> Result<nanobpmn_engine_core::State, HistoryError> {
        let engine = nanobpmn_engine_core::Engine::replay(self.log.iter().cloned());
        self.store = None;
        let store = ReadStore::open_split(
            &self.path(),
            self.config.clone(),
            self.range(),
            0,
            Box::new(|| None),
        )?;
        self.store = Some(Arc::new(store));
        assert!(self.store().split_rebuilding()?);
        if self.query("SELECT v FROM meta WHERE k = 'exported_position'") > 0 {
            self.store().reset()?;
        }
        self.store().begin_split_rebuild()?;
        self.store()
            .seed_definitions_from_engine_state(engine.state())?;
        self.catch_up();
        Ok(engine.state().clone())
    }

    fn end_with_engine(&self, state: nanobpmn_engine_core::State) -> rusqlite::Result<()> {
        let tail = self.log.iter().skip(self.floor as usize);
        self.store().end_split_replay(&super::recovery::ReplayEnd {
            state: Some(state),
            completed: tail.filter_map(Event::terminal_instance_key).collect(),
        })
    }

    fn open_with_engine(&mut self) -> rusqlite::Result<()> {
        let state = self.begin_with_engine()?;
        self.end_with_engine(state)
    }
}

/// An instance and its parent, active and compacted away, and then `tail`.
fn below_the_floor(accept_loss: bool, tail: impl IntoIterator<Item = Event>) -> (Rig, Key, Key) {
    let (parent, key) = (compose_key(1, 9), compose_key(1, 10));
    let mut rig = Rig::with(SplitConfig {
        partition: 1,
        accept_loss,
        ..SplitConfig::default()
    });
    rig.push([
        deployed(42, 1),
        deployed(43, 2),
        deployed(44, 3),
        created(parent, None),
        created(key, Some(parent)),
    ]);
    rig.store().refresh_split_log_bound().unwrap();
    rig.floor = rig.store().split_log_bound().unwrap().unwrap();
    assert_eq!(rig.floor, 5);
    rig.push(tail);
    (rig, parent, key)
}

fn answers_to_send(rig: &Rig) -> Vec<(Key, Option<String>, Vec<Key>)> {
    rig.store()
        .split_update_for(0, 10, 1 << 20)
        .unwrap()
        .map_or_else(Vec::new, |u| u.answers)
        .into_iter()
        .map(|a| (a.message_key, a.definition, a.ancestors))
        .collect()
}

/// #4680 review: the replay has a consumption, but not the instance: that
/// started below the floor and comes from the engine afterwards.
#[test]
fn a_consumption_of_an_instance_from_below_the_floor_is_answered_after_a_loss() {
    let key = compose_key(1, 10);
    let message = compose_key(0, 500);
    let consumed = || remote(key, message).1;
    // Definition at the consumption, or none if the log cannot tell.
    for (tail, want) in [
        (vec![consumed()], Some("42")),
        (vec![consumed(), updated(key, 3)], Some("42")),
        (vec![migrated(key, 43), consumed()], Some("43")),
        (
            vec![migrated(key, 43), consumed(), migrated(key, 44)],
            Some("43"),
        ),
        (vec![consumed(), migrated(key, 43)], None),
    ] {
        for accept_loss in [false, true] {
            let context = format!("{tail:?}, accept_loss {accept_loss}");
            let (mut rig, parent, _) = below_the_floor(accept_loss, tail.clone());
            let before = answers_to_send(&rig);
            assert_eq!(before.len(), 1, "{context}");
            rig.lose_hot();
            match (rig.open_with_engine(), want) {
                (Ok(()), Some(d)) => {
                    let answer = (message, Some(d.to_string()), vec![parent]);
                    assert_eq!(answers_to_send(&rig), [answer], "{context}");
                    assert_eq!(answers_to_send(&rig), before, "{context}");
                }
                (Ok(()), None) if accept_loss => {
                    assert!(answers_to_send(&rig).is_empty(), "{context}");
                }
                (Err(e), None) if !accept_loss => {
                    assert!(e.to_string().contains("consumed"), "{context}: {e}");
                    // It stays closed, also after another start.
                    assert!(rig.open_with_engine().is_err(), "{context}");
                }
                (got, _) => panic!("{context}: {got:?}"),
            }
        }
    }
}

/// What the lost store had answered needs no second answer, so that a later
/// migration does not stop the recovery.
#[test]
fn an_answer_the_mirror_accounts_for_is_not_asked_for_again() {
    let key = compose_key(1, 10);
    let consumed = remote(key, compose_key(0, 500)).1;
    for sent in [false, true] {
        let (mut rig, ..) = below_the_floor(false, [consumed.clone()]);
        let before = answers_to_send(&rig);
        if sent {
            let update = rig.store().split_update_for(0, 10, 1 << 20).unwrap();
            rig.store().split_acknowledged(0, &update.unwrap()).unwrap();
        }
        rig.store().refresh_split_log_bound().unwrap();
        rig.push([migrated(key, 43)]);
        rig.lose_hot();
        rig.open_with_engine().unwrap();
        let want = if sent { Vec::new() } else { before };
        assert_eq!(answers_to_send(&rig), want, "sent {sent}");
    }
}

/// A rebuild that stopped before its end still finds the consumption, although
/// the mirror was written while the rebuild was under way. If the hot store is
/// lost again meanwhile, what it had is unknown: that needs the loss accepted,
/// and then finds the consumption as well.
#[test]
fn an_interrupted_rebuild_does_not_forget_a_consumption() {
    let key = compose_key(1, 10);
    let consumed = remote(key, compose_key(0, 500)).1;
    for (lose_again, accept_loss) in [(false, false), (true, false), (true, true)] {
        let context = format!("lost again {lose_again}, accept_loss {accept_loss}");
        let (mut rig, ..) = below_the_floor(accept_loss, [consumed.clone(), updated(key, 3)]);
        let before = answers_to_send(&rig);
        rig.lose_hot();
        drop(rig.begin_with_engine().unwrap());
        assert!(answers_to_send(&rig).is_empty(), "{context}");
        rig.store().refresh_split_log_bound().unwrap();
        if lose_again {
            rig.lose_hot();
        }
        if lose_again && !accept_loss {
            let refused = ReadStore::open_split(
                &rig.path(),
                rig.config.clone(),
                rig.range(),
                0,
                Box::new(|| None),
            );
            assert!(refused.is_err(), "{context}");
            continue;
        }
        rig.open_with_engine().unwrap();
        assert_eq!(answers_to_send(&rig), before, "{context}");
    }
}

/// The replay has the instance and queues the answer, but knows only the parent:
/// the ancestors above that started below the floor.
#[test]
fn an_answer_queued_by_the_replay_gets_the_ancestors_from_below_the_floor() {
    let (parent, key, child) = (compose_key(1, 9), compose_key(1, 10), compose_key(1, 11));
    let message = compose_key(0, 500);
    let (mut rig, ..) =
        below_the_floor(false, [created(child, Some(key)), remote(child, message).1]);
    let before = answers_to_send(&rig);
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].2, [parent, key]);
    rig.lose_hot();
    rig.open_with_engine().unwrap();
    assert_eq!(answers_to_send(&rig), before);
}

/// A deleted instance needs no answer, and its deletion is no loss.
#[test]
fn a_consumption_of_a_deleted_instance_does_not_stop_the_recovery() {
    let (parent, key) = (compose_key(1, 9), compose_key(1, 10));
    let consumed = remote(key, compose_key(0, 500)).1;
    let (mut rig, ..) = below_the_floor(
        false,
        [
            consumed,
            completed(key),
            completed(parent),
            deleted(key),
            deleted(parent),
        ],
    );
    rig.lose_hot();
    rig.open_with_engine().unwrap();
    assert!(answers_to_send(&rig).is_empty());
}
