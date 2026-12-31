//! Power loss in the history split (#4847, #4899; ADR 0075).
//!
//! The unit tests of the read model stop the hand-off at each step, but without
//! disk syncs. These tests run it with the production `synchronous=FULL` on the
//! model disk of [`crate::powerloss`], start a node on every disk a power loss
//! could leave, and look for every instance. The journal is synced before an
//! instance is acknowledged, so every start has the whole log.
//!
//! The tests named `the_sync_of_…_is_needed` prove that these see the syncs: each
//! leaves out one and expects a failure.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use nanobpmn_engine_core::{Event, Key, State, Value};
use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::history::split::{LogRange, Place, RetentionMode, SplitConfig};
use nanobpmn_read_model::history::{Scope, TableRows, UnitId};

use crate::powerloss::{Image, Loss, Recorder};
use crate::seglog::{TailRoute, catch_up_shard};

type Rows = BTreeMap<Key, Vec<TableRows>>;

fn temp_dir(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-history-loss-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn created(key: Key) -> Event {
    Event::ProcessInstanceCreated {
        instance_key: key,
        process_id: "p".to_string(),
        variables: BTreeMap::from([("a".to_string(), Value::Int(1))]),
        created_at: 5,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 42,
        version: 1,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }
}

fn completed(key: Key) -> Event {
    Event::ProcessInstanceCompleted { instance_key: key }
}

fn updated(key: Key, to: i64) -> Event {
    Event::VariablesUpdated {
        instance_key: key,
        variables: BTreeMap::from([("a".to_string(), Value::Int(to))]),
    }
}

fn deleted(key: Key) -> Event {
    Event::ProcessInstanceHistoryDeleted { instance_key: key }
}

fn run_of(keys: std::ops::RangeInclusive<Key>) -> Vec<Event> {
    keys.flat_map(|k| [created(k), completed(k)]).collect()
}

fn hot(dir: &Path) -> PathBuf {
    dir.join("shard.sqlite")
}

/// The journal a node starts with, and its settings.
#[derive(Clone)]
struct Node {
    log: Vec<Event>,
    /// Events below it are compacted away.
    floor: usize,
    config: SplitConfig,
}

impl Node {
    fn new(log: Vec<Event>) -> Self {
        Self {
            log,
            floor: 0,
            config: SplitConfig {
                batch_units: 2,
                segment_instances: 2,
                ..SplitConfig::default()
            },
        }
    }

    /// Opens and catches up the read model in `dir` as the server does.
    fn start(&self, dir: &Path) -> Result<ReadStore, String> {
        nanobpmn_read_model::set_test_projection_clock(Some(1_000));
        let log = LogRange {
            floor: self.floor as u64,
            end: self.log.len() as u64,
        };
        let store =
            ReadStore::open_split(&hot(dir), self.config.clone(), log, 0, Box::new(|| None))
                .map_err(|e| format!("refused to open: {e}"))?;
        self.catch_up(&store)?;
        Ok(store)
    }

    fn catch_up(&self, store: &ReadStore) -> Result<(), String> {
        let tail: Vec<&Event> = self.log[self.floor..].iter().collect();
        // No instance is running below a floor in these logs.
        let state = State::default();
        let state = (self.floor > 0).then_some(&state);
        catch_up_shard(store, self.floor as u64, &tail, state, TailRoute::Local)
            .map(drop)
            .map_err(|e| format!("refused to catch up: {e}"))
    }

    /// What a node that never lost power and never moved anything shows.
    fn expected(&self) -> Rows {
        let dir = temp_dir("expected");
        let whole = Self {
            floor: 0,
            ..self.clone()
        };
        let store = whole.start(&dir).unwrap();
        let (rows, places) = seen(&store).unwrap();
        assert!(places.values().all(|p| *p == Place::Hot));
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
        rows
    }
}

/// Every instance with all its rows, and where it is. Fails if one is there
/// twice.
fn seen(store: &ReadStore) -> Result<(Rows, BTreeMap<Key, Place>), String> {
    let view = store.split_view(Scope::All).map_err(|e| e.to_string())?;
    let list = view.instances().map_err(|e| e.to_string())?;
    let places: BTreeMap<Key, Place> = list.iter().copied().collect();
    if places.len() != list.len() {
        return Err(format!("an instance is there twice: {list:?}"));
    }
    let mut rows = Rows::new();
    for key in places.keys() {
        let unit = view
            .read(UnitId::Instance(*key))
            .map_err(|e| e.to_string())?;
        let (_, unit) = unit.ok_or_else(|| format!("instance {key} has no rows"))?;
        rows.insert(*key, unit.rows);
    }
    Ok((rows, places))
}

fn drain(store: &ReadStore) -> Result<(), String> {
    while store.move_completed().map_err(|e| e.to_string())?.moved > 0 {}
    Ok(())
}

fn lose_hot(dir: &Path) {
    for end in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(dir.join(format!("shard.sqlite{end}")));
    }
}

/// What a start must show.
struct Want {
    rows: Rows,
    /// Those retention may have dropped.
    may_miss: BTreeSet<Key>,
}

impl Want {
    fn check(&self, store: &ReadStore, when: &str) -> Result<(), String> {
        let (rows, _) = seen(store).map_err(|e| format!("{when}: {e}"))?;
        for (key, want) in &self.rows {
            match rows.get(key) {
                Some(got) if got == want => {}
                None if self.may_miss.contains(key) => {}
                Some(_) => return Err(format!("{when}: instance {key} has other rows")),
                None => return Err(format!("{when}: instance {key} is gone")),
            }
        }
        match rows.keys().find(|k| !self.rows.contains_key(k)) {
            Some(key) => Err(format!("{when}: instance {key} is back")),
            None => Ok(()),
        }
    }
}

/// A piece of work a power loss interrupts.
struct Case {
    /// The node that starts after the loss, and does the work.
    node: Node,
    /// What was on the disk before.
    before: fn(&Path, &Node),
    work: fn(&Path, &Node),
    may_miss: &'static [Key],
    /// What the log holds after that start; a second one then sees it.
    later: Vec<Event>,
    /// The steps of the work a disk must be captured at.
    steps: &'static [&'static str],
}

/// Records every step the store reaches.
fn record_steps(dir: &Path, store: &ReadStore) {
    let dir = dir.to_path_buf();
    store.on_split_step(Box::new(move |name| {
        crate::powerloss::step(&dir, name);
        Ok(())
    }));
}

impl Case {
    /// Does the work and returns every disk a power loss could have left.
    fn images(&self, ignored: Option<fn(&str) -> bool>) -> Vec<Image> {
        nanobpmn_read_model::set_test_projection_clock(Some(1_000));
        let dir = temp_dir("work");
        (self.before)(&dir, &self.node);
        let recorder = Recorder::start_with_stores(&dir);
        if let Some(ignored) = ignored {
            recorder.ignore_syncs(ignored);
        }
        (self.work)(&dir, &self.node);
        let images = recorder.take_images();
        drop(recorder);
        std::fs::remove_dir_all(&dir).unwrap();
        images
    }

    /// Starts a node on every image, moves on, and mostly starts it again; the
    /// first failure.
    fn check(&self, images: &[Image], hot_lost: &[bool]) -> Result<(), String> {
        let want = |node: &Node| Want {
            rows: node.expected(),
            may_miss: self.may_miss.iter().copied().collect(),
        };
        let mut next = self.node.clone();
        next.log.extend(self.later.iter().cloned());
        let (first, second) = (want(&self.node), want(&next));
        let dir = temp_dir("boot");
        let mut booted = Vec::new();
        for image in images {
            for &hot_too in hot_lost {
                let mut files = image.files.clone();
                files.retain(|name, _| !(hot_too && name.starts_with("shard.sqlite")));
                if booted.contains(&files) {
                    continue;
                }
                image.restore(&dir);
                if hot_too {
                    lose_hot(&dir);
                }
                booted.push(files);
                // The second start shows what the first one left. It costs as
                // much, so only the plain losses get it.
                let again = image.loss == Loss::Everything;
                let boot = || {
                    let store = self.node.start(&dir)?;
                    first.check(&store, "after the start")?;
                    drain(&store)?;
                    if !again {
                        return first.check(&store, "after the next moves");
                    }
                    drop(store);
                    second.check(&next.start(&dir)?, "after a second start")
                };
                boot().map_err(|e| {
                    format!(
                        "{e} ({:?} lost after {:?}, hot store lost: {hot_too}, left: {:?})",
                        image.loss,
                        image.after,
                        image.files.keys()
                    )
                })?;
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
        println!("{} disks of {} images", booted.len(), images.len());
        Ok(())
    }

    /// `hot_lost`: the hot store does not come back at all, and the second
    /// ownership record (H5) must do.
    fn survives(&self, hot_lost: bool) {
        let images = self.images(None);
        for step in self.steps {
            let at = |i: &Image| i.after.as_deref() == Some(step);
            assert!(images.iter().any(at), "the work never reached {step:?}");
        }
        for loss in [Loss::Everything, Loss::Contents, Loss::AllButOneName] {
            assert!(images.iter().any(|i| i.loss == loss), "{loss:?}");
        }
        if let Err(e) = self.check(&images, &[hot_lost]) {
            panic!("{e}");
        }
    }
}

/// Instances 1 and 2 have moved, and their part of the log is compacted away.
/// Then 1 changed, 2 was deleted, and 3 completed.
fn moves() -> Case {
    let mut log = run_of(1..=2);
    let floor = log.len();
    log.extend([updated(1, 7), deleted(2)]);
    log.extend(run_of(3..=3));
    let mut node = Node::new(log);
    node.floor = floor;
    Case {
        node,
        before: |dir, node| {
            let earlier = Node {
                log: node.log[..node.floor].to_vec(),
                floor: 0,
                config: node.config.clone(),
            };
            let store = earlier.start(dir).unwrap();
            drain(&store).unwrap();
            let releasable = store.sync_compaction_watermark().unwrap();
            assert_eq!(releasable, node.floor as u64, "the log can be compacted");
        },
        work: |dir, node| {
            let store = node.start(dir).unwrap();
            record_steps(dir, &store);
            drain(&store).unwrap();
        },
        may_miss: &[],
        later: Vec::new(),
        steps: &[
            "leftovers discarded",
            "sequence number taken",
            "copy synced, hot still owns",
            "hot released, ledger behind",
            "ledger confirmed",
            "segment created, not listed",
            "segment listed, ledger behind",
            "removals mirrored, not applied",
            "removals applied to a segment",
        ],
    }
}

/// Retention drops the two oldest of three history files.
fn removal() -> Case {
    let mut node = Node::new(run_of(1..=3));
    node.config.segment_instances = 1;
    node.config.batch_units = 1;
    node.config.max_instances = 1;
    Case {
        node,
        before: |dir, node| drain(&node.start(dir).unwrap()).unwrap(),
        work: |dir, node| {
            let store = node.start(dir).unwrap();
            record_steps(dir, &store);
            assert_eq!(store.enforce_retention(None).unwrap().segments, 2);
        },
        may_miss: &[1, 2],
        later: Vec::new(),
        steps: &[
            "drop announced",
            "segment unlisted, file left",
            "segment file deleted",
        ],
    }
}

/// Retention drops the only history file, which still took instances.
fn removal_of_the_open_file() -> Case {
    let mut node = Node::new(run_of(1..=2));
    node.config.segment_instances = 3;
    node.config.retention = RetentionMode::Drop;
    node.config.max_bytes = 0;
    Case {
        node,
        work: |dir, node| {
            let store = node.start(dir).unwrap();
            record_steps(dir, &store);
            assert_eq!(store.enforce_retention(None).unwrap().segments, 1);
        },
        steps: &["segment sealed, ledger behind", "segment file deleted"],
        ..removal()
    }
}

/// Everything moved, then the log lost the change of 1 and all of 3.
fn before_the_loss(dir: &Path, node: &Node) {
    let mut log = run_of(1..=2);
    log.extend([updated(1, 7), created(3), completed(3)]);
    let earlier = Node {
        log,
        ..node.clone()
    };
    drain(&earlier.start(dir).unwrap()).unwrap();
}

/// What the log holds after the loss: another change of 1, another 3.
fn since_the_loss() -> Vec<Event> {
    vec![updated(1, 8), created(3), updated(3, 9), completed(3)]
}

/// The rebuild from what the log kept. The new events come after it.
fn lost_events() -> Case {
    Case {
        node: Node::new(run_of(1..=2)),
        before: before_the_loss,
        work: |dir, node| {
            let store = node.start(dir).unwrap();
            record_steps(dir, &store);
            drain(&store).unwrap();
        },
        may_miss: &[],
        later: since_the_loss(),
        steps: &["ledger confirmed"],
    }
}

/// The new events after that rebuild, which use the key 3 again.
fn events_since_the_loss() -> Case {
    let mut log = run_of(1..=2);
    log.extend(since_the_loss());
    Case {
        node: Node::new(log),
        before: |dir, node| {
            before_the_loss(dir, node);
            let kept = Node::new(node.log[..4].to_vec());
            drop(kept.start(dir).unwrap());
        },
        later: Vec::new(),
        steps: &["ledger confirmed", "removals applied to a segment"],
        ..lost_events()
    }
}

/// The split is turned on for a store that ran without it.
fn takeover() -> Case {
    Case {
        node: Node::new(run_of(1..=2)),
        before: |dir, node| {
            let store = ReadStore::open(Some(&hot(dir))).unwrap();
            node.catch_up(&store).unwrap();
        },
        work: |dir, node| {
            let store = node.start(dir).unwrap();
            record_steps(dir, &store);
            drain(&store).unwrap();
        },
        may_miss: &[],
        later: Vec::new(),
        steps: &["segment created, not listed", "ledger confirmed"],
    }
}

#[test]
fn a_power_loss_during_a_move_a_recall_or_a_deletion() {
    moves().survives(false);
}

#[test]
fn a_power_loss_during_a_move_a_recall_or_a_deletion_and_no_hot_store() {
    moves().survives(true);
}

#[test]
fn a_power_loss_during_the_removal_of_history_files() {
    removal().survives(false);
}

#[test]
fn a_power_loss_during_the_removal_of_history_files_and_no_hot_store() {
    removal().survives(true);
}

#[test]
fn a_power_loss_during_the_removal_of_the_open_history_file() {
    removal_of_the_open_file().survives(false);
}

#[test]
fn a_power_loss_during_the_removal_of_the_open_history_file_and_no_hot_store() {
    removal_of_the_open_file().survives(true);
}

#[test]
fn a_power_loss_during_the_rebuild_after_lost_events() {
    lost_events().survives(false);
}

#[test]
fn a_power_loss_during_the_rebuild_after_lost_events_and_no_hot_store() {
    lost_events().survives(true);
}

#[test]
fn a_power_loss_after_that_rebuild() {
    events_since_the_loss().survives(false);
}

#[test]
fn a_power_loss_after_that_rebuild_and_no_hot_store() {
    events_since_the_loss().survives(true);
}

#[test]
fn a_power_loss_during_the_takeover() {
    takeover().survives(false);
}

#[test]
fn a_power_loss_during_the_takeover_and_no_hot_store() {
    takeover().survives(true);
}

/// Does the work without the syncs `ignored` names: the check must then fail.
fn needs(case: &Case, ignored: fn(&str) -> bool) {
    let found = case.check(&case.images(Some(ignored)), &[false, true]);
    println!("{}", found.expect_err("no disk shows the missing sync"));
}

#[test]
fn the_sync_of_a_copied_batch_is_needed() {
    needs(&moves(), |p| {
        p.contains(".history.") && p.ends_with(".sqlite-wal") && !p.contains(".ledger.")
    });
}

#[test]
fn the_sync_of_the_hot_release_is_needed() {
    needs(&moves(), |p| p == "shard.sqlite-wal");
}

#[test]
fn the_sync_of_the_ledger_is_needed() {
    needs(&moves(), |p| p.contains(".ledger."));
}

#[test]
fn the_sync_of_a_new_history_file_is_needed() {
    needs(&moves(), |p| p.ends_with(".new"));
}

#[test]
fn the_sync_of_the_name_of_a_new_history_file_is_needed() {
    needs(&moves(), str::is_empty);
}

#[test]
fn the_sync_of_the_hot_store_before_a_file_goes_is_needed() {
    needs(&removal(), |p| p == "shard.sqlite-wal");
}

#[test]
fn the_sync_of_the_ledger_before_a_file_goes_is_needed() {
    needs(&removal(), |p| p.contains(".ledger."));
}
