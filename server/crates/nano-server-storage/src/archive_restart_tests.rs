//! Process kills in a rebuild of the live store and the terminal archive
//! (#4554).
//!
//! The two are separate files, so no transaction over both is atomic, and a
//! rebuild makes many commits. These tests do one, take the files as they are
//! after each commit of either ([`Recorder::record_kills`]), start a node on
//! every such copy and let it finish. Each also checks that the copies include
//! the boundaries it is about, in order, so it cannot pass without them.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use nanobpmn_engine_core::dmn::{DecisionType, EvaluatedDecision};
use nanobpmn_engine_core::{Engine, Event, Key, ProcessInstanceState, State, Value};
use rusqlite::{Connection, OptionalExtension};

use crate::powerloss::{Image, Recorder};
use crate::readstore::ReadStore;
use crate::seglog::{
    TailRoute, adopt_legacy_exporting_revision, catch_up_shard, catch_up_shard_legacy,
    confirm_reseed_based, finish_pending_reseeds, mark_reseed_pending,
    restore_pending_reseeds_before_tail, tests::LOSSY_REBUILD_ENV,
};

const LIVE: &str = "read-model.sqlite";
const ARCHIVE: &str = "read-model.terminal-archive.sqlite";

fn temp_dir(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "nanobpmn-archive-restart-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn variable(name: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([(name.to_string(), Value::Int(1))])
}

fn created(key: Key) -> Event {
    Event::ProcessInstanceCreated {
        instance_key: key,
        process_id: "p".to_string(),
        variables: variable("x"),
        created_at: 5,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }
}

fn completed(key: Key) -> Event {
    Event::ProcessInstanceCompleted { instance_key: key }
}

/// An event only the truncated part of a journal holds.
fn late(key: Key) -> Event {
    Event::VariablesUpdated {
        instance_key: key,
        variables: variable("late"),
    }
}

/// The evaluation key of `decided(key)`, which no other instance shares.
fn evaluation(key: Key) -> Key {
    1000 + key
}

fn decided_as(key: Key, evaluation: Key) -> Event {
    Event::DecisionEvaluated {
        instance_key: key,
        element_instance_key: 500 + key,
        element_id: "rule".to_string(),
        decision_key: 70,
        decision_id: "d".to_string(),
        decision_output: Value::Int(1),
        evaluated_decisions: vec![EvaluatedDecision {
            decision_id: "d".to_string(),
            decision_name: "D".to_string(),
            decision_type: DecisionType::DecisionTable,
            decision_output: Value::Int(1),
            evaluated_inputs: Vec::new(),
            matched_rules: Vec::new(),
            decision_key: 70,
            decision_version: 1,
        }],
        evaluated_at: 6,
        decision_evaluation_key: evaluation,
        failure: None,
        decision_requirements_key: 77,
        decision_requirements_id: "drg".to_string(),
    }
}

/// An evaluation the journal kept. No engine snapshot has it.
fn decided(key: Key) -> Event {
    decided_as(key, evaluation(key))
}

/// Instance `key` takes the sequence flow `id`. No engine snapshot has it.
fn took(key: Key, id: &str) -> Event {
    Event::SequenceFlowTaken {
        flow_id: Some(id.to_string()),
        instance_key: key,
        from: "a".to_string(),
        to: "b".to_string(),
    }
}

/// What only the truncated part of a journal holds of an instance.
fn lost_end(key: Key) -> [Event; 4] {
    [
        late(key),
        decided_as(key, 2000 + key),
        took(key, "lost"),
        completed(key),
    ]
}

fn state_after(events: &[Event]) -> State {
    Engine::replay_partition(0, events.iter().cloned())
        .state()
        .clone()
}

fn drain(store: &ReadStore) {
    while store.drain_terminal_captures(16).unwrap() {}
}

/// What the files of a stopped node hold.
#[derive(Debug, Default)]
struct Files {
    cursor: u64,
    live: BTreeSet<Key>,
    archived: BTreeSet<Key>,
    /// The retraction queue.
    queued: BTreeSet<Key>,
    /// The capture stage of each instance.
    stages: BTreeMap<Key, i64>,
}

fn keys(db: &Connection, sql: &str) -> BTreeSet<Key> {
    let mut stmt = db.prepare(sql).unwrap();
    let rows = stmt.query_map([], |r| r.get::<_, i64>(0)).unwrap();
    rows.map(|k| k.unwrap() as Key).collect()
}

impl Files {
    fn read(dir: &Path) -> Self {
        let live = Connection::open(dir.join(LIVE)).unwrap();
        let archive = Connection::open(dir.join(ARCHIVE)).unwrap();
        let cursor: Option<i64> = live
            .query_row(
                "SELECT v FROM meta WHERE k = 'exported_position'",
                [],
                |r| r.get(0),
            )
            .optional()
            .unwrap();
        // A wipe drops the table; the next write creates it again.
        let captures = "SELECT 1 FROM sqlite_master WHERE name = 'terminal_capture'";
        let stages = if live.prepare(captures).unwrap().exists([]).unwrap() {
            let mut stmt = live
                .prepare("SELECT key, stage FROM terminal_capture")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get::<_, i64>(0)? as Key, r.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        } else {
            BTreeMap::new()
        };
        Self {
            cursor: cursor.unwrap_or(0) as u64,
            live: keys(&live, "SELECT key FROM process_instances"),
            archived: keys(&archive, "SELECT key FROM process_instances"),
            queued: keys(
                &live,
                "SELECT v FROM meta WHERE k LIKE 'pending_archive_retraction:%'",
            ),
            stages,
        }
    }

    /// `key` is in the archive, and the live store does not know yet.
    fn copied_not_marked(&self, key: Key, done: i64) -> bool {
        self.live.contains(&key)
            && self.archived.contains(&key)
            && self.stages.get(&key).is_some_and(|s| *s < done)
    }
}

/// A commit boundary: its name, and whether some files, with the given stage of
/// a finished capture, were left there.
type Boundary = (&'static str, fn(&Files, i64) -> bool);

/// Fails unless the kills `images` hold every one of `boundaries`, in order.
fn assert_reached(images: &[Image], boundaries: &[Boundary]) {
    let dir = temp_dir("files");
    let files: Vec<Files> = images
        .iter()
        .map(|image| {
            image.restore(&dir);
            Files::read(&dir)
        })
        .collect();
    std::fs::remove_dir_all(&dir).unwrap();
    // The work ends with every capture finished.
    let done = files.iter().flat_map(|f| f.stages.values()).max();
    let done = *done.expect("no capture ran");
    let mut rest = files.iter();
    for (name, at) in boundaries {
        assert!(
            rest.any(|f| at(f, done)),
            "no kill {name}, in order: {files:#?}"
        );
    }
}

/// A node whose read model must be rebuilt from what is left of its journal.
struct Node {
    /// The surviving journal, its compacted prefix included.
    log: Vec<Event>,
    floor: usize,
    /// Whether it boots from an unsegmented journal.
    legacy: bool,
    /// Whether it has an engine snapshot.
    snapshot: bool,
}

impl Node {
    /// Opens and catches up the read model in `dir`, in the server's order.
    fn start(&self, dir: &Path) -> ReadStore {
        let store = ReadStore::open(Some(&dir.join(LIVE))).unwrap();
        let state = state_after(&self.log);
        if self.legacy {
            catch_up_shard_legacy(&store, &self.log, &state, TailRoute::Local).unwrap();
            return store;
        }
        let state = self.snapshot.then_some(&state);
        let (floor, route) = (self.floor as u64, TailRoute::Local);
        let tail: Vec<&Event> = self.log[self.floor..].iter().collect();
        adopt_legacy_exporting_revision(&store, state, Some((dir, 0))).unwrap();
        restore_pending_reseeds_before_tail(&store, dir, 0, floor, &tail, route, state).unwrap();
        let held = catch_up_shard(&store, floor, &tail, state, route).unwrap();
        assert!(held.is_empty());
        finish_pending_reseeds(&store, dir, 0, state, route, false).unwrap();
        store
    }

    /// The files after every commit of a start on those `before` leaves, up to
    /// the last capture.
    fn kills(&self, before: impl Fn(&Path)) -> Vec<Image> {
        let dir = temp_dir("work");
        before(&dir);
        let recorder = Recorder::start_with_stores(&dir);
        recorder.record_kills();
        let store = self.start(&dir);
        drain(&store);
        drop(store);
        let images = recorder.take_images();
        drop(recorder);
        std::fs::remove_dir_all(&dir).unwrap();
        images
    }

    /// Starts on `dir` and checks every instance. Then `truncated`, whose
    /// completion the journal lost, completes again, and a rebuild that has to
    /// take it from the archive shows that nothing of its first run is there.
    fn recovers(&self, dir: &Path, truncated: Key, when: &str) {
        let store = self.start(dir);
        assert_eq!(store.exported_position(), self.log.len(), "{when}");
        self.check(&store, &self.log, when);
        store.export(&[&completed(truncated)]).unwrap();
        drain(&store);
        drop(store);
        assert_eq!(Files::read(dir).queued, BTreeSet::new(), "{when}");

        let mut log = self.log.clone();
        log.push(completed(truncated));
        let store = ReadStore::open(Some(&dir.join(LIVE))).unwrap();
        // Ahead of the journal, all of which is compacted.
        store.advance_exported(100).unwrap();
        let (floor, state) = (log.len() as u64, state_after(&log));
        catch_up_shard(&store, floor, &[], Some(&state), TailRoute::Local).unwrap();
        self.check(&store, &log, &format!("{when}, then rebuilt"));
        drop(store);
        assert_eq!(Files::read(dir).queued, BTreeSet::new(), "{when}");
    }

    /// `store` shows exactly the instances of `log`, in their state and with
    /// no row of a lost event.
    fn check(&self, store: &ReadStore, log: &[Event], when: &str) {
        let mut want = BTreeMap::new();
        let mut decisions = BTreeSet::new();
        let mut flows = BTreeSet::new();
        for event in log {
            match event {
                Event::ProcessInstanceCreated { instance_key, .. } => {
                    want.insert(*instance_key, ProcessInstanceState::Active);
                }
                Event::ProcessInstanceCompleted { instance_key } => {
                    want.insert(*instance_key, ProcessInstanceState::Completed);
                }
                Event::DecisionEvaluated { instance_key, .. } => {
                    decisions.insert((*instance_key, evaluation(*instance_key)));
                }
                Event::SequenceFlowTaken {
                    instance_key,
                    flow_id,
                    ..
                } => {
                    flows.insert((*instance_key, flow_id.clone().unwrap()));
                }
                _ => unreachable!("not in these journals"),
            }
        }
        let rows = store.process_instances();
        let got: BTreeMap<Key, _> = rows.iter().map(|r| (r.key, r.state)).collect();
        assert_eq!(got, want, "{when}");
        let rows = store.decision_instances();
        let got: BTreeSet<(Key, Key)> = rows
            .iter()
            .map(|r| (r.instance_key, r.decision_evaluation_key))
            .collect();
        assert_eq!(got, decisions, "decisions, {when}");
        let got: BTreeSet<(Key, String)> = want
            .keys()
            .flat_map(|key| {
                let taken = store.sequence_flow_ids_taken(*key);
                taken.into_iter().map(|t| (*key, t.flow))
            })
            .collect();
        assert_eq!(got, flows, "flows, {when}");
        for key in want.keys() {
            let names: Vec<String> = store
                .instance_variables(*key)
                .into_iter()
                .map(|v| v.name)
                .collect();
            assert_eq!(names, ["x"], "instance {key}, {when}");
        }
    }

    fn recovers_from_all(&self, images: &[Image], truncated: Key) {
        println!("{} kills", images.len());
        // Each start is on its own copy, so they can run side by side.
        const WORKERS: usize = 4;
        std::thread::scope(|scope| {
            for worker in 0..WORKERS {
                scope.spawn(move || {
                    let dir = temp_dir("restart");
                    for (n, image) in images.iter().enumerate().skip(worker).step_by(WORKERS) {
                        image.restore(&dir);
                        let when = format!("killed after commit {n} of {}", images.len());
                        self.recovers(&dir, truncated, &when);
                    }
                    std::fs::remove_dir_all(&dir).unwrap();
                });
            }
        });
    }
}

/// Instance 1 completed first. The journal then lost all that followed the
/// flow taken in 2 and the end of 3.
fn truncated_journal() -> (Vec<Event>, Vec<Event>) {
    let kept = vec![
        created(1),
        completed(1),
        created(2),
        decided(2),
        took(2, "kept"),
        created(3),
        completed(3),
    ];
    let mut whole = kept.clone();
    whole.extend(lost_end(2));
    (kept, whole)
}

/// A read model that projected `log`, with its captures finished or queued.
fn projected(dir: &Path, log: &[Event], captured: bool) {
    let store = ReadStore::open(Some(&dir.join(LIVE))).unwrap();
    let events: Vec<&Event> = log.iter().collect();
    store.export_at_deferring_capture(None, &events).unwrap();
    if captured {
        drain(&store);
    }
}

const WIPED: Boundary = ("after the wipe", |f, _| {
    f.cursor == 0 && f.live.is_empty() && f.queued.contains(&3) && f.archived.contains(&3)
});
const RETRACTED: Boundary = (
    "between a retraction and the removal of its queue entry",
    |f, _| f.queued.contains(&3) && !f.archived.contains(&3),
);
const UNQUEUED: Boundary = ("between that removal and the next capture", |f, _| {
    f.queued.is_empty() && !f.archived.contains(&3)
});
const RESTORED: Boundary = (
    "between the archive restore and the cursor's advance",
    |f, _| f.cursor == 0 && f.live.contains(&1) && !f.live.contains(&3),
);
const COPIED: Boundary = (
    "between the archive copy and the end of the capture",
    |f, done| f.copied_not_marked(3, done),
);
const CAPTURED: Boundary = ("after the capture", |f, done| {
    f.archived.contains(&3) && f.stages.get(&3) == Some(&done)
});

/// The rebuild from a compacted journal's tail, which restores the archive.
/// While its cursor is below the floor, only an engine snapshot can tell what
/// ran there: without one a start must stop, and keep the archived history from
/// below the floor.
fn tail_rebuild_survives_kills(captured: bool) {
    let _env = LOSSY_REBUILD_ENV.lock().unwrap_or_else(|e| e.into_inner());
    let (kept, whole) = truncated_journal();
    let node = Node {
        log: kept,
        floor: 2,
        legacy: false,
        snapshot: false,
    };
    let images = node.kills(|dir| projected(dir, &whole, captured));
    assert_reached(
        &images,
        &[WIPED, RETRACTED, UNQUEUED, RESTORED, COPIED, CAPTURED],
    );
    let dir = temp_dir("no-snapshot");
    let mut stopped = 0;
    for (n, image) in images.iter().enumerate() {
        let when = format!("killed after commit {n} of {}", images.len());
        image.restore(&dir);
        if Files::read(&dir).cursor >= node.floor as u64 {
            node.recovers(&dir, 2, &when);
            continue;
        }
        stopped += 1;
        let refusal = catch_unwind(AssertUnwindSafe(|| node.start(&dir)))
            .err()
            .unwrap_or_else(|| panic!("started below the floor, {when}"));
        let refusal = refusal.downcast_ref::<String>().unwrap();
        assert!(
            refusal.contains("below the journal compaction floor"),
            "{refusal}"
        );
        let files = Files::read(&dir);
        assert_eq!(files.cursor, 0, "{when}");
        assert!(files.archived.contains(&1), "{when}");
        // All of it: the documented way on, a rebuild from the tail and
        // the archive, finds everything.
        // SAFETY: `LOSSY_REBUILD_ENV` is held.
        unsafe { std::env::set_var("NANOBPMN_READ_MODEL_LOSSY_REBUILD", "1") };
        node.recovers(&dir, 2, &format!("{when}, stopped once"));
        unsafe { std::env::remove_var("NANOBPMN_READ_MODEL_LOSSY_REBUILD") };
    }
    assert!(stopped > 0);
    std::fs::remove_dir_all(&dir).unwrap();
}

// One test per case: together they come too close to nextest's time limit.
#[test]
fn a_tail_rebuild_survives_a_kill_after_every_commit() {
    tail_rebuild_survives_kills(true);
}

#[test]
fn a_tail_rebuild_with_queued_captures_survives_a_kill_after_every_commit() {
    tail_rebuild_survives_kills(false);
}

/// The rebuild from an engine snapshot, which segmented boots normally do.
#[test]
fn a_snapshot_rebuild_survives_a_kill_after_every_commit() {
    let (kept, whole) = truncated_journal();
    let node = Node {
        log: kept,
        floor: 2,
        legacy: false,
        snapshot: true,
    };
    for captured in [true, false] {
        let images = node.kills(|dir| projected(dir, &whole, captured));
        node.recovers_from_all(&images, 2);
    }
}

/// The rebuild from a whole journal, which replays every instance.
#[test]
fn a_full_replay_survives_a_kill_after_every_commit() {
    let (kept, whole) = truncated_journal();
    for (legacy, captured) in [(false, true), (true, false)] {
        let node = Node {
            log: kept.clone(),
            floor: 0,
            legacy,
            snapshot: true,
        };
        let images = node.kills(|dir| projected(dir, &whole, captured));
        assert_reached(&images, &[WIPED, RETRACTED, UNQUEUED, COPIED, CAPTURED]);
        node.recovers_from_all(&images, 2);
    }
}

/// Two pending adoptions, on either side of the floor of a journal that lost
/// its end, over a wiped read model. Instance 10 runs since before the first
/// fence and 11 since before the second, so each shows that its adoption is in
/// the live store while the cursor is still before the fence. The journal also
/// lost the end of 10, which no replay creates again.
///
/// Restarts from the first or the second half of the kills.
fn pending_adoptions_survive_kills(second_half: bool) {
    const FENCES: [usize; 2] = [6, 11];
    let kept = vec![
        created(10),
        decided(10),
        took(10, "kept"),
        created(1),
        completed(1),
        created(2),
        // The first fence.
        completed(2),
        // The floor.
        created(11),
        created(3),
        completed(3),
        created(4),
        // The second fence.
        completed(4),
        created(5),
        completed(5),
        created(6),
    ];
    let mut whole = kept.clone();
    whole.extend(lost_end(6));
    whole.extend(lost_end(10));
    let node = Node {
        log: kept,
        floor: 7,
        legacy: false,
        snapshot: true,
    };
    let images = node.kills(|dir| {
        projected(dir, &whole, true);
        ReadStore::open(Some(&dir.join(LIVE)))
            .unwrap()
            .reset_for_reseed()
            .unwrap();
        for fence in FENCES {
            let state = state_after(&whole[..fence]);
            let marker = mark_reseed_pending(dir, 0, fence as u64, &state, true).unwrap();
            confirm_reseed_based(&marker).unwrap();
        }
    });
    assert_reached(
        &images,
        &[
            (
                "between a retraction and the removal of its entry",
                |f, _| f.queued.contains(&5) && !f.archived.contains(&5),
            ),
            ("before the cursor passes the first fence", |f, _| {
                f.cursor == 0 && f.live.contains(&10)
            }),
            ("at the first fence", |f, _| {
                f.cursor == FENCES[0] as u64 && !f.live.contains(&11)
            }),
            ("before the cursor passes the second fence", |f, _| {
                f.cursor == FENCES[0] as u64 && f.live.contains(&11)
            }),
            ("at the second fence", |f, _| {
                f.cursor == FENCES[1] as u64 && !f.live.contains(&5)
            }),
            ("between the archive copy and its end", |f, done| {
                f.copied_not_marked(5, done)
            }),
        ],
    );
    let (first, second) = images.split_at(images.len() / 2);
    node.recovers_from_all(if second_half { second } else { first }, 6);
}

// One test per half: together they come too close to nextest's time limit.
#[test]
fn pending_adoptions_survive_a_kill_after_every_early_commit() {
    pending_adoptions_survive_kills(false);
}

#[test]
fn pending_adoptions_survive_a_kill_after_every_late_commit() {
    pending_adoptions_survive_kills(true);
}

/// A read model in `dir` that lost its live rows, not its archive, and must
/// adopt the snapshot `adopted` at `fence`. Returns the marker.
fn wiped_with_adoption(dir: &Path, whole: &[Event], fence: usize, adopted: &State) -> PathBuf {
    projected(dir, whole, true);
    let store = ReadStore::open(Some(&dir.join(LIVE))).unwrap();
    store.reset_for_reseed().unwrap();
    mark_reseed_pending(dir, 0, fence as u64, adopted, true).unwrap()
}

/// Loses the live store in `dir` whole, the taken flows a reset carries over
/// included: what is left of them is in the archive.
fn lose_live_store(dir: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(dir.join(format!("{LIVE}{suffix}")));
    }
}

/// If the archive cannot drop the rows of lost events, a start must fail with
/// its cursor below the floor, so that the next one tries again.
#[test]
fn a_failed_retraction_stops_the_start_before_the_cursor_moves() {
    let kept = vec![created(2), decided(2), took(2, "kept")];
    let mut whole = kept.clone();
    whole.extend(lost_end(2));
    let node = Node {
        floor: kept.len(),
        log: kept,
        legacy: false,
        snapshot: true,
    };
    for (adoption, lost) in [(false, false), (true, false), (false, true), (true, true)] {
        let when = format!("adoption: {adoption}, live store lost: {lost}");
        let dir = temp_dir("failed-retraction");
        if adoption {
            let marker = wiped_with_adoption(&dir, &whole, node.floor, &state_after(&node.log));
            confirm_reseed_based(&marker).unwrap();
        } else {
            projected(&dir, &whole, true);
            // As after a reset for an incompatible schema.
            let store = ReadStore::open(Some(&dir.join(LIVE))).unwrap();
            store.reset_for_reseed().unwrap();
        }
        if lost {
            lose_live_store(&dir);
        }
        let archive = Connection::open(dir.join(ARCHIVE)).unwrap();
        archive
            .execute_batch(
                "CREATE TRIGGER fail BEFORE DELETE ON variables \
                 BEGIN SELECT RAISE(ABORT, 'no retraction'); END",
            )
            .unwrap();
        let failed = catch_unwind(AssertUnwindSafe(|| node.start(&dir)));
        assert!(failed.is_err(), "{when}");
        assert_eq!(Files::read(&dir).cursor, 0, "{when}");
        archive.execute_batch("DROP TRIGGER fail").unwrap();
        drop(archive);
        node.recovers(&dir, 2, &when);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Until an adoption is the recovery base, the recovered engine is older than
/// it: an instance the engine still runs may have ended, and its archived copy
/// is then the only one.
#[test]
fn an_adoption_that_is_not_the_recovery_base_keeps_the_archive() {
    let log = vec![created(1), completed(1)];
    let dir = temp_dir("unbased");
    wiped_with_adoption(&dir, &log, log.len(), &State::default());
    let store = ReadStore::open(Some(&dir.join(LIVE))).unwrap();
    let (floor, stale) = (log.len() as u64, state_after(&log[..1]));
    let route = TailRoute::Local;
    restore_pending_reseeds_before_tail(&store, &dir, 0, floor, &[], route, Some(&stale)).unwrap();
    assert_eq!(
        store.process_instance(1).map(|r| r.state),
        Some(ProcessInstanceState::Completed)
    );
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}
