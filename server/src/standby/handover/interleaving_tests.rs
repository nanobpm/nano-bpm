//! #4783: who owns the retention hold and the history tracker's triggers, over
//! every interleaving of a go-live's steps up to a bound, and generated longer
//! ones.
//!
//! The steps go through the source's own routes, on a real node: a segmented
//! journal, its exporter and a read model on disk. Two things are the test's:
//! an ended comparison is dropped only when a step says so (in production a
//! thread does it, at any later time), and a fenced source is not replaced by a
//! new process but reset ([`Harness::restart`]).
//!
//! The source's state is per process, so each test runs in a child process.

use axum::body::Body;
use nanobpmn_engine_core::Command;
use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::digest::{SchemaInfo, digest_file, open_for_digest, schema_info};
use nanobpmn_read_model::history_tracker::{installed_triggers, live_plan, live_schema};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::super::history_check::{Schema, late_end};
use super::*;

const CHILD_DIR: &str = "NANO_4783_CHILD_DIR";
const SECRET: &str = "interleaving-secret";
const HISTORY: &str = "/standby/v1/handover/history";
/// Generated sequences, and the steps of each.
const WALKS: u64 = 15;
const WALK_STEPS: usize = 25;

/// Runs the test `name` of this module alone in a process with `env`.
fn in_child(name: &str, env: &[(&str, &str)]) {
    let dir = tempfile::tempdir().unwrap();
    let test = format!("standby::handover::interleaving_tests::{name}");
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([test.as_str(), "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_DIR, dir.path())
        .env(handover::DEBUG_ENV, "1")
        .env("NANOBPMN_CLUSTER_SECRET", SECRET)
        // A stalled machine must not end a drain by itself.
        .env(DRAIN_TIMEOUT_ENV, "3600000")
        .envs(env.iter().copied())
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && text.contains("1 passed"),
        "{text}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    /// A new comparison; it supersedes a running one and an unfinished drain.
    Begin,
    /// The running comparison starts to track, and reads its history.
    Track,
    /// The running comparison's lease runs out.
    Lapse,
    /// The standby ends the running comparison.
    End,
    Drain,
    Abort,
    /// A fence request with a history that differs.
    FenceRefused,
    /// The fence cannot be written, so whether it is on disk is in doubt.
    FenceInDoubt,
    Fence,
    /// The delayed drop of the longest and of the most recently ended one.
    DropOldest,
    DropNewest,
}

/// Where the source's newest comparison is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    /// Ended, or there was none.
    Idle,
    Held,
    Tracking,
    Drained,
    InDoubt,
    Fenced,
}

/// Where the sequences start, and how many further steps every one of them
/// runs from there. The starts reach the states that the bound alone would not.
const STARTS: [(&[Op], usize); 5] = [
    (&[], 4),
    (&[Op::Begin, Op::Track], 2),
    (&[Op::Begin, Op::Track, Op::Drain], 2),
    // Two replaced comparisons that tracked are still to be dropped.
    (
        &[
            Op::Begin,
            Op::Track,
            Op::Begin,
            Op::Track,
            Op::Begin,
            Op::Track,
        ],
        1,
    ),
    (
        &[
            Op::Begin,
            Op::Track,
            Op::Begin,
            Op::Track,
            Op::Begin,
            Op::Track,
            Op::Drain,
        ],
        2,
    ),
];

struct Harness {
    app: axum::Router,
    server: crate::ServerImpl,
    source: &'static crate::base_copy_trigger::Source,
    shard: Arc<ReadStore>,
    schema: SchemaInfo,
    /// Reads what is committed; opening one per look is slow.
    reader: rusqlite::Connection,
    at: At,
    /// The id of every comparison of this sequence; the last is the newest.
    ids: Vec<String>,
    /// Which of them ended and wait for their drop, oldest first.
    ended: Vec<usize>,
    /// The newest comparison's hold is not dropped yet.
    held: bool,
    /// Triggers are installed.
    triggers: bool,
    tickets: Vec<Value>,
    trace: Vec<Op>,
}

impl Harness {
    async fn new(dir: &Path) -> Self {
        let (journal, recovery) = seglog_journal(dir);
        let shard = Arc::new(ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap());
        let store = Arc::new(crate::ReadModel::from_shards(vec![(0, Arc::clone(&shard))]));
        let server = crate::build_server(vec![journal], store, crate::cluster::Topology::single(1));
        let engine = server.engine.all()[0].clone();
        crate::base_copy_trigger::register(recovery, server.store.clone(), engine);
        let (source, _) = crate::base_copy_trigger::registered().unwrap();
        let ends = nanobpmn_engine_core::ProcessBuilder::new("ends")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        let names = [("ends".to_string(), "ends.bpmn".to_string())].into();
        server
            .deploy_resources_locally(
                vec![ends],
                &names,
                Vec::new(),
                &Default::default(),
                "<default>",
            )
            .await
            .unwrap();
        late_end::delay();
        let path = shard.path().unwrap();
        let reader = open_for_digest(path).unwrap();
        let schema = live_schema(schema_info(&reader).unwrap());
        let new = Self {
            app: source_router().merge(history_check::source_router()),
            server,
            source,
            shard,
            schema,
            reader,
            at: At::Idle,
            ids: Vec::new(),
            ended: Vec::new(),
            held: false,
            triggers: false,
            tickets: Vec::new(),
            trace: Vec::new(),
        };
        new.write().await;
        new
    }

    async fn post(&self, path: &str, body: &Value) -> (StatusCode, Value) {
        let request = axum::http::Request::post(path)
            .header(nano_server_net::secret::CLUSTER_SECRET_HEADER, SECRET)
            .body(Body::from(body.to_string()))
            .unwrap();
        let answer = self.app.clone().oneshot(request).await.unwrap();
        let status = answer.status();
        let raw = axum::body::to_bytes(answer.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = || Value::String(String::from_utf8_lossy(&raw).into_owned());
        (
            status,
            serde_json::from_slice(&raw).unwrap_or_else(|_| text()),
        )
    }

    /// [`Self::post`], which must succeed.
    async fn ask(&self, path: &str, body: &Value) -> Value {
        let (status, answer) = self.post(path, body).await;
        assert_eq!(status, StatusCode::OK, "{answer} {:?}", self.trace);
        answer
    }

    async fn refused(&self, path: &str, body: &Value) {
        let (status, answer) = self.post(path, body).await;
        let refusals = [StatusCode::CONFLICT, StatusCode::SERVICE_UNAVAILABLE];
        assert!(
            refusals.contains(&status),
            "{path} {body}: {status} {answer} {:?}",
            self.trace
        );
    }

    fn begin() -> Value {
        json!({"step": "begin", "journal": journal_id()})
    }

    fn compare(&self, id: &str) -> Value {
        // The production type, so that a field added to it is sent here too.
        let schema = Schema::from(self.schema.clone());
        json!({"step": "compare", "id": id, "schema": schema})
    }

    fn drain(id: &str) -> Value {
        serde_json::to_value(DrainRequest {
            journal: journal_id().into(),
            standby_id: "s".into(),
            new_leader: "http://new.example.com".into(),
            position: 0,
            max_lag_events: u64::MAX,
            comparison: id.into(),
            documents: None,
            retention: RetentionSettings::configured().unwrap(),
        })
        .unwrap()
    }

    /// What a standby with the same state sends. Its history is read in full,
    /// not from a tracker.
    async fn fence_request(&self, ticket: &Value) -> Value {
        let state = DRAIN.lock().await.ready.as_ref().map(|r| r.state.clone());
        let plan = live_plan(&self.schema, &self.schema).unwrap();
        let history = digest_file(self.shard.path().unwrap(), &plan).unwrap();
        let ticket = serde_json::from_value(ticket.clone()).unwrap();
        let history = history_digest::table_digests(&history);
        serde_json::to_value(FenceRequest::new(ticket, state, history)).unwrap()
    }

    fn id(&self) -> &str {
        self.ids.last().unwrap()
    }

    /// The steps that change something here. The others are refused, which
    /// [`Self::refusals`] checks after every step.
    fn enabled(&self) -> Vec<Op> {
        let mut ops = match self.at {
            At::Idle => vec![Op::Begin],
            At::Held => vec![Op::Begin, Op::Track, Op::Lapse, Op::End],
            At::Tracking => vec![Op::Begin, Op::Drain, Op::Lapse, Op::End],
            At::Drained => vec![
                Op::Begin,
                Op::Abort,
                Op::FenceRefused,
                Op::FenceInDoubt,
                Op::Fence,
            ],
            At::InDoubt => vec![Op::Fence],
            At::Fenced => vec![],
        };
        if !self.ended.is_empty() {
            ops.push(Op::DropOldest);
        }
        if self.ended.len() > 1 {
            ops.push(Op::DropNewest);
        }
        ops
    }

    /// The newest comparison ended; its drop comes later.
    fn ends(&mut self) {
        if self.at != At::Idle {
            self.ended.push(self.ids.len() - 1);
        }
        self.at = At::Idle;
    }

    async fn drop_ended(&mut self, i: usize) {
        tokio::task::spawn_blocking(move || late_end::drop_at(i))
            .await
            .unwrap();
        if self.ended.remove(i) + 1 == self.ids.len() {
            (self.held, self.triggers) = (false, false);
        }
    }

    async fn run(&mut self, op: Op) {
        self.trace.push(op);
        let ticket = self.tickets.last().cloned();
        match op {
            Op::Begin => {
                let begun = self.ask(HISTORY, &Self::begin()).await;
                self.ends();
                self.ids.push(begun["id"].as_str().unwrap().into());
                self.at = At::Held;
                self.held = true;
            }
            Op::Track => {
                self.ask(HISTORY, &self.compare(self.id())).await;
                let poll = json!({"step": "poll", "id": self.id()});
                let started = Instant::now();
                while self.ask(HISTORY, &poll).await["ready"] != true {
                    assert!(started.elapsed() < Duration::from_secs(60));
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                self.at = At::Tracking;
                self.triggers = true;
            }
            Op::Lapse => {
                late_end::lapse(self.id()).await;
                self.ends();
            }
            Op::End => {
                let end = json!({"step": "end", "id": self.id()});
                self.ask(HISTORY, &end).await;
                self.ends();
            }
            Op::Drain => {
                let drained = self.ask(DRAIN_PATH, &Self::drain(self.id())).await;
                self.tickets.push(drained["ticket"].clone());
                self.at = At::Drained;
            }
            Op::Abort => {
                self.ask(ABORT_PATH, &ticket.unwrap()).await;
                self.ends();
            }
            Op::FenceRefused => {
                let mut request = self.fence_request(&ticket.unwrap()).await;
                request["history"][0]["rows"] = json!(u32::MAX);
                let answer = self.ask(FENCE_PATH, &request).await;
                assert_eq!(answer["fence"], "never", "{answer} {:?}", self.trace);
                self.ends();
            }
            Op::FenceInDoubt => {
                let request = self.fence_request(&ticket.unwrap()).await;
                // The record cannot replace a directory.
                std::fs::create_dir(self.record()).unwrap();
                self.refused(FENCE_PATH, &request).await;
                std::fs::remove_dir(self.record()).unwrap();
                self.at = At::InDoubt;
            }
            Op::Fence => {
                let request = self.fence_request(&ticket.unwrap()).await;
                let answer = self.ask(FENCE_PATH, &request).await;
                assert_eq!(answer["fence"], "proven", "{answer} {:?}", self.trace);
                self.at = At::Fenced;
            }
            Op::DropOldest => self.drop_ended(0).await,
            Op::DropNewest => self.drop_ended(self.ended.len() - 1).await,
        }
    }

    fn record(&self) -> PathBuf {
        self.source.shared.dir.join(handover::HANDOVER_NAME)
    }

    /// What does not fit the state is refused, and must change nothing: the
    /// checks after it would see that.
    async fn refusals(&self) {
        let foreign = json!({"step": "begin", "journal": "another"});
        self.refused(HISTORY, &foreign).await;
        let live = matches!(self.at, At::Held | At::Tracking);
        // Over, replaced, or taken by a drain. The source tells them apart
        // from the running one only by the id, so the last two stand for all.
        for id in self.ids.iter().rev().skip(usize::from(live)).take(2) {
            let poll = json!({"step": "poll", "id": id});
            self.refused(HISTORY, &poll).await;
            self.refused(HISTORY, &self.compare(id)).await;
            self.refused(DRAIN_PATH, &Self::drain(id)).await;
            let end = json!({"step": "end", "id": id});
            self.ask(HISTORY, &end).await;
        }
        match self.at {
            At::Held => self.refused(DRAIN_PATH, &Self::drain(self.id())).await,
            At::Tracking => self.refused(HISTORY, &self.compare(self.id())).await,
            At::InDoubt | At::Fenced => {
                self.refused(HISTORY, &Self::begin()).await;
                self.ask(ABORT_PATH, self.tickets.last().unwrap()).await;
            }
            At::Idle | At::Drained => {}
        }
        let current = matches!(self.at, At::Drained | At::InDoubt | At::Fenced);
        let old = self.tickets.len() - usize::from(current);
        for ticket in &self.tickets[..old] {
            self.ask(ABORT_PATH, ticket).await;
            let request = json!({"ticket": ticket, "digests": null});
            let answer = self.ask(FENCE_PATH, &request).await;
            assert_eq!(answer["fence"], "never", "{answer} {:?}", self.trace);
        }
    }

    /// One more ended instance in the history, unless writes are paused.
    async fn write(&self) {
        let paused = matches!(self.at, At::Drained | At::InDoubt | At::Fenced);
        let refuses = self.source.engine.try_with(|j| j.refuses_writes()).await;
        assert_eq!(refuses, Some(paused), "{:?}", self.trace);
        if paused {
            let create = |j: &mut nano_server_storage::journal::Journal| {
                j.apply_command_at(Command::create_instance("ends"), crate::now_millis())
                    .is_err()
            };
            assert_eq!(self.source.engine.try_with(create).await, Some(true));
            return;
        }
        self.server
            .create_for_stream(Some("ends".into()), None, Default::default())
            .await
            .unwrap();
        let end = self.source.shared.total_events.load(Ordering::Acquire);
        let started = Instant::now();
        while (self.shard.exported_position() as u64) < end {
            assert!(started.elapsed() < Duration::from_secs(60));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Runs retention, which keeps one ended instance; how many it deleted.
    async fn retention(&self) -> usize {
        let shard = Arc::clone(&self.shard);
        tokio::task::spawn_blocking(move || {
            // Retention deletes only archived instances (#4495). Archive them
            // here: the capture worker waits for a quiet projection first.
            while shard.drain_terminal_captures(1).unwrap() {}
            shard.prune_terminal_instances(1, 0).unwrap().count
        })
        .await
        .unwrap()
    }

    fn instances(&self) -> i64 {
        self.reader
            .query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
            .unwrap()
    }

    /// The invariants, with a projection write and a retention pass.
    async fn check(&self) {
        let trace = &self.trace;
        // Every live comparison holds retention, a drained one included.
        assert!(self.at == At::Idle || self.held);
        self.write().await;
        let before = self.instances();
        assert!(before > 1, "retention has nothing to delete: {trace:?}");
        let kept = if self.held { before } else { 1 };
        let deleted = self.retention().await as i64;
        assert_eq!(deleted, before - kept, "deleted by retention: {trace:?}");
        assert_eq!(self.instances(), kept, "{trace:?}");

        let triggers = installed_triggers(&self.shard).unwrap();
        assert_eq!(triggers > 0, self.triggers, "{triggers}: {trace:?}");

        assert_eq!(late_end::waiting(), self.ended.len(), "{trace:?}");
        for (i, comparison) in self.ended.iter().enumerate() {
            let replaced = comparison + 1 < self.ids.len();
            assert!(!(replaced && late_end::has_totals(i)), "{i}: {trace:?}");
        }
        let fenced = handover::load(&self.source.shared.dir).unwrap().is_some();
        assert_eq!(fenced, self.at == At::Fenced, "{trace:?}");
    }

    /// `again` is for a prefix whose refusals an earlier sequence checked.
    async fn step(&mut self, op: Op, again: bool) {
        self.run(op).await;
        if !again {
            self.refusals().await;
        }
        self.check().await;
    }

    /// Stands in for the new process of a fenced source, whose fence a
    /// rollback then lifts: it knows of no drain and no comparison.
    async fn restart(&mut self) {
        let mut drain = DRAIN.lock().await;
        drain.phase = SourcePhase::Serving;
        drain.ready = None;
        std::fs::remove_file(self.record()).unwrap();
        self.source
            .engine
            .try_with(|j| j.release_handover_hold())
            .await
            .unwrap();
        documents::store().resume();
        drop(drain);
        // It was fenced, so it is not one of the tickets that never are.
        self.tickets.pop();
        self.ends();
    }

    /// Ends what is left of the sequence: no trigger and no hold remains.
    async fn finish(&mut self) {
        match self.at {
            At::Idle | At::Fenced => {}
            At::Held | At::Tracking => self.step(Op::End, false).await,
            At::Drained => self.step(Op::Abort, false).await,
            At::InDoubt => self.step(Op::Fence, false).await,
        }
        if self.at == At::Fenced {
            self.restart().await;
        }
        while !self.ended.is_empty() {
            self.step(Op::DropOldest, false).await;
        }
        assert!(!self.held && !self.triggers, "{:?}", self.trace);
        self.check().await;
        self.ids.clear();
        self.tickets.clear();
        self.trace.clear();
        let _ = std::fs::remove_file(self.source.shared.dir.join(handover::ABORTS_NAME));
    }
}

fn seglog_journal(dir: &Path) -> (crate::Journal, Arc<seglog::SegShared>) {
    let (journal, recovery) = crate::Journal::open_segmented(dir).unwrap();
    (journal, recovery.shared)
}

/// The next sequence of choices after `taken` (each with how many there were),
/// or `None` after the last.
fn next_choices(mut taken: Vec<(usize, usize)>) -> Option<Vec<usize>> {
    while let Some((choice, of)) = taken.pop() {
        if choice + 1 < of {
            let mut next: Vec<usize> = taken.iter().map(|(c, _)| *c).collect();
            next.push(choice + 1);
            return Some(next);
        }
    }
    None
}

/// Every sequence of steps from each of [`STARTS`], up to its bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_short_interleaving_child() {
    let Some(dir) = std::env::var_os(CHILD_DIR) else {
        return;
    };
    let mut source = Harness::new(Path::new(&dir)).await;
    let mut seen = std::collections::HashSet::new();
    let mut sequences = 0;
    for (start, depth) in STARTS {
        let mut choices = Some(Vec::new());
        while let Some(planned) = choices {
            for op in start {
                source.step(*op, !planned.is_empty()).await;
            }
            let mut taken = Vec::new();
            for i in 0..depth {
                let ops = source.enabled();
                let choice = planned.get(i).copied().unwrap_or(0);
                let Some(op) = ops.get(choice) else { break };
                taken.push((choice, ops.len()));
                seen.insert(format!("{:?} {op:?}", source.at));
                source.step(*op, i + 1 < planned.len()).await;
            }
            source.finish().await;
            sequences += 1;
            choices = next_choices(taken);
        }
    }
    println!("{sequences} sequences, {} transitions", seen.len());
    // Per state its own steps and the two drops; a fence ends a sequence.
    assert_eq!(seen.len(), 1 + 4 + 4 + 5 + 1 + 6 * 2, "{seen:?}");
}

/// Generated sequences, long enough for several comparisons to pile up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_interleavings_child() {
    let Some(dir) = std::env::var_os(CHILD_DIR) else {
        return;
    };
    let mut source = Harness::new(Path::new(&dir)).await;
    for seed in 1..=WALKS {
        let mut random = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        for _ in 0..WALK_STEPS {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let ops = source.enabled();
            let Some(op) = ops.get((random >> 32) as usize % ops.len().max(1)) else {
                break;
            };
            source.step(*op, false).await;
        }
        source.finish().await;
    }
}

/// Without durable renames neither node lets a comparison begin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_durable_renames_child() {
    let Some(dir) = std::env::var_os(CHILD_DIR) else {
        return;
    };
    let unsupported = "not supported on this platform";
    let source = Harness::new(Path::new(&dir)).await;
    let (status, why) = source.post(HISTORY, &Harness::begin()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{why}");
    assert!(why.as_str().unwrap().contains(unsupported), "{why}");
    source.write().await;
    source.check().await;

    // The standby refuses before it asks its source for anything: nothing
    // listens there, and the directory is no standby's.
    let go = GoLive {
        source: "http://localhost:1".into(),
        data_dir: Path::new(&dir).join("standby"),
        new_leader: "http://new.example.com".into(),
        max_lag_events: 0,
        ready: Duration::ZERO,
        serve: false,
        unreachable: false,
        confirmed: false,
    };
    let remote = Remote::new(go.source.clone()).unwrap();
    let handle = tokio::runtime::Handle::current();
    let refused = tokio::task::spawn_blocking(move || go_live(&remote, &handle, &go))
        .await
        .unwrap();
    let (code, why) = refused.unwrap_err();
    assert_eq!(code, 1, "{why}");
    assert!(why.contains(unsupported), "{why}");
}

// Elsewhere no comparison begins.
#[cfg(unix)]
#[test]
fn every_short_interleaving_keeps_the_hold_with_its_owner() {
    in_child("every_short_interleaving_child", &[]);
}

// Elsewhere no comparison begins.
#[cfg(unix)]
#[test]
fn generated_interleavings_keep_the_hold_with_its_owner() {
    in_child("generated_interleavings_child", &[]);
}

#[test]
fn no_comparison_begins_without_durable_renames() {
    let no_sync = [(handover::CRASH_ENV, "handover-platform")];
    in_child("no_durable_renames_child", &no_sync);
}
