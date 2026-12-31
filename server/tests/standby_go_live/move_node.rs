//! Move and upgrade of a loaded single node through a standby (#4335, ADR 0074
//! sections 1 to 6): a source with history and live job workers, user tasks,
//! timers and searches is attached, caught up and taken over, and the load
//! keeps running against the new node.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nanobpmn_engine_core::Event;

use super::harness::*;

/// Each instance waits on a user task, then a timer, then a service task.
const MOVE_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="m" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="moves" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="review" />
    <bpmn:userTask id="review"><bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:userTask>
    <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="wait" />
    <bpmn:intermediateCatchEvent id="wait"><bpmn:incoming>f2</bpmn:incoming><bpmn:outgoing>f3</bpmn:outgoing>
      <bpmn:timerEventDefinition id="t"><bpmn:timeDuration xsi:type="bpmn:tFormalExpression">PT1S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f3" sourceRef="wait" targetRef="work" />
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="move-work" /></bpmn:extensionElements><bpmn:incoming>f3</bpmn:incoming><bpmn:outgoing>f4</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:sequenceFlow id="f4" sourceRef="work" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f4</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg"><bpmndi:BPMNPlane id="pl" bpmnElement="moves">
    <bpmndi:BPMNShape id="s1" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s2" bpmnElement="review"><dc:Bounds x="180" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s3" bpmnElement="wait"><dc:Bounds x="330" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s4" bpmnElement="work"><dc:Bounds x="410" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s5" bpmnElement="end"><dc:Bounds x="560" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="e1" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="180" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e2" bpmnElement="f2"><di:waypoint x="280" y="118" /><di:waypoint x="330" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e3" bpmnElement="f3"><di:waypoint x="366" y="118" /><di:waypoint x="410" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e4" bpmnElement="f4"><di:waypoint x="510" y="118" /><di:waypoint x="560" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// The previous release's server binary for the cross-release move.
const PREVIOUS_RELEASE_BIN: &str = "NANOBPMN_PREVIOUS_RELEASE_BIN";

/// The instances the search API lists for `moves` in `state` (any when
/// `None`), each once, with the count it reports.
fn moves_found(port: u16, state: Option<&str>) -> (BTreeSet<String>, Found) {
    let mut filter = serde_json::json!({ "processDefinitionId": "moves" });
    if let Some(state) = state {
        filter["state"] = state.into();
    }
    let found = search_instances(port, &filter, 5000);
    let distinct: BTreeSet<String> = found.keys.iter().cloned().collect();
    assert_eq!(
        found.keys.len(),
        distinct.len(),
        "an instance is listed twice"
    );
    (distinct, found)
}

fn moves_searched(port: u16, state: Option<&str>) -> BTreeSet<String> {
    moves_found(port, state).0
}

/// The keys of the open user tasks of `moves`, when the node answers.
fn open_user_tasks(port: u16) -> Option<Vec<String>> {
    let body =
        r#"{"filter":{"processDefinitionId":"moves","state":"CREATED"},"page":{"limit":100}}"#;
    let (status, raw) = request(port, "POST", "/v2/user-tasks/search", body)?;
    (status == 200).then(|| {
        json(&raw)["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["userTaskKey"].as_str().unwrap().to_string())
            .collect()
    })
}

/// The live load: who acknowledged what, against whichever node `target`
/// names.
#[derive(Default)]
struct Acked {
    pub(crate) instances: BTreeSet<String>,
    user_tasks: BTreeSet<String>,
    pub(super) jobs: BTreeSet<String>,
    /// Each acknowledged create, as time since the load started.
    writes: Vec<Duration>,
}

struct Load {
    pub(super) target: Arc<std::sync::atomic::AtomicU16>,
    /// How many creates the node on each port acknowledged so far.
    pub(super) created: Arc<Mutex<BTreeMap<u16, u64>>>,
    /// Of the writer. The workers only finish what it created.
    pub(crate) pace: Arc<Pace>,
    pub(super) writer: Option<Background<Acked>>,
    workers: Vec<Background<Acked>>,
}

impl Load {
    /// One writer creating instances, one user-task worker and one job
    /// worker. Each asserts it never had one key acknowledged twice.
    pub(crate) fn start(port: u16) -> Self {
        let target = Arc::new(std::sync::atomic::AtomicU16::new(port));
        let created = Arc::new(Mutex::new(BTreeMap::new()));
        let pace = Pace::new();
        let began = Instant::now();
        let writer = {
            let (target, created) = (Arc::clone(&target), Arc::clone(&created));
            let pace = Arc::clone(&pace);
            Background::start(move |stop| {
                let mut acked = Acked::default();
                while !stop.load(Ordering::Relaxed) {
                    let port = target.load(Ordering::Relaxed);
                    let body = r#"{"processDefinitionId":"moves"}"#;
                    if pace.admits()
                        && let Some((200, raw)) =
                            request(port, "POST", "/v2/process-instances", body)
                    {
                        let key = json(&raw)["processInstanceKey"]
                            .as_str()
                            .unwrap()
                            .to_string();
                        assert!(
                            acked.instances.insert(key),
                            "a create was acknowledged twice"
                        );
                        acked.writes.push(began.elapsed());
                        // Counted for the node that answered: the target can
                        // have changed since the request was sent.
                        *created.lock().unwrap().entry(port).or_insert(0) += 1;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                acked
            })
        };
        let users = {
            let target = Arc::clone(&target);
            Background::start(move |stop| {
                let mut acked = Acked::default();
                while !stop.load(Ordering::Relaxed) {
                    let port = target.load(Ordering::Relaxed);
                    for task in open_user_tasks(port).unwrap_or_default() {
                        if acked.user_tasks.contains(&task) {
                            continue; // not projected as completed yet
                        }
                        let path = format!("/v2/user-tasks/{task}/completion");
                        if request(port, "POST", &path, "{}").is_some_and(|(s, _)| s == 204) {
                            acked.user_tasks.insert(task);
                        }
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                acked
            })
        };
        let jobs = {
            let target = Arc::clone(&target);
            Background::start(move |stop| {
                let mut acked = Acked::default();
                while !stop.load(Ordering::Relaxed) {
                    let port = target.load(Ordering::Relaxed);
                    // A short lock: a job handed out just before the switch
                    // whose completion met the fence is handed out again.
                    let body = r#"{"type":"move-work","maxJobsToActivate":20,"timeout":2000,"requestTimeout":-1}"#;
                    let Some((200, raw)) = request(port, "POST", "/v2/jobs/activation", body)
                    else {
                        std::thread::sleep(Duration::from_millis(20));
                        continue;
                    };
                    for job in json(&raw)["jobs"].as_array().unwrap() {
                        let key = job["jobKey"].as_str().unwrap().to_string();
                        assert!(
                            !acked.jobs.contains(&key),
                            "a completed job was handed out again"
                        );
                        if complete(port, &key) == Some(204) {
                            acked.jobs.insert(key);
                        }
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                acked
            })
        };
        Self {
            target,
            created,
            pace,
            writer: Some(writer),
            workers: vec![users, jobs],
        }
    }

    /// Points the load at the node on `port` and waits until that node
    /// acknowledged more than `creates` instances: the old node is fenced by
    /// now, but an answer it gave before can still arrive.
    fn moves_to(&self, port: u16, creates: u64, budget: Duration) {
        self.target.store(port, Ordering::Relaxed);
        self.acknowledged_by(port, creates, budget, "the new node acknowledges creates");
    }

    /// Waits until the node on `port` acknowledged more than `creates`
    /// instances, or fails with `what` after `budget`.
    fn acknowledged_by(&self, port: u16, creates: u64, budget: Duration, what: &str) {
        until_within(budget, what, || {
            let created = self.created.lock().unwrap();
            created.get(&port).is_some_and(|n| *n > creates)
        });
    }

    /// Stops creating instances and returns what was acknowledged; the
    /// workers go on.
    fn stop_writes(&mut self) -> Acked {
        self.writer
            .take()
            .map(Background::finish)
            .unwrap_or_default()
    }

    pub(super) fn finish(mut self) -> Acked {
        let mut all = self.stop_writes();
        for w in self.workers {
            let a = w.finish();
            all.instances.extend(a.instances);
            all.user_tasks.extend(a.user_tasks);
            all.jobs.extend(a.jobs);
            all.writes.extend(a.writes);
        }
        all
    }
}

/// Answers each request with what `answer` returns for its path (nothing for
/// `None`), one thread per connection, until dropped.
fn stub_node(answer: impl Fn(&str) -> Option<String> + Send + Sync + 'static) -> StubNode {
    // port-owner: the accept thread, until the `StubNode` is dropped.
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    server.set_nonblocking(true).unwrap();
    let port = server.local_addr().unwrap().port();
    let accepting = Background::start(move |stop| {
        std::thread::scope(|scope| {
            while !stop.load(Ordering::Relaxed) {
                let Ok((mut stream, _)) = server.accept() else {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                };
                let answer = &answer;
                scope.spawn(move || {
                    stream.set_nonblocking(false).unwrap();
                    let mut got = Vec::new();
                    let mut buf = [0; 1024];
                    // Every request of the load has a JSON body.
                    while !got.ends_with(b"}") {
                        match stream.read(&mut buf) {
                            Ok(n) if n > 0 => got.extend_from_slice(&buf[..n]),
                            _ => return,
                        }
                    }
                    let got = String::from_utf8_lossy(&got);
                    let path = got.split_whitespace().nth(1).unwrap_or_default();
                    if let Some(body) = answer(path) {
                        let len = body.len();
                        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {len}\r\n\r\n");
                        let _ = stream.write_all((head + &body).as_bytes());
                    }
                });
            }
        });
    });
    StubNode {
        port,
        _accepting: accepting,
    }
}

struct StubNode {
    pub(crate) port: u16,
    _accepting: Background<()>,
}

/// A create the old node answers only after the switch says nothing about the
/// new node: `moves_to` waits for an answer from the new one.
#[test]
fn a_late_answer_of_the_old_node_is_not_progress_on_the_new_one() {
    const CREATE: &str = "/v2/process-instances";
    let (asked, switched) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let old = {
        let (asked, switched) = (Arc::clone(&asked), Arc::clone(&switched));
        stub_node(move |path| {
            if path != CREATE {
                return None;
            }
            asked.store(true, Ordering::Relaxed);
            until("the load moves on", || switched.load(Ordering::Relaxed));
            Some(r#"{"processInstanceKey":"1"}"#.to_string())
        })
    };
    let answered = Arc::new(AtomicBool::new(false));
    let new = {
        let (answered, switched) = (Arc::clone(&answered), Arc::clone(&switched));
        let next = AtomicU64::new(2);
        stub_node(move |path| {
            // Any request here means the load has switched.
            switched.store(true, Ordering::Relaxed);
            if path != CREATE {
                return None;
            }
            // Long enough for a wait satisfied by the old answer to return.
            std::thread::sleep(Duration::from_millis(500));
            answered.store(true, Ordering::Relaxed);
            let key = next.fetch_add(1, Ordering::Relaxed);
            Some(format!(r#"{{"processInstanceKey":"{key}"}}"#))
        })
    };
    let load = Load::start(old.port);
    until("a create is under way on the old node", || {
        asked.load(Ordering::Relaxed)
    });
    load.moves_to(new.port, 0, BUDGET);
    assert!(
        answered.load(Ordering::Relaxed),
        "the old node's answer counted for the new node"
    );
    let acked = load.finish();
    assert!(
        acked.instances.contains("1"),
        "the late answer still counts"
    );
}

/// Removes the archive-capture progress from a read model's [`rows`]: the
/// `terminal_capture` table and the `terminal_capture_*` rows of `meta` (epoch,
/// rotor, position). Each node captures into its own archive file at its own
/// pace, so these rows differ between two nodes with the same history.
fn drop_capture_progress(side: &mut BTreeMap<String, Vec<String>>) {
    side.remove("terminal_capture");
    if let Some(meta) = side.get_mut("meta") {
        meta.retain(|r| !r.starts_with("Text(\"terminal_capture_"));
    }
}

/// Two nodes with the same history but different archive-capture progress
/// compare equal; any other difference still shows.
#[test]
fn capture_progress_is_not_part_of_the_compared_history() {
    let side = |capture: &str, epoch: &str, rotor: &str, instance: &str, exported: &str| {
        let mut side = BTreeMap::from([
            ("process_instances".to_string(), vec![instance.to_string()]),
            ("terminal_capture".to_string(), vec![capture.to_string()]),
            (
                "meta".to_string(),
                vec![
                    format!("Text(\"exported_position\")|{exported}"),
                    format!("Text(\"terminal_capture_epoch\")|{epoch}"),
                    format!("Text(\"terminal_capture_rotor\")|{rotor}"),
                ],
            ),
        ]);
        drop_capture_progress(&mut side);
        side
    };
    let (done, queued) = (
        "Integer(1)|Integer(2)|Integer(9)|Integer(111)",
        "Integer(1)|Integer(0)|Integer(3)|Integer(222)",
    );
    let (active, completed) = (
        "Integer(1)|Text(\"ACTIVE\")",
        "Integer(1)|Text(\"COMPLETED\")",
    );
    let (seven, eight) = ("Integer(7)", "Integer(8)");
    let source = side(done, "Integer(111)", "Integer(1)", completed, seven);
    let standby =
        |instance, exported| side(queued, "Integer(222)", "Integer(2)", instance, exported);
    assert_eq!(source, standby(completed, seven), "capture progress only");
    assert_ne!(source, standby(active, seven), "an instance differs");
    assert_ne!(source, standby(completed, eight), "the position differs");
}

/// Moves a loaded node, served by `source_bin` (`None` for this build), to a
/// standby on this build.
fn move_a_loaded_node(tag: &str, source_bin: Option<PathBuf>) {
    let pair = Pair::under_load(tag, source_bin);
    let mut source = pair.source(&[WHOLE_JOURNAL]);
    deploy(source.port, "moves.bpmn", MOVE_BPMN);
    // History: instances that ran to the end before the standby exists.
    let mut load = Load::start(source.port);
    until("some instances complete on the source", || {
        moves_searched(source.port, Some("COMPLETED")).len() >= 5
    });

    pair.attach();
    // The load keeps running through the catch-up and the go-live.
    let (code, out, err) = pair.go_live_under_load(&load.pace, &[]);
    assert_eq!(code, 0, "go-live: {err}");
    assert!(out.contains("STANDBY_LEADING"), "{out}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
    // The history both sides hold at the fence is the same, row for row.
    let history = |dir: &Path| rows(&dir.join("read-model.sqlite"));
    let (mut old, mut new) = (history(&pair.source_dir()), history(&pair.standby_dir()));
    for side in [&mut old, &mut new] {
        drop_capture_progress(side);
    }
    // Attaching migrates the standby's store to its own release's schema, so
    // across releases the schema stamps differ by design: compare them apart,
    // and the history row for row only when the schemas match.
    let schema = |side: &mut BTreeMap<String, Vec<String>>| {
        let meta = side.entry("meta".to_string()).or_default();
        let (stamps, rest): (Vec<String>, Vec<String>) = meta.drain(..).partition(|r| {
            r.starts_with("Text(\"schema_version\")|")
                || r.starts_with("Text(\"schema_fingerprint\")|")
        });
        *meta = rest;
        stamps
    };
    let (old_schema, new_schema) = (schema(&mut old), schema(&mut new));
    for (table, rows) in &old {
        if old_schema == new_schema {
            assert_eq!(Some(rows), new.get(table), "table {table}");
        } else {
            // A migration may reshape a table's columns, never drop its history.
            let moved = new.get(table).map(Vec::len);
            assert_eq!(Some(rows.len()), moved, "table {table} across schemas");
        }
    }

    // The load moves to the new node and keeps running there.
    let leader = Node::boot(&pair.standby_dir(), &[WHOLE_JOURNAL]);
    load.moves_to(leader.port, 5, BUDGET);
    let written = load.stop_writes();
    // The load's whole backlog, not one step: a slow machine works it off slowly.
    until_within(
        BUDGET * 5,
        "every instance completes on the new node",
        || {
            let all = moves_searched(leader.port, None);
            written.instances.is_subset(&all)
                && moves_searched(leader.port, Some("COMPLETED")).len() >= all.len()
        },
    );
    let mut acked = load.finish();
    acked.instances.extend(written.instances);

    // Search results and counts match the journal, and each other.
    let (listed, all) = moves_found(leader.port, None);
    let (completed, done) = moves_found(leader.port, Some("COMPLETED"));
    assert_eq!(listed, completed);
    for found in [all, done] {
        let (total, listed) = (found.total, listed.len() as u64);
        // A capped count says so, and is then only a lower bound.
        assert!(
            total == listed || (found.more && total < listed),
            "the count {total} does not match the {listed} results"
        );
    }
    let after = create_n(leader.port, 1);
    assert!(
        after.is_disjoint(&acked.instances),
        "a key was given out twice"
    );
    drop(leader);
    drop(source);

    // In the new node's journal: every instance once, and every user task,
    // timer and job settled once.
    let events = whole_journal(&pair.standby_dir());
    let (mut created, mut finished) = (BTreeSet::new(), BTreeSet::new());
    // Each settlement, keyed by its own key, to the instance that owns it.
    let (mut fired, mut jobs, mut tasks) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for e in &events {
        match e {
            Event::ProcessInstanceCreated { instance_key, .. } => {
                assert!(created.insert(instance_key.to_string()), "created twice");
            }
            Event::ProcessInstanceCompleted { instance_key } => {
                assert!(finished.insert(instance_key.to_string()), "completed twice");
            }
            Event::TimerTriggered {
                timer_key,
                instance_key,
                ..
            } => {
                let owner = instance_key.to_string();
                assert!(
                    fired.insert(timer_key.to_string(), owner).is_none(),
                    "a timer fired twice"
                );
            }
            Event::JobCompleted {
                job_key,
                instance_key,
                ..
            } => {
                let owner = instance_key.to_string();
                assert!(
                    jobs.insert(job_key.to_string(), owner).is_none(),
                    "a job completed twice"
                );
            }
            Event::UserTaskCompleted {
                user_task_key,
                instance_key,
                ..
            } => {
                let owner = instance_key.to_string();
                assert!(
                    tasks.insert(user_task_key.to_string(), owner).is_none(),
                    "a task completed twice"
                );
            }
            _ => {}
        }
    }
    assert!(
        acked.instances.is_subset(&created),
        "an acknowledged create was lost"
    );
    assert!(
        acked.jobs.iter().all(|j| jobs.contains_key(j)),
        "an acknowledged job completion was lost"
    );
    assert!(
        acked.user_tasks.iter().all(|t| tasks.contains_key(t)),
        "an acknowledged task completion was lost"
    );
    // Every instance the journal created is listed and completed, even one
    // whose create response was lost; only the final `after` instance is not.
    let created: BTreeSet<String> = created.difference(&after).cloned().collect();
    let finished: BTreeSet<String> = finished.difference(&after).cloned().collect();
    assert_eq!(
        created, listed,
        "the journal's instances are the listed ones"
    );
    assert_eq!(finished, listed, "every listed instance completed");
    // Each listed instance settled exactly one timer, job and user task.
    for (kind, settled) in [("timer", &fired), ("job", &jobs), ("user task", &tasks)] {
        let mut per: BTreeMap<&String, usize> = listed.iter().map(|k| (k, 0)).collect();
        for owner in settled.values() {
            let count = per.get_mut(owner);
            assert!(count.is_some(), "a {kind} settled for unlisted {owner}");
            if let Some(count) = count {
                *count += 1;
            }
        }
        for (instance, count) in per {
            assert_eq!(count, 1, "{kind} settlements of {instance}");
        }
    }
}

/// The same release on both sides.
#[test]
fn a_loaded_node_moves_through_a_standby() {
    move_a_loaded_node("move", None);
}

/// The source on the previous release, the standby on this one: an upgrade.
/// `scripts/upgrade-harness.sh standby-run` (nightly) derives the newest
/// published release from the release tags. It skips, with the reason, while
/// that release has no standby source side; from the first one that has it on,
/// it builds that release's server and runs this test, with no edit here.
#[test]
#[ignore = "needs NANOBPMN_PREVIOUS_RELEASE_BIN; run via scripts/upgrade-harness.sh standby-run"]
fn a_loaded_node_upgrades_through_a_standby() {
    let bin = std::env::var_os(PREVIOUS_RELEASE_BIN)
        .expect("NANOBPMN_PREVIOUS_RELEASE_BIN must name the previous release's server binary");
    move_a_loaded_node("upgrade", Some(PathBuf::from(bin)));
}

/// Manual large-data mode: rehearses a move on a copy of a real data
/// directory. Run with
/// `NANOBPMN_REHEARSAL_DATA_DIR=<dir> cargo test --test standby_go_live_e2e
/// rehearse_a_move -- --ignored --nocapture`. The directory itself is never
/// written: the source serves a copy. Reports the copy time, the catch-up
/// time, the source's latency during the copy, and the write pause. Each start
/// may take an hour, or `NANOBPMN_REHEARSAL_START_SECS`; the copy may take four,
/// or `NANOBPMN_MANUAL_ATTACH_SECS`.
#[test]
#[ignore = "manual: needs NANOBPMN_REHEARSAL_DATA_DIR"]
fn rehearse_a_move_on_a_copy_of_real_data() {
    let from = PathBuf::from(
        std::env::var_os("NANOBPMN_REHEARSAL_DATA_DIR")
            .expect("set NANOBPMN_REHEARSAL_DATA_DIR to the data directory to rehearse on"),
    );
    let budget = REHEARSAL_START.get();
    let pair = Pair::under_load("rehearsal", None);
    copy_dir(&from, &pair.source_dir());
    let mut source = pair
        .try_source_within(&pair.source_dir(), &[], budget)
        .unwrap_or_else(|why| panic!("{why}"));
    deploy(source.port, "moves.bpmn", MOVE_BPMN);
    let load = Load::start(source.port);
    // The write gap across the switch is measured from a create on the source.
    load.acknowledged_by(
        source.port,
        0,
        budget,
        "the source acknowledged no create before the go-live",
    );

    // Source latency while the standby copies its base.
    let probe = {
        let port = source.port;
        Background::start(move |stop| {
            let mut took = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let at = Instant::now();
                let body = r#"{"page":{"limit":10}}"#;
                if request(port, "POST", "/v2/process-instances/search", body).is_some() {
                    took.push(at.elapsed());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            took
        })
    };
    let began = Instant::now();
    pair.attach_within(MANUAL_ATTACH.get());
    let copy_time = began.elapsed();
    let mut latency = probe.finish();
    latency.sort();

    // Catch-up until the drain, then the paused handover.
    let mut go = pair.unpaced_go_live(&[]);
    go.stdout(Stdio::piped());
    let began = Instant::now();
    let mut child = go.spawn().unwrap();
    let (mut drained, mut leading) = (None, None);
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        let line = line.unwrap();
        if line.starts_with("STANDBY_DRAINED") {
            drained = Some(began.elapsed());
        } else if line.starts_with("STANDBY_LEADING") {
            leading = Some(began.elapsed());
        }
    }
    assert!(child.wait().unwrap().success(), "go-live failed");
    source.restarted();
    let (drained, leading) = (drained.unwrap(), leading.unwrap());
    // The writer moves on to the new node, so the pause it sees ends there.
    let leader = Node::boot_with(None, &pair.standby_dir(), &[], budget);
    load.moves_to(leader.port, 0, budget);
    let acked = load.finish();
    // Only this load's instances: the copied history can be any size.
    until_within(budget, "the search lists every acknowledged create", || {
        acked
            .instances
            .is_subset(&moves_searched(leader.port, None))
    });

    let pct = |p: usize| latency.get(latency.len().saturating_sub(1) * p / 100);
    let pause = acked
        .writes
        .windows(2)
        .map(|w| w[1].saturating_sub(w[0]))
        .max()
        .unwrap_or_default();
    println!("REHEARSAL copy_time={copy_time:?}");
    println!("REHEARSAL catch_up_time={drained:?}");
    println!(
        "REHEARSAL source_latency_during_copy p50={:?} p99={:?} max={:?} samples={}",
        pct(50),
        pct(99),
        latency.last(),
        latency.len()
    );
    println!(
        "REHEARSAL write_pause drain_to_lead={:?} longest_gap_between_acked_writes={pause:?}",
        leading.saturating_sub(drained)
    );
}
