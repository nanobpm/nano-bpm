//! The instances that the debug routes list. `GET /debug/instances` has a sample
//! of the active ones. `GET /debug/instances/{keys}` has exactly the named ones,
//! so that a reader can tell an instance that is gone from one the sample leaves
//! out. It is a route of its own because it reaches any instance: the security
//! mapping, which sees only the path, asks for `SYSTEM:ADMIN` there.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::time::Duration;

use axum::extract::Path;
use axum::response::{IntoResponse, Response};
use http::StatusCode;
use nano_server_storage::journal::Journal;
use nanobpmn_engine_core::{Key, ProcessInstance, ProcessInstanceState, partition_of};

use crate::deepthi::DeepthiHandle;

/// How many instances one answer lists at most.
const LISTED: usize = 20;

/// The keys that `<key>,<key>` names, each once. `None`: one of them is not a
/// key, or there are more than [`LISTED`].
fn named_keys(keys: &str) -> Option<BTreeSet<Key>> {
    let named: BTreeSet<Key> = keys
        .split(',')
        .map(|k| k.parse().ok())
        .collect::<Option<_>>()?;
    (named.len() <= LISTED).then_some(named)
}

/// How long an engine gets to answer. Shorter than a client usually waits, so
/// that a stalled engine is reported and not taken for a node that is down.
const ANSWER_BOUND: Duration = Duration::from_secs(10);

/// The rows of a debug answer, one part per partition. An engine that is dead or
/// stalled must neither end the request nor hold it up past [`ANSWER_BOUND`]: its
/// partition gets an `unavailable` row, and the answer is a 503, so that nobody
/// takes it for a complete one.
#[derive(Default)]
pub(crate) struct Answer {
    pub(crate) body: String,
    incomplete: bool,
}

impl Answer {
    /// Notes that the engine of partition `p` did not answer.
    pub(crate) fn unavailable(&mut self, p: u64) {
        self.incomplete = true;
        let _ = writeln!(self.body, "partition={p} unavailable");
    }
}

impl IntoResponse for Answer {
    fn into_response(self) -> Response {
        let status = if self.incomplete {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::OK
        };
        (status, self.body).into_response()
    }
}

/// Runs a read-only `f` on each engine, all at once, so that together they take
/// no longer than [`ANSWER_BOUND`]. The answers are in the order asked. `None`:
/// that engine is dead, or did not answer in time. The only way that a debug
/// answer reaches an engine: asked one by one, stalled engines add up.
pub(crate) async fn ask_all<T, R: Send + 'static, F>(
    asked: impl IntoIterator<Item = (T, DeepthiHandle, F)>,
) -> Vec<(T, Option<R>)>
where
    F: FnOnce(&mut Journal) -> R + Send + 'static,
{
    let asked = asked.into_iter().map(|(about, engine, f)| async move {
        (about, engine.try_diagnostic_within(ANSWER_BOUND, f).await)
    });
    futures_util::future::join_all(asked).await
}

/// `GET /debug/instances/{keys}`: the [`named()`] instances, by partition. Only
/// the partitions of the keys are asked, all at once. A key of a partition that
/// this node does not host has an `unhosted=<key>` line. Read-only.
pub(crate) async fn named_route(server: crate::ServerImpl, Path(keys): Path<String>) -> Response {
    let Some(keys) = named_keys(&keys) else {
        let why = format!("expected at most {LISTED} instance keys, separated by commas\n");
        return (StatusCode::BAD_REQUEST, why).into_response();
    };
    let now = crate::now_millis();
    let node = server.engine.topology().node_id;
    let partitions = server.engine.topology().num_partitions;
    let mut by_partition: BTreeMap<u64, BTreeSet<Key>> = BTreeMap::new();
    for key in keys {
        by_partition
            .entry(partition_of(key))
            .or_default()
            .insert(key);
    }
    let mut parts: BTreeMap<u64, Option<String>> = BTreeMap::new();
    let mut asked = Vec::new();
    for (p, keys) in by_partition {
        let engine = (p < partitions)
            .then(|| server.engine_handle_for(p))
            .flatten();
        match engine {
            Some(engine) => asked.push((p, engine, move |journal: &mut Journal| {
                named(journal, now, &keys)
            })),
            None => {
                let lines = keys.iter().map(|k| format!("    unhosted={k}\n")).collect();
                parts.insert(p, Some(lines));
            }
        }
    }
    parts.extend(ask_all(asked).await);
    let mut answer = Answer::default();
    for (p, lines) in parts {
        match lines {
            Some(lines) => {
                let _ = write!(answer.body, "partition={p} node={node}\n{lines}");
            }
            None => answer.unavailable(p),
        }
    }
    answer.into_response()
}

/// One line for each of the first active instances.
pub(crate) fn sample(journal: &Journal, now: u64) -> String {
    let mut out = String::new();
    let active = |i: &&ProcessInstance| matches!(i.state, ProcessInstanceState::Active);
    let instances = journal.engine().state().instances.values();
    for inst in instances.filter(active).take(LISTED) {
        line(&mut out, journal, now, inst);
    }
    out
}

/// One line per instance of `keys`, whatever its state. One that is not in memory
/// is a `cold=<key>` (spilled to disk) or an `absent=<key>` line. Only looks the
/// keys up: it runs on the engine thread.
fn named(journal: &Journal, now: u64, keys: &BTreeSet<Key>) -> String {
    let mut out = String::new();
    for key in keys {
        match journal.engine().state().instances.get(key) {
            Some(inst) => line(&mut out, journal, now, inst),
            None => {
                let how = if journal.is_cold(*key) {
                    "cold"
                } else {
                    "absent"
                };
                let _ = writeln!(out, "    {how}={key}");
            }
        }
    }
    out
}

/// An instance with its parked element ids and the state, activation and lease
/// of each of its jobs.
fn line(out: &mut String, journal: &Journal, now: u64, inst: &ProcessInstance) {
    let s = journal.engine().state();
    let elems: Vec<String> = inst.active.values().map(|e| e.to_string()).collect();
    let jobs: Vec<String> = s
        .jobs_by_instance
        .get(&inst.key)
        .map(|js| {
            js.iter()
                .filter_map(|k| s.jobs.get(k))
                .map(|j| {
                    let due = j
                        .deadline
                        .map(|d| if d <= now { "DUE" } else { "future" })
                        .unwrap_or("none");
                    format!(
                        "{:?}(act={} dl={:?} due={} worker={:?})",
                        j.state, j.activated, j.deadline, due, j.worker
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let _ = writeln!(
        out,
        "    inst={} state={:?} elems={:?} incidents={} jobs={:?}",
        inst.key,
        inst.state,
        elems,
        inst.incidents.len(),
        jobs
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nanobpmn_engine_core::compose_key;

    use super::*;
    use crate::ServerImpl;
    use crate::clustered_startup_tests::deploy_and_create;

    #[test]
    fn a_named_instance_is_listed_past_the_end_of_the_sample() {
        let mut j = Journal::in_memory_partition(0);
        let keys: Vec<Key> = (0..=LISTED).map(|_| deploy_and_create(&mut j)).collect();
        let last = keys[LISTED];
        let gone = last + 1_000_000;

        let sample = sample(&j, 0);
        assert_eq!(sample.lines().count(), LISTED);
        assert!(!sample.contains(&format!("inst={last} ")), "{sample}");

        let named = named(&j, 0, &BTreeSet::from([last, gone]));
        let lines: Vec<&str> = named.lines().collect();
        assert_eq!(lines.len(), 2, "{named}");
        let held = format!("    inst={last} state=Active ");
        assert!(lines[0].starts_with(&held), "{named}");
        assert!(lines[0].contains("jobs=[\"Created(act="), "{named}");
        assert_eq!(lines[1], format!("    absent={gone}"));
    }

    #[test]
    fn a_named_instance_spilled_to_disk_is_not_absent() {
        let mut j = Journal::in_memory_partition(0);
        let store = crate::varspill::VarSpillStore::open(None).expect("in-memory store");
        j.set_cold_spill(Arc::new(store), 1, 0);
        let key = deploy_and_create(&mut j);
        assert_eq!(j.force_cold_spill_all(), 1);
        assert_eq!(
            named(&j, 0, &BTreeSet::from([key])),
            format!("    cold={key}\n")
        );
    }

    #[test]
    fn only_a_short_list_of_keys_names_instances() {
        assert_eq!(named_keys("7,8"), Some(BTreeSet::from([7, 8])));
        for not_keys in ["", "7,x", "7,", "-1"] {
            assert_eq!(named_keys(not_keys), None, "{not_keys:?}");
        }
        let list = |n: usize| (1..=n).map(|k| k.to_string()).collect::<Vec<_>>().join(",");
        assert_eq!(named_keys(&list(LISTED)).map(|k| k.len()), Some(LISTED));
        assert_eq!(named_keys(&list(LISTED + 1)), None);
    }

    #[test]
    fn a_key_named_again_is_listed_once() {
        let mut j = Journal::in_memory_partition(0);
        let key = deploy_and_create(&mut j);
        let keys = named_keys(&vec![key.to_string(); LISTED + 1].join(",")).expect("one key");
        assert_eq!(named(&j, 0, &keys).lines().count(), 1);
    }

    fn partitions(n: u64) -> ServerImpl {
        let journals = (0..n).map(Journal::in_memory_partition).collect();
        crate::build_server_in_memory(journals, crate::cluster::Topology::single(n))
    }

    async fn read(answer: Response) -> (StatusCode, String) {
        let status = answer.status();
        let body = axum::body::to_bytes(answer.into_body(), usize::MAX).await;
        let body = String::from_utf8(body.expect("body").to_vec()).expect("utf-8");
        (status, body)
    }

    async fn named_answer(server: &ServerImpl, keys: &[Key]) -> (StatusCode, String) {
        let keys: Vec<String> = keys.iter().map(Key::to_string).collect();
        read(named_route(server.clone(), Path(keys.join(","))).await).await
    }

    /// Holds up the engine of partition `p` until the sender is dropped.
    async fn stall(server: &ServerImpl, p: u64) -> std::sync::mpsc::Sender<()> {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (started, running) = tokio::sync::oneshot::channel();
        let engine = server.engine_handle_for(p).expect("hosted");
        engine.spawn_job(move |_| {
            let _ = started.send(());
            let _ = held.recv();
        });
        running.await.expect("the engine is held up");
        release
    }

    #[tokio::test]
    async fn only_the_partitions_of_the_named_keys_are_asked() {
        let server = partitions(2);
        let _stalled = stall(&server, 0).await;
        let key = compose_key(1, 7);
        let keys = [key];
        let answer = tokio::time::timeout(ANSWER_BOUND / 2, named_answer(&server, &keys));
        let (status, body) = answer.await.expect("partition 0 is not waited for");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, format!("partition=1 node=0\n    absent={key}\n"));
    }

    #[tokio::test]
    async fn a_key_of_a_partition_that_does_not_exist_is_unhosted() {
        let key = compose_key(9, 7);
        let (status, body) = named_answer(&partitions(2), &[key]).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, format!("partition=9 node=0\n    unhosted={key}\n"));
    }

    /// Debug requests given up on a busy engine must not get a client's read of
    /// that partition refused.
    #[tokio::test]
    async fn abandoned_dumps_do_not_keep_a_client_read_out() {
        use futures_util::FutureExt;
        use nano_server_runtime::deepthi::MAX_QUEUED_BOUNDED_JOBS;
        let server = partitions(1);
        let stalled = stall(&server, 0).await;
        let keys = [compose_key(0, 7)];
        for _ in 0..MAX_QUEUED_BOUNDED_JOBS {
            let answer = named_answer(&server, &keys).now_or_never();
            assert!(answer.is_none(), "the engine is held up");
        }
        let engine = server.engine_handle_for(0).expect("hosted");
        // A new turn: the polls above may have used up this one's task budget.
        tokio::task::yield_now().await;
        let mut read = std::pin::pin!(crate::replica_read::bounded_engine_turn(&engine, |_| 7));
        let refused = read.as_mut().now_or_never();
        drop(stalled);
        assert_eq!(refused, None, "the read is queued, not refused");
        assert_eq!(read.await, Ok(7));
    }

    /// Both routes say which partition did not answer, and still list the other.
    async fn assert_partition_0_is_unavailable(server: &ServerImpl) {
        let keys = [compose_key(0, 7), compose_key(1, 7)];
        let named = named_answer(server, &keys).await;
        let dump = read(crate::instances_debug_body(server).await).await;
        for (status, body) in [named, dump] {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            assert!(body.contains("partition=0 unavailable\n"), "{body}");
            assert!(body.contains("\npartition=1 "), "{body}");
            assert!(!body.contains("partition=1 unavailable"), "{body}");
        }
    }

    #[tokio::test]
    async fn a_dead_engine_is_reported_and_does_not_end_the_request() {
        let server = partitions(2);
        let engine = server.engine_handle_for(0).expect("hosted");
        engine.spawn_job(|_| panic!("boom: actor dies"));
        assert_eq!(engine.try_with(|_| ()).await, None, "it is dead");
        assert_partition_0_is_unavailable(&server).await;
    }

    #[tokio::test]
    async fn a_stalled_engine_is_reported_and_does_not_hold_up_the_request() {
        let server = partitions(2);
        let _stalled = stall(&server, 0).await;
        let answers = assert_partition_0_is_unavailable(&server);
        let answered = tokio::time::timeout(ANSWER_BOUND * 3, answers).await;
        assert!(answered.is_ok(), "both requests end");
    }

    /// However many engines are stalled, the 503 comes after one [`ANSWER_BOUND`].
    #[tokio::test]
    async fn stalled_engines_are_waited_for_together() {
        let server = partitions(3);
        let _stalled = [
            stall(&server, 0).await,
            stall(&server, 1).await,
            stall(&server, 2).await,
        ];
        let keys = [0, 1, 2].map(|p| compose_key(p, 7));
        let named = named_answer(&server, &keys);
        let dump = async { read(crate::instances_debug_body(&server).await).await };
        let both = async { tokio::join!(named, dump) };
        let answers = tokio::time::timeout(ANSWER_BOUND * 2, both).await;
        let (named, dump) = answers.expect("the engines are not waited for one by one");
        let rows = "partition=0 unavailable\npartition=1 unavailable\npartition=2 unavailable\n";
        for (status, body) in [named, dump] {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
            assert!(body.ends_with(rows), "{body}");
        }
    }
}
