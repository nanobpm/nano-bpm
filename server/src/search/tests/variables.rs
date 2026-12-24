//! `searchVariables` off the Tokio worker and off the shared connection
//! (#4342): a `value` search runs on a blocking worker under a concurrency
//! limit, leaves read-pool connections free for other routes, and never
//! loads every variable.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_engine_core::{Event, Key, Value as FeelValue};
use nanobpmn_read_model::query::{
    self as rq, Page, QuerySpec, QueryStats, ReadModelError, ReadOptions, ResourceDecl,
};
use nanobpmn_read_model::{
    AuditLogRow, ElementInstanceRow, FormRow, IncidentRow, JobRow, ProcessInstanceRow, ReadStore,
    ResourceMetaRow, RowPushdown, UserTaskRow, VariablePushdown, VariableRow,
};
use nanobpmn_search::models;
use nanobpmn_search::source::ReadSource;
use serde_json::json;

use super::{ServerImpl, apis, readstore, variable_search_concurrency, variables_layer};

/// Threads `search_variables_blocking` ran on (all tests, any order).
static SEARCH_THREADS: Mutex<Vec<std::thread::ThreadId>> = Mutex::new(Vec::new());

pub(super) fn record_search_thread() {
    SEARCH_THREADS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(std::thread::current().id());
}

/// While `true`, every residual check parks (holding its read-pool
/// connection) until a test releases it.
static HOLD: Mutex<bool> = Mutex::new(false);
static RELEASED: Condvar = Condvar::new();
/// Residual checks that have reached the hook while held.
static PARKED: AtomicUsize = AtomicUsize::new(0);
/// Serialises the tests that hold the gate.
static HOLDERS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(super) fn residual_hook() {
    let mut held = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    if *held {
        PARKED.fetch_add(1, Ordering::SeqCst);
        while *held {
            held = RELEASED.wait(held).unwrap_or_else(|e| e.into_inner());
        }
    }
}

fn set_hold(on: bool) {
    *HOLD.lock().unwrap_or_else(|e| e.into_inner()) = on;
    RELEASED.notify_all();
}

/// Releases the gate even when the test fails, so no other test parks.
struct Release;
impl Drop for Release {
    fn drop(&mut self) {
        set_hold(false);
    }
}

fn vars(scope: u64, n: usize, value: impl Fn(usize) -> FeelValue) -> Event {
    let variables: BTreeMap<String, FeelValue> =
        (0..n).map(|i| (format!("v{i}"), value(i))).collect();
    Event::ScopedVariablesUpdated {
        instance_key: scope,
        scope_key: scope,
        variables,
    }
}

/// A server over a file-backed read model (so it has a read pool), with
/// `n` variables in each of three scopes whose values alternate between the
/// string `"0042"` and the number `42`.
fn file_backed_server(n: usize) -> (ServerImpl, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let shard = Arc::new(
        readstore::ReadStore::open(Some(&dir.path().join("read-model.sqlite"))).expect("store"),
    );
    for scope in [1000u64, 1001, 1002] {
        shard
            .export(&[&vars(scope, n, |i| {
                if i % 2 == 0 {
                    FeelValue::Str("0042".into())
                } else {
                    FeelValue::Int(42)
                }
            })])
            .expect("export");
    }
    let server = ServerImpl {
        store: Arc::new(readstore::ReadModel::from_shards(vec![(0, shard)])),
        ..ServerImpl::default()
    };
    (server, dir)
}

/// A value search with a residual (`isTruncated` is decided in memory), so
/// it reaches the residual hook; a bare `$in` is decided by SQL alone.
fn value_query(limit: u64) -> models::VariableSearchQuery {
    serde_json::from_value(json!({
        "filter": { "value": { "$in": ["\"0042\"", "42"] }, "isTruncated": false },
        "page": { "limit": limit }
    }))
    .expect("query")
}

fn params() -> models::SearchVariablesQueryParams {
    serde_json::from_value(json!({})).expect("params")
}

/// A variable search runs on a blocking worker, never on the Tokio worker
/// driving the request.
#[tokio::test(flavor = "current_thread")]
async fn variable_search_runs_off_the_tokio_worker() {
    let (server, _dir) = file_backed_server(3);
    let me = std::thread::current().id();
    let q = Some(value_query(2));
    let p = params();
    let (search, tick) = tokio::join!(server.search_variables_impl(&p, &q), async {
        tokio::task::yield_now().await;
        true
    });
    assert!(tick);
    match search {
        Ok(apis::variable::SearchVariablesResponse::Status200_TheVariableSearchResult(r)) => {
            assert_eq!(r.items.len(), 2);
        }
        other => panic!("{other:?}"),
    }
    let threads = SEARCH_THREADS.lock().unwrap_or_else(|e| e.into_inner());
    assert!(!threads.is_empty());
    assert!(!threads.contains(&me), "search ran on the Tokio worker");
}

/// Value searches held open inside their residual check (each holding a
/// read-pool connection) leave `jobs/search` and `user-tasks/search` able to
/// complete, and finish once released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_value_search_does_not_block_other_searches() {
    let _serial = HOLDERS.lock().await;
    let (server, _dir) = file_backed_server(20);
    PARKED.store(0, Ordering::SeqCst);
    set_hold(true);
    let _release = Release;
    // More searches than permits: the extra ones queue for a permit and
    // hold no connection.
    let held: Vec<_> = (0..variable_search_concurrency() + 3)
        .map(|_| {
            let server = server.clone();
            tokio::spawn(async move {
                server
                    .search_variables_impl(&params(), &Some(value_query(2)))
                    .await
            })
        })
        .collect();
    let parked = async {
        while PARKED.load(Ordering::SeqCst) < variable_search_concurrency() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), parked)
        .await
        .expect("the value searches reach their residual check");

    let jobs = tokio::time::timeout(Duration::from_secs(20), server.search_jobs_impl(&None))
        .await
        .expect("jobs/search completes while value searches are held");
    assert!(matches!(
        jobs,
        Ok(apis::job::SearchJobsResponse::Status200_TheJobSearchResult(
            _
        ))
    ));
    let tasks = tokio::time::timeout(
        Duration::from_secs(20),
        server.search_user_tasks_impl(&None),
    )
    .await
    .expect("user-tasks/search completes while value searches are held");
    assert!(matches!(
        tasks,
        Ok(apis::user_task::SearchUserTasksResponse::Status200_TheUserTaskSearchResult(_))
    ));

    set_hold(false);
    for h in held {
        match h.await.expect("task") {
            Ok(apis::variable::SearchVariablesResponse::Status200_TheVariableSearchResult(r)) => {
                assert_eq!(r.items.len(), 2);
                assert_eq!(r.page.total_items, 60);
            }
            other => panic!("{other:?}"),
        }
    }
}

/// A [`ReadStore`] that records the most variable rows any one
/// `variables_matching` call returned.
struct Spy {
    store: ReadStore,
    most: AtomicUsize,
}

impl ReadSource for Spy {
    fn process_instances(&self) -> Vec<ProcessInstanceRow> {
        self.store.process_instances()
    }
    fn process_instance(&self, key: Key) -> Option<ProcessInstanceRow> {
        ReadSource::process_instance(&self.store, key)
    }
    fn instance_count(&self) -> usize {
        ReadSource::instance_count(&self.store)
    }
    fn newest_process_instances(&self, offset: usize, limit: usize) -> Vec<ProcessInstanceRow> {
        ReadSource::newest_process_instances(&self.store, offset, limit)
    }
    fn oldest_process_instances(&self, offset: usize, limit: usize) -> Vec<ProcessInstanceRow> {
        ReadSource::oldest_process_instances(&self.store, offset, limit)
    }
    fn suspended_process_instance_keys(&self) -> Vec<Key> {
        ReadSource::suspended_process_instance_keys(&self.store)
    }
    fn element_instances(&self) -> Vec<ElementInstanceRow> {
        ReadSource::element_instances(&self.store)
    }
    fn jobs(&self) -> Vec<JobRow> {
        ReadSource::jobs(&self.store)
    }
    fn incidents(&self) -> Vec<IncidentRow> {
        ReadSource::incidents(&self.store)
    }
    fn user_tasks(&self) -> Vec<UserTaskRow> {
        ReadSource::user_tasks(&self.store)
    }
    fn variables_matching(&self, pushdown: &VariablePushdown) -> Vec<VariableRow> {
        let rows = ReadSource::variables_matching(&self.store, pushdown);
        self.most.fetch_max(rows.len(), Ordering::SeqCst);
        rows
    }
    fn process_instances_matching(&self, p: &RowPushdown) -> Vec<ProcessInstanceRow> {
        ReadSource::process_instances_matching(&self.store, p)
    }
    fn element_instances_matching(&self, p: &RowPushdown) -> Vec<ElementInstanceRow> {
        ReadSource::element_instances_matching(&self.store, p)
    }
    fn jobs_matching(&self, p: &RowPushdown) -> Vec<JobRow> {
        ReadSource::jobs_matching(&self.store, p)
    }
    fn incidents_matching(&self, p: &RowPushdown) -> Vec<IncidentRow> {
        ReadSource::incidents_matching(&self.store, p)
    }
    fn user_tasks_matching(&self, p: &RowPushdown) -> Vec<UserTaskRow> {
        ReadSource::user_tasks_matching(&self.store, p)
    }
    fn audit_logs_by_keys(&self, keys: &[Key]) -> Vec<AuditLogRow> {
        ReadSource::audit_logs_by_keys(&self.store, keys)
    }
    fn resources_meta_by_keys(&self, keys: &[Key]) -> Vec<ResourceMetaRow> {
        ReadSource::resources_meta_by_keys(&self.store, keys)
    }
    fn form_by_key(&self, key: Key) -> Option<FormRow> {
        ReadSource::form_by_key(&self.store, key)
    }
    fn resource_by_key_meta(&self, key: Key) -> Option<ResourceMetaRow> {
        ReadSource::resource_by_key_meta(&self.store, key)
    }
    fn select_keys(
        &self,
        resource: &ResourceDecl,
        spec: &QuerySpec,
        opts: ReadOptions,
        residual: &mut rq::conn::ResidualFn<'_>,
    ) -> Result<(Page<i64>, QueryStats), ReadModelError> {
        ReadSource::select_keys(&self.store, resource, spec, opts, residual)
    }
}

/// A value-only search with a small page reads the page's rows, never the
/// whole table, for every value operator; and the read scope is honoured
/// the same way.
#[test]
fn a_value_search_with_a_small_page_does_not_load_every_variable() {
    let spy = Spy {
        store: ReadStore::open(None).expect("store"),
        most: AtomicUsize::new(0),
    };
    for scope in [1000u64, 1001, 1002, 1003] {
        spy.store
            .export(&[&vars(scope, 50, |i| FeelValue::Int(i as i64 % 3))])
            .expect("export");
    }
    for filter in [
        json!({ "value": "1" }),
        json!({ "value": { "$eq": "1" } }),
        json!({ "value": { "$in": ["1", "2"] } }),
        json!({ "value": { "$neq": "1" } }),
        json!({ "value": { "$notIn": ["1"] } }),
        json!({ "value": { "$like": "*" } }),
        json!({ "value": { "$exists": true } }),
        json!({ "isTruncated": false }),
    ] {
        for visible in [ReadScope::All, ReadScope::Only(["".to_string()].into())] {
            spy.most.store(0, Ordering::SeqCst);
            let q: models::VariableSearchQuery =
                serde_json::from_value(json!({ "filter": filter, "page": { "limit": 2 } }))
                    .expect("query");
            let (r, _) = variables_layer::search_visible(&spy, true, Some(&q), &visible)
                .expect("search")
                .unwrap_or_else(|| panic!("{filter} deferred to the in-memory pipeline"));
            assert_eq!(r.items.len(), 2, "{filter}");
            assert!(
                spy.most.load(Ordering::SeqCst) <= 2,
                "{filter} read {} rows at once",
                spy.most.load(Ordering::SeqCst)
            );
        }
    }
}
