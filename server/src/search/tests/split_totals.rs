//! ADR 0075, Q4: a total has an allowance of its own over the files of a split
//! store. When it runs out the search still answers, with a lower bound.

use nanobpmn_engine_core::Value as FeelValue;
use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_engine_core::{Event, IncidentKind};
use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::conn::ResidualFn;
use nanobpmn_read_model::query::{
    Allowance, Page, QuerySpec, QueryStats, ReadModelError, ReadOptions, ResourceDecl,
};
use nanobpmn_search::process_instance::{PageError, search_process_instances_visible};
use serde_json::json;

use super::{audit_logs_layer, incidents_layer, layer, user_tasks_layer, variables_layer};

const INSTANCES: u64 = 4;

/// A store whose totals may read `rows` rows from its files.
struct Counting {
    store: ReadStore,
    rows: usize,
}

struct Hooked<'a>(&'a Counting);

impl std::ops::Deref for Hooked<'_> {
    type Target = ReadStore;
    fn deref(&self) -> &ReadStore {
        &self.0.store
    }
}

impl Hooked<'_> {
    fn select_keys(
        &self,
        resource: &ResourceDecl,
        spec: &QuerySpec,
        mut opts: ReadOptions,
        residual: &mut ResidualFn<'_>,
    ) -> Result<(Page<i64>, QueryStats), ReadModelError> {
        if spec.limit == layer::TOTAL_CAP {
            opts.split = Some(Allowance::for_rows(self.0.rows));
        }
        self.0.store.select_keys(resource, spec, opts, residual)
    }
}

nanobpmn_search::impl_read_source!(Counting, |s| Hooked(s));

/// A completed instance with an audit entry, an incident and a user task.
fn events(k: u64) -> Vec<Event> {
    vec![
        Event::CallerAttributed {
            command: "create_instance".to_string(),
            caller: Default::default(),
            records: 1,
        },
        Event::ProcessInstanceCreated {
            instance_key: k,
            process_id: "p".to_string(),
            variables: Default::default(),
            created_at: 5,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 42,
            version: 1,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        },
        Event::IncidentRaised {
            incident_key: 100 + k,
            instance_key: k,
            element_instance_key: 1_000 + k,
            element_id: "t".into(),
            kind: IncidentKind::JobNoRetries,
            redrive: None,
            reason: "boom".into(),
            job_key: None,
            created_at: 6,
        },
        Event::IncidentResolved {
            incident_key: 100 + k,
            instance_key: k,
            job_key: None,
            resolved_at: 7,
            operation_reference: None,
        },
        Event::UserTaskCreated {
            user_task_key: 200 + k,
            instance_key: k,
            element_instance_key: 2_000 + k,
            element_id: "u".into(),
            created_at: 6,
            assignee: None,
            candidate_groups: vec![],
            candidate_users: vec![],
            due_date: None,
            follow_up_date: None,
            priority: 50,
            form_key: None,
            external_form_reference: None,
        },
        Event::UserTaskCompleted {
            user_task_key: 200 + k,
            instance_key: k,
            completed_at: 7,
        },
        Event::ProcessInstanceCompleted { instance_key: k },
    ]
}

fn fill(store: &ReadStore) {
    fill_keys(store, 1..=INSTANCES);
}

fn fill_keys(store: &ReadStore, keys: impl IntoIterator<Item = u64>) {
    let events: Vec<Event> = keys.into_iter().flat_map(events).collect();
    store
        .export(&events.iter().collect::<Vec<_>>())
        .expect("export");
}

fn split(dir: &std::path::Path) -> ReadStore {
    split_keys(dir, 0, 1..=INSTANCES)
}

/// A split store of `partition` whose instances `keys` are all in history files.
fn split_keys(
    dir: &std::path::Path,
    partition: u64,
    keys: impl IntoIterator<Item = u64>,
) -> ReadStore {
    let all: Vec<Event> = keys.into_iter().flat_map(events).collect();
    split_events(dir, partition, &all)
}

/// A split store of `partition` that projected `events`, with every completed
/// instance in a history file of its own.
pub(crate) fn split_events(dir: &std::path::Path, partition: u64, events: &[Event]) -> ReadStore {
    use nano_server_storage::split_history::{LogRange, SplitConfig};
    let store = ReadStore::open_split(
        &dir.join(format!("{partition}.db")),
        SplitConfig {
            batch_units: 1,
            segment_instances: 1,
            partition,
            ..SplitConfig::default()
        },
        LogRange { floor: 0, end: 0 },
        0,
        Box::new(|| Some(u64::MAX)),
    )
    .expect("split store");
    if store.split_rebuilding().expect("state") {
        store.finish_split_rebuild().expect("rebuild");
    }
    store
        .export(&events.iter().collect::<Vec<_>>())
        .expect("export");
    let mut moved = 0;
    loop {
        match store.move_completed().expect("move").moved {
            0 => break,
            n => moved += n,
        }
    }
    assert!(moved > 0, "nothing is in a history file");
    store
}

/// `(rows, total, more)` of a one-row page of each search.
fn pages(s: &Counting) -> [(usize, i64, bool); 3] {
    let page = json!({ "page": { "limit": 1 } });
    let audit = serde_json::from_value(page.clone()).expect("body");
    let incident = serde_json::from_value(page.clone()).expect("body");
    let task = serde_json::from_value(page).expect("body");
    let (a, _) = audit_logs_layer::search(s, Some(&audit))
        .expect("audit log search")
        .expect("on the layer");
    let (i, _) = incidents_layer::search(s, Some(&incident))
        .expect("incident search")
        .expect("on the layer");
    let (t, _) = user_tasks_layer::search(s, Some(&task))
        .expect("user task search")
        .expect("on the layer");
    [
        (
            a.items.len(),
            a.page.total_items,
            a.page.has_more_total_items,
        ),
        (
            i.items.len(),
            i.page.total_items,
            i.page.has_more_total_items,
        ),
        (
            t.items.len(),
            t.page.total_items,
            t.page.has_more_total_items,
        ),
    ]
}

#[test]
fn a_page_is_served_when_the_total_of_a_split_store_runs_out() {
    let dir = std::env::temp_dir().join(format!("nano-4594-totals-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let all = INSTANCES as i64;
    let mut s = Counting {
        store: split(&dir),
        rows: 100_000,
    };
    assert_eq!(pages(&s), [(1, all, false); 3]);
    s.rows = 0;
    assert_eq!(pages(&s), [(1, 1, true); 3]);
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);

    // One table reads no files, so its totals are exact.
    let one = Counting {
        store: ReadStore::open(None).expect("store"),
        rows: 0,
    };
    fill(&one.store);
    assert_eq!(pages(&one), [(1, all, false); 3]);
}

type Action = Box<dyn Fn(&ReadStore) + Send + Sync>;

/// A store where `action` commits right after a page's keys are selected.
struct Racing {
    store: ReadStore,
    action: std::sync::Mutex<Option<Action>>,
}

struct Raced<'a>(&'a Racing);

impl std::ops::Deref for Raced<'_> {
    type Target = ReadStore;
    fn deref(&self) -> &ReadStore {
        &self.0.store
    }
}

impl Raced<'_> {
    fn select_keys(
        &self,
        resource: &ResourceDecl,
        spec: &QuerySpec,
        opts: ReadOptions,
        residual: &mut ResidualFn<'_>,
    ) -> Result<(Page<i64>, QueryStats), ReadModelError> {
        let read = self.0.store.select_keys(resource, spec, opts, residual);
        if spec.limit != layer::TOTAL_CAP
            && let Some(action) = self.0.action.lock().expect("action").take()
        {
            action(&self.0.store);
        }
        read
    }
}

nanobpmn_search::impl_read_source!(Racing, |s| Raced(s));

fn variable(instance: u64, value: i64) -> Event {
    Event::ScopedVariablesUpdated {
        instance_key: instance,
        scope_key: instance,
        variables: [("v".to_string(), FeelValue::Int(value))].into(),
    }
}

/// The values of a search sorted by value, and its total.
fn values(s: &Racing) -> (Vec<String>, i64) {
    let body = serde_json::from_value(json!({
        "filter": { "name": "v" },
        "sort": [{ "field": "value", "order": "ASC" }],
        "page": { "limit": 2 },
    }))
    .expect("body");
    let (page, _) = variables_layer::search(s, true, Some(&body))
        .expect("variable search")
        .expect("on the layer");
    let values = page.items.iter().map(|v| v.value.clone()).collect();
    (values, page.page.total_items)
}

/// Q5: a page of a split store is the rows as they were selected, whatever
/// commits between the selection and the read of the rows.
#[test]
fn a_split_page_is_served_from_the_snapshot_it_was_selected_in() {
    let strings = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let cases: [(&str, Action, Vec<String>); 2] = [
        (
            "update",
            Box::new(|s| {
                s.export(&[&variable(10, 9)]).expect("update");
            }),
            strings(&["2", "9"]),
        ),
        (
            "delete",
            Box::new(|s| {
                s.export(&[
                    &Event::ProcessInstanceCompleted { instance_key: 10 },
                    &Event::ProcessInstanceHistoryDeleted { instance_key: 10 },
                ])
                .expect("delete");
            }),
            strings(&["2"]),
        ),
    ];
    for (name, action, after) in cases {
        let dir = tempfile::tempdir().expect("dir");
        let store = split(dir.path());
        store
            .export(&[
                &events(10)[1],
                &events(20)[1],
                &variable(10, 1),
                &variable(20, 2),
            ])
            .expect("hot rows");
        let s = Racing {
            store,
            action: std::sync::Mutex::new(Some(action)),
        };
        assert_eq!(values(&s), (strings(&["1", "2"]), 2), "{name}: raced");
        assert!(
            s.action.lock().expect("action").is_none(),
            "{name}: no race"
        );
        // The snapshot ends with its request.
        let total = after.len() as i64;
        assert_eq!(values(&s), (after, total), "{name}: afterwards");
    }
}

/// An unfiltered offset page of instances, in key order.
fn instances(
    s: &impl nanobpmn_search::source::ReadSource,
    order: &str,
    from: usize,
    limit: usize,
) -> Result<Vec<String>, PageError> {
    let body = serde_json::from_value(json!({
        "sort": [{ "field": "processInstanceKey", "order": order }],
        "page": { "from": from, "limit": limit },
    }))
    .expect("body");
    search_process_instances_visible(s, Some(&body), &ReadScope::All).map(|r| {
        r.items
            .into_iter()
            .map(|i| i.process_instance_key.to_string())
            .collect()
    })
}

/// Offset paging over split shards gives the pages one table per shard does,
/// over the whole unsigned key range.
#[test]
fn offset_pages_of_split_shards_are_those_of_whole_ones() {
    use nano_server_storage::readstore::ReadModel;
    // The keys of this partition are negative in SQLite.
    const HIGH: u64 = 4096;
    let key = |partition: u64, k: u64| (partition << nanobpmn_engine_core::LOCAL_BITS) | k;
    assert!(key(HIGH, 1).cast_signed() < 0);
    let dir = tempfile::tempdir().expect("dir");
    let shards = |split: bool| {
        let shard = |partition: u64| {
            let old = [key(partition, 1), key(partition, 3)];
            let store = if split {
                split_keys(dir.path(), partition, old)
            } else {
                let store = ReadStore::open(None).expect("store");
                fill_keys(&store, old);
                store
            };
            store
                .export(&[&events(key(partition, 2))[1]])
                .expect("hot row");
            (partition, std::sync::Arc::new(store))
        };
        ReadModel::from_shards(vec![shard(0), shard(HIGH)])
    };
    let (split, whole) = (shards(true), shards(false));
    let mut all: Vec<String> = [0, HIGH]
        .iter()
        .flat_map(|p| (1..=3).map(move |k| key(*p, k).to_string()))
        .collect();
    for order in ["ASC", "DESC"] {
        for from in 0..=7 {
            for limit in [1, 2, 6] {
                let want: Vec<String> = all.iter().skip(from).take(limit).cloned().collect();
                for s in [&split, &whole] {
                    let got =
                        instances(&crate::ServerReadSource(s), order, from, limit).expect("page");
                    assert_eq!(got, want, "{order} {from} {limit}");
                }
            }
        }
        all.reverse();
    }
}

/// The skipped rows of an offset page are charged to the request.
struct Bounded(ReadStore);

struct Charged<'a>(&'a Bounded);

impl std::ops::Deref for Charged<'_> {
    type Target = ReadStore;
    fn deref(&self) -> &ReadStore {
        &self.0.0
    }
}

impl Charged<'_> {
    fn select_keys(
        &self,
        resource: &ResourceDecl,
        spec: &QuerySpec,
        mut opts: ReadOptions,
        residual: &mut ResidualFn<'_>,
    ) -> Result<(Page<i64>, QueryStats), ReadModelError> {
        assert!(opts.split.is_some(), "a read of the files has an allowance");
        opts.split = Some(Allowance::for_rows(20));
        self.0.0.select_keys(resource, spec, opts, residual)
    }
}

nanobpmn_search::impl_read_source!(Bounded, |s| Charged(s));

#[test]
fn an_offset_page_too_deep_for_its_allowance_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let s = Bounded(split_keys(dir.path(), 0, 1..=40));
    assert_eq!(instances(&s, "DESC", 0, 1).expect("first page"), ["40"]);
    let e = instances(&s, "DESC", 38, 1).expect_err("a walk of the history");
    assert!(e.is_client_error(), "{e:?}");
    assert!(e.detail().contains("too deep"), "{}", e.detail());
}

/// A page in any order no range helps with has candidates in every file.
#[test]
fn a_sorted_page_over_its_allowance_is_refused_not_searched_in_memory() {
    use nanobpmn_read_model::query::Sort;
    use nanobpmn_read_model::query::resources::process::PROCESS_INSTANCES;

    let page = |s: &Bounded| {
        let spec = QuerySpec {
            sort: vec![Sort {
                field: "processDefinitionId".into(),
                descending: false,
            }],
            limit: 1,
            ..QuerySpec::default()
        };
        crate::search::process::process_key_page(s, "test", &PROCESS_INSTANCES, spec, None)
    };
    let dir = tempfile::tempdir().expect("dir");
    let few = page(&Bounded(split_keys(dir.path(), 0, 1..=5)))
        .ok()
        .flatten();
    assert_eq!(few.expect("a page").keys, [1]);
    let dir = tempfile::tempdir().expect("dir");
    let many = page(&Bounded(split_keys(dir.path(), 0, 1..=40)));
    assert!(many.err().expect("over its allowance").is_client_error());
}
