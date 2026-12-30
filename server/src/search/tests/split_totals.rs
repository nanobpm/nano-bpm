//! ADR 0075, Q4: a total has an allowance of its own over the files of a split
//! store. When it runs out the search still answers, with a lower bound.

use nanobpmn_engine_core::{Event, IncidentKind};
use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::conn::ResidualFn;
use nanobpmn_read_model::query::{
    Allowance, Page, QuerySpec, QueryStats, ReadModelError, ReadOptions, ResourceDecl,
};
use serde_json::json;

use super::{audit_logs_layer, incidents_layer, layer, user_tasks_layer};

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
    let events: Vec<Event> = (1..=INSTANCES).flat_map(events).collect();
    store
        .export(&events.iter().collect::<Vec<_>>())
        .expect("export");
}

fn split(dir: &std::path::Path) -> ReadStore {
    use nano_server_storage::split_history::{LogRange, SplitConfig};
    let store = ReadStore::open_split(
        &dir.join("0.db"),
        SplitConfig {
            batch_units: 1,
            segment_instances: 1,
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
    fill(&store);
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
