//! Q1 to Q5 of ADR 0075: a search over the hot store and the history answers
//! what one store would. The one store is `plain`, which projected the same log.

use std::path::Path;

use rusqlite::{Connection, OptionalExtension};

use super::*;
use crate::query::conn::ReadPool;
use crate::query::resources::FAMILIES;
use crate::query::resources::agent_wait::agents_for_element_keys;
use crate::query::resources::decisions::DECISION_INSTANCES;
use crate::query::resources::element_instances::ELEMENT_INSTANCES;
use crate::query::resources::jobs::JOBS;
use crate::query::resources::message_subscriptions::{
    CORRELATED_MESSAGE_SUBSCRIPTIONS, CorrelationOrder, SubscriptionOrder, SubscriptionWalk,
    correlation_definitions, correlations_in_order, correlations_in_order_visible,
    correlations_visible, latest_settled_correlations, settled_correlations_in_order,
};
use crate::query::resources::process::PROCESS_INSTANCES;
use crate::query::testing::is_rowid_alias;
use crate::query::{
    Allowance, ColumnType, Cursor, MixedArms, Op, Page, PageDirection, Predicate, QuerySpec,
    QueryStats, ReadModelError, ReadOptions, ResourceDecl, RowBudget, Sort, Value as Sql,
    count_matching, count_matching_capped, count_matching_capped_within, select_page,
};
use crate::store::PROCESS_INSTANCE_HISTORY_TABLES;

const LARGE: RowBudget = RowBudget(100_000);

fn opts(budget: RowBudget) -> ReadOptions {
    ReadOptions {
        budget,
        explain: false,
        split: None,
    }
}

/// One instance per segment.
fn narrow() -> Rig {
    Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 1,
        ..SplitConfig::default()
    })
}

fn by(field: &str, descending: bool) -> Vec<Sort> {
    vec![Sort {
        field: field.to_string(),
        descending,
    }]
}

fn job(instance: Key, job_key: Key) -> Event {
    Event::JobCreated {
        job_key,
        instance_key: instance,
        element_instance_key: instance + 1,
        element_id: "work".into(),
        job_type: format!("t{}", job_key % 3),
        created_at: 100 - job_key % 7,
        priority: 0,
        retries: 3,
        secret_provenance: Default::default(),
    }
}

fn decided(instance: Key, evaluation: Key) -> Event {
    let decision = |id: &str| nanobpmn_engine_core::dmn::EvaluatedDecision {
        decision_id: id.to_string(),
        decision_name: id.to_string(),
        decision_type: nanobpmn_engine_core::dmn::DecisionType::LiteralExpression,
        decision_output: Value::Int(1),
        evaluated_inputs: Vec::new(),
        matched_rules: Vec::new(),
        decision_key: 77,
        decision_version: 1,
    };
    Event::DecisionEvaluated {
        instance_key: instance,
        element_instance_key: instance + 1,
        element_id: "decide".into(),
        decision_key: 77,
        decision_id: "d".to_string(),
        decision_output: Value::Int(1),
        evaluated_decisions: vec![decision("d1"), decision("d2")],
        evaluated_at: 50 + evaluation % 5,
        decision_evaluation_key: evaluation,
        failure: None,
        decision_requirements_key: 78,
        decision_requirements_id: "drg".to_string(),
    }
}

/// An instance with a row in most history tables, complete.
fn rich(k: Key) -> Vec<Event> {
    let element = |element_instance_key| Event::ElementActivated {
        instance_key: k,
        element_instance_key,
        element_id: "work".into(),
        scope: 0,
    };
    vec![
        created(k, None),
        element(k + 1),
        job(k, k + 2),
        // Not in the order of the instances.
        job(k, 10_000 - k),
        // An open and a closed job: two partial indexes.
        Event::JobCompleted {
            job_key: k + 2,
            instance_key: k,
            created_at: 0,
            job_type: String::new(),
            worker: None,
            completed_at: 60,
            deadline: None,
        },
        Event::UserTaskCreated {
            user_task_key: k + 3,
            instance_key: k,
            element_instance_key: k + 1,
            element_id: "work".into(),
            created_at: 40 - k % 9,
            assignee: Some(format!("u{}", k % 2)),
            candidate_groups: Vec::new(),
            candidate_users: Vec::new(),
            due_date: None,
            follow_up_date: None,
            priority: 50,
            form_key: None,
            external_form_reference: None,
        },
        decided(k, k + 4),
        updated(k, (k % 4) as i64),
        Event::ElementCompleted {
            instance_key: k,
            element_instance_key: k + 1,
            element_id: "work".into(),
            ended_at: 0,
        },
        completed(k),
    ]
}

/// The message that started instance `k`: a correlation of the instance's own.
fn started_by_message(k: Key) -> Event {
    Event::MessageStartEventCorrelated {
        message_key: compose_key(0, 5_000 + k),
        subscription_key: 0,
        process_definition_key: 42,
        process_id: "p".into(),
        instance_key: k,
        element_id: "start".into(),
        message_name: "m".into(),
        correlation_key: "c".into(),
        lock_partition: None,
    }
}

/// Every search resource whose rows can be in the history.
fn placed_resources() -> impl Iterator<Item = &'static ResourceDecl> {
    FAMILIES.iter().flat_map(|f| f.resources).filter(|r| {
        PROCESS_INSTANCE_HISTORY_TABLES
            .iter()
            .any(|(t, _)| *t == r.table)
    })
}

fn page(
    store: &ReadStore,
    resource: &ResourceDecl,
    spec: &QuerySpec,
    budget: RowBudget,
) -> Result<(Page<i64>, QueryStats), ReadModelError> {
    store.select_keys(resource, spec, opts(budget), &mut |_, _, _| Ok(true))
}

/// All pages from one end to the other, as keys, and what each says about more.
fn walk(store: &ReadStore, resource: &ResourceDecl, spec: &QuerySpec) -> Vec<(Vec<Cursor>, bool)> {
    let mut spec = spec.clone();
    let mut out = Vec::new();
    loop {
        let (p, _) = page(store, resource, &spec, LARGE)
            .unwrap_or_else(|e| panic!("{} {spec:?}: {e}", resource.name));
        let next = match spec.direction {
            PageDirection::After => p.last,
            PageDirection::Before => p.first,
        };
        out.push((p.rows, p.has_more));
        assert!(out.len() < 1_000, "the walk does not end");
        if !p.has_more {
            return out;
        }
        spec.cursor = next;
    }
}

fn total(store: &ReadStore, resource: &ResourceDecl, p: &[Predicate]) -> u64 {
    store
        .with_read_conn(|c| count_matching(c, resource, p))
        .unwrap()
}

/// The filters to try on `resource`: none, and each comparison of an integer
/// column with a value some row has.
fn filters(plain: &ReadStore, resource: &ResourceDecl) -> Vec<Vec<Predicate>> {
    let conn = plain.conn.lock().unwrap();
    let mut out = vec![Vec::new()];
    for f in resource.fields.iter().filter(|f| f.ty != ColumnType::Text) {
        let value: Option<i64> = conn
            .query_row(
                &format!(
                    "SELECT {c} FROM {t} WHERE {c} IS NOT NULL ORDER BY {c} \
                     LIMIT 1 OFFSET (SELECT COUNT({c}) / 2 FROM {t})",
                    c = f.column,
                    t = resource.table
                ),
                [],
                |r| r.get(0),
            )
            .ok();
        let Some(v) = value else { continue };
        for op in [Op::Eq, Op::Lt, Op::Gte] {
            if f.ops.contains(&op) {
                out.push(vec![Predicate::new(f.name, op, vec![Sql::Int(v)])]);
            }
        }
        // Values of several partial indexes, which are read in one arm each.
        let guards = resource.guards.iter().filter(|g| g.field == f.name);
        let mixed: Vec<Sql> = guards
            .filter(|g| g.mixed != MixedArms::Whole)
            .flat_map(|g| g.values.iter().map(|v| Sql::Int(*v)))
            .collect();
        if !mixed.is_empty() {
            out.push(vec![Predicate::new(f.name, Op::In, mixed)]);
        }
    }
    out
}

/// Every resource answers every sort, filter, direction, page and total like
/// the unsplit store.
fn agree(rig: &Rig, context: &str) {
    let plain = plain(&rig.log);
    for resource in placed_resources() {
        let mut sorts = vec![Vec::new()];
        for f in resource.fields.iter().filter(|f| f.sortable) {
            sorts.extend([by(f.name, false), by(f.name, true)]);
        }
        for predicates in filters(&plain, resource) {
            let context = format!("{context}: {} {predicates:?}", resource.name);
            let n = total(&plain, resource, &predicates);
            assert_eq!(total(rig.store(), resource, &predicates), n, "{context}");
            for cap in [1, n, n + 1] {
                let count = |s: &ReadStore| {
                    s.with_read_conn(|c| count_matching_capped(c, resource, &predicates, cap))
                        .unwrap()
                };
                assert_eq!(count(rig.store()), count(&plain), "{context} cap {cap}");
            }
            // With a filter, the default order and the order of that column.
            let filtered = predicates.first().map(|p| p.field.clone());
            let of_filter = |sort: &&Vec<Sort>| match (&filtered, sort.first()) {
                (Some(f), Some(s)) => *f == s.field,
                _ => true,
            };
            let limit = if filtered.is_some() { 5 } else { 2 };
            for sort in sorts.iter().filter(of_filter) {
                for direction in [PageDirection::After, PageDirection::Before] {
                    let spec = QuerySpec {
                        predicates: predicates.clone(),
                        sort: sort.clone(),
                        cursor: None,
                        direction,
                        limit,
                    };
                    assert_eq!(
                        walk(rig.store(), resource, &spec),
                        walk(&plain, resource, &spec),
                        "{context} {sort:?} {direction:?}"
                    );
                }
            }
        }
    }
}

fn keys_of(store: &ReadStore, resource: &ResourceDecl, spec: &QuerySpec) -> Vec<i64> {
    page(store, resource, spec, LARGE).unwrap().0.items
}

/// The placement suite: the same rows, wherever each instance is.
#[test]
fn every_search_answers_like_one_store_wherever_the_rows_are() {
    for segment_instances in [1, 3] {
        let mut rig = Rig::with(SplitConfig {
            batch_units: 2,
            segment_instances,
            ..SplitConfig::default()
        });
        for k in [30, 10, 50] {
            rig.push(rich(k));
        }
        agree(&rig, "all hot");
        rig.store().move_completed().unwrap();
        agree(&rig, "some moved");
        rig.drain();
        agree(&rig, "all moved");
        rig.push(rich(20));
        rig.push([created(40, None), job(40, 42)]);
        agree(&rig, "history, completed and running");
        // One comes back, and the copy in the history no longer counts.
        rig.push([updated(10, 99)]);
        agree(&rig, "one changed");
        rig.drain();
        rig.push([deleted(30)]);
        agree(&rig, "one deleted");
        rig.drain();
        agree(&rig, "all moved again");
        rig.crash();
        agree(&rig, "opened again");
    }
}

/// The race suite: a search at every step of a move, and one whose snapshot is
/// older than the step.
#[test]
fn a_search_at_every_step_of_a_move_sees_each_row_once() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 2,
        ..SplitConfig::default()
    });
    for k in [10, 20, 30] {
        rig.push(rich(k));
    }
    rig.drain();
    rig.push([updated(10, 7)]);
    rig.push(rich(40));
    let all = |s: &ReadStore| {
        let spec = QuerySpec {
            limit: 100,
            ..QuerySpec::default()
        };
        let n = total(s, &JOBS, &[]);
        (
            keys_of(s, &PROCESS_INSTANCES, &spec),
            keys_of(s, &JOBS, &spec),
            n,
        )
    };
    let want = all(&plain(&rig.log));
    let store = Arc::downgrade(rig.store());
    let steps = Arc::new(AtomicUsize::new(0));
    let count = steps.clone();
    let seen = want.clone();
    rig.on_step(move |name| {
        let store = store.upgrade().unwrap();
        assert_eq!(all(&store), seen, "at {name}");
        count.fetch_add(1, Ordering::Relaxed);
    });
    // A request that began before the move, read after each of its batches.
    let before = rig.store().read_conn();
    let old = |c: &Connection| {
        (
            count_matching(c, &PROCESS_INSTANCES, &[]).unwrap(),
            count_matching(c, &JOBS, &[]).unwrap(),
        )
    };
    let had = old(&before);
    while rig.store().move_completed().unwrap().moved > 0 {
        assert_eq!(old(&before), had, "an older snapshot");
    }
    drop(before);
    rig.no_hook();
    assert!(steps.load(Ordering::Relaxed) > 5);
    agree(&rig, "after the race");
}

/// Walks of all pages that begin again at their end, over instances of which
/// only `unchanged` keep all their rows.
struct Walks {
    walks: Vec<(&'static ResourceDecl, QuerySpec, Vec<i64>)>,
    unchanged: Vec<Key>,
    /// Walks that reached their end, and pages a rebuild refused.
    ended: usize,
    refused: usize,
}

impl Walks {
    fn new(unchanged: &[Key]) -> Self {
        let orders = [
            (&PROCESS_INSTANCES, Vec::new(), PageDirection::After),
            (
                &PROCESS_INSTANCES,
                by("startDate", true),
                PageDirection::After,
            ),
            (&PROCESS_INSTANCES, Vec::new(), PageDirection::Before),
            (&JOBS, Vec::new(), PageDirection::After),
            (&JOBS, by("jobKey", true), PageDirection::After),
        ];
        let walks = orders.into_iter().map(|(resource, sort, direction)| {
            let spec = QuerySpec {
                sort,
                direction,
                limit: 3,
                ..QuerySpec::default()
            };
            (resource, spec, Vec::new())
        });
        Self {
            walks: walks.collect(),
            unchanged: unchanged.to_vec(),
            ended: 0,
            refused: 0,
        }
    }

    /// Reads the next page of every walk. A rebuild may refuse it, and then the
    /// walk goes on from the same cursor.
    fn next_pages(
        &mut self,
        context: &str,
        read: impl Fn(&ResourceDecl, &QuerySpec) -> Result<Page<i64>, ReadModelError>,
    ) {
        for (resource, spec, seen) in &mut self.walks {
            let p = match read(resource, spec) {
                Ok(p) => p,
                Err(e) if format!("{e:?}").contains("Rebuilding") => {
                    self.refused += 1;
                    continue;
                }
                Err(e) => panic!("{context}: {} {spec:?}: {e}", resource.name),
            };
            seen.extend(p.items);
            assert!(seen.len() < 1_000, "{context}: the walk does not end");
            spec.cursor = match spec.direction {
                PageDirection::After => p.last,
                PageDirection::Before => p.first,
            };
            if p.has_more {
                continue;
            }
            spec.cursor = None;
            let mut seen = std::mem::take(seen);
            seen.sort_unstable();
            let n = seen.len();
            seen.dedup();
            let context = format!("{context}: {} {spec:?}: {seen:?}", resource.name);
            assert_eq!(seen.len(), n, "a row twice: {context}");
            for k in &self.unchanged {
                let rows = if resource.table == JOBS.table {
                    vec![k + 2, 10_000 - k]
                } else {
                    vec![*k]
                };
                for row in rows {
                    let found = seen.binary_search(&(row as i64)).is_ok();
                    assert!(found, "{row} is missing: {context}");
                }
            }
            self.ended += 1;
        }
    }

    fn next_pages_of(&mut self, context: &str, store: &ReadStore) {
        self.next_pages(context, |r, spec| page(store, r, spec, LARGE).map(|p| p.0));
    }
}

/// What the writer of the race tests does to a store, one after another:
/// amendments, deletions, moves and wipes. `log` is what the store projected.
fn race(store: &ReadStore, log: &mut Vec<Event>, mut between: impl FnMut(&str)) {
    let export = |events: &[Event]| {
        let events: Vec<&Event> = events.iter().collect();
        store.export_at_time(None, &events, 1_000).unwrap();
    };
    for (round, gone) in [30, 60, 90].into_iter().enumerate() {
        let mut change = |events: Vec<Event>, between: &mut dyn FnMut(&str)| {
            export(&events);
            log.extend(events);
            between("a change");
        };
        change(vec![updated(20, 100 + round as i64)], &mut between);
        while store.move_completed().unwrap().moved > 0 {}
        between("a move");
        change(vec![deleted(gone)], &mut between);
        change(vec![updated(70, 200 + round as i64)], &mut between);
        // The deletion is applied to the files, or still waits for that.
        if round % 2 == 0 {
            while store.move_completed().unwrap().moved > 0 {}
            between("a move");
        }
        store.set_split_log_range(LogRange {
            floor: 0,
            end: log.len() as u64,
        });
        store.reset().unwrap();
        between("a wipe");
        store.begin_split_rebuild().unwrap();
        for events in log.chunks(20) {
            export(events);
            between("a part of the replay");
        }
        store.finish_split_rebuild().unwrap();
        between("a rebuild");
    }
    while store.move_completed().unwrap().moved > 0 {}
    between("the last move");
}

/// Twelve instances in the history, three in each file, and those that
/// [`race`] leaves alone.
fn before_the_race() -> (Rig, Vec<Key>) {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 2,
        segment_instances: 3,
        ..SplitConfig::default()
    });
    for k in 1..=12 {
        rig.push(rich(k * 10));
    }
    rig.drain();
    let unchanged = (1..=12).map(|k| k * 10);
    let unchanged = unchanged.filter(|k| ![20, 30, 60, 70, 90].contains(k));
    (rig, unchanged.collect())
}

/// The race suite: walks of all pages go on by one page at every step of the
/// mover, and after every amendment, deletion, wipe and part of a replay. A
/// request that began before such a change is read after it.
#[test]
fn walks_across_moves_changes_and_wipes_return_each_unchanged_row_once() {
    let (mut rig, unchanged) = before_the_race();
    let walks = Arc::new(Mutex::new(Walks::new(&unchanged)));
    let steps = Arc::new(AtomicUsize::new(0));
    let (store, at_step, count) = (Arc::downgrade(rig.store()), walks.clone(), steps.clone());
    rig.on_step(move |name| {
        let store = store.upgrade().unwrap();
        at_step.lock().unwrap().next_pages_of(name, &store);
        count.fetch_add(1, Ordering::Relaxed);
    });
    let mut log = std::mem::take(&mut rig.log);
    let store = rig.store().clone();
    let mut held = Some(store.read_conn());
    race(&store, &mut log, |change| {
        walks.lock().unwrap().next_pages_of(change, &store);
        if let Some(conn) = held.take() {
            let mut old = Walks::new(&unchanged);
            let all = old.walks.len();
            for _ in 0..10 {
                old.next_pages(&format!("a request from before {change}"), |r, spec| {
                    select_page(
                        &conn,
                        r,
                        spec,
                        opts(LARGE),
                        |_, _, _| Ok(true),
                        |_, keys| Ok(keys.to_vec()),
                    )
                    .map(|p| p.0)
                });
            }
            // One from within a rebuild is refused to its end.
            assert!(old.ended >= all || old.refused == all * 10, "{change}");
        }
        held = Some(store.read_conn());
    });
    drop(held);
    rig.no_hook();
    rig.log = log;
    let walks = walks.lock().unwrap();
    assert!(steps.load(Ordering::Relaxed) > 20);
    assert!(walks.ended > 20, "{}", walks.ended);
    assert!(walks.refused > 0, "no page met a rebuild");
    agree(&rig, "after the race");
}

/// The same with the walks on threads of their own, so that a change can also
/// commit while a page is between two files.
#[test]
fn walks_on_other_threads_return_each_unchanged_row_once() {
    let (mut rig, unchanged) = before_the_race();
    let mut log = std::mem::take(&mut rig.log);
    let store = rig.store().clone();
    let done = std::sync::atomic::AtomicBool::new(false);
    /// Also when the writer panics: the walks must end.
    struct Done<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Done<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    std::thread::scope(|threads| {
        for _ in 0..3 {
            threads.spawn(|| {
                let mut walks = Walks::new(&unchanged);
                while !done.load(Ordering::Acquire) {
                    walks.next_pages_of("during the race", &store);
                }
                // Every walk ends at least once.
                for _ in 0..10 {
                    walks.next_pages_of("after the race", &store);
                }
                assert!(walks.ended >= walks.walks.len());
            });
        }
        let _done = Done(&done);
        race(&store, &mut log, |_| {});
    });
    rig.log = log;
    agree(&rig, "after the race");
}

/// A negated filter is read through its few matches in every store of a
/// request (#4180), and through the ordinary order where they are many or the
/// segment is a view for an older reader.
#[test]
fn a_negated_filter_answers_like_one_store() {
    let mut rig = narrow();
    for k in 1..=6 {
        rig.push(rich(k * 10));
    }
    let not = |field: &str, v: Sql| vec![Predicate::new(field, Op::Neq, vec![v])];
    let filters = [
        not("type", Sql::Text("t1".into())),
        not("type", Sql::Text("none".into())),
        not("state", Sql::Int(0)),
    ];
    let check = |rig: &Rig, context: &str| {
        let one = plain(&rig.log);
        for predicates in &filters {
            let n = total(&one, &JOBS, predicates);
            assert!(n > 0);
            assert_eq!(total(rig.store(), &JOBS, predicates), n, "{context}");
            for direction in [PageDirection::After, PageDirection::Before] {
                let spec = QuerySpec {
                    predicates: predicates.clone(),
                    direction,
                    limit: 2,
                    ..QuerySpec::default()
                };
                assert_eq!(
                    walk(rig.store(), &JOBS, &spec),
                    walk(&one, &JOBS, &spec),
                    "{context} {spec:?}"
                );
            }
        }
    };
    check(&rig, "all hot");
    rig.store().move_completed().unwrap();
    check(&rig, "some moved");
    rig.drain();
    check(&rig, "all moved");
    // A deletion the files do not have yet: the segment is read as a view.
    rig.push([deleted(30)]);
    check(&rig, "one deleted");

    let spec = QuerySpec {
        predicates: filters[0].clone(),
        limit: 2,
        ..QuerySpec::default()
    };
    let explained = ReadOptions {
        explain: true,
        ..opts(LARGE)
    };
    let (_, stats) = rig
        .store()
        .select_keys(&JOBS, &spec, explained, &mut |_, _, _| Ok(true))
        .unwrap();
    let plan = stats.plan.join("\n");
    assert!(
        plan.contains("UNION ALL"),
        "not through its matches: {plan}"
    );
    // The probes are paid for too.
    let (_, _, spent) = rig
        .store()
        .with_read_conn(|c| {
            crate::query::count_matching_capped_steps(c, &JOBS, &filters[0], 100, 1 << 30)
        })
        .unwrap();
    assert!(spent > 0);
}

/// A sparse negated filter (#4180), and a presence floor whose trial in the
/// ordinary order finds too few rows (#5072), are read through their matches in
/// the hot store and in a segment, each by its own choice, all paid from the
/// one allowance (Q4).
#[test]
fn a_sparse_filter_drives_every_store_from_one_allowance() {
    let mut rig = narrow();
    for k in [30_000_u64, 60_000] {
        rig.log.push(created(k, None));
        // In each table all rows but the last two are of the one excluded kind:
        // type `t1`, and a decision without a version.
        rig.log.extend((0..1_500).map(|i| job(k, k + 1 + 3 * i)));
        rig.log.extend([job(k, k + 9_002), job(k, k + 9_003)]);
        let mut bulk = decided(k, k + 1);
        if let Event::DecisionEvaluated {
            evaluated_decisions: all,
            ..
        } = &mut bulk
        {
            all.truncate(1);
            all[0].decision_version = 0;
            *all = vec![all[0].clone(); 1_500];
        }
        rig.log.extend([bulk, decided(k, k + 2)]);
    }
    rig.log.push(completed(30_000));
    rig.catch_up();
    rig.drain();
    assert_eq!(rig.files("segment").len(), 1);
    let one = plain(&rig.log);
    let not = Predicate::new("type", Op::Neq, vec![Sql::Text("t1".into())]);
    let floor = Predicate::new("decisionDefinitionVersion", Op::Gt, vec![Sql::Int(0)]);
    // One driven read per store, after a trial for the floor.
    for (resource, p, statements) in [(&JOBS, not, 2), (&DECISION_INSTANCES, floor, 4)] {
        let spec = QuerySpec {
            predicates: vec![p],
            limit: 10,
            ..QuerySpec::default()
        };
        assert_eq!(total(rig.store(), resource, &spec.predicates), 4);
        assert_eq!(
            keys_of(rig.store(), resource, &spec),
            keys_of(&one, resource, &spec)
        );
        let read = |steps: Option<u64>| {
            let mut opts = ReadOptions {
                explain: true,
                ..opts(RowBudget(10_000))
            };
            if let Some(steps) = steps {
                opts.charge(&QueryStats {
                    vm_steps: crate::query::step_budget::steps_for_rows(10_000) - steps,
                    ..QueryStats::default()
                });
            }
            rig.store()
                .select_keys(resource, &spec, opts, &mut |_, _, _| Ok(true))
        };
        let (_, stats) = read(None).unwrap();
        let plan = stats.plan.join("\n");
        // The key order of the ordinary plan is not walked.
        let by_key = ["(rowid=?)", "(decision_instance_key=?)"];
        assert!(by_key.iter().any(|k| plan.contains(k)), "{plan}");
        assert_eq!(stats.statements, statements);
        assert_eq!(stats.rows_scanned, 4);
        // The reads are paid for: with less there is no page.
        assert!(matches!(
            read(Some(stats.executed_steps() / 2)),
            Err(ReadModelError::RowBudgetExceeded { budget: 10_000 })
        ));
    }
}

/// An allowance with `steps` left for reading and `planning` for choosing how.
fn left(steps: u64, planning: u64) -> Allowance {
    let all = crate::query::step_budget::steps_for_rows(1_000_000);
    let mut left = Allowance::for_rows(1_000_000);
    left.charge(&QueryStats {
        vm_steps: (all - steps) + (all - planning),
        planning_steps: all - planning,
        ..QueryStats::default()
    });
    left
}

/// 4,000 jobs in the hot store and as many in a segment, with the times `set`
/// gives them by key: `key % 30000` counts them in their store.
fn dated(set: &str) -> Rig {
    jobs_in_two_files(4_000, set)
}

/// `n` jobs in the hot store and as many in a segment, like [`dated`].
fn jobs_in_two_files(n: u64, set: &str) -> Rig {
    let mut rig = narrow();
    for k in [30_000_u64, 60_000] {
        rig.log.push(created(k, None));
        rig.log.extend((1..=n).map(|i| job(k, k + i)));
    }
    rig.log.push(completed(30_000));
    rig.catch_up();
    let conn = rig.store().conn.lock().unwrap();
    conn.execute(&format!("UPDATE jobs SET {set}"), []).unwrap();
    drop(conn);
    rig.drain();
    assert_eq!(rig.files("segment").len(), 1);
    rig
}

fn floors(fields: &[&str]) -> Vec<Predicate> {
    let floor = |f: &&str| Predicate::new(*f, Op::Gt, vec![Sql::Int(0)]);
    fields.iter().map(floor).collect()
}

/// A page and a count with just enough steps for their ordinary plan keep them
/// all, although a trial and probes ran before it in each store (#5072).
#[test]
fn choosing_a_plan_leaves_the_budget_of_a_split_read_whole() {
    let all = crate::query::step_budget::steps_for_rows(1_000_000);
    // What the last statement may do unseen by the progress handler.
    let granule = crate::query::step_budget::STEP_GRANULARITY;

    // The page passes 1,500 rows without a time first, so its trial fails.
    let rig = dated("created_at_ms = key % 30000 > 1500");
    let spec = QuerySpec {
        predicates: floors(&["creationTime"]),
        limit: 5,
        ..QuerySpec::default()
    };
    let page = |split| {
        let opts = ReadOptions {
            split: Some(split),
            ..opts(LARGE)
        };
        let store = rig.store();
        store.select_keys(&JOBS, &spec, opts, &mut |_, _, _| Ok(true))
    };
    let (expected, ordinary) = page(left(all, 0)).unwrap();
    assert_eq!((expected.items.len(), ordinary.planning_steps), (5, 0));
    let enough = ordinary.vm_steps + granule;
    let (got, stats) = page(left(enough, enough)).unwrap();
    assert!(stats.planning_steps > 0, "a plan was chosen");
    assert_eq!(got.items, expected.items);
    assert!(page(left(ordinary.vm_steps / 2, all)).is_err());

    // Two floors that most rows pass: neither drives the count.
    let rig = dated("last_update_ms = 1, deadline_ms = 1");
    let both = floors(&["lastUpdateTime", "deadline"]);
    let count = |mut split| {
        let conn = rig.store().read_conn();
        count_matching_capped_within(&conn, &JOBS, &both, 100_000, &mut split).unwrap()
    };
    let (n, capped, ordinary) = count(left(all, 0));
    assert_eq!((n, capped, ordinary.planning_steps), (8_000, false, 0));
    let enough = ordinary.vm_steps + granule;
    let (n, capped, stats) = count(left(enough, enough));
    assert!(stats.planning_steps > 0, "a plan was chosen");
    assert_eq!((n, capped), (8_000, false));
    let (n, capped, _) = count(left(ordinary.vm_steps / 2, all));
    assert!(n < 8_000 && capped, "an incomplete count says so");
}

/// A trial that ends past the budget, unseen by the progress handler, is given
/// up like an interrupted one: a page whose matches fit is read through them,
/// though its ordinary plan does not fit (#5072).
#[test]
fn a_trial_that_ends_over_the_budget_is_no_part_of_the_read() {
    let granule = crate::query::step_budget::STEP_GRANULARITY;
    let all = crate::query::step_budget::steps_for_rows(1_000_000);
    // A walk the progress handler never sees, and one it sees the start of.
    for (jobs, granules) in [(60_u64, 0), (300, 1)] {
        let mut rig = narrow();
        rig.log.push(created(30_000, None));
        rig.log.extend((1..=jobs).map(|i| job(30_000, 30_000 + i)));
        rig.catch_up();
        let conn = rig.store().conn.lock().unwrap();
        let sparse = format!("key = {}", 30_000 + jobs);
        conn.execute(&format!("UPDATE jobs SET created_at_ms = {sparse}"), [])
            .unwrap();
        drop(conn);
        let spec = QuerySpec {
            predicates: floors(&["creationTime"]),
            limit: 50,
            ..QuerySpec::default()
        };
        let page = |split| {
            let opts = ReadOptions {
                split: Some(split),
                ..opts(LARGE)
            };
            let store = rig.store();
            store.select_keys(&JOBS, &spec, opts, &mut |_, _, _| Ok(true))
        };
        let (expected, ordinary) = page(left(all, 0)).unwrap();
        assert_eq!(expected.items.len(), 1);
        assert_eq!(ordinary.vm_steps / granule, granules, "{ordinary:?}");
        let short = ordinary.vm_steps - 1;
        assert!(page(left(short, 0)).is_err(), "the ordinary plan fits");
        let (got, stats) = page(left(short, all)).unwrap();
        assert_eq!(got.items, expected.items);
        // All of the trial is paid from the planning steps.
        assert!(stats.planning_steps >= ordinary.vm_steps, "{stats:?}");
        assert!(stats.executed_steps() <= short, "{stats:?}");
    }
}

/// The planning steps are one allowance for all stores of a request: once they
/// are too few for a probe, the next store is read by the ordinary plan.
#[test]
fn the_stores_of_a_request_share_the_planning_steps() {
    let rig = dated("last_update_ms = 1, deadline_ms = 1");
    let both = floors(&["lastUpdateTime", "deadline"]);
    let all = crate::query::step_budget::steps_for_rows(1_000_000);
    let least = 4 * crate::query::step_budget::STEP_GRANULARITY;
    let mut split = left(all, least);
    let conn = rig.store().read_conn();
    let mut count =
        || count_matching_capped_within(&conn, &JOBS, &both, 100_000, &mut split).unwrap();
    let (n, capped, stats) = count();
    assert_eq!((n, capped), (8_000, false));
    assert!((1..=least).contains(&stats.planning_steps), "{stats:?}");
    let (n, capped, stats) = count();
    assert_eq!((n, capped, stats.planning_steps), (8_000, false, 0));
}

/// A negation with few matches is sought in every file before anything else is
/// tried (#4180): no walk over the excluded rows of one file takes the steps of
/// the next, and it does not depend on the planning steps that are left.
#[test]
fn a_sparse_negation_is_sought_first_in_every_file() {
    let rig = dated("job_type = iif(key % 30000 > 3995, 'rare', 'common')");
    let all = crate::query::step_budget::steps_for_rows(1_000_000);
    let not = vec![Predicate::new(
        "type",
        Op::Neq,
        vec![Sql::Text("common".into())],
    )];
    let want: Vec<i64> = [30_000, 60_000]
        .iter()
        .flat_map(|k| k + 3_996..=k + 4_000)
        .collect();
    // The ordinary plan reads the 1,000-row page within its trial.
    for limit in [50, 1_000] {
        let spec = QuerySpec {
            predicates: not.clone(),
            limit,
            ..QuerySpec::default()
        };
        for planning in [all, 3_000, 0] {
            let opts = ReadOptions {
                split: Some(left(10_000, planning)),
                ..opts(LARGE)
            };
            let store = rig.store();
            let (got, stats) = store
                .select_keys(&JOBS, &spec, opts, &mut |_, _, _| Ok(true))
                .unwrap_or_else(|e| panic!("{limit} rows, {planning} planning steps: {e}"));
            let keys: Vec<i64> = got.rows.iter().map(|c| c.key).collect();
            assert_eq!(keys, want);
            assert_eq!(stats.statements, 2, "one driven read per file");
            assert!(stats.vm_steps < 4_000, "{stats:?}");
        }
    }
    let conn = rig.store().read_conn();
    let mut split = left(10_000, 0);
    let (n, capped, _) = count_matching_capped_within(&conn, &JOBS, &not, 100, &mut split).unwrap();
    assert_eq!((n, capped), (10, false));
}

/// Hundreds of matches behind a long excluded history are still sought when the
/// planning steps are spent: the probe of a negation is then paid from the steps
/// of the read, as it was before those steps existed (#4180).
#[test]
fn a_negation_is_probed_from_the_read_once_planning_is_spent() {
    let rig = jobs_in_two_files(
        20_000,
        "job_type = iif(key % 30000 > 19400, 'rare', 'common')",
    );
    let not = vec![Predicate::new(
        "type",
        Op::Neq,
        vec![Sql::Text("common".into())],
    )];
    let steps = 128_000;
    for planning in [3_000, 0] {
        let spec = QuerySpec {
            predicates: not.clone(),
            limit: 50,
            ..QuerySpec::default()
        };
        let opts = ReadOptions {
            split: Some(left(steps, planning)),
            ..opts(LARGE)
        };
        let store = rig.store();
        let (got, stats) = store
            .select_keys(&JOBS, &spec, opts, &mut |_, _, _| Ok(true))
            .unwrap_or_else(|e| panic!("{planning} planning steps: {e}"));
        let keys: Vec<i64> = got.rows.iter().map(|c| c.key).collect();
        assert_eq!(keys, (49_401..=49_450).collect::<Vec<i64>>());
        assert!(stats.planning_steps <= planning, "{stats:?}");

        let conn = rig.store().read_conn();
        let mut split = left(steps, planning);
        let (n, capped, stats) =
            count_matching_capped_within(&conn, &JOBS, &not, 10_000, &mut split).unwrap();
        assert_eq!((n, capped), (1_200, false));
        assert!(stats.planning_steps <= planning, "{stats:?}");
        // Every step is charged once, to one of the two.
        assert_eq!(split.steps(), steps - stats.executed_steps());
    }

    // A negation most rows pass is probed in vain: that is paid for as well.
    let conn = rig.store().read_conn();
    let dense = vec![Predicate::new(
        "type",
        Op::Neq,
        vec![Sql::Text("rare".into())],
    )];
    let all = crate::query::step_budget::steps_for_rows(1_000_000);
    let count = |mut split| {
        count_matching_capped_within(&conn, &JOBS, &dense, 100_000, &mut split).unwrap()
    };
    let (n, capped, planned) = count(left(all, all));
    assert_eq!((n, capped), (38_800, false));
    let (n, capped, paid) = count(left(all, 0));
    assert_eq!((n, capped, paid.planning_steps), (38_800, false, 0));
    let granule = crate::query::step_budget::STEP_GRANULARITY;
    assert!(planned.planning_steps > granule, "{planned:?}");
    assert!(
        paid.executed_steps() > planned.executed_steps() + granule,
        "{paid:?}"
    );
}

/// A count that cannot pay for a probe does without one: with 100 steps left,
/// that of an empty store is complete (#5072).
#[test]
fn a_count_with_few_steps_left_does_not_probe() {
    let rig = narrow();
    let conn = rig.store().read_conn();
    let both = floors(&["creationTime", "deadline"]);
    let (n, capped, stats) =
        count_matching_capped_within(&conn, &JOBS, &both, 100, &mut left(100, 100)).unwrap();
    assert_eq!((n, capped, stats.planning_steps), (0, false, 0));
    // The same for a filter SQL cannot fully express.
    let mut predicates = floors(&["startDate"]);
    predicates.push(Predicate::new("matcher", Op::Eq, vec![Sql::Int(1)]));
    let spec = QuerySpec {
        predicates,
        ..QuerySpec::default()
    };
    let mut split = left(200, 200);
    let (n, complete, stats) = crate::query::resources::element_instances::count_matched_capped(
        &conn,
        &spec,
        100,
        &mut split,
        &mut |_| true,
    )
    .unwrap();
    assert_eq!((n, complete, stats.planning_steps), (0, true, 0));
}

/// A filter that repeats its values past SQLite's variable limit is counted in
/// a split store too, with a part SQL cannot express or without (#5173).
#[test]
fn a_split_count_takes_repeated_values_past_the_variable_limit() {
    let mut rig = narrow();
    for k in [1_000, 2_000] {
        rig.push(rich(k));
        rig.drain();
    }
    let conn = rig.store().read_conn();
    let count = |copies: usize| {
        let states = (0..3).flat_map(|s| vec![Sql::Int(s); copies]).collect();
        let mut predicates = vec![Predicate::new("state", Op::In, states)];
        let (n, capped, _) = count_matching_capped_within(
            &conn,
            &ELEMENT_INSTANCES,
            &predicates,
            100,
            &mut left(1_000_000, 1_000_000),
        )
        .unwrap();
        assert!(!capped);
        predicates.push(Predicate::new("matcher", Op::Eq, vec![Sql::Int(1)]));
        let spec = QuerySpec {
            predicates,
            ..QuerySpec::default()
        };
        let (matched, complete, _) =
            crate::query::resources::element_instances::count_matched_capped(
                &conn,
                &spec,
                100,
                &mut left(1_000_000, 1_000_000),
                &mut |_| true,
            )
            .unwrap();
        assert!(complete);
        (n, matched)
    };
    assert_eq!(count(1), (2, 2));
    assert_eq!(count(20_000), (2, 2));
}

/// Q3: a full page is no reason to stop.
#[test]
fn overlapping_segments_are_all_read_for_a_full_page() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 2,
        segment_instances: 2,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=1);
    run(&mut rig, 100..=100);
    rig.drain();
    run(&mut rig, 2..=3);
    rig.drain();
    assert_eq!(rig.files("segment").len(), 2);
    let spec = QuerySpec {
        sort: by("processInstanceKey", false),
        limit: 2,
        ..QuerySpec::default()
    };
    assert_eq!(keys_of(rig.store(), &PROCESS_INSTANCES, &spec), [1, 2]);
    // Equal bounds: every instance started at the same time.
    let spec = QuerySpec {
        sort: by("startDate", true),
        limit: 3,
        ..QuerySpec::default()
    };
    assert_eq!(keys_of(rig.store(), &PROCESS_INSTANCES, &spec), [1, 2, 3]);
    // Unknown bounds.
    let conn = rig.store().conn.lock().unwrap();
    conn.execute("DELETE FROM split_ranges", []).unwrap();
    drop(conn);
    rig.crash();
    assert_eq!(keys_of(rig.store(), &PROCESS_INSTANCES, &spec), [1, 2, 3]);
    agree(&rig, "without ranges");
}

/// Q3: an instance range says nothing about job keys.
#[test]
fn a_job_outside_the_instance_range_of_its_segment_is_found() {
    let mut rig = narrow();
    rig.push([created(10, None), job(10, 20), completed(10)]);
    run(&mut rig, 15..=15);
    rig.drain();
    let spec = QuerySpec {
        predicates: vec![Predicate::new("jobKey", Op::Eq, vec![Sql::Int(20)])],
        limit: 5,
        ..QuerySpec::default()
    };
    assert_eq!(keys_of(rig.store(), &JOBS, &spec), [20]);
}

/// Q2: a key the store assigns is never used for two rows.
#[test]
fn a_decision_and_a_correlation_that_moved_do_not_hide_the_next_one() {
    let mut rig = narrow();
    rig.push([created(1, None), decided(1, 5), completed(1)]);
    rig.drain();
    rig.push([created(2, None), decided(2, 6), completed(2)]);
    let all = QuerySpec {
        limit: 10,
        ..QuerySpec::default()
    };
    assert_eq!(keys_of(rig.store(), &DECISION_INSTANCES, &all).len(), 4);
    agree(&rig, "one decision moved");
    rig.drain();
    agree(&rig, "both decisions moved");

    let messages = only_correlations(SplitConfig::default(), 2);
    let keys = keys_of(messages.store(), &CORRELATED_MESSAGE_SUBSCRIPTIONS, &all);
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1]);
    agree(&messages, "correlations moved");
}

/// Makes the segments of the closed `rig` what the build before correlations
/// kept their rowids wrote: each file counts its own from 1.
fn as_written_before_rowids_moved(rig: &Rig) {
    assert!(rig.store.is_none());
    for file in rig.files("segment") {
        let conn = Connection::open(file).unwrap();
        conn.execute_batch(
            "UPDATE split_meta SET k = 'segment' WHERE k = 'segment_with_rowids';
             CREATE TEMP TABLE old AS SELECT * FROM correlated_message_subscriptions ORDER BY rowid;
             DELETE FROM correlated_message_subscriptions;
             INSERT INTO correlated_message_subscriptions SELECT * FROM old ORDER BY rowid;",
        )
        .unwrap();
    }
    let conn = Connection::open(rig.path()).unwrap();
    conn.execute_batch(
        "DROP TRIGGER split_correlation_rowid;
         DELETE FROM split_control WHERE k = 'correlation_rowid';",
    )
    .unwrap();
}

/// Q2: files of the previous format give two correlations one rowid, and the
/// order they had is lost. They are refused, whoever the correlations belong
/// to, and even when the hot store or both ownership records are lost.
#[test]
fn files_whose_correlations_lost_their_rowids_are_refused() {
    let remote_ones = only_correlations(SplitConfig::default(), 2);
    let mut local_ones = Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 1,
        ..SplitConfig::default()
    });
    for k in [1, 200] {
        let mut events = rich(k);
        events.insert(1, started_by_message(k));
        local_ones.push(events);
        local_ones.drain();
    }
    for mut rig in [remote_ones, local_ones] {
        assert!(rig.files("segment").len() > 1);
        // What this build wrote opens again.
        rig.open().unwrap();
        rig.store = None;
        as_written_before_rowids_moved(&rig);
        rig.config.accept_loss = true;
        for lost in ["nothing", "the hot store", "both records"] {
            if lost == "the hot store" {
                rig.lose_hot();
            }
            if lost == "both records" {
                rig.lose_hot();
                for f in rig.files("ledger") {
                    std::fs::remove_file(f).unwrap();
                }
            }
            let files = rig.files("segment");
            // The second time too: a refusal does not mark a file as good.
            for _ in 0..2 {
                let Err(err) = rig.open() else {
                    panic!("opened with {lost} lost");
                };
                assert!(
                    matches!(&err, HistoryError::Blocked(why) if why.contains("earlier build")),
                    "{lost}: {err}"
                );
            }
            assert_eq!(rig.files("segment"), files, "{lost}: nothing is deleted");
        }
    }
}

/// The check with which v0.31.0 opens each segment at startup and before each
/// batch: it stops unless the file says under this key which segment it is.
fn v0_31_opens(file: &Path) -> bool {
    let conn = Connection::open(file).unwrap();
    let id: Option<i64> = conn
        .query_row("SELECT v FROM split_meta WHERE k = 'segment'", [], |r| {
            r.get(0)
        })
        .optional()
        .unwrap();
    id.is_some_and(|id| file.to_string_lossy().ends_with(&format!(".{id}.sqlite")))
}

/// Q2: v0.31.0 would add correlations with rowids of its own to files whose
/// correlations kept theirs, and nothing could tell afterwards. It cannot open
/// those files. It can open files without correlations, and one it then adds
/// is found on the way back.
///
/// This repeats v0.31.0's check. The real binary runs in
/// `server/tests/history_split/cross_release.rs`.
#[test]
fn a_downgrade_cannot_mix_correlations_with_and_without_their_rowids() {
    let mut with = only_correlations(SplitConfig::default(), 2);
    with.store = None;
    let files = with.files("segment");
    assert_eq!(files.len(), 2);
    for f in &files {
        assert!(!v0_31_opens(f), "{} takes its rows", f.display());
    }
    with.open().unwrap();
    agree(&with, "opened again by this build");

    let mut without = Rig::with(SplitConfig {
        batch_units: 1,
        ..SplitConfig::default()
    });
    run(&mut without, 1..=1);
    without.drain();
    without.store = None;
    let file = without.files("segment").remove(0);
    assert!(v0_31_opens(&file));
    let conn = Connection::open(&file).unwrap();
    conn.execute("ATTACH ?1 AS other", [files[0].to_string_lossy()])
        .unwrap();
    conn.execute_batch(
        "INSERT INTO main.correlated_message_subscriptions \
         SELECT * FROM other.correlated_message_subscriptions;",
    )
    .unwrap();
    drop(conn);
    let err = without.open().err().unwrap();
    assert!(matches!(err, HistoryError::Blocked(_)), "{err}");
}

/// The same for a copy that a newer one replaced in its own file.
#[test]
fn a_replaced_copy_whose_correlation_lost_its_rowid_is_refused() {
    let mut rig = only_correlations(SplitConfig::default(), 1);
    rig.store = None;
    as_written_before_rowids_moved(&rig);
    let conn = Connection::open(&rig.files("segment")[0]).unwrap();
    let (m, s): (i64, i64) = conn
        .query_row("SELECT key, sub FROM split_units", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    let id = UnitId::Correlation(m as Key, s as Key);
    let mut rows = codec::read_rows(&conn, id).unwrap();
    for t in &mut rows {
        assert_eq!(t.columns.remove(0), "rowid");
        for row in &mut t.rows {
            row.remove(0);
        }
    }
    conn.execute("UPDATE split_units SET body = ?1", [codec::encode(&rows)])
        .unwrap();
    codec::delete_rows(&conn, id).unwrap();
    drop(conn);
    let err = rig.open().err().unwrap();
    assert!(matches!(err, HistoryError::Blocked(_)), "{err}");
}

/// Files of the previous format without a correlation stay usable, and take
/// correlations from then on.
#[test]
fn files_of_the_previous_format_without_correlations_are_kept() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 1,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=1);
    rig.drain();
    rig.store = None;
    as_written_before_rowids_moved(&rig);
    rig.open().unwrap();
    let mut events = rich(200);
    events.insert(1, started_by_message(200));
    rig.push(events);
    rig.drain();
    assert_eq!(rig.files("segment").len(), 1, "in the old file");
    agree(&rig, "moved into the old file");
    rig.open().unwrap();
    agree(&rig, "opened again");
}

/// Q1: what one store wrote before the split keeps the order it had there.
#[test]
fn rows_from_before_the_split_keep_their_default_order() {
    let mut log = Vec::new();
    for k in [30, 10, 20] {
        log.extend([created(k, None), decided(k, 100 - k), completed(k)]);
    }
    let mut rig = taken_over(SplitConfig::default(), log);
    agree(&rig, "taken over");
    rig.drain();
    agree(&rig, "moved");
    rig.push([created(5, None), decided(5, 200), completed(5)]);
    rig.drain();
    agree(&rig, "with a new one");
}

/// Q4: more segments than a request keeps open, and a sort without a range.
#[test]
fn more_segments_than_connections_answer_within_one_budget() {
    let mut rig = narrow();
    for k in 1..=20 {
        rig.push([
            created(k * 10, None),
            job(k * 10, k * 10 + 1),
            completed(k * 10),
        ]);
    }
    rig.drain();
    assert_eq!(rig.files("segment").len(), 20);
    // Every order, in pages smaller than the number of segments.
    let one = plain(&rig.log);
    for resource in [&PROCESS_INSTANCES, &JOBS] {
        let fields = resource.fields.iter().filter(|f| f.sortable);
        let sorts = fields.flat_map(|f| [by(f.name, false), by(f.name, true)]);
        for sort in sorts.chain([Vec::new()]) {
            let spec = QuerySpec {
                sort,
                limit: 7,
                ..QuerySpec::default()
            };
            assert_eq!(
                walk(rig.store(), resource, &spec),
                walk(&one, resource, &spec),
                "{} {spec:?}",
                resource.name
            );
        }
    }
    // The files of the request are few, and the process keeps no more.
    let conn = rig.store().read_conn();
    assert_eq!(count_matching(&conn, &JOBS, &[]).unwrap(), 20);
    let request = super::super::sources::placed(&conn, &JOBS).unwrap();
    assert!(request.open_segments() <= 16);
    drop((request, conn));

    // The work of every store counts, also of those without a match.
    let spec = QuerySpec {
        predicates: vec![Predicate::new("type", Op::Eq, vec![Sql::Text("no".into())])],
        limit: 5,
        ..QuerySpec::default()
    };
    let (p, stats) = page(rig.store(), &JOBS, &spec, LARGE).unwrap();
    assert!(p.items.is_empty() && !p.has_more);
    assert_eq!(stats.statements, 21, "the hot store and 20 segments");
    let one = page(&one, &JOBS, &spec, LARGE).unwrap().1;
    assert!(stats.vm_steps > one.vm_steps);
    // Every candidate a store returned is charged, not only the page's.
    let every = QuerySpec {
        limit: 1,
        ..QuerySpec::default()
    };
    let (_, whole) = page(rig.store(), &JOBS, &every, LARGE).unwrap();
    assert_eq!(whole.rows_scanned, 20, "{whole:?}");
}

/// Q4: the instructions of all segments come out of one budget.
#[test]
fn the_step_budget_is_shared_by_the_segments() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 100,
        segment_instances: 1,
        ..SplitConfig::default()
    });
    for k in 1..=4_u64 {
        let k = k * 100_000;
        let mut events = vec![created(k, None)];
        events.extend((1..=3_000).map(|i| job(k, k + i)));
        events.push(completed(k));
        rig.log.extend(events);
    }
    rig.catch_up();
    rig.drain();
    // Too many values to be read through its matches (#4180): every row is.
    let mut excluded = vec![Sql::Text("work".into())];
    excluded.extend((0..100).map(|i| Sql::Text(format!("x{i}"))));
    let nothing = Predicate::new("elementId", Op::NotIn, excluded);
    let count = |cap| {
        rig.store()
            .with_read_conn(|c| {
                crate::query::count_matching_capped_steps(
                    c,
                    &JOBS,
                    std::slice::from_ref(&nothing),
                    cap,
                    20_000,
                )
            })
            .unwrap()
    };
    let (n, capped, spent) = count(10);
    assert_eq!(n, 0);
    assert!(capped, "an unfinished count is a lower bound");
    assert!(spent <= 22_000, "{spent}");
}

/// Q4: statements too short for the progress handler are charged too, so many
/// small segments cannot outspend the request.
#[test]
fn short_statements_are_charged_to_the_step_budget() {
    let mut rig = narrow();
    run(&mut rig, 1..=20);
    rig.drain();
    let count = |steps| {
        rig.store()
            .with_read_conn(|c| {
                crate::query::count_matching_capped_steps(c, &PROCESS_INSTANCES, &[], 1_000, steps)
            })
            .unwrap()
    };
    let (n, capped, spent) = count(1_000_000);
    assert_eq!((n, capped), (20, false));
    let each = spent / 21;
    assert!(
        (1..1_000).contains(&each),
        "every statement is short: {spent}"
    );
    let (n, capped, _) = count(spent / 2);
    assert!(
        capped && n < 20,
        "{n}: a total beyond the budget is a bound"
    );

    let spec = QuerySpec {
        sort: by("processDefinitionId", false),
        limit: 5,
        ..QuerySpec::default()
    };
    let (_, whole) = page(rig.store(), &PROCESS_INSTANCES, &spec, LARGE).unwrap();
    let with_left = |steps: u64| {
        // What the reads before this one spent of the request.
        let mut opts = opts(RowBudget(1_000));
        opts.charge(&QueryStats {
            vm_steps: crate::query::step_budget::steps_for_rows(1_000) - steps,
            ..QueryStats::default()
        });
        rig.store()
            .select_keys(&PROCESS_INSTANCES, &spec, opts, &mut |_, _, _| Ok(true))
    };
    assert!(with_left(whole.vm_steps).is_ok());
    assert!(matches!(
        with_left(whole.vm_steps / 2),
        Err(ReadModelError::RowBudgetExceeded { budget: 1_000 })
    ));
}

/// Q4: the rows of every segment are charged, also those the merge drops.
#[test]
fn dropped_candidates_are_charged_to_the_row_budget() {
    let mut rig = narrow();
    for k in [10, 20, 30] {
        rig.push([created(k, None), job(k, k + 1), job(k, k + 2), completed(k)]);
    }
    rig.drain();
    assert_eq!(rig.files("segment").len(), 3);
    let spec = QuerySpec {
        sort: by("type", false),
        limit: 1,
        ..QuerySpec::default()
    };
    assert!(matches!(
        page(rig.store(), &JOBS, &spec, RowBudget(4)),
        Err(ReadModelError::RowBudgetExceeded { budget: 4 })
    ));
    let (p, stats) = page(rig.store(), &JOBS, &spec, RowBudget(6)).unwrap();
    assert_eq!((p.items.len(), p.has_more), (1, true));
    assert_eq!(stats.rows_scanned, 6);
}

/// Q5: a reader older than a recall keeps the version it sees when the next
/// hand-off is refused and its copy is taken back.
#[test]
fn a_refused_replacement_leaves_the_version_an_older_reader_sees() {
    // The replacement goes into the file of the first copy.
    let mut rig = Rig::new();
    run(&mut rig, 1..=1);
    rig.drain();
    let store = Arc::downgrade(rig.store());
    let mut done = false;
    rig.on_step(move |name| {
        if name == "copy synced, hot still owns" && !std::mem::replace(&mut done, true) {
            let s = store.upgrade().unwrap();
            s.export_at_time(None, &[&updated(1, 10)], 1_000).unwrap();
        }
    });
    let hooks = &rig.store().split_on().unwrap().0.on_step;
    let spec = QuerySpec {
        limit: 5,
        ..QuerySpec::default()
    };
    let all = |c: &Connection| {
        select_page(
            c,
            &PROCESS_INSTANCES,
            &spec,
            opts(LARGE),
            &mut |_: &Connection, _: i64, _: &[Predicate]| Ok(true),
            |_: &Connection, keys: &[i64]| Ok(keys.to_vec()),
        )
        .map(|(p, _)| p.items)
    };
    let store = rig.store();
    let seen = store
        .with_read_conn(|c| {
            // Fixes the snapshot; no segment is open yet.
            c.query_row("SELECT COUNT(*) FROM main.process_instances", [], |r| {
                r.get::<_, i64>(0)
            })?;
            store
                .export_at_time(None, &[&updated(1, 9)], 1_000)
                .unwrap();
            assert!(store.move_completed().unwrap().refused);
            // The next move takes the copy back, and stops there.
            *hooks.lock().unwrap() = Some(Box::new(|name| match name {
                "leftovers discarded" => Err(HistoryError::Database("stop".into())),
                _ => Ok(()),
            }));
            assert!(store.move_completed().is_err());
            all(c)
        })
        .unwrap();
    assert_eq!(seen, [1]);
    assert_eq!(store.with_read_conn(all).unwrap(), [1], "a new reader");
    rig.no_hook();
}

/// Q1: rows of two files are two rows, whatever their rowids. SQLite may answer
/// an `OR` from one lookup per arm and drop the rows it has seen by their
/// identity, so each table is asked for all its rows that way.
#[test]
fn rows_of_two_files_with_one_rowid_are_both_found() {
    let mut rig = narrow();
    let mut pairs = Vec::new();
    for k in [10, 20, 30] {
        let message = compose_key(0, 500 + k);
        let mut events = rich(k);
        events.insert(1, remote(k, message).1);
        rig.push(events);
        pairs.push((k, message, compose_key(0, 700)));
    }
    rig.drain();
    assert_eq!(rig.files("segment").len(), 3);
    let plain = plain(&rig.log);

    let read = |s: &ReadStore| {
        s.with_read_conn(|c| correlation_definitions(c, &pairs))
            .unwrap()
    };
    assert_eq!(read(&plain).len(), pairs.len());
    assert_eq!(read(rig.store()), read(&plain));

    // The query names no column of the key.
    let sql = "SELECT COUNT(*) FROM message_correlation_definitions WHERE instance_key = 10 \
               OR (instance_key = 20 AND process_definition_key = '42') \
               OR (instance_key = 30 AND process_definition_key = '42')";
    let count = |s: &ReadStore| {
        s.with_read_conn(|c| Ok(c.query_row(sql, [], |r| r.get::<_, i64>(0))?))
            .unwrap()
    };
    assert_eq!((count(&plain), count(rig.store())), (3, 3));

    let composite = rig
        .store()
        .with_read_conn(|c| Ok(finds_every_row_by_its_key(c, &plain)))
        .unwrap();
    assert!(
        composite.contains(&"message_correlation_definitions"),
        "{composite:?}"
    );
}

/// Asserts that `conn` finds every row of `plain`, asked for by key in one `OR`
/// per table, and by rowid where the key is the rowid. Returns the tables with
/// a composite key.
fn finds_every_row_by_its_key(conn: &Connection, plain: &ReadStore) -> Vec<&'static str> {
    let mut composite = Vec::new();
    for (table, _) in PROCESS_INSTANCE_HISTORY_TABLES {
        let (key, is_rowid, rows) = {
            let plain = plain.conn.lock().unwrap();
            let key: Vec<String> = plain
                .prepare(&format!(
                    "SELECT name FROM pragma_table_info('{table}') WHERE pk > 0 ORDER BY pk"
                ))
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert!(!key.is_empty(), "{table} has no key to tell its rows by");
            let rows: Vec<Vec<rusqlite::types::Value>> = plain
                .prepare(&format!("SELECT {} FROM {table}", key.join(", ")))
                .unwrap()
                .query_map([], |r| (0..key.len()).map(|i| r.get(i)).collect())
                .unwrap()
                .map(Result::unwrap)
                .collect();
            let is_rowid = key.len() == 1 && is_rowid_alias(&plain, table, &key[0]).unwrap();
            (key, is_rowid, rows)
        };
        if rows.len() < 2 {
            continue;
        }
        if key.len() > 1 {
            composite.push(*table);
        }
        let mut arms = vec![format!("({} = ?)", key.join(" = ? AND "))];
        if is_rowid {
            arms.push("(rowid = ?)".to_string());
        }
        for arm in arms {
            // The key is only compared, never selected.
            let sql = format!(
                "SELECT COUNT(*) FROM {table} WHERE {}",
                vec![arm.as_str(); rows.len()].join(" OR ")
            );
            let found: i64 = conn
                .query_row(
                    &sql,
                    rusqlite::params_from_iter(rows.iter().flatten()),
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(found, rows.len() as i64, "{table} by {arm}");
        }
    }
    composite
}

/// Q1, Q5: the versions put back for an older reader keep their rowids. It finds
/// them by rowid, and one is not taken for a row of another file.
#[test]
fn versions_put_back_for_an_older_reader_keep_their_rowids() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 2,
        ..SplitConfig::default()
    });
    for k in [1, 200, 300] {
        let mut events = rich(k);
        events.insert(1, started_by_message(k));
        rig.push(events);
        rig.drain();
    }
    let files = rig.files("segment");
    assert!(files.len() > 1, "the file of 300 is not the one of 1");
    let before = plain(&rig.log);
    let correlations = |c: &Connection| -> Vec<(i64, i64)> {
        c.prepare(
            "SELECT rowid, subscription_key FROM correlated_message_subscriptions ORDER BY rowid",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
    };
    let store = rig.store();
    let moved = store.with_read_conn(|c| Ok(correlations(c))).unwrap();
    assert_eq!(moved.len(), 3);
    store
        .with_read_conn(|c| {
            // Fixes the snapshot; no segment is open yet.
            c.query_row("SELECT COUNT(*) FROM main.process_instances", [], |r| {
                r.get::<_, i64>(0)
            })?;
            store
                .export_at_time(None, &[&updated(300, 70)], 1_000)
                .unwrap();
            rig.drain();
            assert_eq!(rig.files("segment"), files, "replaced in its own file");
            finds_every_row_by_its_key(c, &before);
            assert_eq!(correlations(c), moved);
            Ok(())
        })
        .unwrap();
}

/// #4392: a request that may read a whole table pins the scan pool, so it
/// leaves the only reader to the others, and still has one snapshot.
#[test]
fn a_pinned_scan_leaves_the_readers_to_other_requests() {
    let mut rig = narrow();
    run(&mut rig, 1..=2);
    rig.drain();
    let store = Arc::get_mut(rig.store.as_mut().unwrap()).unwrap();
    let pool = |what, size| {
        let file = store.search_file.clone().unwrap();
        let history = store.read_pool.as_ref().unwrap().history();
        Arc::new(ReadPool::named(what, file, size).over(history))
    };
    let (read, scan) = (pool("read pool", 1), pool("scan pool", 1));
    store.read_pool = Some(Arc::clone(&read));
    store.scan_pool = Some(Arc::clone(&scan));
    let store = &*store;

    let pins = store.pin_scan();
    assert_eq!(store.process_instances().len(), 2);
    assert_eq!((read.opened(), scan.opened()), (0, 1));
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(move || {
            // Waits for the scan if they share the one reader.
            tx.send(store.process_instance(1).is_some()).unwrap();
            store
                .export_at_time(None, &[&created(3, None)], 1_000)
                .unwrap();
            tx.send(store.process_instance(3).is_some()).unwrap();
        });
        let point = [
            rx.recv_timeout(std::time::Duration::from_secs(20)),
            rx.recv_timeout(std::time::Duration::from_secs(20)),
        ];
        // Point reads and scans of the request see its snapshot.
        let seen = (
            store.process_instance(3).is_some(),
            store.process_instances().len(),
        );
        drop(pins);
        assert_eq!(point, [Ok(true), Ok(true)]);
        assert_eq!(seen, (false, 2));
    });
    assert_eq!(store.process_instances().len(), 3);
}

/// Q5: the page and its rows come from one snapshot of every store.
#[test]
fn a_page_returns_the_versions_it_selected() {
    let mut rig = narrow();
    run(&mut rig, 1..=9);
    rig.drain();
    assert_eq!(rig.files("segment").len(), 9);
    let spec = QuerySpec {
        limit: 9,
        ..QuerySpec::default()
    };
    let store = rig.store();
    let values = store
        .with_read_conn(|conn| {
            select_page(
                conn,
                &PROCESS_INSTANCES,
                &spec,
                opts(LARGE),
                &mut |_: &Connection, _: i64, _: &[Predicate]| Ok(true),
                |c: &Connection, keys: &[i64]| {
                    // Between the selection and the read of the rows.
                    let late = [updated(3, 70), deleted(4)];
                    store
                        .export_at_time(None, &late.iter().collect::<Vec<_>>(), 1_000)
                        .unwrap();
                    while store.move_completed().unwrap().moved > 0 {}
                    keys.iter()
                        .map(|k| {
                            Ok(c.query_row(
                                "SELECT p.key, v.value FROM process_instances p \
                             JOIN variables v ON v.instance_key = p.key WHERE p.key = ?1",
                                [k],
                                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
                            )?)
                        })
                        .collect()
                },
            )
        })
        .unwrap()
        .0
        .items;
    let keys: Vec<i64> = values.iter().map(|v| v.0).collect();
    assert_eq!(keys, (1..=9).collect::<Vec<_>>());
    assert!(values.iter().all(|v| v.1 == values[0].1), "{values:?}");
    rig.log.extend([updated(3, 70), deleted(4)]);
    rig.drain();
    agree(&rig, "the next page has the change");
}

/// Q1: the row of the cursor moves, or expires, between two pages.
#[test]
fn a_walk_goes_on_when_the_row_of_its_cursor_moves_or_expires() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 1,
        segment_instances: 1,
        max_instances: 4,
        ..SplitConfig::default()
    });
    run(&mut rig, 1..=6);
    let mut spec = QuerySpec {
        limit: 2,
        ..QuerySpec::default()
    };
    let (first, _) = page(rig.store(), &PROCESS_INSTANCES, &spec, LARGE).unwrap();
    assert_eq!(first.items, [1, 2]);
    let values = |rig: &Rig| {
        rig.store()
            .with_read_conn(|c| {
                crate::query::cursor_sort_values(
                    c,
                    &PROCESS_INSTANCES,
                    &[],
                    2,
                    &by("startDate", true),
                    &mut crate::query::Allowance::for_files(2),
                )
            })
            .unwrap()
    };
    let hot = values(&rig);
    assert!(hot.is_some());
    rig.drain();
    assert_eq!(values(&rig), hot, "the cursor's row in the history");
    spec.cursor = first.last;
    assert_eq!(keys_of(rig.store(), &PROCESS_INSTANCES, &spec), [3, 4]);
    while rig.store().enforce_retention(None).unwrap().instances > 0 {}
    // As for an evicted instance: the position is known, the row is not.
    assert_eq!(values(&rig), None);
    assert_eq!(keys_of(rig.store(), &PROCESS_INSTANCES, &spec), [3, 4]);
}

/// Q1: `searchBefore` when the segments overlap.
#[test]
fn search_before_walks_overlapping_segments() {
    let mut rig = Rig::with(SplitConfig {
        batch_units: 2,
        segment_instances: 2,
        ..SplitConfig::default()
    });
    for k in [1, 90, 2, 80, 3, 70] {
        run(&mut rig, k..=k);
    }
    rig.drain();
    let spec = |direction, cursor| QuerySpec {
        sort: by("processInstanceKey", false),
        direction,
        cursor,
        limit: 2,
        ..QuerySpec::default()
    };
    let (last, _) = page(
        rig.store(),
        &PROCESS_INSTANCES,
        &spec(PageDirection::Before, None),
        LARGE,
    )
    .unwrap();
    assert_eq!(last.items, [80, 90]);
    let before = spec(PageDirection::Before, last.first);
    assert_eq!(keys_of(rig.store(), &PROCESS_INSTANCES, &before), [3, 70]);
}

/// Q1, Q4: a total counts what the page left out, and says when it is a bound.
#[test]
fn totals_include_the_segments_the_page_did_not_open() {
    let mut rig = narrow();
    run(&mut rig, 1..=6);
    rig.drain();
    let spec = QuerySpec {
        sort: by("processInstanceKey", false),
        limit: 1,
        ..QuerySpec::default()
    };
    let (_, stats) = page(rig.store(), &PROCESS_INSTANCES, &spec, LARGE).unwrap();
    assert!(stats.statements >= 2);
    for _ in 0..2 {
        assert_eq!(total(rig.store(), &PROCESS_INSTANCES, &[]), 6);
    }
    let capped = rig
        .store()
        .with_read_conn(|c| count_matching_capped(c, &PROCESS_INSTANCES, &[], 4))
        .unwrap();
    assert_eq!(capped, (4, true));
    assert_eq!(rig.store().instance_count(), 6);
    // A search counts within an allowance, which its stores share.
    assert_eq!(rig.store().instance_total(), (6, false));
    let left = &mut Allowance::for_rows(8);
    assert_eq!(rig.store().instance_total_within(left), (6, false));
    let (n, more) = rig.store().instance_total_within(left);
    assert!(n < 6 && more, "{n} {more}");
}

/// L1: a missing file fails the queries that need it and no others.
#[test]
fn a_missing_file_fails_only_what_needs_it() {
    let mut rig = narrow();
    run(&mut rig, 1..=2);
    rig.drain();
    let file = rig.files("segment").remove(0);
    let name = file.file_name().unwrap().to_string_lossy().into_owned();
    let aside = file.with_extension("aside");
    rig.store = None;
    std::fs::rename(&file, &aside).unwrap();
    rig.open().unwrap();
    let of = |k: i64| QuerySpec {
        predicates: vec![Predicate::new(
            "processInstanceKey",
            Op::Eq,
            vec![Sql::Int(k)],
        )],
        limit: 5,
        ..QuerySpec::default()
    };
    let err = page(rig.store(), &PROCESS_INSTANCES, &of(1), LARGE).unwrap_err();
    assert!(format!("{err:?} {err}").contains(&name), "{err:?}");
    let all = rig
        .store()
        .with_read_conn(|c| count_matching(c, &PROCESS_INSTANCES, &[]));
    assert!(all.is_err());
    assert_eq!(keys_of(rig.store(), &PROCESS_INSTANCES, &of(2)), [2]);
    // Other SQL on the front of the store too.
    let plain_sql = rig.store().with_read_conn(|c| {
        Ok(c.query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get::<_, i64>(0))?)
    });
    assert!(plain_sql.is_err());
}

/// H1: files of the history are opened by the one helper alone.
#[test]
fn only_the_store_implementation_opens_a_history_file() {
    fn sources(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let path = e.unwrap().path();
            if path.is_dir() {
                if path
                    .file_name()
                    .is_some_and(|n| n != "target" && n != "tests")
                {
                    sources(&path, out);
                }
            } else if path.extension().is_some_and(|x| x == "rs")
                && !path
                    .file_stem()
                    .is_some_and(|n| n == "tests" || n.to_string_lossy().ends_with("_tests"))
            {
                out.push(path);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    sources(&root.join("src"), &mut files);
    sources(&root.join("../server/src"), &mut files);
    sources(&root.join("../server/crates"), &mut files);
    assert!(files.len() > 50);
    // Only the history store and the copy of a whole store name its files.
    // What names no file opens none.
    let namers: std::collections::BTreeSet<_> = files
        .iter()
        .filter(|f| {
            let text = std::fs::read_to_string(f).unwrap();
            text.contains("\".history.")
                || (f.starts_with(root.join("src"))
                    && (text.contains("segment_path(") || text.contains("ledger_path(")))
        })
        .map(|f| f.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        namers.iter().map(String::as_str).collect::<Vec<_>>(),
        ["copy.rs", "sqlite.rs"],
        "open a history file through HistoryStore"
    );
    let copy = std::fs::read_to_string(root.join("src/store/history/copy.rs")).unwrap();
    assert_eq!(
        copy.matches("Connection::open").count(),
        copy.matches("Connection::open_in_memory").count()
    );
    let text = std::fs::read_to_string(root.join("src/store/history/sqlite.rs")).unwrap();
    let production = text.split("#[cfg(test)]\nmod ").next().unwrap();
    assert_eq!(
        production.matches("Connection::open").count(),
        4,
        "a new open in the history store: use open_existing"
    );
}

/// `n` completed instances with a job each, one segment per instance.
fn jobs_in_segments(n: u64) -> Rig {
    let mut rig = narrow();
    for k in 1..=n {
        rig.push([created(k, None), job(k, 100 + k), completed(k)]);
        rig.drain();
    }
    rig
}

/// Q4: a total over two shards reads no more rows than the request has left.
#[test]
fn the_row_allowance_is_shared_by_the_counts_of_two_stores() {
    let (a, b) = (jobs_in_segments(8), jobs_in_segments(8));
    let mut left = Allowance::for_rows(10);
    let mut count = |rig: &Rig| {
        let conn = rig.store().read_conn();
        let read = count_matching_capped_within(&conn, &JOBS, &[], 100, &mut left);
        read.map(|(n, more, _)| (n, more)).unwrap()
    };
    assert_eq!(count(&a), (8, false));
    let (n, more) = count(&b);
    assert!(n <= 3 && more, "{n} {more}");
}

/// The rows of a first trial that was given up are read again by the plan that
/// serves the count, so they are charged once: an allowance for exactly the
/// matches of two counts covers both (#5173).
#[test]
fn a_count_given_up_on_trial_charges_its_rows_once() {
    let rig = jobs_in_two_files(300, "job_type = 'x', last_update_ms = 1, deadline_ms = 1");
    let conn = rig.store().read_conn();
    let of_type = Predicate::new("type", Op::Eq, vec![Sql::Text("x".into())]);
    let not = Predicate::new("elementId", Op::Neq, vec![Sql::Text("none".into())]);
    for rest in [vec![not], floors(&["lastUpdateTime", "deadline"])] {
        let p = [vec![of_type.clone()], rest].concat();
        let mut split = Allowance::for_rows(1_200);
        for rows_left in [600, 0] {
            let (n, capped, stats) =
                count_matching_capped_within(&conn, &JOBS, &p, 10_000, &mut split).unwrap();
            assert!(stats.planning_steps > 0, "no trial was given up: {stats:?}");
            assert_eq!((n, capped), (600, false), "{p:?} {stats:?}");
            assert_eq!(stats.rows_scanned, 600, "{p:?} {stats:?}");
            assert_eq!(split.rows(), rows_left, "{p:?}");
        }
    }
}

/// Q4: what opening a segment reads is paid from the allowance of the request:
/// the copies a newer one replaced, kept for an older reader, are examined by
/// every reader and put back for that one.
#[test]
fn opening_a_segment_with_replaced_copies_is_charged() {
    const N: u64 = 300;
    let mut rig = Rig::new();
    run(&mut rig, 1..=N);
    rig.drain();
    let store = rig.store();
    let one = [Predicate::new(
        "processInstanceKey",
        Op::Eq,
        vec![Sql::Int(7)],
    )];
    let left_of = |steps: u64| {
        let mut left = Allowance::for_rows(1_000);
        left.charge(&QueryStats {
            vm_steps: crate::query::step_budget::steps_for_rows(1_000) - steps,
            ..QueryStats::default()
        });
        left
    };
    let read = |c: &Connection, steps| {
        let left = &mut left_of(steps);
        count_matching_capped_within(c, &PROCESS_INSTANCES, &one, 10, left).unwrap()
    };
    let fresh = |steps| store.with_read_conn(|c| Ok(read(c, steps))).unwrap();
    let (n, more, before) = fresh(60_000);
    assert_eq!((n, more), (1, false), "nothing is replaced yet");
    // Enough for this, not for a step per replaced copy.
    let few = before.vm_steps + N;
    assert!(!fresh(few).1);

    let conn = store.read_conn();
    // Fixes the snapshot; no segment is open yet.
    conn.query_row("SELECT COUNT(*) FROM main.process_instances", [], |r| {
        r.get::<_, i64>(0)
    })
    .unwrap();
    let changes: Vec<Event> = (1..=N).map(|k| updated(k, 10)).collect();
    store
        .export_at_time(None, &changes.iter().collect::<Vec<_>>(), 1_000)
        .unwrap();
    while store.move_completed().unwrap().moved > 0 {}

    std::thread::scope(|s| {
        s.spawn(|| {
            assert!(fresh(few).1, "examined for free");
            let (n, more, stats) = fresh(60_000);
            assert_eq!((n, more), (1, false));
            assert!(stats.vm_steps > few, "{stats:?} {before:?}");
        });
    });
    assert!(read(&conn, few).1, "put back for free");
    // A page that cannot pay for it fails, and so does the cursor's lookup.
    let sort = by("startDate", true);
    let found = crate::query::cursor_sort_values(
        &conn,
        &PROCESS_INSTANCES,
        &one,
        7,
        &sort,
        &mut left_of(few),
    );
    assert!(
        matches!(found, Err(ReadModelError::RowBudgetExceeded { .. })),
        "{found:?}"
    );
    let (n, more, _) = read(&conn, 60_000);
    assert_eq!((n, more), (1, false));
}

/// Q4: a segment that SQL over the history tables opens is paid for as well,
/// also when no allowance is running then.
#[test]
fn a_segment_opened_between_two_reads_is_owed() {
    let rig = jobs_in_segments(1);
    let conn = rig.store().read_conn();
    let n: i64 = conn
        .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 1);
    let cost = |c: &Connection| {
        let left = &mut Allowance::for_rows(10);
        let read = count_matching_capped_within(c, &JOBS, &[], 10, left);
        read.unwrap().2.vm_steps
    };
    let first = cost(&conn);
    assert!(first > cost(&conn), "the open was free");
}

/// The segments held open are counted over all shards one search reads.
#[test]
fn two_stores_read_at_once_share_the_open_segments() {
    let (a, b) = (jobs_in_segments(12), jobs_in_segments(12));
    let (a, b) = (a.store().read_conn(), b.store().read_conn());
    let open = |c: &Connection| {
        let request = super::super::sources::placed(c, &JOBS).unwrap();
        request.open_segments()
    };
    for _ in 0..2 {
        for conn in [&a, &b] {
            assert_eq!(count_matching(conn, &JOBS, &[]).unwrap(), 12);
            assert!(open(&a) + open(&b) <= 16, "{} {}", open(&a), open(&b));
        }
    }
}

/// Q4: a walk pays for the rows of every store, not only those it returns, and
/// all walks and probes of a request pay from one allowance.
#[test]
fn subscription_walks_and_probes_share_one_allowance() {
    let rig = only_correlations(SplitConfig::default(), 6);
    let conn = rig.store().read_conn();
    let by_key = |left: &mut Allowance, order| {
        correlations_in_order(&conn, &[], order, false, false, None, (1, 100), left)
    };
    let walk = SubscriptionWalk {
        order: SubscriptionOrder::SubscriptionKey,
        descending: false,
        backwards: false,
        from: None,
        limit: 1,
    };
    let latest = [compose_key(0, 700)];
    let spent = |r: Result<usize, ReadModelError>, left: &Allowance| {
        assert!(
            matches!(r, Err(ReadModelError::RowBudgetExceeded { .. })),
            "{r:?}"
        );
        assert!(left.is_spent());
    };
    for order in [CorrelationOrder::MessageKey, CorrelationOrder::MessageName] {
        // Six stores hold one row each, and the page is one row.
        let left = &mut Allowance::for_rows(11);
        assert_eq!(by_key(left, order).unwrap().len(), 1);
        spent(by_key(left, order).map(|r| r.len()), left);
    }
    let left = &mut Allowance::for_rows(5);
    let read = settled_correlations_in_order(&conn, &[], walk, left);
    spent(read.map(|r| r.len()), left);
    let left = &mut Allowance::for_rows(5);
    let read = latest_settled_correlations(&conn, &[], &latest, left);
    spent(read.map(|r| r.len()), left);
}

/// A caller that may read some processes gets the correlations of those from
/// every store (#4136): the definitions that say whose a row is stay hot. What
/// the read examines is paid for.
#[test]
fn visible_correlations_are_found_in_every_store() {
    let mut rig = narrow();
    let mut other = deployed(44, 1);
    if let Event::ProcessDeployed { process, .. } = &mut other {
        process.id = "r".to_string();
    }
    rig.push([deployed(42, 1), other]);
    for k in [10, 20, 30, 40] {
        let mut start = created(k, None);
        if let Event::ProcessInstanceCreated {
            process_id,
            process_definition_key,
            ..
        } = &mut start
            && k == 20
        {
            // Its definition is not known: the instance names the process.
            (*process_id, *process_definition_key) = ("q".to_string(), 43);
        }
        let waits = Event::MessageSubscriptionCreated {
            subscription_key: compose_key(0, 700),
            instance_key: k,
            element_instance_key: k + 1,
            element_id: "e".into(),
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            start_message_key: None,
            process_id: None,
        };
        rig.push([start, waits, remote(k, compose_key(0, 500 + k)).1]);
        if k == 30 {
            // Now of another process; the correlation stays with "p", which
            // only the definitions say.
            let mut moves = migrated(k, 44);
            if let Event::ProcessInstanceMigrated {
                target_process_id, ..
            } = &mut moves
            {
                *target_process_id = "r".to_string();
            }
            rig.push([moves]);
        }
        if k < 40 {
            rig.push([completed(k)]);
        }
    }
    rig.drain();
    assert_eq!(rig.files("segment").len(), 3);
    let plain = plain(&rig.log);

    let sees = |ids: &[&str]| ids.iter().map(|i| i.to_string()).collect::<Vec<_>>();
    for (ids, expect) in [
        (sees(&["p"]), vec![10, 30, 40]),
        (sees(&["q"]), vec![20]),
        (sees(&["p", "q"]), vec![10, 20, 30, 40]),
        (sees(&["r"]), vec![]),
        (sees(&[]), vec![]),
    ] {
        for order in [
            CorrelationOrder::InstanceKey,
            CorrelationOrder::MessageKey,
            CorrelationOrder::MessageName,
        ] {
            for (descending, backwards) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                let walked = |s: &ReadStore| {
                    let conn = s.read_conn();
                    let left = &mut Allowance::for_rows(100_000);
                    let mut keys = Vec::new();
                    let mut from = None;
                    loop {
                        let rows = correlations_in_order_visible(
                            &conn,
                            &[],
                            (order, descending, backwards),
                            from.as_ref(),
                            (1, 100),
                            Some(&ids),
                            left,
                        )
                        .unwrap();
                        let Some(last) = rows.last() else {
                            return keys;
                        };
                        from = Some(order.row_pos(last));
                        keys.extend(rows.iter().map(|r| r.instance_key));
                    }
                };
                let got = walked(rig.store());
                let what = format!("{ids:?} {order:?} {descending} {backwards}");
                assert_eq!(got, walked(&plain), "{what}");
                let mut got = got;
                got.sort_unstable();
                assert_eq!(got, expect, "{what}");
            }
        }
        let all = |s: &ReadStore| {
            s.with_read_conn(|c| correlations_visible(c, vec![], 100, false, Some(&ids)))
                .unwrap()
        };
        assert_eq!(all(rig.store()), all(&plain), "{ids:?}");
        assert_eq!(all(&plain).len(), expect.len(), "{ids:?}");
    }

    let left = &mut Allowance::for_rows(1);
    let read = correlations_in_order_visible(
        &rig.store().read_conn(),
        &[],
        (CorrelationOrder::MessageKey, false, false),
        None,
        (10, 100),
        Some(&sees(&["p"])),
        left,
    );
    assert!(
        matches!(read, Err(ReadModelError::RowBudgetExceeded { .. })),
        "{read:?}"
    );
    assert!(left.is_spent());
}

/// An agent is found by any of its element instances after it moved, too.
#[test]
fn a_moved_agent_is_found_by_its_element_instances() {
    let mut rig = narrow();
    for k in 1..=3 {
        let agent = agent_of(k);
        rig.push([
            created(k, None),
            Event::AgentInstanceCreated {
                instance_key: k,
                agent_instance: agent,
            },
        ]);
        if k < 3 {
            rig.push([completed(k)]);
        }
    }
    let find = |rig: &Rig, keys: &[i64], max, rows| {
        let conn = rig.store().read_conn();
        let left = &mut Allowance::for_rows(rows);
        agents_for_element_keys(&conn, keys, max, &[], left)
            .unwrap()
            .0
    };
    let all = [2042, 1042, 3042, 1041];
    assert_eq!(find(&rig, &all, 3, 100), Some(vec![101, 102, 103]));
    rig.drain();
    let hot = rig.query("SELECT COUNT(*) FROM main.agent_instances");
    assert_eq!(hot, 1, "two agents moved");
    assert_eq!(find(&rig, &all, 3, 100), Some(vec![101, 102, 103]));
    assert_eq!(find(&rig, &[2042], 3, 100), Some(vec![102]));
    assert_eq!(find(&rig, &[7], 3, 100), Some(vec![]));
    assert_eq!(find(&rig, &all, 2, 100), None, "too many");
    assert_eq!(find(&rig, &all, 3, 1), None, "the allowance ran out");
}

fn agent_of(instance: Key) -> nanobpmn_engine_core::AgentInstance {
    use nanobpmn_engine_core::{
        AgentDefinition, AgentInstance, AgentInstanceLimits, AgentInstanceMetrics,
        AgentInstanceStatus, AgentType,
    };
    AgentInstance {
        agent_instance_key: 100 + instance,
        agent_definition_key: 7,
        element_instance_key: instance * 1000 + 41,
        element_instance_keys: vec![instance * 1000 + 41, instance * 1000 + 42],
        element_id: "a".into(),
        process_instance_key: instance,
        root_process_instance_key: instance,
        bpmn_process_id: "p".to_string(),
        process_definition_key: 99,
        process_definition_version: 1,
        process_definition_version_tag: None,
        tenant_id: "<default>".to_string(),
        agent_type: AgentType::AiAgentTask,
        status: AgentInstanceStatus::Completed,
        definition: AgentDefinition {
            model: None,
            provider: None,
            system_prompt: None,
        },
        limits: AgentInstanceLimits::default(),
        metrics: AgentInstanceMetrics::default(),
        tools: Vec::new(),
        job_key: 0,
        job_lease: String::new(),
        created_at: 1,
        last_updated_at: 1,
        completed_at: 2,
    }
}

/// Q3: the ranges are known for every history table that has rows, so a lookup
/// by key opens no other segment and works while one is missing.
#[test]
fn a_segment_with_rows_of_every_table_is_left_out_by_key() {
    let mut rig = narrow();
    for k in [1_000, 2_000] {
        rig.push(rich(k));
        rig.drain();
    }
    assert_eq!(total(rig.store(), &ELEMENT_INSTANCES, &[]), 2);
    let file = rig.files("segment").remove(0);
    rig.store = None;
    std::fs::rename(&file, file.with_extension("aside")).unwrap();
    rig.open().unwrap();
    let of = |k: i64| QuerySpec {
        predicates: vec![Predicate::new(
            "elementInstanceKey",
            Op::Eq,
            vec![Sql::Int(k)],
        )],
        limit: 5,
        ..QuerySpec::default()
    };
    let read = |k| page(rig.store(), &ELEMENT_INSTANCES, &of(k), LARGE);
    assert!(read(1_001).is_err(), "its segment is missing");
    assert_eq!(
        keys_of(rig.store(), &ELEMENT_INSTANCES, &of(2_001)),
        [2_001]
    );
}

/// A declared column that is not a column of the table has no values to record,
/// and would leave every range of a segment unknown.
#[test]
fn every_column_with_a_range_is_in_its_table() {
    let rig = Rig::new();
    let conn = rig.store().read_conn();
    for (table, _) in PROCESS_INSTANCE_HISTORY_TABLES {
        let columns: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info(?1, 'main')")
            .unwrap()
            .query_map([table], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for (column, _) in super::super::ranges::ranged(table) {
            assert!(columns.iter().any(|c| c == column), "{table}.{column}");
        }
    }
}

/// #4692: the attribution of correlations works on a split store, whose
/// readers see one view over the files.
#[test]
fn new_correlations_of_a_split_store_are_listed_for_attribution() {
    let mut rig = narrow();
    let mut position = None;
    let listed = |s: &ReadStore, position: &mut Option<_>| {
        let (rows, _) = s.unattributed_correlations_since(position, 100).unwrap();
        rows.iter().map(|r| r.instance_key).collect::<Vec<_>>()
    };
    assert!(listed(rig.store(), &mut position).is_empty());
    for k in [10, 20] {
        let message = compose_key(0, 500 + k);
        let waits = Event::MessageSubscriptionCreated {
            subscription_key: compose_key(0, 700),
            instance_key: k,
            element_instance_key: k + 1,
            element_id: "e".into(),
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            start_message_key: None,
            process_id: None,
        };
        let correlated = remote(k, message).1;
        rig.push([created(k, None), waits, correlated, completed(k)]);
        assert_eq!(listed(rig.store(), &mut position), [k]);
        // The newest row goes to a file, which nothing reads again.
        rig.drain();
        assert!(listed(rig.store(), &mut position).is_empty());
    }
    assert_eq!(rig.files("segment").len(), 2);
}

fn consumed(instance: Key, message: Key) -> [Event; 2] {
    let waits = Event::MessageSubscriptionCreated {
        subscription_key: compose_key(0, 700),
        instance_key: instance,
        element_instance_key: instance + 1,
        element_id: "e".into(),
        message_name: "m".to_string(),
        correlation_key: "c".to_string(),
        kind: MessageSubscriptionKind::IntermediateCatch,
        start_message_key: None,
        process_id: None,
    };
    [waits, remote(instance, message).1]
}

fn attributed(
    rows: &[crate::store::UnattributedCorrelation],
) -> Vec<(
    crate::store::UnattributedCorrelation,
    crate::store::CorrelationDefinition,
)> {
    let definition = crate::store::CorrelationDefinition {
        process_id: "p".to_string(),
        key: 42,
        version: 1,
    };
    rows.iter().map(|r| (*r, definition.clone())).collect()
}

/// #4692: a correlation that went to a history file without its process gets it
/// there, so a restricted reader finds it, also after the store is reopened.
#[test]
fn a_correlation_moved_before_its_attribution_is_attributed_in_its_file() {
    let mut rig = narrow();
    // The first read starts the position, as the background pass does.
    let mut position = None;
    let since = |s: &ReadStore, position: &mut Option<_>| {
        s.unattributed_correlations_since(position, 100).unwrap().0
    };
    assert!(since(rig.store(), &mut position).is_empty());
    for k in [10, 20, 30] {
        let [waits, correlated] = consumed(k, compose_key(0, 500 + k));
        rig.push([created(k, None), waits, correlated, completed(k)]);
    }
    rig.drain();
    assert!(
        rig.store()
            .unattributed_correlations(None, 100)
            .unwrap()
            .is_empty(),
        "none is hot"
    );
    // The new ones are found in the files, and the sweep finds every one.
    assert_eq!(since(rig.store(), &mut position).len(), 3);
    assert!(since(rig.store(), &mut position).is_empty());
    let sweep = |s: &ReadStore| {
        let (mut at, mut found) = (None, Vec::new());
        loop {
            found.extend(s.unattributed_correlations_in_history(&mut at, 1).unwrap());
            if at.is_none() {
                return found;
            }
        }
    };
    let rows = sweep(rig.store());
    assert_eq!(rows.len(), 3);
    let visible = |s: &ReadStore| {
        let ids = ["p".to_string()];
        let read = |c: &rusqlite::Connection| {
            crate::query::resources::message_subscriptions::correlations_visible(
                c,
                Vec::new(),
                100,
                false,
                Some(&ids),
            )
        };
        let rows = s.with_read_conn(read).unwrap();
        let recorded = |r: &crate::store::CorrelatedMessageSubscriptionRow| r.definition.is_some();
        rows.iter().filter(|r| recorded(r)).count()
    };
    assert_eq!(visible(rig.store()), 0);
    let rows = attributed(&rows);
    assert_eq!(rig.store().attribute_correlations(&rows).unwrap(), 3);
    assert_eq!(rig.store().attribute_correlations(&rows).unwrap(), 0);
    assert_eq!(visible(rig.store()), 3);
    assert!(sweep(rig.store()).is_empty());
    rig.store = None;
    rig.open().unwrap();
    assert_eq!(visible(rig.store()), 3);
    assert!(sweep(rig.store()).is_empty());
}

/// Gives the history files of the closed `rig` the correlation tables v0.31.0
/// wrote, without the columns of read-model schema 62.
fn as_v0_31_tables(rig: &Rig) {
    assert!(rig.store.is_none());
    for file in rig.files("segment") {
        let conn = Connection::open(file).unwrap();
        conn.execute_batch(
            "DROP INDEX idx_correlated_message_subscriptions_unattributed;
             ALTER TABLE correlated_message_subscriptions DROP COLUMN process_definition_id;
             ALTER TABLE correlated_message_subscriptions DROP COLUMN process_definition_key;
             ALTER TABLE correlated_message_subscriptions DROP COLUMN process_definition_version;
             ALTER TABLE message_correlation_definitions DROP COLUMN event_position;",
        )
        .unwrap();
    }
}

/// #4692 review: a history file of an earlier build has no column for the
/// process of a correlation until the store opens it. Neither the attribution
/// nor a restricted search fails over it. One of v0.31.0 holds no correlation;
/// one of an unreleased build may.
#[test]
fn a_history_file_from_before_the_attribution_stops_neither_it_nor_a_search() {
    for moved in [false, true] {
        let mut rig = narrow();
        rig.push([created(10, None)]);
        if moved {
            rig.push(consumed(10, compose_key(0, 510)));
        }
        rig.push([completed(10)]);
        rig.drain();
        rig.push([created(20, None)]);
        rig.push(consumed(20, compose_key(0, 520)));
        assert_eq!(rig.files("segment").len(), 1);
        rig.store = None;
        as_v0_31_tables(&rig);
        rig.open().unwrap();

        let store = rig.store();
        let mut position = None;
        assert_eq!(rig_since(store, &mut position), 0);
        let in_file = swept(store);
        assert_eq!(in_file.len(), usize::from(moved));
        let hot = store.unattributed_correlations(None, 100).unwrap();
        assert_eq!(hot.len(), 1);
        let visible = || {
            let ids = ["p".to_string()];
            let rows = store
                .with_read_conn(|c| {
                    crate::query::resources::message_subscriptions::correlations_visible(
                        c,
                        Vec::new(),
                        100,
                        false,
                        Some(&ids),
                    )
                })
                .unwrap();
            rows.iter().filter(|r| r.definition.is_some()).count()
        };
        assert_eq!(visible(), 0);
        assert_eq!(store.attribute_correlations(&attributed(&hot)).unwrap(), 1);
        assert_eq!(visible(), 1, "the hot row is filled");
        let filled = store.attribute_correlations(&attributed(&in_file)).unwrap();
        assert_eq!(filled, in_file.len());
        assert_eq!(visible(), 1 + in_file.len());
    }
}

/// #4692: looking for new correlations costs the same however many a split
/// store keeps.
#[test]
fn an_idle_look_for_new_correlations_reads_no_history() {
    let cost = |correlations: u64| {
        let mut rig = narrow();
        for k in [10, 20] {
            rig.push([created(k, None)]);
            for i in 0..correlations {
                rig.push(consumed(k, compose_key(0, 1_000 * k + i)));
            }
            rig.push([completed(k)]);
        }
        let mut at = None;
        let read = |at: &mut _| rig_since(rig.store(), at);
        read(&mut at);
        rig.drain();
        let mut sweep = None;
        loop {
            let found = rig
                .store()
                .unattributed_correlations_in_history(&mut sweep, 1_000)
                .unwrap();
            rig.store()
                .attribute_correlations(&attributed(&found))
                .unwrap();
            if sweep.is_none() {
                break;
            }
        }
        rig_since(rig.store(), &mut at);
        let steps = || {
            let mut at = at;
            let (rows, spent) = crate::query::step_budget::with_step_budget(u64::MAX, || {
                rig_since(rig.store(), &mut at)
            });
            assert_eq!(rows, 0);
            spent.steps
        };
        steps();
        steps()
    };
    let (few, many) = (cost(1), cost(600));
    assert!(many <= few + 1_000, "{few} steps grew to {many}");
}

fn rig_since(s: &ReadStore, at: &mut Option<crate::store::FreshCorrelations>) -> usize {
    s.unattributed_correlations_since(at, 1_000)
        .unwrap()
        .0
        .len()
}

/// `n` completed instances, each in its own history file with one correlation
/// without its process. Returns the position from before them too.
fn moved_correlations(n: u64) -> (Rig, Option<crate::store::FreshCorrelations>) {
    let mut rig = narrow();
    let mut position = None;
    assert_eq!(rig_since(rig.store(), &mut position), 0);
    for k in (1..=n).map(|i| i * 10) {
        let [waits, correlated] = consumed(k, compose_key(0, 500 + k));
        rig.push([created(k, None), waits, correlated, completed(k)]);
    }
    rig.drain();
    assert_eq!(rig.files("segment").len() as u64, n);
    (rig, position)
}

fn swept(s: &ReadStore) -> Vec<crate::store::UnattributedCorrelation> {
    let (mut at, mut found) = (None, Vec::new());
    loop {
        found.extend(
            s.unattributed_correlations_in_history(&mut at, 100)
                .unwrap(),
        );
        if at.is_none() {
            return found;
        }
    }
}

/// #4692 review: files that arrive as fast as the sweep reads them do not keep
/// it from the older ones.
#[test]
fn arriving_files_do_not_keep_the_sweep_from_older_ones() {
    let (mut rig, _) = moved_correlations(3);
    let mut at = None;
    let mut read = Vec::new();
    for k in (4..=13).map(|i| i * 10) {
        let page = rig
            .store()
            .unattributed_correlations_in_history(&mut at, 100)
            .unwrap();
        read.extend(page.iter().map(|r| r.instance_key));
        if at.is_none() {
            break;
        }
        let [waits, correlated] = consumed(k, compose_key(0, 500 + k));
        rig.push([created(k, None), waits, correlated, completed(k)]);
        rig.drain();
    }
    assert!(at.is_none(), "the sweep ends: {read:?}");
    read.sort_unstable();
    assert_eq!(read, [10, 20, 30]);
}

/// #4692: an attribution between two reads of one request is not seen by the
/// second, also where its files were closed and are opened again.
#[test]
fn a_pinned_reader_does_not_see_a_later_attribution() {
    // More files than a request keeps open.
    let (rig, _) = moved_correlations(20);
    let store = rig.store();
    let recorded = || {
        let rows = store.correlated_message_subscriptions();
        assert_eq!(rows.len(), 20, "no row is lost or read twice");
        rows.iter().filter(|r| r.definition.is_some()).count()
    };
    let rows = attributed(&swept(store));
    let pins = store.pin();
    assert_eq!(recorded(), 0);
    assert_eq!(store.attribute_correlations(&rows[..12]).unwrap(), 12);
    assert_eq!(recorded(), 0, "its first view stays");
    drop(pins);
    // The next request sees those, and not what comes after it began.
    let pins = store.pin();
    assert_eq!(store.attribute_correlations(&rows[12..]).unwrap(), 8);
    assert_eq!(recorded(), 12);
    let split = store.split.as_ref().unwrap();
    assert!(split.sources.kept_fills() > 0);
    drop(pins);
    assert_eq!(recorded(), 20);
    assert_eq!(split.sources.kept_fills(), 0, "nothing is kept for no one");
}

/// #4692: one page of new correlations has one limit for its rows and for its
/// files, and the pages together list every row once.
#[test]
fn new_correlations_in_many_files_are_listed_in_bounded_pages() {
    let (rig, start) = moved_correlations(20);
    for limit in [3, 8, 1_000] {
        let (mut at, mut found) = (start, Vec::new());
        loop {
            let (rows, more) = rig
                .store()
                .unattributed_correlations_since(&mut at, limit)
                .unwrap();
            assert!(rows.len() <= limit.min(8), "{limit}: {} rows", rows.len());
            found.extend(rows.iter().map(|r| r.instance_key));
            if !more {
                break;
            }
        }
        found.sort_unstable();
        let every: Vec<Key> = (1..=20).map(|i| i * 10).collect();
        assert_eq!(found, every, "{limit}");
        assert_eq!(rig_since(rig.store(), &mut at), 0, "{limit}");
    }
}

/// #4692: a row is filled only in the file it was read from, and one that was
/// hot when it was read in the file it went to.
#[test]
fn an_attribution_writes_only_to_the_file_of_its_row() {
    let (mut rig, _) = moved_correlations(3);
    let rows = swept(rig.store());
    let segments: std::collections::BTreeSet<_> = rows.iter().map(|r| r.segment).collect();
    assert_eq!(segments.len(), 3);
    assert!(!segments.contains(&None));
    let elsewhere = crate::store::UnattributedCorrelation {
        segment: rows[1].segment,
        ..rows[0]
    };
    let fill = |rig: &Rig, row| {
        rig.store()
            .attribute_correlations(&attributed(&[row]))
            .unwrap()
    };
    assert_eq!(fill(&rig, elsewhere), 0);
    assert_eq!(fill(&rig, rows[0]), 1);

    let [waits, correlated] = consumed(40, compose_key(0, 540));
    rig.push([created(40, None), waits, correlated, completed(40)]);
    let hot = rig.store().unattributed_correlations(None, 10).unwrap();
    assert_eq!((hot.len(), hot[0].segment), (1, None));
    rig.drain();
    assert_eq!(fill(&rig, hot[0]), 1);
    assert_eq!(swept(rig.store()).len(), 2);
}
