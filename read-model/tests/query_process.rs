//! `process` family on the query layer (ADR 0073, epic #3641): every declared
//! filter operator and every sortable field, through the layer and through
//! the in-memory reference, page by page in both directions; and every
//! declared filter served by an index, never by a scan of the instance table.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::resources::process::{PROCESS_DEFINITIONS, PROCESS_INSTANCES};
use nanobpmn_read_model::query::testing::{
    differential_walk, explain_spec, plan_scans, plan_uses_index, spec_matches,
};
use nanobpmn_read_model::query::{
    Cursor, Op, PageDirection, Predicate, QuerySpec, ResourceDecl, Sort, Value,
};

#[derive(Clone, Debug)]
struct Inst {
    key: i64,
    def_id: String,
    def_key: String,
    version: i64,
    state: i64,
    start: i64,
    incident: i64,
    suspended: Option<i64>,
}

fn instances() -> Vec<Inst> {
    (0..53i64)
        .map(|i| Inst {
            key: (1 << 40) + i * 7 % 53,
            def_id: format!("proc-{}", i % 4),
            def_key: format!("{}", 9000 + i % 5),
            version: 1 + i % 3,
            state: i % 4,
            // Duplicated start dates exercise the key tie-break.
            start: 1_000 + (i % 9),
            incident: i64::from(i % 6 == 0),
            suspended: (i % 4 == 0 && i % 3 == 0).then_some(5_000 + i),
        })
        .collect()
}

fn inst_value(r: &Inst, field: &str) -> Value {
    match field {
        "processInstanceKey" => Value::Int(r.key),
        "processDefinitionId" => Value::Text(r.def_id.clone()),
        "processDefinitionKey" => Value::Text(r.def_key.clone()),
        "state" => Value::Int(r.state),
        "hasIncident" => Value::Int(r.incident),
        "suspended" => Value::Int(i64::from(r.suspended.is_some())),
        "startDate" => Value::Int(r.start),
        "processDefinitionVersion" => Value::Int(r.version),
        other => panic!("undeclared field {other}"),
    }
}

fn instance_store(rows: &[Inst]) -> ReadStore {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            for r in rows {
                c.execute(
                    "INSERT INTO process_instances (key, process_id, process_definition_id, \
                     process_definition_key, version, state, start_date_ms, has_incident, tags, \
                     suspended_date_ms) \
                     VALUES (?1, ?2, ?2, ?3, ?4, ?5, ?6, ?7, '[]', ?8)",
                    rusqlite::params![
                        r.key,
                        r.def_id,
                        r.def_key,
                        r.version,
                        r.state,
                        r.start,
                        r.incident,
                        r.suspended
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();
    store
}

fn pred(field: &str, op: Op, values: Vec<Value>) -> Predicate {
    Predicate {
        field: field.into(),
        op,
        values,
    }
}

/// One predicate per declared (field, operator) pair of `resource`.
fn operator_cases(
    resource: &ResourceDecl,
    sample: impl Fn(&str) -> (Value, Value),
) -> Vec<Predicate> {
    let mut out = Vec::new();
    for f in resource.fields {
        for op in f.ops {
            let (a, b) = sample(f.name);
            out.push(match op {
                Op::Eq => pred(f.name, Op::Eq, vec![a]),
                Op::In => pred(f.name, Op::In, vec![a, b]),
                other => panic!("undeclared op {other:?} in the process family"),
            });
        }
    }
    out
}

fn walk<R>(
    store: &ReadStore,
    resource: &ResourceDecl,
    rows: &[R],
    spec: &QuerySpec,
    key_of: impl Fn(&R) -> i64,
    value_of: impl Fn(&R, &str) -> Value + Copy,
) {
    store
        .with_read_conn(|c| {
            let walked = differential_walk(
                c,
                resource,
                spec,
                rows,
                &key_of,
                value_of,
                |r| spec_matches(resource, r, &spec.predicates, value_of),
                |_, _, _| panic!("process predicates are all pushed down"),
            );
            if let Err(e) = walked {
                panic!("{spec:?}: {e}");
            }
            Ok(())
        })
        .unwrap();
}

fn sorts(resource: &ResourceDecl) -> Vec<Option<Sort>> {
    let mut out = vec![None];
    for f in resource.fields.iter().filter(|f| f.sortable) {
        for descending in [false, true] {
            out.push(Some(Sort {
                field: f.name.into(),
                descending,
            }));
        }
    }
    out
}

fn inst_sample(field: &str) -> (Value, Value) {
    match field {
        "processInstanceKey" => (Value::Int((1 << 40) + 3), Value::Int((1 << 40) + 11)),
        "processDefinitionId" => (Value::Text("proc-1".into()), Value::Text("proc-3".into())),
        "processDefinitionKey" => (Value::Text("9001".into()), Value::Text("9004".into())),
        "state" => (Value::Int(2), Value::Int(3)),
        "hasIncident" | "suspended" => (Value::Int(1), Value::Int(0)),
        _ => (Value::Int(2), Value::Int(3)),
    }
}

#[test]
fn process_instances_match_the_reference_for_every_operator_and_sort() {
    let rows = instances();
    let store = instance_store(&rows);
    let mut cases: Vec<Vec<Predicate>> = vec![Vec::new()];
    cases.extend(
        operator_cases(&PROCESS_INSTANCES, inst_sample)
            .into_iter()
            .map(|p| vec![p]),
    );
    // A conjunction, as the gateway builds from several filter fields.
    cases.push(vec![
        pred(
            "processDefinitionId",
            Op::Eq,
            vec![Value::Text("proc-2".into())],
        ),
        pred("state", Op::In, vec![Value::Int(0), Value::Int(2)]),
    ]);
    for predicates in &cases {
        for sort in sorts(&PROCESS_INSTANCES) {
            for limit in [1, 4, 100] {
                let spec = QuerySpec {
                    predicates: predicates.clone(),
                    sort: sort.clone().into_iter().collect(),
                    limit,
                    ..QuerySpec::default()
                };
                walk(
                    &store,
                    &PROCESS_INSTANCES,
                    &rows,
                    &spec,
                    |r| r.key,
                    inst_value,
                );
            }
        }
    }
}

/// The indexes each declared process-instance filter may read through (a
/// sort index's ascending and `DESC` twins share the filter's leading column,
/// so the planner may pick either). An empty list means a primary-key seek.
const INSTANCE_FILTER_INDEX: &[(&str, &[&str])] = &[
    // The key is the rowid; the planner may also seek the unsigned-key
    // index on `key = ?`, equally bounded.
    ("processInstanceKey", &["qx_process_instances_unsigned_key"]),
    (
        "processDefinitionId",
        &[
            "qx_process_instances_definition_id",
            "qx_process_instances_definition_id_desc",
            "qx_process_instances_definition_id_start_date",
            "qx_process_instances_definition_id_start_date_desc",
        ],
    ),
    (
        "processDefinitionKey",
        // `$in` may seek the single-column schema index per value.
        &[
            "qx_process_instances_definition_key_unsigned_key",
            "idx_process_instances_definition",
        ],
    ),
    (
        "state",
        &[
            "qx_process_instances_state_unsigned_key",
            "idx_process_instances_state",
            // The #3999 filter × sort composites lead with `state` too.
            "qx_process_instances_state_definition_id",
            "qx_process_instances_state_definition_id_desc",
            "qx_process_instances_state_start_date",
            "qx_process_instances_state_start_date_desc",
            "qx_process_instances_state_version",
            "qx_process_instances_state_version_desc",
        ],
    ),
    (
        "suspended",
        &[
            "qx_process_instances_suspended_state_unsigned_key",
            "qx_process_instances_suspended_unsigned_key",
            "qx_process_instances_suspended_definition_id",
            "qx_process_instances_suspended_definition_id_desc",
            "qx_process_instances_suspended_start_date",
            "qx_process_instances_suspended_start_date_desc",
            "qx_process_instances_suspended_version",
            "qx_process_instances_suspended_version_desc",
        ],
    ),
    (
        "hasIncident",
        &[
            "qx_process_instances_has_incident",
            "qx_process_instances_has_incident_desc",
            "qx_process_instances_has_incident_definition_id",
            "qx_process_instances_has_incident_definition_id_desc",
            "qx_process_instances_has_incident_start_date",
            "qx_process_instances_has_incident_start_date_desc",
            "qx_process_instances_has_incident_version",
            "qx_process_instances_has_incident_version_desc",
        ],
    ),
    (
        "processDefinitionVersion",
        &[
            "qx_process_instances_version",
            "qx_process_instances_version_desc",
        ],
    ),
];

#[test]
fn every_process_instance_filter_is_served_by_an_index() {
    let store = instance_store(&instances());
    // Make the planner prefer indexes as it would on a large table.
    store
        .with_read_conn(|c| Ok(c.execute_batch("ANALYZE")?))
        .unwrap();
    for p in operator_cases(&PROCESS_INSTANCES, inst_sample) {
        let index = INSTANCE_FILTER_INDEX
            .iter()
            .find(|(f, _)| *f == p.field)
            .unwrap_or_else(|| panic!("no index recorded for filter {}", p.field))
            .1;
        let spec = QuerySpec {
            predicates: vec![p.clone()],
            limit: 50,
            ..QuerySpec::default()
        };
        let plan = store
            .with_read_conn(|c| explain_spec(c, &PROCESS_INSTANCES, &spec))
            .unwrap();
        assert!(!plan_scans(&plan, "process_instances"), "{p:?}: {plan:?}");
        let pk_seek = p.field == "processInstanceKey"
            && plan.iter().any(|l| l.contains("INTEGER PRIMARY KEY"));
        assert!(
            pk_seek || index.iter().any(|i| plan_uses_index(&plan, i)),
            "{p:?}: {plan:?}"
        );
    }
}

/// Every compilable order — the unsorted default and each sortable field,
/// both sort directions, both page directions — is read off an index with no
/// temporary sort at all, not even of the trailing `(key < 0), key`
/// tie-break (`TEMP B-TREE FOR RIGHT PART OF ORDER BY`): a large equal-value
/// group (e.g. every instance `hasIncident = false`) would otherwise be
/// sorted in full before `LIMIT`.
fn assert_every_order_is_index_served(store: &ReadStore, resource: &ResourceDecl, table: &str) {
    for sort in sorts(resource) {
        for direction in [PageDirection::After, PageDirection::Before] {
            let spec = QuerySpec {
                sort: sort.clone().into_iter().collect(),
                direction,
                limit: 50,
                ..QuerySpec::default()
            };
            let plan = store
                .with_read_conn(|c| explain_spec(c, resource, &spec))
                .unwrap();
            assert!(
                !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "{table} {sort:?} {direction:?}: {plan:?}"
            );
            assert!(
                plan.iter().any(
                    |l| l.contains("USING INDEX qx_") || l.contains("USING COVERING INDEX qx_")
                ),
                "{table} {sort:?} {direction:?}: {plan:?}"
            );
        }
    }
}

#[test]
fn every_sort_and_page_direction_reads_an_index_without_sorting() {
    let store = instance_store(&instances());
    assert_every_order_is_index_served(&store, &PROCESS_INSTANCES, "process_instances");
    let store = definition_store(&definitions());
    assert_every_order_is_index_served(&store, &PROCESS_DEFINITIONS, "process_definitions");
}

#[test]
fn definition_id_filter_sorted_by_start_date_reads_the_composite_index() {
    let store = instance_store(&instances());
    for descending in [true, false] {
        let spec = QuerySpec {
            predicates: vec![pred(
                "processDefinitionId",
                Op::Eq,
                vec![Value::Text(instances()[0].def_id.clone())],
            )],
            sort: vec![Sort {
                field: "startDate".into(),
                descending,
            }],
            limit: 50,
            ..QuerySpec::default()
        };
        let plan = store
            .with_read_conn(|c| explain_spec(c, &PROCESS_INSTANCES, &spec))
            .unwrap();
        assert!(
            plan_uses_index(&plan, "qx_process_instances_definition_id_start_date")
                || plan_uses_index(&plan, "qx_process_instances_definition_id_start_date_desc"),
            "{plan:?}"
        );
        // Bounded work: no sort at all (not even of the key tie-break).
        assert!(!plan.iter().any(|l| l.contains("TEMP B-TREE")), "{plan:?}");
    }
}

/// Default-order pages filtered by `state`, `processDefinitionKey`, or REST
/// `ACTIVE` / `SUSPENDED` (`state = 0 AND suspended = ?`) read an index that
/// serves both the filter and the `(key < 0), key` order: no temporary sort,
/// so the work is bounded by `LIMIT`, not by the matching history.
#[test]
fn filtered_default_order_pages_read_an_ordered_index() {
    let store = instance_store(&instances());
    let cases: Vec<(Vec<Predicate>, &str)> = vec![
        (
            vec![pred("state", Op::Eq, vec![Value::Int(0)])],
            "qx_process_instances_state_unsigned_key",
        ),
        (
            vec![pred(
                "processDefinitionKey",
                Op::Eq,
                vec![Value::Text("1".into())],
            )],
            "qx_process_instances_definition_key_unsigned_key",
        ),
        (
            vec![
                pred("state", Op::Eq, vec![Value::Int(0)]),
                pred("suspended", Op::Eq, vec![Value::Int(1)]),
            ],
            "qx_process_instances_suspended_state_unsigned_key",
        ),
        (
            vec![
                pred("state", Op::Eq, vec![Value::Int(0)]),
                pred("suspended", Op::Eq, vec![Value::Int(0)]),
            ],
            "qx_process_instances_suspended_state_unsigned_key",
        ),
    ];
    for (predicates, index) in cases {
        for direction in [PageDirection::After, PageDirection::Before] {
            let spec = QuerySpec {
                predicates: predicates.clone(),
                direction,
                limit: 50,
                ..QuerySpec::default()
            };
            let plan = store
                .with_read_conn(|c| explain_spec(c, &PROCESS_INSTANCES, &spec))
                .unwrap();
            assert!(plan_uses_index(&plan, index), "{predicates:?}: {plan:?}");
            assert!(
                !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "{predicates:?} {direction:?}: {plan:?}"
            );
        }
    }
}

#[derive(Clone, Debug)]
struct Def {
    key: i64,
    id: String,
    version: i64,
    latest: i64,
    suspended: i64,
}

fn definitions() -> Vec<Def> {
    let mut out = Vec::new();
    let mut key = 2_251_799_813_685_249i64;
    for (id, versions) in [("a", 3), ("b", 1), ("c", 4), ("d", 2)] {
        for v in 1..=versions {
            out.push(Def {
                key,
                id: id.into(),
                version: v,
                latest: i64::from(v == versions),
                suspended: i64::from(v == 2),
            });
            key += 5;
        }
    }
    out
}

fn def_value(r: &Def, field: &str) -> Value {
    match field {
        "processDefinitionKey" => Value::Int(r.key),
        "processDefinitionId" => Value::Text(r.id.clone()),
        "version" => Value::Int(r.version),
        "isLatestVersion" => Value::Int(r.latest),
        "suspended" => Value::Int(r.suspended),
        other => panic!("undeclared field {other}"),
    }
}

fn definition_store(rows: &[Def]) -> ReadStore {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            for r in rows {
                c.execute(
                    "INSERT INTO process_definitions \
                     (key, process_id, version, suspended, is_latest) \
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    rusqlite::params![r.key, r.id, r.version, r.suspended, r.latest],
                )?;
            }
            Ok(())
        })
        .unwrap();
    store
}

fn def_sample(field: &str) -> (Value, Value) {
    match field {
        "processDefinitionKey" => (
            Value::Int(2_251_799_813_685_249 + 10),
            Value::Int(2_251_799_813_685_249 + 25),
        ),
        "processDefinitionId" => (Value::Text("c".into()), Value::Text("b".into())),
        "version" => (Value::Int(2), Value::Int(4)),
        _ => (Value::Int(1), Value::Int(0)),
    }
}

#[test]
fn process_definitions_match_the_reference_for_every_operator_and_sort() {
    let rows = definitions();
    let store = definition_store(&rows);
    let mut cases: Vec<Vec<Predicate>> = vec![Vec::new()];
    cases.extend(
        operator_cases(&PROCESS_DEFINITIONS, def_sample)
            .into_iter()
            .map(|p| vec![p]),
    );
    cases.push(vec![pred("isLatestVersion", Op::Eq, vec![Value::Int(0)])]);
    cases.push(vec![pred("suspended", Op::Eq, vec![Value::Int(0)])]);
    for predicates in &cases {
        for sort in sorts(&PROCESS_DEFINITIONS) {
            for limit in [1, 3, 100] {
                let spec = QuerySpec {
                    predicates: predicates.clone(),
                    sort: sort.clone().into_iter().collect(),
                    limit,
                    ..QuerySpec::default()
                };
                walk(
                    &store,
                    &PROCESS_DEFINITIONS,
                    &rows,
                    &spec,
                    |r| r.key,
                    def_value,
                );
            }
        }
    }
}

#[test]
fn process_definition_filters_read_their_index() {
    let store = definition_store(&definitions());
    for p in operator_cases(&PROCESS_DEFINITIONS, def_sample) {
        let spec = QuerySpec {
            predicates: vec![p.clone()],
            limit: 50,
            ..QuerySpec::default()
        };
        let plan = store
            .with_read_conn(|c| explain_spec(c, &PROCESS_DEFINITIONS, &spec))
            .unwrap();
        match p.field.as_str() {
            "processDefinitionKey" => assert!(
                plan.iter().any(|l| l.contains("INTEGER PRIMARY KEY")),
                "{p:?}: {plan:?}"
            ),
            "isLatestVersion" => assert!(
                plan_uses_index(&plan, "qx_process_definitions_is_latest"),
                "{p:?}: {plan:?}"
            ),
            "processDefinitionId" | "version" => {
                // `version` alone narrows nothing without its id; the id
                // filter seeks the (id, version) index. The table is
                // bounded by deployments, not by run volume.
                assert!(
                    plan_uses_index(&plan, "idx_process_definitions_id_version")
                        || (p.field == "processDefinitionId"
                            && (plan_uses_index(&plan, "qx_process_definitions_process_id")
                                || plan_uses_index(
                                    &plan,
                                    "qx_process_definitions_process_id_desc"
                                )))
                        || p.field == "version",
                    "{p:?}: {plan:?}"
                );
            }
            "suspended" => assert!(
                plan_uses_index(&plan, "qx_process_definitions_suspended_unsigned_key"),
                "{p:?}: {plan:?}"
            ),
            other => panic!("unexpected field {other}"),
        }
        // An `$in` merges several ranges (and a key seek is bounded by its
        // list); an equality filter must read its rows already in order.
        if p.op == Op::Eq && p.field != "processDefinitionKey" {
            assert!(
                !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "{p:?}: {plan:?}"
            );
        }
        if p.field == "processDefinitionId" {
            assert!(!plan_scans(&plan, "process_definitions"), "{p:?}: {plan:?}");
        }
    }
}

/// Cursored pages (`searchAfter` / `searchBefore`) of every declared order
/// seek the `qx_*` ordering index on a range of the sort key (or of the key
/// tie-break), so a deep page costs work proportional to the page, not to the
/// history before the cursor (#3922): no bare scan of the table, no indexed
/// walk from the index start (`SCAN … USING INDEX`), and no temporary sort
/// of an index range. A cursor compiles to disjoint seekable arms, each
/// stopped by `LIMIT`; the only sort allowed is the outer merge of those
/// bounded arms (at most `arms * (limit + 1)` rows).
fn assert_every_cursored_order_seeks(
    store: &ReadStore,
    resource: &ResourceDecl,
    table: &str,
    sample: fn(&str) -> (Value, Value),
    cursor_key: i64,
) {
    for sort in sorts(resource) {
        let sort_value = match &sort {
            Some(s) => sample(&s.field).0,
            None => Value::Int(cursor_key),
        };
        for direction in [PageDirection::After, PageDirection::Before] {
            let spec = QuerySpec {
                sort: sort.clone().into_iter().collect(),
                cursor: Some(Cursor {
                    sort_values: vec![sort_value.clone()],
                    key: cursor_key,
                }),
                direction,
                limit: 50,
                ..QuerySpec::default()
            };
            let plan = store
                .with_read_conn(|c| explain_spec(c, resource, &spec))
                .unwrap();
            let ctx = format!("{table} {sort:?} {direction:?}: {plan:?}");
            let compound = plan.iter().any(|l| l.contains("COMPOUND QUERY"));
            for (i, l) in plan.iter().enumerate() {
                if l.contains("TEMP B-TREE") {
                    assert!(
                        compound
                            && i + 1 == plan.len()
                            && l.trim() == "USE TEMP B-TREE FOR ORDER BY",
                        "only the outer merge of bounded arms may sort: {ctx}"
                    );
                }
            }
            let reads: Vec<&String> = plan
                .iter()
                .filter(|l| {
                    let l = l.trim_start();
                    l.starts_with(&format!("SCAN {table}"))
                        || l.starts_with(&format!("SEARCH {table}"))
                })
                .collect();
            assert!(!reads.is_empty(), "{ctx}");
            let mut ranged = false;
            for l in reads {
                let l = l.trim_start();
                // `<expr>=?` is an expression-index equality, not a range:
                // strip the placeholder before looking for a comparison.
                let ops = l.replace("<expr>", "");
                ranged |= ops.contains('>') || ops.contains('<');
                assert!(l.starts_with("SEARCH "), "{ctx}");
                assert!(
                    l.contains("USING INDEX qx_")
                        || l.contains("USING COVERING INDEX qx_")
                        || l.contains("USING INTEGER PRIMARY KEY"),
                    "{ctx}"
                );
                // A seek, never an unconstrained index walk.
                assert!(l.ends_with(')') && l.contains(" ("), "{ctx}");
            }
            assert!(ranged, "a range on the sort key or tie-break: {ctx}");
        }
    }
}

#[test]
fn every_cursored_order_seeks_the_ordering_index() {
    let store = instance_store(&instances());
    assert_every_cursored_order_seeks(
        &store,
        &PROCESS_INSTANCES,
        "process_instances",
        inst_sample,
        (1 << 40) + 7,
    );
    let store = definition_store(&definitions());
    assert_every_cursored_order_seeks(
        &store,
        &PROCESS_DEFINITIONS,
        "process_definitions",
        def_sample,
        2_251_799_813_685_249 + 15,
    );
}

/// Every page of `spec`, each read past the previous page's edge cursor, with
/// `between` run once after the first page (#3886).
fn walk_with_change(store: &ReadStore, spec: &QuerySpec, between: impl FnOnce()) -> Vec<i64> {
    use nanobpmn_read_model::query::{ReadOptions, RowBudget};
    let opts = ReadOptions {
        budget: RowBudget(10_000),
        explain: false,
    };
    let mut between = Some(between);
    let mut spec = spec.clone();
    let mut seen = Vec::new();
    for _ in 0..1_000 {
        let (page, _) = store
            .select_keys(&PROCESS_INSTANCES, &spec, opts, &mut |_, _, _| Ok(true))
            .unwrap();
        seen.extend(page.items.iter().copied());
        if !page.has_more {
            return seen;
        }
        if let Some(f) = between.take() {
            f();
        }
        spec.cursor = match spec.direction {
            PageDirection::After => page.last,
            PageDirection::Before => page.first,
        };
    }
    panic!("walk did not terminate: {spec:?}");
}

#[test]
/// An incident created or resolved between page reads (#3886) moves at most
/// the toggled instance: under the default key order nothing repeats or is
/// skipped (the sort key never changes); under a `hasIncident` sort every
/// other instance is still returned exactly once, and the toggled one at
/// most twice (keyset pagination follows the row to its new position — it
/// is never duplicated by, nor hides, its neighbours).
///
/// Scope: this pins the read-model keyset walk, whose cursor carries the
/// boundary row's sort value as read. The REST cursor pins the same value
/// (#4235); the handler-level walk is pinned by
/// `boundary_row_toggled_between_pages_never_skips_or_repeats_other_rows`
/// in `server/src/search/process/tests.rs`.
fn incident_toggled_between_pages_never_repeats_or_skips_other_rows() {
    let rows = instances();
    let mut orders = vec![None];
    for descending in [false, true] {
        orders.push(Some(Sort {
            field: "hasIncident".into(),
            descending,
        }));
    }
    for sort in orders {
        for direction in [PageDirection::After, PageDirection::Before] {
            for toggled in &rows {
                let store = instance_store(&rows);
                let spec = QuerySpec {
                    sort: sort.clone().into_iter().collect(),
                    direction,
                    limit: 5,
                    ..QuerySpec::default()
                };
                let key = toggled.key;
                let walked = walk_with_change(&store, &spec, || {
                    store
                        .with_read_conn(|c| {
                            c.execute(
                                "UPDATE process_instances SET has_incident = 1 - has_incident \
                                 WHERE key = ?1",
                                [key],
                            )?;
                            Ok(())
                        })
                        .unwrap();
                });
                let ctx = format!("{sort:?} {direction:?} toggling {key}");
                for r in &rows {
                    let n = walked.iter().filter(|k| **k == r.key).count();
                    if r.key == key && sort.is_some() {
                        assert!(n <= 2, "{ctx}: toggled row seen {n} times");
                    } else {
                        assert_eq!(n, 1, "{ctx}: row {} seen {n} times", r.key);
                    }
                }
            }
        }
    }
}
