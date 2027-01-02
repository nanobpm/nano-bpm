//! `jobs` declarations: every declared filter is index-served, and the layer
//! matches the in-memory reference for every operator, sort and page.

use std::collections::BTreeMap;

use rusqlite::Connection;

use super::*;
use crate::ReadStore;
use crate::query::testing::{
    differential_walk, explain_spec, plan_is_page_bounded, plan_scans, plan_uses_index,
    spec_matches,
};
use crate::query::{PageDirection, Predicate, QuerySpec, Sort, Value, compile};

const STATES: [JobState; 6] = [
    JobState::Created,
    JobState::Activated,
    JobState::Failed,
    JobState::Errored,
    JobState::Completed,
    JobState::Canceled,
];

/// Deterministic jobs: keys straddle the signed boundary (unsigned order),
/// texts repeat so ties exercise the key tiebreak.
fn seed(c: &Connection) -> rusqlite::Result<()> {
    let texts = ["a", "ab", "B", "", "ä", "a*b"];
    let mut s: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = || {
        s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (s >> 33) as usize
    };
    for i in 0..48i64 {
        let key = if i % 7 == 0 { -1 - i } else { i * 3 + 1 };
        c.execute(
            "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
             job_type, state, retries, process_definition_id, process_definition_key, \
             created_at_ms, last_update_ms, end_ms, deadline_ms, error_code, \
             error_message, has_failed_with_retries_left, priority) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 3, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
            rusqlite::params![
                key,
                (next() % 5) as i64 + 100,
                if i % 11 == 0 {
                    -5
                } else {
                    (next() % 6) as i64 + 200
                },
                texts[next() % texts.len()],
                texts[next() % texts.len()],
                state_code(STATES[next() % STATES.len()]),
                texts[next() % texts.len()],
                ["7", "8", "07"][next() % 3],
                // Negative timestamps (a corrupt row) read clamped to 0: the SQL
                // order must agree with that clamp, ties included.
                (next() % 4) as i64 * 1000 - 1000,
                // Nullable timestamps: absent, negative (read clamped), set.
                [None, Some(-3), Some(0), Some(1000), Some(4)][next() % 5],
                [None, Some(-3), Some(0), Some(1000), Some(4)][next() % 5],
                [None, Some(0), Some(1000), Some(4)][next() % 4],
                [None, Some("a"), Some("B"), Some(""), Some("a*b")][next() % 5],
                [None, Some("ab"), Some("ä"), Some("a\0b")][next() % 4],
                (next() % 2) as i64,
                [None, Some(-3), Some(0), Some(4), Some(1000)][next() % 5],
            ],
        )?;
    }
    Ok(())
}

fn value_of(j: &JobRow, field: &str) -> Value {
    let t = |s: &str| Value::Text(s.to_owned());
    match field {
        "jobKey" => Value::Int(j.key as i64),
        "processInstanceKey" => Value::Int(j.instance_key as i64),
        "elementInstanceKey" => Value::Int(j.element_instance_key as i64),
        "processDefinitionKey" => t(&j.process_definition_key),
        "type" => t(&j.job_type),
        "elementId" => t(&j.element_id),
        "processDefinitionId" => t(&j.process_definition_id),
        "state" => Value::Int(state_code(j.state)),
        "creationTime" => Value::Int(j.created_at_ms as i64),
        "lastUpdateTime" => j
            .last_update_ms
            .map_or(Value::Null, |v| Value::Int(v as i64)),
        "endTime" => Value::Int(end_time_value(j.end_ms)),
        "deadline" => j.deadline_ms.map_or(Value::Null, |v| Value::Int(v as i64)),
        "errorCode" => j.error_code.as_deref().map_or(Value::Null, t),
        "errorMessage" => j.error_message.as_deref().map_or(Value::Null, t),
        "hasFailedWithRetriesLeft" => Value::Int(i64::from(j.has_failed_with_retries_left)),
        "priority" => j.priority.map_or(Value::Null, |v| Value::Int(v.into())),
        other => panic!("undeclared field {other}"),
    }
}

fn samples(field: &FieldDecl) -> Vec<Value> {
    let t = |s: &str| Value::Text(s.to_owned());
    if field.name == "hasFailedWithRetriesLeft" {
        // `1` first: the `=` sample is the partial-index (guarded) value.
        return vec![Value::Int(1), Value::Int(0)];
    }
    match field.ty {
        ColumnType::Text => vec![t("a"), t("B"), t(""), t("07"), t("7")],
        ColumnType::Key => vec![
            Value::Int(101),
            Value::Int(-5),
            Value::Int(4),
            Value::Int(-8),
        ],
        ColumnType::Integer => vec![Value::Int(0), Value::Int(4), Value::Int(1)],
    }
}

fn all_rows(c: &Connection) -> Vec<JobRow> {
    let mut st = c
        .prepare(&format!("SELECT {} FROM jobs", crate::store::JOB_COLS))
        .unwrap();
    st.query_map([], crate::store::map_job)
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

fn walk(c: &Connection, rows: &[JobRow], spec: &QuerySpec) {
    let by_key: BTreeMap<i64, u64> = rows.iter().map(|r| (r.key as i64, r.key)).collect();
    differential_walk(
        c,
        &JOBS,
        spec,
        rows,
        |r| r.key as i64,
        value_of,
        |r| spec_matches(&JOBS, r, &spec.predicates, value_of),
        |conn: &Connection, k, preds: &[Predicate]| {
            // The production residual reads the row through `job_on`.
            let row = job_on(conn, k)?;
            assert_eq!(row.as_ref().map(|r| r.key), by_key.get(&k).copied());
            Ok(row.is_some_and(|r| spec_matches(&JOBS, &r, preds, value_of)))
        },
    )
    .unwrap_or_else(|e| panic!("{spec:?}: {e}"));
}

#[test]
fn every_declared_operator_and_sort_matches_the_reference() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed(c)?;
            let rows = all_rows(c);
            let mut sorts: Vec<Option<Sort>> = vec![None];
            for f in JOBS.fields.iter().filter(|f| f.sortable) {
                for descending in [false, true] {
                    sorts.push(Some(Sort {
                        field: f.name.to_owned(),
                        descending,
                    }));
                }
            }
            for f in JOBS.fields {
                let vals = samples(f);
                for &op in f.ops {
                    let values = match op {
                        Op::IsNull | Op::IsNotNull => Vec::new(),
                        Op::In | Op::NotIn => vals.clone(),
                        _ => vals[..1].to_vec(),
                    };
                    for sort in &sorts {
                        for limit in [1, 4, 50] {
                            let spec = QuerySpec {
                                predicates: vec![Predicate {
                                    field: f.name.to_owned(),
                                    op,
                                    values: values.clone(),
                                }],
                                sort: sort.clone().into_iter().collect(),
                                cursor: None,
                                direction: PageDirection::After,
                                limit,
                            };
                            walk(c, &rows, &spec);
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

/// Every declared filter seeks an index for its selective operators (`=`,
/// `IN`): no SCAN of `jobs`.
#[test]
fn every_declared_filter_uses_an_index() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed(c)?;
            for f in JOBS.fields.iter().filter(|f| !f.ops.is_empty()) {
                for op in [Op::Eq, Op::In] {
                    if !f.ops.contains(&op) {
                        continue;
                    }
                    let v = samples(f);
                    let spec = QuerySpec {
                        predicates: vec![Predicate {
                            field: f.name.to_owned(),
                            op,
                            values: if op == Op::In { v } else { v[..1].to_vec() },
                        }],
                        sort: Vec::new(),
                        cursor: None,
                        direction: PageDirection::After,
                        limit: 50,
                    };
                    let plan = explain_spec(c, &JOBS, &spec)?;
                    // A full index walk is a scan (#3982), unless the index is
                    // partial: its predicate is the filter (open jobs only).
                    let partial_walk = INDEXES
                        .iter()
                        .filter(|i| i.where_clause.is_some())
                        .any(|i| plan_uses_index(&plan, i.name));
                    // A mixed open/closed `state IN` never walks every job
                    // (#4190), which a partial walk in the same plan would hide.
                    assert!(
                        !plan_uses_index(&plan, "qx_jobs_key_order"),
                        "{} {op:?}: {plan:?}",
                        f.name
                    );
                    assert!(
                        !plan_scans(&plan, "jobs") || partial_walk,
                        "{} {op:?}: {plan:?}",
                        f.name
                    );
                    let served = INDEXES
                        .iter()
                        .map(|i| i.name)
                        .any(|i| plan_uses_index(&plan, i))
                        || plan.iter().any(|l| l.contains("INTEGER PRIMARY KEY"));
                    assert!(served, "{} {op:?}: {plan:?}", f.name);
                    if op == Op::Eq {
                        assert!(
                            !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                            "{} = sorts in a temp B-tree: {plan:?}",
                            f.name
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

/// Each sortable field's sort walks an index in page order, ascending and
/// descending, forwards and backwards (#3880: a `DESC` sort breaks ties by
/// ascending key): no temp B-tree, so a page reads `limit + 1` index
/// entries, not every row.
#[test]
fn every_sortable_field_is_index_ordered() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed(c)?;
            for f in JOBS.fields.iter().filter(|f| f.sortable) {
                for descending in [false, true] {
                    for direction in [PageDirection::After, PageDirection::Before] {
                        let spec = QuerySpec {
                            predicates: vec![],
                            sort: vec![Sort {
                                field: f.name.to_owned(),
                                descending,
                            }],
                            cursor: None,
                            direction,
                            limit: 50,
                        };
                        let plan = explain_spec(c, &JOBS, &spec)?;
                        let what = format!("{} desc={descending} {direction:?}", f.name);
                        // An unfiltered sort walks its ordering index and stops at
                        // `LIMIT`: page-bounded, so a full-walk scan is expected.
                        assert!(plan_is_page_bounded(&plan), "{what}: {plan:?}");
                        assert!(
                            !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                            "{what} sorts in a temp B-tree: {plan:?}"
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn every_job_state_has_a_distinct_code() {
    let mut codes: Vec<i64> = STATES.iter().map(|s| state_code(*s)).collect();
    codes.sort_unstable();
    codes.dedup();
    assert_eq!(codes.len(), STATES.len());
}

/// `jobs_on` reads every requested row, in request order, when the keys span
/// several `PUSHDOWN_MAX_IN` chunks (a page above the bind/IN limit must
/// neither fail nor widen to the whole table).
#[test]
fn jobs_on_reads_every_key_across_the_chunk_boundary() {
    let store = ReadStore::open(None).unwrap();
    let n = crate::PUSHDOWN_MAX_IN as i64 * 2 + 1;
    store
        .with_read_conn(|c| {
            for key in 1..=n + 10 {
                c.execute(
                    "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                     job_type, state, retries, process_definition_id, process_definition_key, \
                     created_at_ms) VALUES (?1, 1, 2, 'e', 't', 0, 3, 'p', '7', 0)",
                    [key],
                )?;
            }
            // Descending, with one absent key: order follows the request.
            let mut keys: Vec<i64> = (1..=n).rev().collect();
            keys.insert(3, n + 1_000);
            let rows = jobs_on(c, &keys)?;
            let got: Vec<i64> = rows.iter().map(|r| r.key as i64).collect();
            let want: Vec<i64> = (1..=n).rev().collect();
            assert_eq!(got, want);
            Ok(())
        })
        .unwrap();
}

/// Seeds `completed` completed `probe` jobs and a fixed set of open jobs
/// (3 `probe`, 2 `other`), keys interleaved so the open rows are spread
/// through the key order, as on a long-lived node.
fn seed_history(c: &Connection, completed: i64) -> rusqlite::Result<()> {
    let ins = |key: i64, ty: &str, state: JobState| {
        c.execute(
            "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
             job_type, state, retries, process_definition_id, process_definition_key, \
             created_at_ms) VALUES (?1, 1, 2, 'e', ?2, ?3, 3, 'p', '7', 0)",
            rusqlite::params![key, ty, state_code(state)],
        )
    };
    for i in 0..completed {
        ins(i * 2 + 1, "probe", JobState::Completed)?;
    }
    for (i, (ty, st)) in [
        ("probe", JobState::Created),
        ("probe", JobState::Activated),
        ("probe", JobState::Created),
        ("other", JobState::Created),
        ("other", JobState::Activated),
    ]
    .into_iter()
    .enumerate()
    {
        let at = completed / 5 * i as i64;
        ins(at * 2 + 2, ty, st)?;
    }
    Ok(())
}

/// The open-state searches nano-workforce issues (#3978, #4182): `state IN
/// (CREATED, ACTIVATED)`, alone, with a `type` and with an instance.
fn open_specs() -> Vec<QuerySpec> {
    let open = vec![
        Value::Int(state_code(JobState::Created)),
        Value::Int(state_code(JobState::Activated)),
    ];
    let state = Predicate {
        field: "state".to_owned(),
        op: Op::In,
        values: open,
    };
    let ty = Predicate {
        field: "type".to_owned(),
        op: Op::Eq,
        values: vec![Value::Text("probe".to_owned())],
    };
    let instance = Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(1)]);
    [
        vec![state.clone()],
        vec![ty, state.clone()],
        vec![instance, state],
    ]
    .into_iter()
    .map(|predicates| QuerySpec {
        predicates,
        sort: Vec::new(),
        cursor: None,
        direction: PageDirection::After,
        limit: 50,
    })
    .collect()
}

/// SQLite VM steps to run `spec`'s phase-1 query to completion.
fn vm_steps(c: &Connection, spec: &QuerySpec) -> i32 {
    vm_steps_of(c, &JOBS, spec)
}

/// [`vm_steps`] on either job table.
fn vm_steps_of(c: &Connection, resource: &ResourceDecl, spec: &QuerySpec) -> i32 {
    let q = compile(resource, spec, None, spec.limit + 1).unwrap();
    let mut stmt = c.prepare(&q.sql).unwrap();
    let mut rows = stmt
        .query(rusqlite::params_from_iter(q.params.iter()))
        .unwrap();
    while rows.next().unwrap().is_some() {}
    drop(rows);
    stmt.get_status(rusqlite::StatementStatus::VmStep)
}

/// [`seed_history`] with half of the history turned into failed jobs and the
/// other half given its own type, so [`both_sides_dense`] matches only the
/// five other jobs.
fn seed_split_history(c: &Connection, history: i64) -> rusqlite::Result<()> {
    seed_history(c, history)?;
    let done = state_code(JobState::Completed);
    c.execute(
        "UPDATE jobs SET job_type = 'half' WHERE state = ?1 AND key % 4 = 1",
        [done],
    )?;
    c.execute(
        "UPDATE jobs SET state = ?2 WHERE state = ?1 AND key % 4 = 3",
        [done, state_code(JobState::Failed)],
    )?;
    Ok(())
}

/// Two negations that each match half of [`seed_split_history`]'s history:
/// neither is sparse enough to drive the read (#4180), so it examines every
/// job to find the few matching both.
fn both_sides_dense() -> Vec<Predicate> {
    let failed = Value::Int(state_code(JobState::Failed));
    vec![
        Predicate::new("state", Op::Neq, vec![failed]),
        Predicate::new("type", Op::Neq, vec![Value::Text("half".to_owned())]),
    ]
}

/// #3978: an open-state search (alone or with a `type`) costs O(open jobs),
/// not O(every job ever completed). On a node with 1.26M completed jobs and
/// ~120 open ones it walked the whole key-order (or type) index: 28 s/call.
/// The cost must not grow with completed history.
#[test]
fn open_job_searches_do_not_scale_with_completed_history() {
    for spec in open_specs() {
        let steps = |completed| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed_history(c, completed)?;
                    Ok(vm_steps(c, &spec))
                })
                .unwrap()
        };
        let (small, large) = (steps(2_000), steps(8_000));
        assert!(
            large <= small + small / 10,
            "{:?}: {small} VM steps at 2k completed jobs, {large} at 8k",
            spec.predicates
        );
    }
}

/// #4182: one instance's jobs in a closed state (the SLA check's FAILED and
/// ERROR_THROWN lookups) never walk its completed jobs, hot or archived, and
/// an open-state lookup never walks the archived ones.
#[test]
fn instance_job_state_searches_do_not_scale_with_completed_history() {
    let states: [&[JobState]; 3] = [
        &[JobState::Failed],
        &[JobState::Errored],
        &[JobState::Created, JobState::Activated],
    ];
    // VM steps of every (table, states, with an `elementId`) search.
    let steps = |completed| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed_history(c, completed)?;
                let cols = "key, instance_key, element_instance_key, element_id, job_type, \
                            state, retries, process_definition_id, process_definition_key, \
                            created_at_ms";
                c.execute_batch(&format!(
                    "INSERT INTO jobs_cold ({cols}) SELECT {cols} FROM jobs WHERE state = {}",
                    state_code(JobState::Completed)
                ))?;
                let mut out = Vec::new();
                for resource in [&JOBS, &JOBS_COLD] {
                    for state in states {
                        for element in [false, true] {
                            let codes: Vec<_> =
                                state.iter().map(|s| Value::Int(state_code(*s))).collect();
                            let op = if codes.len() == 1 { Op::Eq } else { Op::In };
                            let mut predicates = vec![
                                Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(1)]),
                                Predicate::new("state", op, codes),
                            ];
                            if element {
                                let id = Value::Text("e".to_owned());
                                predicates.push(Predicate::new("elementId", Op::Eq, vec![id]));
                            }
                            let spec = QuerySpec {
                                predicates,
                                limit: 50,
                                ..QuerySpec::default()
                            };
                            out.push((
                                format!("{} {state:?} elementId={element}", resource.name),
                                vm_steps_of(c, resource, &spec),
                            ));
                        }
                    }
                }
                Ok(out)
            })
            .unwrap()
    };
    let grows: Vec<_> = steps(1_000)
        .into_iter()
        .zip(steps(4_000))
        .filter(|((_, small), (_, large))| *large > small + small / 10)
        .collect();
    assert!(grows.is_empty(), "{grows:#?}");
}

/// #3978: the open-state searches read through an open-jobs partial index.
#[test]
fn open_job_searches_use_an_open_partial_index() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_history(c, 200)?;
            for spec in open_specs() {
                let plan = explain_spec(c, &JOBS, &spec)?;
                let open = INDEXES
                    .iter()
                    .filter(|i| i.where_clause.is_some())
                    .any(|i| plan_uses_index(&plan, i.name));
                assert!(open, "{:?}: {plan:?}", spec.predicates);
                assert!(
                    !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                    "{:?} sorts in a temp B-tree: {plan:?}",
                    spec.predicates
                );
            }
            Ok(())
        })
        .unwrap();
}

/// Each partial index's predicate is exactly one guard's literal term, so the
/// planner can match it (a drifted string silently disables it).
#[test]
fn partial_indexes_match_a_guard() {
    let column = JOBS.field(OPEN_GUARD.field).unwrap().column;
    assert_eq!(OPEN_WHERE, OPEN_GUARD.sql(column));
    assert_eq!(CLOSED_WHERE, CLOSED_GUARD.sql(column));
    assert_eq!(NOT_CLOSED_WHERE, CLOSED_GUARD.complement_sql(column));
    let retries = JOBS.field(RETRIES_LEFT_GUARD.field).unwrap().column;
    assert_eq!(RETRIES_LEFT_WHERE, RETRIES_LEFT_GUARD.sql(retries));
    assert_eq!(NO_RETRIES_LEFT_WHERE, NO_RETRIES_LEFT_GUARD.sql(retries));
    // A nullable text field's partial index holds its non-NULL rows: every
    // value comparison implies `IS NOT NULL`, so SQLite proves it unaided.
    // Its other one holds the rest, for a sole `IS NULL` (#4194).
    let null_tests: Vec<String> = JOBS
        .fields
        .iter()
        .filter(|f| f.ops.contains(&Op::IsNull) && f.ty == ColumnType::Text)
        .flat_map(|f| ["IS NOT NULL", "IS NULL"].map(|t| format!("{} {t}", f.column)))
        .collect();
    let partial: Vec<_> = INDEXES
        .iter()
        .filter(|i| i.where_clause.is_some())
        .collect();
    assert!(!partial.is_empty());
    for i in partial {
        assert!(
            matches!(i.where_clause, Some(w) if w == OPEN_WHERE || w == CLOSED_WHERE
                || w == NOT_CLOSED_WHERE
                || w == RETRIES_LEFT_WHERE || w == NO_RETRIES_LEFT_WHERE
                || null_tests.iter().any(|n| n == w)),
            "{}",
            i.name
        );
    }
}

/// Open and closed codes partition the job states: every state is in
/// exactly one guard, so a new state cannot silently miss its index.
#[test]
fn open_and_closed_states_partition_the_states() {
    for s in STATES {
        let c = state_code(s);
        assert!(
            OPEN_STATES.contains(&c) != CLOSED_STATES.contains(&c),
            "{s:?}"
        );
    }
    assert_eq!(OPEN_STATES.len() + CLOSED_STATES.len(), STATES.len());
}

/// `state = <closed>` searches over a history dominated by other states.
fn closed_specs() -> Vec<QuerySpec> {
    [JobState::Failed, JobState::Errored, JobState::Canceled]
        .into_iter()
        .map(|s| QuerySpec {
            predicates: vec![Predicate {
                field: "state".to_owned(),
                op: Op::Eq,
                values: vec![Value::Int(state_code(s))],
            }],
            sort: Vec::new(),
            cursor: None,
            direction: PageDirection::After,
            limit: 50,
        })
        .collect()
}

/// #3880: a closed-state search seeks the state-leading closed partial
/// index, in page order, so its cost does not grow with the other states'
/// history (it walked the whole key-order index before).
#[test]
fn closed_state_searches_seek_and_do_not_scale_with_history() {
    for spec in closed_specs() {
        let run = |completed| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed_history(c, completed)?;
                    for k in 0..3 {
                        c.execute(
                            "INSERT INTO jobs (key, instance_key, element_instance_key, \
                             element_id, job_type, state, retries, process_definition_id, \
                             process_definition_key, created_at_ms) \
                             VALUES (?1, 1, 2, 'e', 'probe', ?2, 3, 'p', '7', 0)",
                            rusqlite::params![
                                completed * 3 + k,
                                match &spec.predicates[0].values[0] {
                                    Value::Int(i) => *i,
                                    _ => unreachable!(),
                                }
                            ],
                        )?;
                    }
                    let plan = explain_spec(c, &JOBS, &spec)?;
                    Ok((vm_steps(c, &spec), plan))
                })
                .unwrap()
        };
        let ((small, plan), (large, _)) = (run(2_000), run(8_000));
        assert!(
            plan_uses_index(&plan, "qx_jobs_closed_state"),
            "{:?}: {plan:?}",
            spec.predicates
        );
        assert!(
            !plan.iter().any(|l| l.contains("TEMP B-TREE")),
            "{:?} sorts in a temp B-tree: {plan:?}",
            spec.predicates
        );
        assert!(
            large <= small + small / 10,
            "{:?}: {small} VM steps at 2k completed jobs, {large} at 8k",
            spec.predicates
        );
    }
}

/// The mixed open/closed `state IN` searches (#4190), whose matches are a
/// fixed set over a history of completed jobs, alone and with an instance.
/// (`type` with a closed state is an accepted cost: see `PAIR_COST_RATCHET`.)
fn mixed_specs() -> Vec<QuerySpec> {
    let state = |states: &[JobState]| {
        let values = states.iter().map(|s| Value::Int(state_code(*s))).collect();
        Predicate::new("state", Op::In, values)
    };
    let instance = Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(1)]);
    let two = state(&[JobState::Created, JobState::Failed]);
    let many = state(&[
        JobState::Failed,
        JobState::Created,
        JobState::Activated,
        JobState::Errored,
        JobState::Canceled,
    ]);
    let mut out = Vec::new();
    for predicates in [vec![two.clone()], vec![many], vec![instance, two]] {
        for sort in [None, Some(false), Some(true)] {
            for direction in [PageDirection::After, PageDirection::Before] {
                for cursor in [None, Some(1_001), Some(-5)] {
                    out.push(QuerySpec {
                        predicates: predicates.clone(),
                        sort: sort
                            .map(|descending| Sort {
                                field: "jobKey".to_owned(),
                                descending,
                            })
                            .into_iter()
                            .collect(),
                        cursor: cursor.map(|key| crate::query::Cursor {
                            sort_values: vec![Value::Int(key)],
                            key,
                        }),
                        direction,
                        limit: 50,
                    });
                }
            }
        }
    }
    out
}

/// #4190: a `state` filter mixing open and closed codes costs work
/// proportional to its matches, page (first or behind a cursor, both ways)
/// and count, hot and cold. It walked the whole key-order index before.
#[test]
fn mixed_state_searches_do_not_scale_with_completed_history() {
    use crate::query::read::{count_matching, count_matching_capped_stats};
    for table in [JOBS, JOBS_COLD] {
        let run = |completed: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed_history(c, completed)?;
                    for (i, s) in [JobState::Failed, JobState::Errored, JobState::Canceled]
                        .into_iter()
                        .cycle()
                        .take(9)
                        .enumerate()
                    {
                        // Spread through the key order, some in the high half.
                        let i = i as i64;
                        let at = completed / 10 * i * 2 + 100_002;
                        c.execute(
                            "INSERT INTO jobs (key, instance_key, element_instance_key, \
                             element_id, job_type, state, retries, process_definition_id, \
                             process_definition_key, created_at_ms) \
                             VALUES (?1, 1, 2, 'e', 'probe', ?2, 3, 'p', '7', 0)",
                            rusqlite::params![if i % 2 == 0 { at } else { -at }, state_code(s)],
                        )?;
                    }
                    if table.table == JOBS_COLD.table {
                        c.execute_batch("INSERT INTO jobs_cold SELECT * FROM jobs")?;
                    }
                    let mut costs = Vec::new();
                    for spec in mixed_specs() {
                        let page = vm_steps_of(c, &table, &spec);
                        let n = count_matching(c, &table, &spec.predicates)?;
                        let (capped, more, stats) =
                            count_matching_capped_stats(c, &table, &spec.predicates, 100)?;
                        assert_eq!((capped, more), (n, false), "{:?}", spec.predicates);
                        costs.push((spec, page, stats.vm_steps));
                    }
                    Ok(costs)
                })
                .unwrap()
        };
        for ((spec, page, count), (_, big_page, big_count)) in
            run(2_000).into_iter().zip(run(8_000))
        {
            assert!(
                big_page <= page + page / 10 && big_count <= count + count / 10,
                "{} {spec:?}: page {page} -> {big_page}, count {count} -> {big_count} VM steps",
                table.name
            );
        }
    }
}

/// #4190: when most jobs match a mixed filter, its page still stops at the
/// limit in every arm: no arm sorts its matches.
#[test]
fn mixed_state_page_stops_at_the_limit_when_history_matches() {
    let all = STATES.iter().map(|s| Value::Int(state_code(*s))).collect();
    let spec = QuerySpec {
        predicates: vec![Predicate::new("state", Op::In, all)],
        limit: 50,
        ..QuerySpec::default()
    };
    let steps = |completed| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed_history(c, completed)?;
                Ok(vm_steps(c, &spec))
            })
            .unwrap()
    };
    let (small, large) = (steps(2_000), steps(8_000));
    assert!(large <= small + small / 10, "{small} -> {large} VM steps");
}

/// #4190: the split arms page and count exactly as the reference does, for
/// every mix of states, repeated values, key sort, direction and page size.
#[test]
fn mixed_state_filters_match_the_reference() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed(c)?;
            let rows = all_rows(c);
            for mask in 1u32..1 << STATES.len() {
                let mut values: Vec<Value> = STATES
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, s)| Value::Int(state_code(*s)))
                    .collect();
                values.push(values[0].clone());
                let predicates = vec![Predicate::new("state", Op::In, values)];
                let want = rows
                    .iter()
                    .filter(|r| spec_matches(&JOBS, *r, &predicates, value_of))
                    .count() as u64;
                assert_eq!(
                    crate::query::read::count_matching(c, &JOBS, &predicates)?,
                    want
                );
                assert_eq!(
                    crate::query::read::count_matching_capped(c, &JOBS, &predicates, 100)?,
                    (want, false)
                );
                for sort in [
                    None,
                    Some(("jobKey", false)),
                    Some(("jobKey", true)),
                    Some(("type", true)),
                ] {
                    for limit in [1, 4, 50] {
                        let spec = QuerySpec {
                            predicates: predicates.clone(),
                            sort: sort
                                .map(|(field, descending)| Sort {
                                    field: field.to_owned(),
                                    descending,
                                })
                                .into_iter()
                                .collect(),
                            limit,
                            ..QuerySpec::default()
                        };
                        walk(c, &rows, &spec);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

/// The open guard is emitted only when the bound values imply it: `=`/`IN`
/// over open codes only. A mixed set, a negation or another field never
/// gains it (it would wrongly narrow the result).
#[test]
fn the_open_guard_is_emitted_only_when_implied() {
    let sql = |field: &str, op: Op, values: Vec<Value>| {
        let spec = QuerySpec {
            predicates: vec![Predicate {
                field: field.to_owned(),
                op,
                values,
            }],
            sort: Vec::new(),
            cursor: None,
            direction: PageDirection::After,
            limit: 10,
        };
        compile(&JOBS, &spec, None, 11).unwrap().sql
    };
    let code = |s| Value::Int(state_code(s));
    let (created, activated, completed) = (
        code(JobState::Created),
        code(JobState::Activated),
        code(JobState::Completed),
    );
    assert!(sql("state", Op::In, vec![created.clone(), activated.clone()]).contains(OPEN_WHERE));
    assert!(sql("state", Op::Eq, vec![activated.clone()]).contains(OPEN_WHERE));
    assert!(!sql("state", Op::Eq, vec![completed]).contains(OPEN_WHERE));
    assert!(!sql("state", Op::Neq, vec![created.clone()]).contains(OPEN_WHERE));
    assert!(!sql("state", Op::NotIn, vec![created, activated]).contains(OPEN_WHERE));
    assert!(!sql("type", Op::Eq, vec![Value::Text("0".to_owned())]).contains(OPEN_WHERE));
    let failed = code(JobState::Failed);
    assert!(sql("state", Op::Eq, vec![failed.clone()]).contains(CLOSED_WHERE));
    assert!(!sql("state", Op::Eq, vec![failed.clone()]).contains(OPEN_WHERE));
    // A mixed set is split (#4190): each guard only inside its own arm.
    let mixed = sql(
        "state",
        Op::In,
        vec![failed.clone(), code(JobState::Created), failed.clone()],
    );
    let arms: Vec<&str> = mixed.split(" UNION ALL ").collect();
    assert_eq!(arms.len(), 2, "{mixed}");
    for arm in arms {
        assert!(
            arm.contains(OPEN_WHERE) != arm.contains(CLOSED_WHERE),
            "{mixed}"
        );
    }
    assert!(!sql("state", Op::Neq, vec![failed.clone()]).contains(CLOSED_WHERE));
    // #4208: one open state also seeks the not-closed index, a closed one never.
    let one_open = vec![code(JobState::Created)];
    assert!(sql("state", Op::Eq, one_open.clone()).contains(NOT_CLOSED_WHERE));
    assert!(sql("state", Op::In, one_open).contains(NOT_CLOSED_WHERE));
    assert!(!sql("state", Op::Eq, vec![failed]).contains(NOT_CLOSED_WHERE));
}

/// #4208: one open state reads its own jobs on every page and in both walk
/// directions, however many jobs are in the other open state.
#[test]
fn one_open_state_does_not_scale_with_the_other() {
    let steps = |activated: i64, resource: &ResourceDecl, direction, cursor: Option<i64>| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                // One CREATED job on each side of the ACTIVATED ones, and some after.
                for (from, to, state) in [
                    (1, 20, JobState::Created),
                    (21, 20 + activated, JobState::Activated),
                    (100_000, 100_020, JobState::Created),
                ] {
                    c.execute(
                        &format!(
                            "WITH RECURSIVE n(i) AS (SELECT ?1 UNION ALL SELECT i + 1 FROM n \
                             WHERE i < ?2) INSERT INTO {} (key, instance_key, \
                             element_instance_key, element_id, job_type, state, retries, \
                             process_definition_id, process_definition_key, created_at_ms) \
                             SELECT i, i, i, 'e', 't', ?3, 1, 'p', '1', i FROM n",
                            resource.table
                        ),
                        rusqlite::params![from, to, state_code(state)],
                    )?;
                }
                let spec = QuerySpec {
                    predicates: vec![Predicate::new(
                        "state",
                        Op::Eq,
                        vec![Value::Int(state_code(JobState::Created))],
                    )],
                    cursor: cursor.map(|key| crate::query::Cursor {
                        sort_values: Vec::new(),
                        key,
                    }),
                    direction,
                    limit: 30,
                    ..QuerySpec::default()
                };
                Ok(vm_steps_of(c, resource, &spec))
            })
            .unwrap()
    };
    for resource in [&JOBS, &JOBS_COLD] {
        for (direction, cursor) in [
            (PageDirection::After, None),
            (PageDirection::Before, None),
            (PageDirection::After, Some(10)),
            (PageDirection::Before, Some(100_010)),
        ] {
            let small = steps(1_000, resource, direction, cursor);
            let large = steps(4_000, resource, direction, cursor);
            assert!(
                large <= small + small / 10,
                "{} {direction:?} {cursor:?}: {small} -> {large}",
                resource.name
            );
        }
    }
}

/// #3880: the batched residual (one `jobs_on` read per batch) pages exactly
/// as the per-key residual (one `job_on` per candidate) does, for every
/// limit around the batch and chunk sizes, both sort directions and both
/// walk directions, while asking for far fewer reads.
#[test]
fn batched_residual_pages_like_the_per_key_residual() {
    use crate::query::{RESIDUAL_BATCH, ReadOptions, RowBudget, select_page, select_page_batched};
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_history(c, 700)?;
            let opts = ReadOptions {
                budget: RowBudget(100_000),
                explain: false,
                split: None,
            };
            // `jobKey > ?` is not a declared operator: always residual.
            let residual = Predicate {
                field: "jobKey".to_owned(),
                op: Op::Gt,
                values: vec![Value::Int(300)],
            };
            for limit in [0, 1, RESIDUAL_BATCH - 1, RESIDUAL_BATCH, 300, 1_000] {
                for descending in [false, true] {
                    for direction in [PageDirection::After, PageDirection::Before] {
                        let spec = QuerySpec {
                            predicates: vec![residual.clone()],
                            sort: vec![Sort {
                                field: "type".to_owned(),
                                descending,
                            }],
                            cursor: None,
                            direction,
                            limit,
                        };
                        let mut per_key_reads = 0usize;
                        let (a, sa) = select_page(
                            c,
                            &JOBS,
                            &spec,
                            opts,
                            |conn, k, p| {
                                per_key_reads += 1;
                                Ok(job_on(conn, k)?
                                    .is_some_and(|r| spec_matches(&JOBS, &r, p, value_of)))
                            },
                            |_, k| Ok(k.to_vec()),
                        )?;
                        let mut batch_reads = 0usize;
                        let (b, sb) = select_page_batched(
                            c,
                            &JOBS,
                            &spec,
                            opts,
                            |conn, keys, p| {
                                batch_reads += 1;
                                assert!(keys.len() <= RESIDUAL_BATCH);
                                let rows = jobs_on(conn, keys)?;
                                let ok: std::collections::HashSet<i64> = rows
                                    .iter()
                                    .filter(|r| spec_matches(&JOBS, *r, p, value_of))
                                    .map(|r| r.key as i64)
                                    .collect();
                                Ok(keys.iter().map(|k| ok.contains(k)).collect())
                            },
                            |_, k| Ok(k.to_vec()),
                        )?;
                        let what = format!("limit={limit} desc={descending} {direction:?}");
                        assert_eq!(a, b, "{what}");
                        assert_eq!(sa, sb, "{what}");
                        assert!(
                            batch_reads <= per_key_reads.div_ceil(RESIDUAL_BATCH) + 1,
                            "{what}: {batch_reads} batches for {per_key_reads} candidates"
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

/// #3880: the budgeted total counts without `ORDER BY` and stops at its cap:
/// exact below it, `(cap, true)` above it.
#[test]
fn capped_count_is_exact_below_the_cap_and_flags_above_it() {
    use crate::query::{count_matching, count_matching_capped};
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_history(c, 100)?;
            let probe = vec![Predicate {
                field: "type".to_owned(),
                op: Op::Eq,
                values: vec![Value::Text("probe".to_owned())],
            }];
            let exact = count_matching(c, &JOBS, &probe)?;
            assert_eq!(exact, 103);
            assert_eq!(count_matching_capped(c, &JOBS, &probe, 103)?, (103, false));
            assert_eq!(
                count_matching_capped(c, &JOBS, &probe, 1_000)?,
                (103, false)
            );
            assert_eq!(count_matching_capped(c, &JOBS, &probe, 102)?, (102, true));
            assert_eq!(count_matching_capped(c, &JOBS, &[], 0)?, (0, true));
            Ok(())
        })
        .unwrap();
}

/// #4111: a sparse filter no index seeks (`state != COMPLETED` over a
/// growing completed history) stays within the count's VM step budget, plus at
/// most a quarter for choosing its plan (#5072), and a spent budget reports a
/// lower bound with `capped`. Below the budget the count is exact.
#[test]
fn capped_count_bounds_vm_steps_while_excluded_history_grows() {
    use crate::query::step_budget::{STEP_GRANULARITY, steps_for_rows};
    use crate::query::{count_matching, count_matching_capped, count_matching_capped_steps};
    let open = both_sides_dense();
    let cap = 100;
    let budget = steps_for_rows(cap);
    let bound = budget + budget / 4 + STEP_GRANULARITY;
    let mut spent = Vec::new();
    for history in [100, 10_000, 60_000] {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed_split_history(c, history)?;
                let exact = count_matching(c, &JOBS, &open)?;
                assert_eq!(exact, 5);
                let (n, capped, steps) = count_matching_capped_steps(c, &JOBS, &open, cap, budget)?;
                assert!(steps <= bound, "{history}: {steps}");
                if capped {
                    assert!(n <= exact, "a capped count is a lower bound");
                } else {
                    assert_eq!(n, exact);
                }
                if history == 100 {
                    assert_eq!(count_matching_capped(c, &JOBS, &open, cap)?, (5, false));
                }
                if history == 60_000 {
                    assert!(capped, "the scan must be cut short, not finished");
                }
                spent.push(steps);
                Ok(())
            })
            .unwrap();
    }
    // The bound holds however much history is excluded.
    assert!(spent[2] <= bound);
}

/// #4111: the page read is bounded the same way: a sparse SQL filter that
/// would examine far more rows than the row budget pays for fails closed.
#[test]
fn page_scan_behind_a_sparse_filter_fails_closed_on_the_step_budget() {
    use crate::query::{ReadModelError, ReadOptions, RowBudget, select_page};
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_split_history(c, 60_000)?;
            let spec = QuerySpec {
                predicates: both_sides_dense(),
                limit: 10,
                ..QuerySpec::default()
            };
            let r = select_page(
                c,
                &JOBS,
                &spec,
                ReadOptions {
                    budget: RowBudget(100),
                    explain: false,
                    split: None,
                },
                |_, _, _| Ok(true),
                |_, k| Ok(k.to_vec()),
            );
            assert!(
                matches!(r, Err(ReadModelError::RowBudgetExceeded { budget: 100 })),
                "{r:?}"
            );
            Ok(())
        })
        .unwrap();
}

/// An existing store opened by a build without the #3880 job indexes (the
/// closed-state seek and the descending-sort twins) gains them on reopen, and
/// the reopened store serves a closed-state search from them.
#[test]
fn reopening_an_older_store_adds_the_job_seek_indexes() {
    let new: Vec<&str> = INDEXES
        .iter()
        .map(|i| i.name)
        .filter(|n| {
            // The `_<field>_created_desc` twins are #3994's.
            // The `_end_desc` twins are #4577's.
            (n.ends_with("_desc")
                && !n.ends_with("_end_desc")
                && (!n.ends_with("_created_desc") || *n == "qx_jobs_created_desc"))
                || *n == "qx_jobs_closed_state"
        })
        .collect();
    assert_eq!(new.len(), 7, "{new:?}");
    let (store, dir) = super::super::tests::reopen_without_indexes("3880", &new);
    store
        .with_read_conn(|c| {
            let spec = QuerySpec {
                predicates: vec![Predicate {
                    field: "state".to_owned(),
                    op: crate::query::Op::Eq,
                    values: vec![Value::Int(CLOSED_STATES[0])],
                }],
                limit: 10,
                ..Default::default()
            };
            let plan = explain_spec(c, &JOBS, &spec)?;
            assert!(plan_uses_index(&plan, "qx_jobs_closed_state"), "{plan:?}");
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// An existing store opened by a build without the #3983 residual-filter
/// indexes gains them on reopen, and the reopened store serves each pushed
/// filter from its index.
#[test]
fn reopening_an_older_store_adds_the_residual_filter_indexes() {
    let new = [
        "qx_jobs_last_update",
        "qx_jobs_end",
        "qx_jobs_deadline",
        "qx_jobs_error_code",
        "qx_jobs_error_message",
        "qx_jobs_retries_left",
    ];
    for n in new {
        assert!(INDEXES.iter().any(|i| i.name == n), "{n} is declared");
    }
    let (store, dir) = super::super::tests::reopen_without_indexes("3983", &new);
    store
        .with_read_conn(|c| {
            for (field, value, index) in [
                ("lastUpdateTime", Value::Int(4), "qx_jobs_last_update"),
                ("endTime", Value::Int(4), "qx_jobs_end"),
                ("deadline", Value::Int(4), "qx_jobs_deadline"),
                ("errorCode", Value::Text("E".into()), "qx_jobs_error_code"),
                (
                    "errorMessage",
                    Value::Text("m".into()),
                    "qx_jobs_error_message",
                ),
                (
                    "hasFailedWithRetriesLeft",
                    Value::Int(1),
                    "qx_jobs_retries_left",
                ),
            ] {
                let spec = QuerySpec {
                    predicates: vec![Predicate::new(field, Op::Eq, vec![value])],
                    limit: 10,
                    ..Default::default()
                };
                let plan = explain_spec(c, &JOBS, &spec)?;
                assert!(plan_uses_index(&plan, index), "{field}: {plan:?}");
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A time-range or `$like`-prefix filter reads only the rows in its range:
/// its VM cost does not grow with the jobs outside it (#3983).
#[test]
fn pushed_range_filters_do_not_scale_with_history() {
    let steps = |history: i64| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for i in 0..history + 5 {
                    // Five recent jobs; the history is old and error-free.
                    let recent = i >= history;
                    c.execute(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                         job_type, state, retries, process_definition_id, \
                         process_definition_key, created_at_ms, last_update_ms, end_ms, \
                         deadline_ms, error_code, has_failed_with_retries_left) \
                         VALUES (?1, 1, 1, 'e', 't', 4, 0, 'p', '1', ?2, ?2, ?2, ?2, ?3, ?4)",
                        rusqlite::params![
                            i + 1,
                            if recent { 1_000_000 + i } else { 1 + i },
                            recent.then_some("E-recent"),
                            i64::from(recent),
                        ],
                    )?;
                }
                let mut out = Vec::new();
                for p in [
                    Predicate::new("creationTime", Op::Gte, vec![Value::Int(1_000_000)]),
                    Predicate::new("lastUpdateTime", Op::Gte, vec![Value::Int(1_000_000)]),
                    Predicate::new("endTime", Op::Gt, vec![Value::Int(999_999)]),
                    Predicate::new("deadline", Op::Gte, vec![Value::Int(1_000_000)]),
                    Predicate::new("errorCode", Op::Gte, vec![Value::Text("E-".into())]),
                    Predicate::new("hasFailedWithRetriesLeft", Op::Eq, vec![Value::Int(1)]),
                ] {
                    let spec = QuerySpec {
                        predicates: vec![p],
                        limit: 50,
                        ..Default::default()
                    };
                    out.push(vm_steps(c, &spec));
                }
                Ok(out)
            })
            .unwrap()
    };
    let small = steps(100);
    let large = steps(5_000);
    assert_eq!(
        small, large,
        "steps grow with the history outside the range"
    );
}

/// The `hasFailedWithRetriesLeft` predicate for `flag`.
fn retries_left(flag: i64) -> Predicate {
    Predicate::new("hasFailedWithRetriesLeft", Op::Eq, vec![Value::Int(flag)])
}

/// #4218: `hasFailedWithRetriesLeft = false` on its own seeks its partial
/// index for a page (both directions, key sorts, deep cursors) and a count,
/// hot and cold, also in a store an older build wrote without that index.
#[test]
fn no_retries_left_filter_seeks_its_index() {
    use crate::query::Cursor;
    use crate::query::read::count_sql;
    let new = ["qx_jobs_no_retries_left", "qx_jobs_cold_no_retries_left"];
    let (store, dir) = super::super::tests::reopen_without_indexes("4218", &new);
    store
        .with_read_conn(|c| {
            for (table, index) in [&JOBS, &JOBS_COLD].into_iter().zip(new) {
                for sort in [None, Some(false), Some(true)] {
                    for direction in [PageDirection::After, PageDirection::Before] {
                        for deep in [false, true] {
                            let spec = QuerySpec {
                                predicates: vec![retries_left(0)],
                                sort: sort
                                    .map(|descending| Sort {
                                        field: "jobKey".to_owned(),
                                        descending,
                                    })
                                    .into_iter()
                                    .collect(),
                                cursor: deep.then(|| Cursor {
                                    sort_values: vec![Value::Int(7)],
                                    key: 7,
                                }),
                                direction,
                                limit: 10,
                            };
                            let plan = explain_spec(c, table, &spec)?;
                            // A keyset page only sorts its (at most two)
                            // limited arms together.
                            assert!(
                                plan_uses_index(&plan, index)
                                    && !plan_scans(&plan, table.table)
                                    && (deep || !plan.iter().any(|l| l.contains("TEMP B-TREE"))),
                                "{spec:?}: {plan:?}"
                            );
                        }
                    }
                }
                let (sql, params, _) = count_sql(c, table, &[retries_left(0)])?;
                let plan: Vec<String> = c
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(params.iter()), |r| r.get(3))?
                    .collect::<Result<_, _>>()?;
                assert!(plan_uses_index(&plan, index), "count: {plan:?}");
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// #4218: nearly every job has `hasFailedWithRetriesLeft = false`, so its
/// index must never displace the index of another filter or of a sort. The
/// pair cost ratchet cannot see that: it counts those pairs as growing
/// either way.
#[test]
fn no_retries_left_index_never_displaces_a_selective_one() {
    let index = "qx_jobs_no_retries_left";
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            for f in JOBS.fields {
                if f.name == "hasFailedWithRetriesLeft" {
                    continue;
                }
                let other = Predicate::new(f.name, Op::Eq, samples(f)[..1].to_vec());
                for predicates in [
                    vec![other.clone(), retries_left(0)],
                    vec![retries_left(0), other],
                ] {
                    let spec = QuerySpec {
                        predicates,
                        limit: 10,
                        ..QuerySpec::default()
                    };
                    let plan = explain_spec(c, &JOBS, &spec)?;
                    assert!(!plan_uses_index(&plan, index), "{spec:?}: {plan:?}");
                }
                if !f.sortable || f.name == "jobKey" {
                    continue;
                }
                for descending in [false, true] {
                    let spec = QuerySpec {
                        predicates: vec![retries_left(0)],
                        sort: vec![Sort {
                            field: f.name.to_owned(),
                            descending,
                        }],
                        limit: 10,
                        ..QuerySpec::default()
                    };
                    let plan = explain_spec(c, &JOBS, &spec)?;
                    assert!(plan_is_page_bounded(&plan), "{spec:?}: {plan:?}");
                    assert!(
                        !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                        "{spec:?}: {plan:?}"
                    );
                }
            }
            Ok(())
        })
        .unwrap();

    // One instance's 5 jobs among a growing history of other instances'.
    let steps = |history: i64| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for i in 0..history + 5 {
                    c.execute(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, \
                         element_id, job_type, state, retries, process_definition_id, \
                         process_definition_key, created_at_ms) \
                         VALUES (?1, ?2, 1, 'e', 't', 4, 0, 'p', '1', 1)",
                        [i + 1, if i < history { 1 } else { 2 }],
                    )?;
                }
                let instance = Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(2)]);
                let spec = QuerySpec {
                    predicates: vec![instance, retries_left(0)],
                    limit: 50,
                    ..QuerySpec::default()
                };
                Ok(vm_steps(c, &spec))
            })
            .unwrap()
    };
    assert_eq!(steps(200), steps(2_000), "walks other instances' jobs");
}

/// A broad time range (matching nearly every row) combined with a selective
/// equality filter must not be planned through the range index: the range's
/// selectivity hint must not override the equality index (#3983). Its VM
/// cost stays bounded by the equality filter's few rows, not the history.
#[test]
fn broad_range_with_selective_equality_does_not_scale_with_history() {
    let steps = |history: i64| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for i in 0..history + 5 {
                    // Five jobs of instance 7 / type `rare`; the rest are
                    // other instances, all inside the broad range.
                    let target = i >= history;
                    c.execute(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                         job_type, state, retries, process_definition_id, \
                         process_definition_key, created_at_ms, last_update_ms, end_ms, \
                         deadline_ms) \
                         VALUES (?1, ?2, 1, 'e', ?3, 4, 0, 'p', '1', ?4, ?4, ?4, ?4)",
                        rusqlite::params![
                            i + 1,
                            if target { 7 } else { 100 + i },
                            if target { "rare" } else { "common" },
                            1_000 + i,
                        ],
                    )?;
                }
                let mut out = Vec::new();
                for (field, value) in [
                    ("processInstanceKey", Value::Int(7)),
                    ("type", Value::Text("rare".into())),
                ] {
                    for range in ["creationTime", "lastUpdateTime", "endTime", "deadline"] {
                        let spec = QuerySpec {
                            predicates: vec![
                                Predicate::new(range, Op::Gte, vec![Value::Int(0)]),
                                Predicate::new(field, Op::Eq, vec![value.clone()]),
                            ],
                            limit: 50,
                            ..Default::default()
                        };
                        out.push(vm_steps(c, &spec));
                    }
                }
                Ok(out)
            })
            .unwrap()
    };
    let small = steps(100);
    let large = steps(5_000);
    assert_eq!(
        small, large,
        "a broad range overrides the selective equality index"
    );
}

/// A presence floor (`$exists: true`, spelled `> 0` by the gateway) matches
/// nearly every row, so with the default key order it must keep the
/// key-ordered scan that stops at `LIMIT` instead of sorting the whole
/// matching history through a time index (#3983).
#[test]
fn presence_floor_alone_does_not_scale_with_history() {
    let steps = |history: i64| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for i in 0..history {
                    c.execute(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                         job_type, state, retries, process_definition_id, \
                         process_definition_key, created_at_ms, last_update_ms, end_ms, \
                         deadline_ms) \
                         VALUES (?1, 1, 1, 'e', 't', 4, 0, 'p', '1', ?2, ?2, ?2, ?2)",
                        rusqlite::params![i + 1, 1_000 + i],
                    )?;
                }
                let mut out = Vec::new();
                for range in ["creationTime", "lastUpdateTime", "endTime", "deadline"] {
                    for (op, v) in [(Op::Gt, 0), (Op::Gte, 0)] {
                        // SQLite weighs the page size (#5108).
                        for limit in [1, 5, 10, 20, 50] {
                            let spec = QuerySpec {
                                predicates: vec![Predicate::new(range, op, vec![Value::Int(v)])],
                                limit,
                                ..Default::default()
                            };
                            out.push(vm_steps(c, &spec));
                        }
                    }
                }
                Ok(out)
            })
            .unwrap()
    };
    let small = steps(200);
    let large = steps(5_000);
    assert_eq!(small, large, "a presence floor sorts the whole history");
}

/// #4664 review: `endTime` presence (`$exists: true`, spelled `>= 0` over the
/// absent sentinel) reads only the present ends, page (both directions) and
/// count, on `jobs` and `jobs_cold`, however many jobs have no end: the
/// #4194 gap the old `IsNotNull` shape listed.
#[test]
fn end_time_presence_does_not_scale_with_absent_history() {
    use crate::query::cost_scaling::{CostShape, HISTORY, measure_variant, variant_count};
    let shape = CostShape::Filter {
        field: "endTime",
        op: Op::Gte,
    };
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            for table in [&JOBS, &JOBS_COLD] {
                assert_eq!(variant_count(table, &shape), 3, "the presence floor");
                let v = measure_variant(c, table, &shape, HISTORY, 1).unwrap();
                assert!(v.is_flat(), "{}: {v:?}", table.name);
            }
            Ok(())
        })
        .unwrap();
}

/// An existing store opened by a build without the #3994 admitted-shape
/// indexes gains them on reopen (indexes apply at every open, so no schema
/// version bump), and the reopened store serves every admitted shape, hot
/// and cold, without a temp sort.
#[test]
fn reopening_an_older_store_adds_the_admitted_shape_indexes() {
    use crate::query::testing::shape_is_page_bounded;
    let new = [
        "qx_jobs_type_created",
        "qx_jobs_type_created_desc",
        "qx_jobs_element_id_created",
        "qx_jobs_element_id_created_desc",
        "qx_jobs_definition_id_created",
        "qx_jobs_definition_id_created_desc",
        "qx_jobs_retries_left_created",
        "qx_jobs_retries_left_created_desc",
        // Redeclared flag-leading by #3994.
        "qx_jobs_retries_left",
    ];
    for n in new {
        assert!(INDEXES.iter().any(|i| i.name == n), "{n} is declared");
    }
    let mut dropped: Vec<String> = new.iter().map(|n| (*n).to_owned()).collect();
    dropped.extend(
        new.iter()
            .map(|n| n.replacen("qx_jobs_", "qx_jobs_cold_", 1)),
    );
    let dropped: Vec<&str> = dropped.iter().map(String::as_str).collect();
    let (store, dir) = super::super::tests::reopen_without_indexes("3994", &dropped);
    store
        .with_read_conn(|c| {
            for table in [&JOBS, &JOBS_COLD] {
                for shape in ADMITTED_SHAPES {
                    assert!(
                        shape_is_page_bounded(c, table, shape)?,
                        "{}: {shape:?}",
                        table.name
                    );
                }
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// #3949 review (R9128): every grouping of the created-jobs aggregate on the
/// real schema; the ungrouped (global statistics) read builds no temp B-tree,
/// and an empty window yields no groups for every grouping.
#[test]
fn created_job_aggregates_ungrouped_read_does_not_sort() {
    let store = ReadStore::open(None).unwrap();
    let conn = store.conn.lock().unwrap();
    for by_type in [false, true] {
        for buckets in [None, Some((10_u64, 3_u64))] {
            let grouping = CreatedJobGrouping { by_type, buckets };
            for ty in [None, Some("t")] {
                let (sql, params) = created_job_aggregates_sql(1, 100, ty, grouping);
                let bound: Vec<(&str, &dyn rusqlite::ToSql)> = params
                    .iter()
                    .map(|(n, v)| (*n, v as &dyn rusqlite::ToSql))
                    .collect();
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
                let plan: Vec<String> = stmt
                    .query_map(bound.as_slice(), |r| r.get::<_, String>(3))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                if !by_type && buckets.is_none() {
                    assert!(
                        !plan.iter().any(|d| d.contains("TEMP B-TREE")),
                        "ungrouped read sorts: {plan:?}"
                    );
                }
                assert_eq!(
                    created_job_aggregates(&conn, 1, 100, ty, grouping).unwrap(),
                    Vec::new(),
                    "empty window, {grouping:?} {ty:?}"
                );
            }
        }
    }
}

/// #4577: a closed `state` plus a one-sided time range (`endTime`,
/// `lastUpdateTime`, `creationTime`; each of `>`, `>=`, `<`, `<=`) costs
/// work proportional to its matches, page and count, on `jobs` and
/// `jobs_cold`: neither the closed jobs outside the range nor the other
/// states' jobs inside it are walked.
#[test]
fn closed_state_with_a_time_range_does_not_scale_with_history() {
    use crate::query::cost_scaling::{CostShape, HISTORY, RANGE_OPS, guard_sides, measure_variant};
    // The guard fixture matches the first guard's first code: lead with the
    // closed guard, so the matching side is a closed state and the history
    // is open jobs, another closed state and an unguarded code.
    let closed_first = |r: ResourceDecl| ResourceDecl {
        guards: &[
            CLOSED_GUARD,
            OPEN_GUARD,
            RETRIES_LEFT_GUARD,
            NO_RETRIES_LEFT_GUARD,
        ],
        ..r
    };
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            let mut grows = Vec::new();
            for table in [closed_first(JOBS), closed_first(JOBS_COLD)] {
                for range in ["endTime", "lastUpdateTime", "creationTime"] {
                    for op in RANGE_OPS {
                        let shape = CostShape::EqRange {
                            eq: "state",
                            range,
                            op: *op,
                        };
                        // Only the orientations matching a closed state.
                        let mut closed = 0;
                        for (i, (code, history)) in
                            guard_sides(&table, "state").into_iter().enumerate()
                        {
                            if !CLOSED_STATES.contains(&code) {
                                continue;
                            }
                            closed += 1;
                            let v = measure_variant(c, &table, &shape, HISTORY, i).unwrap();
                            if !v.is_flat() {
                                grows.push(format!(
                                    "{} {} ({code} over {history}): {v:?}",
                                    table.name,
                                    shape.id()
                                ));
                            }
                        }
                        assert!(closed >= 3, "{closed} closed orientations");
                    }
                }
            }
            assert!(grows.is_empty(), "{grows:#?}");
            Ok(())
        })
        .unwrap();
}

/// #4577: [`END_TIME`] reads [`END_TIME_ABSENT`] for a job with no end and
/// the clamped end otherwise, exactly as [`end_time_value`] projects the
/// mapped row (the cursor position), so SQL order, index and cursor agree.
#[test]
fn end_time_column_reads_the_absent_sentinel() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            for (stored, want) in [
                (None, END_TIME_ABSENT),
                (Some(-3), 0),
                (Some(0), 0),
                (Some(7), 7),
            ] {
                let got: i64 = c.query_row(
                    &format!("SELECT {END_TIME} FROM (SELECT ?1 AS end_ms)"),
                    [stored],
                    |r| r.get(0),
                )?;
                assert_eq!(got, want, "{stored:?}");
                let mapped = stored.map(|v: i64| v.max(0) as u64);
                assert_eq!(end_time_value(mapped), want, "{stored:?}");
            }
            Ok(())
        })
        .unwrap();
}

/// #4577: a closed-`state` search sorted by `endTime`, ascending or
/// descending, forwards or backwards, with or without a one-sided `endTime`
/// range, reads one page through a closed-state index on `jobs` and
/// `jobs_cold`: no temp B-tree, no table scan.
#[test]
fn closed_state_sorted_by_end_time_reads_one_page_through_an_index() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed(c)?;
            for table in [&JOBS, &JOBS_COLD] {
                for code in CLOSED_STATES {
                    for range in [None, Some(Op::Gte), Some(Op::Lt)] {
                        for descending in [false, true] {
                            for direction in [PageDirection::After, PageDirection::Before] {
                                let mut predicates =
                                    vec![Predicate::new("state", Op::Eq, vec![Value::Int(*code)])];
                                if let Some(op) = range {
                                    predicates.push(Predicate::new(
                                        "endTime",
                                        op,
                                        vec![Value::Int(1_000)],
                                    ));
                                }
                                let spec = QuerySpec {
                                    predicates,
                                    sort: vec![Sort {
                                        field: "endTime".to_owned(),
                                        descending,
                                    }],
                                    cursor: None,
                                    direction,
                                    limit: 10,
                                };
                                let plan = explain_spec(c, table, &spec)?;
                                let what = format!(
                                    "{} state={code} {range:?} desc={descending} {direction:?}",
                                    table.name
                                );
                                assert!(plan_is_page_bounded(&plan), "{what}: {plan:?}");
                                let index = format!(
                                    "qx_{}_closed_end{}",
                                    table.table,
                                    if descending { "_desc" } else { "" }
                                );
                                assert!(plan_uses_index(&plan, &index), "{what}: {plan:?}");
                            }
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

/// An existing store opened by a build without the #4577 indexes (or with
/// the older `MAX(end_ms, 0)` shape of `qx_jobs_end`) gains them on reopen,
/// hot and cold, and the reopened store sorts closed jobs by `endTime`
/// through them.
#[test]
fn reopening_an_older_store_adds_the_closed_time_indexes() {
    let new = [
        "qx_jobs_end",
        "qx_jobs_end_desc",
        "qx_jobs_closed_end",
        "qx_jobs_closed_end_desc",
        "qx_jobs_closed_last_update",
        "qx_jobs_closed_created",
    ];
    for n in new {
        assert!(INDEXES.iter().any(|i| i.name == n), "{n} is declared");
    }
    let mut dropped: Vec<String> = new.iter().map(|n| (*n).to_owned()).collect();
    dropped.extend(
        new.iter()
            .map(|n| n.replacen("qx_jobs_", "qx_jobs_cold_", 1)),
    );
    let dropped: Vec<&str> = dropped.iter().map(String::as_str).collect();
    let (store, dir) = super::super::tests::reopen_without_indexes("4577", &dropped);
    store
        .with_read_conn(|c| {
            for table in [&JOBS, &JOBS_COLD] {
                let spec = QuerySpec {
                    predicates: vec![Predicate::new(
                        "state",
                        Op::Eq,
                        vec![Value::Int(state_code(JobState::Completed))],
                    )],
                    sort: vec![Sort {
                        field: "endTime".to_owned(),
                        descending: true,
                    }],
                    limit: 10,
                    ..Default::default()
                };
                let plan = explain_spec(c, table, &spec)?;
                assert!(plan_is_page_bounded(&plan), "{}: {plan:?}", table.name);
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// #5072: when the probes find no sparse driver, the ordinary plan restarts
/// with the whole budget. A page whose ordinary plan fits its budget must not
/// fail because the abandoned trial and the probes spent part of it.
#[test]
fn a_probe_that_finds_no_driver_leaves_the_ordinary_plan_its_budget() {
    use crate::query::step_budget::{STEP_GRANULARITY, STEPS_PER_ROW};
    use crate::query::{ReadOptions, RowBudget, select_page};
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_split_history(c, 20_000)?;
            let spec = QuerySpec {
                predicates: both_sides_dense(),
                limit: 5,
                ..QuerySpec::default()
            };
            // What the ordinary plan alone spends on this page.
            let q = compile(&JOBS, &spec, None, spec.limit + 1).unwrap();
            let mut stmt = c.prepare(&q.sql)?;
            let mut rows = stmt.query(rusqlite::params_from_iter(q.params.iter()))?;
            let mut want = Vec::new();
            while let Some(r) = rows.next()? {
                want.push(r.get::<_, i64>(0)?);
            }
            drop(rows);
            let ordinary = u64::try_from(stmt.get_status(rusqlite::StatementStatus::VmStep))
                .unwrap_or(u64::MAX);
            want.truncate(spec.limit);
            let budget = ordinary
                .saturating_add(2 * STEP_GRANULARITY)
                .div_ceil(STEPS_PER_ROW);
            let (page, _) = select_page(
                c,
                &JOBS,
                &spec,
                ReadOptions {
                    budget: RowBudget(usize::try_from(budget).unwrap()),
                    explain: false,
                    split: None,
                },
                |_, _, _| Ok(true),
                |_, k| Ok(k.to_vec()),
            )
            .unwrap();
            assert_eq!(page.items, want, "{ordinary} ordinary steps");
            Ok(())
        })
        .unwrap();
}

/// The null-testable job fields of #4194.
const NULLABLE: [&str; 5] = [
    "lastUpdateTime",
    "deadline",
    "priority",
    "errorCode",
    "errorMessage",
];

/// `n` jobs in `table`; those `present` picks have every [`NULLABLE`] column
/// set, to the least value of its type for every second one.
fn seed_nullable(c: &Connection, table: &str, n: i64, present: impl Fn(i64) -> bool) {
    for k in 1..=n {
        let least = k % 2 == 0;
        let int = present(k).then_some(if least { i64::MIN } else { k });
        let text = present(k).then(|| {
            if least {
                String::new()
            } else {
                format!("E{k}")
            }
        });
        c.prepare_cached(&format!(
            "INSERT INTO {table} (key, instance_key, element_instance_key, element_id, \
             job_type, state, retries, process_definition_id, process_definition_key, \
             created_at_ms, last_update_ms, deadline_ms, priority, error_code, error_message) \
             VALUES (?1, 1, 1, 'e', 't', 4, 0, 'p', '1', 1, ?2, ?2, ?2, ?3, ?3)"
        ))
        .unwrap()
        .execute(rusqlite::params![k, int, text])
        .unwrap();
    }
}

/// The keys of a page of `predicates`, and the VM steps it took.
fn null_test_page(
    c: &Connection,
    table: &ResourceDecl,
    predicates: Vec<Predicate>,
    limit: usize,
) -> (Vec<i64>, u64) {
    use crate::query::{ReadOptions, RowBudget, select_page};
    let spec = QuerySpec {
        predicates,
        limit,
        ..QuerySpec::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(1_000_000),
        explain: false,
        split: None,
    };
    let (page, stats) = select_page(
        c,
        table,
        &spec,
        opts,
        |_, _, _| Ok(true),
        |_, k| Ok(k.to_vec()),
    )
    .unwrap();
    (page.items, stats.vm_steps)
}

/// #4194: however a null test is planned, it selects exactly the jobs with (or
/// without) a value, the least one of its type included, hot and cold. An
/// empty `NOT IN` is a presence test too, and another operator on the field
/// decides beside one.
#[test]
fn null_tests_select_exactly_their_jobs() {
    use crate::query::read::count_matching;
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            let present = |k: i64| k > 1_990;
            for table in [&JOBS, &JOBS_COLD] {
                seed_nullable(c, table.table, 2_000, present);
                for field in NULLABLE {
                    let text = field.starts_with("error");
                    let is = |op| Predicate::new(field, op, Vec::new());
                    let one = if text {
                        Value::Text("E1995".into())
                    } else {
                        Value::Int(1_995)
                    };
                    let all = |want: bool| -> Vec<i64> {
                        (1..=2_000).filter(|k| present(*k) == want).collect()
                    };
                    let mut cases = vec![
                        (vec![is(Op::IsNull)], all(false)),
                        (vec![is(Op::IsNotNull)], all(true)),
                        (vec![is(Op::IsNotNull), is(Op::IsNotNull)], all(true)),
                        (vec![is(Op::IsNotNull), is(Op::IsNull)], vec![]),
                        (
                            vec![
                                is(Op::IsNotNull),
                                Predicate::new(field, Op::Eq, vec![one.clone()]),
                            ],
                            vec![1_995],
                        ),
                        (
                            vec![Predicate::new(field, Op::Neq, vec![one]), is(Op::IsNotNull)],
                            all(true).into_iter().filter(|k| *k != 1_995).collect(),
                        ),
                    ];
                    if text {
                        cases.push((vec![is(Op::NotIn)], all(true)));
                    }
                    for (predicates, want) in cases {
                        assert_eq!(
                            count_matching(c, table, &predicates)?,
                            want.len() as u64,
                            "{} {predicates:?}",
                            table.name
                        );
                        let (keys, _) = null_test_page(c, table, predicates.clone(), 2_000);
                        assert_eq!(keys, want, "{} {predicates:?}", table.name);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

/// #4194: a presence test that nearly every job passes keeps the key order
/// walk, for every page size: it never sorts the whole match set.
#[test]
fn a_dense_presence_test_does_not_sort_its_matches() {
    let steps = |n: i64| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed_nullable(c, "jobs", n, |_| true);
                let mut out = Vec::new();
                for field in NULLABLE {
                    for limit in [1, 5, 20, 50] {
                        let p = Predicate::new(field, Op::IsNotNull, Vec::new());
                        out.push((field, limit, null_test_page(c, &JOBS, vec![p], limit).1));
                    }
                }
                Ok(out)
            })
            .unwrap()
    };
    assert_eq!(steps(200), steps(3_000));
}

/// #4194: a count of more present values than a driven read may sort still
/// reads only those, not the jobs without one.
#[test]
fn a_presence_count_does_not_scale_with_absent_history() {
    use crate::query::negation::SPARSE_ROWS;
    use crate::query::read::count_matching_stats;
    let matches = i64::try_from(SPARSE_ROWS).unwrap() + 200;
    let steps = |absent: i64| {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed_nullable(c, "jobs", absent + matches, |k| k > absent);
                NULLABLE
                    .iter()
                    .map(|field| {
                        let p = Predicate::new(*field, Op::IsNotNull, Vec::new());
                        let (n, stats) = count_matching_stats(c, &JOBS, &[p])?;
                        assert_eq!(i64::try_from(n).unwrap(), matches);
                        Ok((*field, stats.vm_steps))
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .unwrap()
    };
    assert_eq!(steps(200), steps(4_000));
}

/// #4194: the indexes of the jobs without an error text serve that filter on
/// its own, hot and cold, also in a store written before they existed. Nearly
/// every job is in them, so they never displace another filter's index, nor
/// the order of a sort.
#[test]
fn no_error_indexes_serve_only_their_own_filter() {
    use crate::query::read::{count_sql, explain};
    let new = [
        "qx_jobs_no_error_code",
        "qx_jobs_no_error_message",
        "qx_jobs_cold_no_error_code",
        "qx_jobs_cold_no_error_message",
    ];
    let (store, dir) = super::super::tests::reopen_without_indexes("4194", &new);
    store
        .with_read_conn(|c| {
            let plans = |table: &ResourceDecl, spec: &QuerySpec| {
                let (sql, params, _) = count_sql(c, table, &spec.predicates).unwrap();
                [
                    explain_spec(c, table, spec).unwrap(),
                    explain(c, &sql, &params).unwrap(),
                ]
            };
            for (i, index) in new.into_iter().enumerate() {
                let table = if i < 2 { &JOBS } else { &JOBS_COLD };
                let absent = ["errorCode", "errorMessage"][i % 2];
                let absent = Predicate::new(absent, Op::IsNull, Vec::new());
                let spec = QuerySpec {
                    predicates: vec![absent.clone()],
                    limit: 20,
                    ..QuerySpec::default()
                };
                for plan in plans(table, &spec) {
                    assert!(
                        plan_uses_index(&plan, index)
                            && !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                        "{plan:?}"
                    );
                }
                for f in table.fields.iter().filter(|f| f.name != absent.field) {
                    let values = match f.name {
                        "state" => [OPEN_STATES, CLOSED_STATES]
                            .concat()
                            .into_iter()
                            .map(Value::Int)
                            .collect(),
                        "hasFailedWithRetriesLeft" => vec![Value::Int(1)],
                        _ => samples(f)[..1].to_vec(),
                    };
                    for v in values {
                        let spec = QuerySpec {
                            predicates: vec![
                                absent.clone(),
                                Predicate::new(f.name, Op::Eq, vec![v]),
                            ],
                            limit: 20,
                            ..QuerySpec::default()
                        };
                        for plan in plans(table, &spec) {
                            assert!(!plan_uses_index(&plan, index), "{spec:?}: {plan:?}");
                        }
                    }
                    if !f.sortable || f.name == "jobKey" {
                        continue;
                    }
                    for descending in [false, true] {
                        let spec = QuerySpec {
                            predicates: vec![absent.clone()],
                            sort: vec![Sort {
                                field: f.name.to_owned(),
                                descending,
                            }],
                            limit: 20,
                            ..QuerySpec::default()
                        };
                        let plan = explain_spec(c, table, &spec)?;
                        assert!(
                            !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                            "{spec:?}: {plan:?}"
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}
