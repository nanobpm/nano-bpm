//! Core tests: compiler + two-phase read against the in-memory reference,
//! for every operator, sort, direction and page size.

use std::collections::BTreeMap;

use rusqlite::Connection;

use super::testing::{differential_walk, explain_spec, plan_scans, plan_uses_index, spec_matches};
use super::*;
use crate::ReadStore;

#[derive(Clone, Debug)]
struct Row {
    key: i64,
    name: String,
    n: i64,
    tag: Option<String>,
}

const ALL: &[Op] = ALL_OPS;

const FIELDS: &[FieldDecl] = &[
    FieldDecl {
        name: "name",
        column: "name",
        ty: ColumnType::Text,
        ops: ALL,
        sortable: true,
    },
    FieldDecl {
        name: "n",
        column: "n",
        ty: ColumnType::Integer,
        ops: &[
            Op::Eq,
            Op::Neq,
            Op::Gt,
            Op::Gte,
            Op::Lt,
            Op::Lte,
            Op::In,
            Op::NotIn,
        ],
        sortable: true,
    },
    FieldDecl {
        name: "tag",
        column: "tag",
        ty: ColumnType::Text,
        ops: ALL,
        sortable: false,
    },
    // The row key as an API field: engine keys order unsigned.
    FieldDecl {
        name: "keyf",
        column: "key",
        ty: ColumnType::Key,
        ops: &[
            Op::Eq,
            Op::Neq,
            Op::Gt,
            Op::Gte,
            Op::Lt,
            Op::Lte,
            Op::In,
            Op::NotIn,
        ],
        sortable: true,
    },
    // Same column, nothing pushed down: every predicate is residual.
    FieldDecl {
        name: "n_res",
        column: "n",
        ty: ColumnType::Integer,
        ops: &[],
        sortable: true,
    },
    // A declared SQL expression: operators must not rebind its `OR`.
    FieldDecl {
        name: "nexpr",
        column: "n = 1 OR n = 2",
        ty: ColumnType::Integer,
        ops: &[Op::Eq, Op::Neq, Op::Gt, Op::Lt],
        sortable: true,
    },
    // Constant expressions: SQLite reads a bare integer `ORDER BY` term as a
    // result-column position, so these must still sort as values.
    FieldDecl {
        name: "zero",
        column: "0",
        ty: ColumnType::Integer,
        ops: &[],
        sortable: true,
    },
    FieldDecl {
        name: "one",
        column: "1",
        ty: ColumnType::Integer,
        ops: &[],
        sortable: true,
    },
    FieldDecl {
        name: "kone",
        column: "1",
        ty: ColumnType::Key,
        ops: &[],
        sortable: true,
    },
];

const QT: ResourceDecl = ResourceDecl {
    name: "qt",
    table: "qt",
    key_column: "key",
    identity: &[],
    fields: FIELDS,
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

const QT_N: IndexDecl = IndexDecl {
    name: "qx_qt_n",
    table: "qt",
    columns: &["n", "key"],
    where_clause: None,
};

fn rows() -> Vec<Row> {
    let names = [
        "a", "ab", "a*b", "a?c", "[x]", "B", "abc", "", "ä", "a\\b", "a\u{0}b",
    ];
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) as usize
    };
    (0..60)
        .map(|i| Row {
            key: i * 3 + 1,
            name: names[next() % names.len()].to_owned(),
            n: (next() % 9) as i64 - 4,
            tag: match next() % 3 {
                0 => None,
                1 => Some("t1".into()),
                _ => Some("t*".into()),
            },
        })
        .collect()
}

fn value_of(r: &Row, field: &str) -> Value {
    match field {
        "name" => Value::Text(r.name.clone()),
        "n" | "n_res" => Value::Int(r.n),
        "keyf" => Value::Int(r.key),
        "nexpr" => Value::Int(i64::from(r.n == 1 || r.n == 2)),
        "zero" => Value::Int(0),
        "one" | "kone" => Value::Int(1),
        "tag" => r.tag.clone().map_or(Value::Null, Value::Text),
        other => panic!("unknown field {other}"),
    }
}

fn setup(store: &ReadStore, rows: &[Row]) {
    store
        .with_read_conn(|c| {
            c.execute_batch(
                "CREATE TEMP TABLE qt (key INTEGER PRIMARY KEY, name TEXT NOT NULL, \
                 n INTEGER NOT NULL, tag TEXT)",
            )?;
            for r in rows {
                c.execute(
                    "INSERT INTO qt VALUES (?, ?, ?, ?)",
                    rusqlite::params![r.key, r.name, r.n, r.tag],
                )?;
            }
            c.execute_batch(&QT_N.ddl().replace("main.", "temp."))?;
            Ok(())
        })
        .unwrap();
}

fn sample_values(field: &str) -> Vec<Vec<Value>> {
    let t = |s: &str| Value::Text(s.into());
    match field {
        "name" | "tag" => vec![
            vec![t("a")],
            vec![t("ab")],
            vec![t("a?b")],
            vec![t("a*")],
            vec![t("a\\*b")],
            vec![t("?")],
            vec![t("[x]")],
            vec![t("t*")],
            vec![t("t\\*")],
        ],
        _ => vec![
            vec![Value::Int(-4)],
            vec![Value::Int(0)],
            vec![Value::Int(3)],
        ],
    }
}

fn values_for(op: Op, sample: &[Value], all: &[Vec<Value>]) -> Vec<Value> {
    match op {
        Op::IsNull | Op::IsNotNull => vec![],
        Op::In | Op::NotIn => all.iter().take(2).flat_map(|v| v.iter().cloned()).collect(),
        _ => sample.to_vec(),
    }
}

fn check(store: &ReadStore, rows: &[Row], spec: &QuerySpec) {
    let by_key: BTreeMap<i64, Row> = rows.iter().map(|r| (r.key, r.clone())).collect();
    store
        .with_read_conn(|c| {
            differential_walk(
                c,
                &QT,
                spec,
                rows,
                |r| r.key,
                value_of,
                |r| spec_matches(&QT, r, &spec.predicates, value_of),
                |_: &Connection, k, preds| {
                    Ok(by_key
                        .get(&k)
                        .is_some_and(|r| spec_matches(&QT, r, preds, value_of)))
                },
            )
            .unwrap_or_else(|e| panic!("{spec:?}: {e}"));
            Ok(())
        })
        .unwrap();
}

#[test]
fn every_operator_matches_the_reference_across_sorts_and_pages() {
    let store = ReadStore::open(None).unwrap();
    let rows = rows();
    setup(&store, &rows);
    let sorts = [
        None,
        Some(Sort {
            field: "name".into(),
            descending: false,
        }),
        Some(Sort {
            field: "n".into(),
            descending: true,
        }),
        Some(Sort {
            field: "n_res".into(),
            descending: false,
        }),
    ];
    let mut cases = 0;
    for field in ["name", "n", "tag", "n_res"] {
        let samples = sample_values(field);
        for &op in ALL_OPS {
            let ty = QT.field(field).unwrap().ty;
            if op == Op::Like && ty != ColumnType::Text {
                continue;
            }
            for sample in &samples {
                let values = values_for(op, sample, &samples);
                for sort in &sorts {
                    for limit in [1, 4, 25] {
                        let spec = QuerySpec {
                            predicates: vec![Predicate::new(field, op, values.clone())],
                            sort: sort.clone().into_iter().collect(),
                            limit,
                            ..QuerySpec::default()
                        };
                        check(&store, &rows, &spec);
                        cases += 1;
                    }
                }
            }
        }
    }
    assert!(cases > 500, "only {cases} cases");
}

#[test]
fn conjunctions_mixing_pushed_and_residual_predicates_match_the_reference() {
    let store = ReadStore::open(None).unwrap();
    let rows = rows();
    setup(&store, &rows);
    let spec = QuerySpec {
        predicates: vec![
            Predicate::new("name", Op::Like, vec![Value::Text("a*".into())]),
            Predicate::new("n_res", Op::Gte, vec![Value::Int(0)]),
            Predicate::new("tag", Op::IsNotNull, vec![]),
        ],
        sort: vec![Sort {
            field: "name".into(),
            descending: true,
        }],
        limit: 2,
        ..QuerySpec::default()
    };
    check(&store, &rows, &spec);
}

#[test]
fn empty_in_and_not_in_lists_are_constant() {
    let store = ReadStore::open(None).unwrap();
    let rows = rows();
    setup(&store, &rows);
    for op in [Op::In, Op::NotIn] {
        let spec = QuerySpec {
            predicates: vec![Predicate::new("n", op, vec![])],
            limit: 7,
            ..QuerySpec::default()
        };
        check(&store, &rows, &spec);
    }
}

fn keys_page(
    store: &ReadStore,
    spec: &QuerySpec,
    budget: usize,
) -> Result<(Page<i64>, QueryStats), ReadModelError> {
    store.with_read_conn(|c| {
        select_page(
            c,
            &QT,
            spec,
            ReadOptions {
                budget: RowBudget(budget),
                explain: true,
                split: None,
            },
            |_, _, _| Ok(false),
            |_, keys| Ok(keys.to_vec()),
        )
    })
}

#[test]
fn residual_search_beyond_its_row_budget_fails_closed() {
    let store = ReadStore::open(None).unwrap();
    setup(&store, &rows());
    // Residual predicate rejects everything: the layer must stop at the budget.
    let spec = QuerySpec {
        predicates: vec![Predicate::new("n_res", Op::Eq, vec![Value::Int(99)])],
        limit: 5,
        ..QuerySpec::default()
    };
    let err = keys_page(&store, &spec, 10).unwrap_err();
    assert!(
        matches!(err, ReadModelError::RowBudgetExceeded { budget: 10 }),
        "{err}"
    );
}

#[test]
fn stats_count_scanned_and_returned_rows_and_carry_the_plan() {
    let store = ReadStore::open(None).unwrap();
    setup(&store, &rows());
    let spec = QuerySpec {
        predicates: vec![Predicate::new("n", Op::Eq, vec![Value::Int(0)])],
        sort: vec![Sort {
            field: "n".into(),
            descending: false,
        }],
        limit: 2,
        ..QuerySpec::default()
    };
    let (page, stats) = keys_page(&store, &spec, 1_000).unwrap();
    assert_eq!(page.items.len(), 2);
    assert!(page.has_more);
    assert_eq!(stats.rows_returned, 2);
    assert_eq!(stats.rows_scanned, 3, "pushed down: n + 1 rows only");
    assert_eq!(stats.statements, 1);
    assert!(plan_uses_index(&stats.plan, "qx_qt_n"), "{:?}", stats.plan);
}

#[test]
fn explain_harness_tells_index_use_from_table_scans() {
    let store = ReadStore::open(None).unwrap();
    setup(&store, &rows());
    store
        .with_read_conn(|c| {
            let indexed = QuerySpec {
                predicates: vec![Predicate::new("n", Op::Eq, vec![Value::Int(1)])],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = explain_spec(c, &QT, &indexed)?;
            assert!(plan_uses_index(&plan, "qx_qt_n"), "{plan:?}");
            assert!(!plan_scans(&plan, "qt"), "{plan:?}");

            let unindexed = QuerySpec {
                predicates: vec![Predicate::new(
                    "tag",
                    Op::Eq,
                    vec![Value::Text("t1".into())],
                )],
                sort: vec![Sort {
                    field: "name".into(),
                    descending: false,
                }],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = explain_spec(c, &QT, &unindexed)?;
            assert!(plan_scans(&plan, "qt"), "{plan:?}");
            assert!(!plan_uses_index(&plan, "qx_qt_n"), "{plan:?}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn compiler_rejects_undeclared_unsortable_and_ill_typed_input() {
    let spec = |p: Predicate, sort: Option<&str>| QuerySpec {
        predicates: vec![p],
        sort: sort
            .map(|f| Sort {
                field: f.into(),
                descending: false,
            })
            .into_iter()
            .collect(),
        limit: 1,
        ..QuerySpec::default()
    };
    let ok = Predicate::new("n", Op::Eq, vec![Value::Int(1)]);
    assert!(matches!(
        compile(
            &QT,
            &spec(Predicate::new("nope", Op::Eq, vec![Value::Int(1)]), None),
            None,
            2
        ),
        Err(ReadModelError::UnknownField { .. })
    ));
    assert!(matches!(
        compile(&QT, &spec(ok.clone(), Some("tag")), None, 2),
        Err(ReadModelError::UnsortableField { .. })
    ));
    assert!(matches!(
        compile(&QT, &spec(ok, Some("nope")), None, 2),
        Err(ReadModelError::UnknownField { .. })
    ));
    for bad in [
        Predicate::new("n", Op::Eq, vec![Value::Text("1".into())]),
        Predicate::new("n", Op::Eq, vec![Value::Null]),
        Predicate::new("n", Op::Eq, vec![]),
        Predicate::new("n", Op::IsNull, vec![Value::Int(1)]),
        Predicate::new("n", Op::Like, vec![Value::Int(1)]),
    ] {
        assert!(
            matches!(
                compile(&QT, &spec(bad.clone(), None), None, 2),
                Err(ReadModelError::InvalidValue { .. })
            ),
            "{bad:?}"
        );
    }
}

#[test]
fn compiler_rejects_null_or_ill_typed_cursor_sort_values() {
    // `n` is an Integer, `name` a Text sort field: both NOT NULL.
    for (field, bad) in [
        ("n", Value::Null),
        ("n", Value::Text("1".into())),
        ("name", Value::Null),
        ("name", Value::Int(1)),
    ] {
        let spec = QuerySpec {
            sort: vec![Sort {
                field: field.into(),
                descending: false,
            }],
            limit: 1,
            ..QuerySpec::default()
        };
        let cur = Cursor {
            sort_values: vec![bad.clone()],
            key: 1,
        };
        for (c, s) in [
            (Some(&cur), spec.clone()),
            (
                None,
                QuerySpec {
                    cursor: Some(cur.clone()),
                    ..spec.clone()
                },
            ),
        ] {
            assert!(
                matches!(
                    compile(&QT, &s, c, 2),
                    Err(ReadModelError::InvalidValue { .. })
                ),
                "{field} {bad:?}"
            );
        }
    }
    let good = Cursor {
        sort_values: vec![Value::Int(1)],
        key: 1,
    };
    let spec = QuerySpec {
        sort: vec![Sort {
            field: "n".into(),
            descending: false,
        }],
        limit: 1,
        ..QuerySpec::default()
    };
    assert!(compile(&QT, &spec, Some(&good), 2).is_ok());
}

#[test]
fn compiled_keyset_sql_has_the_documented_shape() {
    let spec = QuerySpec {
        predicates: vec![Predicate::new("n", Op::Gt, vec![Value::Int(1)])],
        sort: vec![Sort {
            field: "name".into(),
            descending: true,
        }],
        cursor: Some(Cursor {
            sort_values: vec![Value::Text("m".into())],
            key: 7,
        }),
        limit: 10,
        ..QuerySpec::default()
    };
    let q = compile(&QT, &spec, None, 11).unwrap();
    // One seekable arm per disjoint range, in scan order (#3881): ties with
    // the key in the non-negative half past the cursor, ties in the negative
    // half, then sort values beyond the cursor.
    let order = "ORDER BY nano_sort_v DESC, (nano_key_v < 0) ASC, nano_key_v ASC";
    // Predicate values bind once (`?1`), the limit once (`?2`), each arm's
    // own values after them: the binding count does not scale with arms.
    // Tie arms fix the sort value and the key half, so they order by the
    // bare key (no full-range sort before `LIMIT`, #3987 review).
    let tie_order = "ORDER BY nano_key_v ASC";
    let arm_with = |cond: &str, order: &str| {
        format!(
            "SELECT * FROM (SELECT key AS nano_key_v, name AS nano_sort_v FROM qt \
             WHERE likelihood(n > ?1, 0.001) AND {cond} {order} LIMIT ?2)"
        )
    };
    let arm = |cond: &str| arm_with(cond, order);
    assert_eq!(
        q.sql,
        format!(
            "SELECT * FROM ({} UNION ALL {} UNION ALL {}) {order} LIMIT ?2",
            arm_with("name = ?3 AND (key < 0) = 0 AND key > 7", tie_order),
            arm_with("name = ?4 AND (key < 0) = 1", tie_order),
            arm("name < ?5"),
        )
    );
    let (n, m, lim) = (Value::Int(1), Value::Text("m".into()), Value::Int(11));
    assert_eq!(q.params, vec![n, lim, m.clone(), m.clone(), m]);
    assert!(q.residual.is_empty());
}

#[test]
fn like_translation_and_reference_agree_on_escapes() {
    assert!(like_matches("a\\*b", "a*b"));
    assert!(!like_matches("a\\*b", "axb"));
    assert!(like_matches("a*", "a"));
    assert!(like_matches("?", "ä"));
    assert!(
        !like_matches("A*", "abc"),
        "case-sensitive like the matcher"
    );
}

#[test]
fn merged_shard_pages_equal_the_single_store_page() {
    let rows = rows();
    let whole = ReadStore::open(None).unwrap();
    setup(&whole, &rows);
    let (even, odd): (Vec<Row>, Vec<Row>) = rows.iter().cloned().partition(|r| r.key % 2 == 0);
    let shards = [
        ReadStore::open(None).unwrap(),
        ReadStore::open(None).unwrap(),
    ];
    setup(&shards[0], &even);
    setup(&shards[1], &odd);
    let opts = ReadOptions {
        budget: RowBudget(10_000),
        explain: false,
        split: None,
    };
    let none = |_: &Connection, _: i64, _: &[Predicate]| Ok(true);
    for sort in [
        None,
        Some(Sort {
            field: "name".into(),
            descending: true,
        }),
    ] {
        for direction in [PageDirection::After, PageDirection::Before] {
            let mut spec = QuerySpec {
                predicates: vec![Predicate::new("n", Op::Gte, vec![Value::Int(-1)])],
                sort: sort.clone().into_iter().collect(),
                direction,
                limit: 4,
                ..QuerySpec::default()
            };
            if direction == PageDirection::Before {
                spec.cursor = Some(Cursor {
                    sort_values: vec![if sort.is_some() {
                        Value::Text(String::new())
                    } else {
                        Value::Int(i64::MAX)
                    }],
                    key: if sort.is_some() { i64::MIN } else { i64::MAX },
                });
            }
            for _ in 0..20 {
                let (want, _) = whole.select_keys(&QT, &spec, opts, &mut { none }).unwrap();
                let pages = shards
                    .iter()
                    .map(|s| s.select_keys(&QT, &spec, opts, &mut { none }).unwrap())
                    .collect();
                let (got, stats) = merge_key_pages(&QT, &spec, pages);
                assert_eq!(got, want, "{spec:?}");
                assert_eq!(stats.rows_returned, want.items.len() as u64);
                if !want.has_more {
                    break;
                }
                spec.cursor = match direction {
                    PageDirection::After => want.last,
                    PageDirection::Before => want.first,
                };
            }
        }
    }
}

/// Walks every page of `spec` forwards on `store` and returns the keys.
fn walk_keys(store: &ReadStore, spec: &QuerySpec) -> Vec<i64> {
    let opts = ReadOptions {
        budget: RowBudget(10_000),
        explain: false,
        split: None,
    };
    let mut spec = spec.clone();
    let mut out = Vec::new();
    loop {
        let (page, _) = store
            .select_keys(
                &QT,
                &spec,
                opts,
                &mut |_: &Connection, _: i64, _: &[Predicate]| Ok(true),
            )
            .unwrap();
        out.extend(page.items.iter().copied());
        if !page.has_more {
            return out;
        }
        spec.cursor = page.last;
    }
}

fn row(key: i64, name: &str, tag: Option<&str>) -> Row {
    Row {
        key,
        name: name.into(),
        n: 0,
        tag: tag.map(Into::into),
    }
}

#[test]
fn negative_predicates_exclude_absent_values() {
    let store = ReadStore::open(None).unwrap();
    setup(
        &store,
        &[
            row(1, "a", None),
            row(2, "a", Some("x")),
            row(3, "a", Some("y")),
        ],
    );
    for (op, values) in [
        (Op::Neq, vec![Value::Text("x".into())]),
        (Op::NotIn, vec![Value::Text("x".into())]),
        (Op::NotIn, vec![]),
    ] {
        let p = Predicate::new("tag", op, values);
        let spec = QuerySpec {
            predicates: vec![p.clone()],
            limit: 1,
            ..QuerySpec::default()
        };
        let want: Vec<i64> = if p.values.is_empty() {
            vec![2, 3]
        } else {
            vec![3]
        };
        assert_eq!(walk_keys(&store, &spec), want, "{p:?}");
        assert!(!eval_predicate(ColumnType::Text, &Value::Null, &p), "{p:?}");
    }
}

#[test]
fn descending_sorts_break_ties_by_ascending_key_across_pages() {
    let store = ReadStore::open(None).unwrap();
    setup(
        &store,
        &[
            row(1, "a", None),
            row(2, "b", None),
            row(3, "b", None),
            row(4, "b", None),
        ],
    );
    let spec = QuerySpec {
        sort: vec![Sort {
            field: "name".into(),
            descending: true,
        }],
        limit: 1,
        ..QuerySpec::default()
    };
    assert_eq!(walk_keys(&store, &spec), vec![2, 3, 4, 1]);
}

#[test]
fn keys_follow_unsigned_order_for_high_partition_keys() {
    let high = ((1u64 << 63) | 42) as i64;
    let store = ReadStore::open(None).unwrap();
    setup(
        &store,
        &[
            row(high, "a", None),
            row(1, "a", None),
            row(-1, "a", None),
            row(5, "a", None),
        ],
    );
    for sort in [
        None,
        Some(Sort {
            field: "name".into(),
            descending: false,
        }),
    ] {
        let spec = QuerySpec {
            sort: sort.into_iter().collect(),
            limit: 1,
            ..QuerySpec::default()
        };
        assert_eq!(walk_keys(&store, &spec), vec![1, 5, high, -1], "{spec:?}");
    }
}

#[test]
fn merged_shard_pages_deduplicate_replicated_rows() {
    let shards = [
        ReadStore::open(None).unwrap(),
        ReadStore::open(None).unwrap(),
    ];
    for s in &shards {
        setup(
            s,
            &[row(1, "a", None), row(2, "a", None), row(3, "a", None)],
        );
    }
    let spec = QuerySpec {
        limit: 2,
        ..QuerySpec::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(10_000),
        explain: false,
        split: None,
    };
    let pages = shards
        .iter()
        .map(|s| {
            s.select_keys(
                &QT,
                &spec,
                opts,
                &mut |_: &Connection, _: i64, _: &[Predicate]| Ok(true),
            )
            .unwrap()
        })
        .collect();
    let (got, _) = merge_key_pages(&QT, &spec, pages);
    assert_eq!(got.items, vec![1, 2]);
    assert!(got.has_more);
}

/// SQLite `GLOB` stops at an embedded NUL, so `$like` is pushed down as plain
/// comparisons: `a\0b` must not match `a`, and must match `a?b`.
#[test]
fn like_is_nul_safe() {
    let store = ReadStore::open(None).unwrap();
    let rows = vec![row(1, "a\u{0}b", None), row(2, "a", None)];
    setup(&store, &rows);
    for (pat, want, residual) in [
        ("a", vec![2], 0),
        ("a?b", vec![1], 1),
        ("a*", vec![1, 2], 0),
    ] {
        let spec = QuerySpec {
            predicates: vec![Predicate::new(
                "name",
                Op::Like,
                vec![Value::Text(pat.into())],
            )],
            limit: 1,
            ..QuerySpec::default()
        };
        let reference: Vec<i64> = rows
            .iter()
            .filter(|r| like_matches(pat, &r.name))
            .map(|r| r.key)
            .collect();
        assert_eq!(reference, want, "{pat}");
        check(&store, &rows, &spec);
        let q = compile(&QT, &spec, None, 2).unwrap();
        assert_eq!(q.residual.len(), residual, "{pat}");
    }
}

/// `$like` seeks its literal prefix (#4208): every pattern selects what
/// [`like_matches`] does, over escapes, case, NUL, the surrogate gap and the
/// last code point, and only a pattern with more than `*` after its prefix is
/// left to the matcher.
#[test]
fn like_prefix_seeks_match_the_reference() {
    let store = ReadStore::open(None).unwrap();
    let names = [
        "",
        "a",
        "A",
        "ab",
        "abc",
        "aB",
        "ac",
        "b",
        "a*",
        "a*x",
        "a?",
        "a\\",
        "a\\x",
        "*",
        "a\u{0}",
        "a\u{0}b",
        "a\u{D7FF}",
        "a\u{D7FF}x",
        "a\u{E000}",
        "a\u{10FFFF}",
        "a\u{10FFFF}z",
        "\u{10FFFF}",
        "\u{10FFFF}a",
    ];
    let rows: Vec<Row> = (1..).zip(names).map(|(k, n)| row(k, n, None)).collect();
    setup(&store, &rows);
    for (pattern, exact) in [
        ("", true),
        ("*", true),
        ("**", true),
        ("a", true),
        ("a*", true),
        ("ab**", true),
        ("a\\*", true),
        ("a\\**", true),
        ("a\\?", true),
        ("a\\", true),
        ("a\\\\*", true),
        ("a\u{0}*", true),
        ("a\u{D7FF}*", true),
        ("a\u{10FFFF}*", true),
        ("\u{10FFFF}*", true),
        ("\u{10FFFF}", true),
        ("?", false),
        ("a?", false),
        ("a?*", false),
        ("a*c", false),
        ("*b", false),
        ("\u{10FFFF}?", false),
    ] {
        for limit in [1, 50] {
            let spec = QuerySpec {
                predicates: vec![Predicate::new(
                    "name",
                    Op::Like,
                    vec![Value::Text(pattern.into())],
                )],
                limit,
                ..QuerySpec::default()
            };
            check(&store, &rows, &spec);
            let q = compile(&QT, &spec, None, 2).unwrap();
            assert_eq!(q.residual.is_empty(), exact, "{pattern:?}");
        }
    }
}

/// A `$like` literal prefix stops at the first wildcard and unescapes `\`;
/// its upper bound is the least string above every extension.
#[test]
fn like_prefix_and_its_upper_bound() {
    for (pattern, prefix) in [
        ("abc", "abc"),
        ("ab*c", "ab"),
        ("a?c", "a"),
        ("*x", ""),
        ("a\\?b*", "a?b"),
        ("a\\", "a\\"),
    ] {
        assert_eq!(like_prefix(pattern), prefix, "{pattern}");
    }
    for (prefix, upper) in [
        ("ab", Some("ac")),
        ("a\u{D7FF}", Some("a\u{E000}")),
        ("a\u{10FFFF}", Some("b")),
        ("\u{10FFFF}", None),
        ("", None),
    ] {
        assert_eq!(prefix_upper_bound(prefix).as_deref(), upper, "{prefix:?}");
    }
}

/// A key-typed field sorts and compares in unsigned order, like the implicit
/// key sort: explicit sorts, cursors and range predicates alike.
#[test]
fn key_fields_sort_and_compare_unsigned() {
    let high = ((1u64 << 63) | 42) as i64;
    let store = ReadStore::open(None).unwrap();
    let rows = vec![
        row(high, "a", None),
        row(1, "a", None),
        row(-1, "a", None),
        row(5, "a", None),
    ];
    setup(&store, &rows);
    for descending in [false, true] {
        let spec = QuerySpec {
            sort: vec![Sort {
                field: "keyf".into(),
                descending,
            }],
            limit: 1,
            ..QuerySpec::default()
        };
        let mut want = vec![1, 5, high, -1];
        if descending {
            want.reverse();
        }
        assert_eq!(walk_keys(&store, &spec), want, "{spec:?}");
        check(&store, &rows, &spec);
        for op in [Op::Gt, Op::Gte, Op::Lt, Op::Lte, Op::Eq, Op::Neq] {
            for v in [1, 5, high, -1] {
                let spec = QuerySpec {
                    predicates: vec![Predicate::new("keyf", op, vec![Value::Int(v)])],
                    ..spec.clone()
                };
                check(&store, &rows, &spec);
            }
        }
    }
    let gt = QuerySpec {
        predicates: vec![Predicate::new("keyf", Op::Gt, vec![Value::Int(5)])],
        limit: 1,
        ..QuerySpec::default()
    };
    assert_eq!(walk_keys(&store, &gt), vec![high, -1]);
}

/// Reference DP matcher (the previous implementation): the backtracking
/// `like_matches` must agree with it on every small pattern/text pair.
fn like_matches_dp(pattern: &str, text: &str) -> bool {
    let mut toks: Vec<Option<Option<char>>> = Vec::new(); // None=Any, Some(None)=One
    let mut it = pattern.chars();
    while let Some(c) = it.next() {
        toks.push(match c {
            '\\' => Some(Some(it.next().unwrap_or('\\'))),
            '*' => None,
            '?' => Some(None),
            o => Some(Some(o)),
        });
    }
    let text: Vec<char> = text.chars().collect();
    let mut row = vec![false; text.len() + 1];
    row[0] = true;
    for t in &toks {
        let mut next = vec![false; text.len() + 1];
        for j in 0..=text.len() {
            next[j] = match t {
                None => row[j] || (j > 0 && next[j - 1]),
                Some(None) => j > 0 && row[j - 1],
                Some(Some(c)) => j > 0 && row[j - 1] && text[j - 1] == *c,
            };
        }
        row = next;
    }
    row[text.len()]
}

#[test]
fn like_matches_agrees_with_dp_reference_exhaustively() {
    fn all(alpha: &[char], max: usize) -> Vec<String> {
        let mut out = vec![String::new()];
        let mut layer = vec![String::new()];
        for _ in 0..max {
            let mut nl = Vec::new();
            for s in &layer {
                for c in alpha {
                    let mut t = s.clone();
                    t.push(*c);
                    nl.push(t);
                }
            }
            out.extend(nl.iter().cloned());
            layer = nl;
        }
        out
    }
    let pats = all(&['a', 'b', '*', '?', '\\'], 4);
    let texts = all(&['a', 'b', '*', '\\'], 4);
    for p in &pats {
        for t in &texts {
            assert_eq!(like_matches(p, t), like_matches_dp(p, t), "{p:?} vs {t:?}");
        }
    }
}

#[test]
fn like_matches_literal_long_is_fast() {
    let s = "x".repeat(200_000);
    assert!(like_matches(&s, &s));
}

#[test]
fn expression_fields_keep_their_meaning_under_filters_cursors_and_sorts() {
    let store = ReadStore::open(None).unwrap();
    let rows = rows();
    setup(&store, &rows);
    for op in [Op::Eq, Op::Neq, Op::Gt, Op::Lt] {
        for v in [0, 1] {
            for limit in [1, 4, 100] {
                check(
                    &store,
                    &rows,
                    &QuerySpec {
                        predicates: vec![Predicate::new("nexpr", op, vec![Value::Int(v)])],
                        limit,
                        ..QuerySpec::default()
                    },
                );
            }
        }
    }
    for descending in [false, true] {
        for limit in [1, 7] {
            check(
                &store,
                &rows,
                &QuerySpec {
                    sort: vec![Sort {
                        field: "nexpr".into(),
                        descending,
                    }],
                    limit,
                    ..QuerySpec::default()
                },
            );
        }
    }
}

#[test]
fn constant_expression_sorts_page_both_ways() {
    let store = ReadStore::open(None).unwrap();
    let rows = rows();
    setup(&store, &rows);
    for field in ["zero", "one", "kone"] {
        for descending in [false, true] {
            for limit in [1, 3, 100] {
                check(
                    &store,
                    &rows,
                    &QuerySpec {
                        sort: vec![Sort {
                            field: field.into(),
                            descending,
                        }],
                        limit,
                        ..QuerySpec::default()
                    },
                );
            }
        }
    }
}

#[test]
fn differential_walk_handles_a_single_row_both_ways() {
    let store = ReadStore::open(None).unwrap();
    let rows = vec![row(5, "only", None)];
    setup(&store, &rows);
    let spec = QuerySpec {
        limit: 1,
        ..QuerySpec::default()
    };
    // One row: the backward walk must still run (and agree) for it.
    let err = store
        .with_read_conn(|c| {
            Ok(differential_walk(
                c,
                &QT,
                &spec,
                &rows,
                |r| r.key,
                value_of,
                |_| true,
                |_: &Connection, _, _| Ok(true),
            ))
        })
        .unwrap();
    assert!(err.is_ok(), "{err:?}");
}

/// A deep keyset page seeks the ordering index instead of scanning it from
/// the start (#3881): the SQLite work for a page near the end of a large
/// table is independent of how many rows precede the cursor, for every
/// cursor half and direction.
#[test]
fn deep_cursor_pages_seek_the_ordering_index() {
    const N: i64 = 20_000;
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE qt (key INTEGER NOT NULL, name TEXT NOT NULL, n INTEGER NOT NULL, tag TEXT); \
         CREATE INDEX qx_key ON qt ((key < 0), key); \
         CREATE INDEX qx_name ON qt (name, (key < 0), key);",
    )
    .unwrap();
    {
        let mut ins = conn
            .prepare("INSERT INTO qt VALUES (?, 'x', 0, NULL)")
            .unwrap();
        for i in 0..N {
            ins.execute([i]).unwrap();
            ins.execute([i64::MIN + i]).unwrap();
        }
    }
    let steps = |spec: &QuerySpec| {
        let q = compile(&QT, spec, None, 11).unwrap();
        let mut stmt = conn.prepare(&q.sql).unwrap();
        let rows = stmt
            .query_map(rusqlite::params_from_iter(q.params.iter()), |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
            .count();
        assert_eq!(rows, 11, "{}", q.sql);
        stmt.get_status(rusqlite::StatementStatus::VmStep)
    };
    let shallow_deep = |sort: Option<&str>, direction, shallow: i64, deep: i64| {
        let spec = |key| QuerySpec {
            sort: sort
                .map(|f| Sort {
                    field: f.into(),
                    descending: false,
                })
                .into_iter()
                .collect(),
            cursor: Some(Cursor {
                sort_values: vec![Value::Text("x".into())],
                key,
            }),
            direction,
            limit: 10,
            ..QuerySpec::default()
        };
        (steps(&spec(shallow)), steps(&spec(deep)))
    };
    let after = PageDirection::After;
    let before = PageDirection::Before;
    for (sort, direction, shallow, deep) in [
        (None, after, 10, N - 100),
        (None, after, i64::MIN + 10, i64::MIN + N - 100),
        (None, before, N - 10, 100),
        (None, before, i64::MIN + N - 10, i64::MIN + 100),
        (Some("name"), after, 10, N - 100),
        (Some("name"), after, i64::MIN + 10, i64::MIN + N - 100),
        (Some("name"), before, N - 10, 100),
        (Some("name"), before, i64::MIN + N - 10, i64::MIN + 100),
    ] {
        let (s, d) = shallow_deep(sort, direction, shallow, deep);
        assert!(
            d <= s.saturating_mul(2).max(1_000),
            "{sort:?} {direction:?}: deep page took {d} VM steps vs {s} shallow"
        );
    }
}

/// A filter near the supported value cap that runs on the first page must
/// also run on every later page: the cursor's arms share the predicate
/// bindings instead of repeating them per arm, so pagination never exceeds
/// SQLite's variable limit (#3987 review).
#[test]
fn large_filters_paginate_within_the_variable_limit() {
    let store = ReadStore::open(None).unwrap();
    let rs = rows();
    setup(&store, &rs);
    let values: Vec<Value> = (0..16_000)
        .map(|i| Value::Text(format!("v{i}")))
        .chain(["a", "ab", "B"].map(|s| Value::Text(s.into())))
        .collect();
    for descending in [false, true] {
        for key in [5, -5] {
            let spec = QuerySpec {
                predicates: vec![Predicate::new("name", Op::In, values.clone())],
                sort: vec![Sort {
                    field: "name".into(),
                    descending,
                }],
                cursor: Some(Cursor {
                    sort_values: vec![Value::Text("ab".into())],
                    key,
                }),
                limit: 10,
                ..QuerySpec::default()
            };
            let q = compile(&QT, &spec, None, 11).unwrap();
            assert!(q.params.len() < values.len() + 8, "{}", q.params.len());
            store
                .with_read_conn(|c| {
                    let mut stmt = c.prepare(&q.sql)?;
                    let n = stmt
                        .query_map(rusqlite::params_from_iter(q.params.iter()), |_| Ok(()))?
                        .count();
                    assert!(n <= 11);
                    Ok(())
                })
                .unwrap();
        }
    }
}

/// A tie arm (sort value equal to the cursor's) fixes the sort value, so it
/// must order by the key alone: ordering it by the full `(sort, key)` tuple
/// makes SQLite sort the whole tie range (`TEMP B-TREE FOR ORDER BY`) before
/// applying `LIMIT`, on a plain `(sort)` index such as `jobs(instance_key)`
/// (#3987 review). Page work must not grow with the size of the tie group.
#[test]
fn tie_arms_do_not_sort_the_whole_tie_range() {
    let steps_for = |n: i64, sort: &str| {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE qt (key INTEGER PRIMARY KEY, name TEXT NOT NULL, n INTEGER NOT NULL, tag TEXT); \
             CREATE INDEX qx_n ON qt (n);",
        )
        .unwrap();
        {
            let mut ins = conn
                .prepare("INSERT INTO qt VALUES (?, 'x', 7, NULL)")
                .unwrap();
            for i in 0..n {
                ins.execute([i]).unwrap();
                ins.execute([i64::MIN + i]).unwrap();
            }
        }
        let mut total = 0;
        for (key, direction) in [
            (10, PageDirection::After),
            (i64::MIN + 10, PageDirection::After),
            (n - 10, PageDirection::Before),
            (i64::MIN + n - 10, PageDirection::Before),
        ] {
            let spec = QuerySpec {
                sort: vec![Sort {
                    field: sort.into(),
                    descending: false,
                }],
                cursor: Some(Cursor {
                    sort_values: vec![Value::Int(7)],
                    key,
                }),
                direction,
                limit: 10,
                ..QuerySpec::default()
            };
            let q = compile(&QT, &spec, None, 11).unwrap();
            let mut stmt = conn.prepare(&q.sql).unwrap();
            let rows = stmt
                .query_map(rusqlite::params_from_iter(q.params.iter()), |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap()
                .count();
            assert_eq!(rows, 11, "{}", q.sql);
            total += stmt.get_status(rusqlite::StatementStatus::VmStep);
        }
        total
    };
    let (small, large) = (steps_for(2_000, "n"), steps_for(20_000, "n"));
    assert!(
        large <= small.saturating_mul(2).max(2_000),
        "tie page took {large} VM steps at 20k ties vs {small} at 2k"
    );
}

/// `rows()` with every fourth key negated, so the unsigned key order (and a
/// `Key`-typed sort criterion) crosses the sign boundary.
fn rows_with_negative_keys() -> Vec<Row> {
    rows()
        .into_iter()
        .enumerate()
        .map(|(i, mut r)| {
            if i % 4 == 0 {
                r.key = -r.key;
            }
            r
        })
        .collect()
}

fn sorts(criteria: &[(&str, bool)]) -> Vec<Sort> {
    criteria
        .iter()
        .map(|(f, d)| Sort {
            field: (*f).into(),
            descending: *d,
        })
        .collect()
}

/// A multi-field sort (#3759) orders lexicographically by its criteria, each
/// in its own direction, then by the ascending unsigned key, and pages
/// through that order forwards and backwards exactly like the reference,
/// for every pairing of text, integer, key, expression and constant fields,
/// pushed and residual filters and every direction mix.
#[test]
fn multi_field_sorts_match_the_reference_across_directions_and_pages() {
    let store = ReadStore::open(None).unwrap();
    let rows = rows_with_negative_keys();
    setup(&store, &rows);
    let fields = ["name", "n", "keyf", "nexpr", "one", "kone"];
    let filters: Vec<Vec<Predicate>> = vec![
        vec![],
        vec![Predicate::new("n", Op::Gte, vec![Value::Int(-1)])],
        vec![Predicate::new("n_res", Op::Neq, vec![Value::Int(0)])],
    ];
    let mut cases = 0;
    for a in fields {
        for b in fields {
            if a == b {
                continue;
            }
            for (da, db) in [(false, false), (false, true), (true, false), (true, true)] {
                for preds in &filters {
                    for limit in [1, 3, 7] {
                        let spec = QuerySpec {
                            predicates: preds.clone(),
                            sort: sorts(&[(a, da), (b, db)]),
                            limit,
                            ..QuerySpec::default()
                        };
                        check(&store, &rows, &spec);
                        cases += 1;
                    }
                }
            }
        }
    }
    // Three criteria, mixed directions.
    for (c, limit) in [
        ([("nexpr", true), ("name", false), ("n", true)], 2),
        ([("one", false), ("n", false), ("keyf", true)], 5),
        ([("name", true), ("kone", true), ("n_res", false)], 4),
    ] {
        check(
            &store,
            &rows,
            &QuerySpec {
                sort: sorts(&c),
                limit,
                ..QuerySpec::default()
            },
        );
        cases += 1;
    }
    assert!(cases > 1000, "only {cases} cases");
}

/// A multi-field sort merges across shards exactly as one store pages it.
#[test]
fn merged_shard_pages_equal_the_single_store_page_under_a_multi_field_sort() {
    let rows = rows_with_negative_keys();
    let whole = ReadStore::open(None).unwrap();
    setup(&whole, &rows);
    let (even, odd): (Vec<Row>, Vec<Row>) = rows.iter().cloned().partition(|r| r.key % 2 == 0);
    let shards = [
        ReadStore::open(None).unwrap(),
        ReadStore::open(None).unwrap(),
    ];
    setup(&shards[0], &even);
    setup(&shards[1], &odd);
    let opts = ReadOptions {
        budget: RowBudget(10_000),
        explain: false,
        split: None,
    };
    let none = |_: &Connection, _: i64, _: &[Predicate]| Ok(true);
    let mut spec = QuerySpec {
        sort: sorts(&[("n", true), ("name", false)]),
        limit: 4,
        ..QuerySpec::default()
    };
    let mut pages_seen = 0;
    loop {
        let (want, _) = whole.select_keys(&QT, &spec, opts, &mut { none }).unwrap();
        let pages = shards
            .iter()
            .map(|s| s.select_keys(&QT, &spec, opts, &mut { none }).unwrap())
            .collect();
        let (got, _) = merge_key_pages(&QT, &spec, pages);
        assert_eq!(got, want, "{spec:?}");
        pages_seen += 1;
        if !want.has_more {
            break;
        }
        spec.cursor = want.last;
    }
    assert!(pages_seen > 3);
}

/// A field named twice in the sort, or a cursor whose sort values do not
/// line up with the sort criteria, is rejected rather than mis-paged.
#[test]
fn compiler_rejects_repeated_sort_fields_and_misaligned_cursors() {
    let twice = QuerySpec {
        sort: sorts(&[("n", false), ("n", true)]),
        limit: 1,
        ..QuerySpec::default()
    };
    assert!(matches!(
        validate(&QT, &twice),
        Err(ReadModelError::InvalidValue { .. })
    ));
    let spec = QuerySpec {
        sort: sorts(&[("n", false), ("name", true)]),
        limit: 1,
        ..QuerySpec::default()
    };
    for values in [
        vec![Value::Int(1)],
        vec![Value::Int(1), Value::Text("a".into()), Value::Int(2)],
        vec![Value::Int(1), Value::Int(2)],
        vec![Value::Int(1), Value::Null],
    ] {
        let s = QuerySpec {
            cursor: Some(Cursor {
                sort_values: values.clone(),
                key: 1,
            }),
            ..spec.clone()
        };
        assert!(
            matches!(validate(&QT, &s), Err(ReadModelError::InvalidValue { .. })),
            "{values:?}"
        );
    }
    let ok = QuerySpec {
        cursor: Some(Cursor {
            sort_values: vec![Value::Int(1), Value::Text("a".into())],
            key: 1,
        }),
        ..spec
    };
    validate(&QT, &ok).unwrap();
}

/// A deep page of a multi-field sort seeks through its cursor arms: its VM
/// work does not grow with the history before the cursor (#3881's bound,
/// kept for every criterion's arm).
#[test]
fn multi_field_sort_cursor_arms_are_seekable_ranges() {
    let store = ReadStore::open(None).unwrap();
    setup(&store, &rows());
    store
        .with_read_conn(|c| {
            c.execute_batch(
                &IndexDecl {
                    name: "qx_qt_n_name",
                    table: "qt",
                    columns: &["n", "name", "key"],
                    where_clause: None,
                }
                .ddl()
                .replace("main.", "temp."),
            )?;
            let spec = QuerySpec {
                sort: sorts(&[("n", false), ("name", false)]),
                cursor: Some(Cursor {
                    sort_values: vec![Value::Int(0), Value::Text("a".into())],
                    key: 7,
                }),
                limit: 5,
                ..QuerySpec::default()
            };
            let plan = explain_spec(c, &QT, &spec)?;
            assert!(!plan_scans(&plan, "qt"), "{plan:?}");
            assert!(plan_uses_index(&plan, "qx_qt_n_name"), "{plan:?}");
            Ok(())
        })
        .unwrap();
}

/// A row of the identity fixture: unique by the composite `(a, b)` and by
/// the text `t`, keyed by its `rowid`.
#[derive(Clone, Debug)]
struct IdRow {
    rowid: i64,
    a: i64,
    b: String,
    t: String,
    n: i64,
}

const ID_FIELDS: &[FieldDecl] = &[
    FieldDecl {
        name: "a",
        column: "a",
        ty: ColumnType::Key,
        ops: &[Op::Eq, Op::Gt, Op::Lt],
        sortable: false,
    },
    FieldDecl {
        name: "b",
        column: "b",
        ty: ColumnType::Text,
        ops: &[Op::Eq, Op::Like],
        sortable: true,
    },
    FieldDecl {
        name: "t",
        column: "t",
        ty: ColumnType::Text,
        ops: &[Op::Eq],
        sortable: false,
    },
    FieldDecl {
        name: "n",
        column: "n",
        ty: ColumnType::Integer,
        ops: &[Op::Eq, Op::Gte],
        sortable: true,
    },
];

/// Composite identity `(a, b)` (#3759).
const QI_COMPOSITE: ResourceDecl = ResourceDecl {
    name: "qi",
    table: "qi",
    key_column: compiler::ROWID,
    identity: &["a", "b"],
    fields: ID_FIELDS,
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// Text identity `t` (#3759).
const QI_TEXT: ResourceDecl = ResourceDecl {
    identity: &["t"],
    ..QI_COMPOSITE
};

fn id_rows() -> Vec<IdRow> {
    let bs = ["x", "y", "", "Z", "x y"];
    (0..48)
        .map(|i: i64| {
            let a = if i % 5 == 0 { -(i / 3) - 1 } else { i / 3 };
            let b = bs[(i as usize * 7) % bs.len()].to_owned();
            IdRow {
                rowid: 1 + (i * 37) % 97,
                t: format!("{a}/{b}"),
                a,
                b,
                n: (i * 11) % 4,
            }
        })
        .collect()
}

fn id_value_of(r: &IdRow, field: &str) -> Value {
    match field {
        "a" => Value::Int(r.a),
        "b" => Value::Text(r.b.clone()),
        "t" => Value::Text(r.t.clone()),
        "n" => Value::Int(r.n),
        other => panic!("unknown field {other}"),
    }
}

fn id_setup(store: &ReadStore, rows: &[IdRow]) {
    store
        .with_read_conn(|c| {
            c.execute_batch(
                "CREATE TEMP TABLE qi (a INTEGER NOT NULL, b TEXT NOT NULL, \
                 t TEXT NOT NULL UNIQUE, n INTEGER NOT NULL, PRIMARY KEY (a, b))",
            )?;
            for r in rows {
                c.execute(
                    "INSERT INTO qi (rowid, a, b, t, n) VALUES (?, ?, ?, ?, ?)",
                    rusqlite::params![r.rowid, r.a, r.b, r.t, r.n],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

/// Text and composite identities (#3759) break sort ties in place of the
/// key: every sort, filter (pushed and residual) and page size walks
/// forwards and backwards exactly like the reference ordered by
/// `(sort, identity)`.
#[test]
fn text_and_composite_identities_page_like_the_reference() {
    let rows = id_rows();
    // The fixture really has unique identities and colliding keys orders.
    let ids: std::collections::BTreeSet<_> = rows.iter().map(|r| (r.a, r.b.clone())).collect();
    assert_eq!(ids.len(), rows.len());
    let store = ReadStore::open(None).unwrap();
    id_setup(&store, &rows);
    let by_rowid: BTreeMap<i64, IdRow> = rows.iter().map(|r| (r.rowid, r.clone())).collect();
    let mut cases = 0;
    for res in [&QI_COMPOSITE, &QI_TEXT] {
        for sort in [
            vec![],
            sorts(&[("n", false)]),
            sorts(&[("n", true)]),
            sorts(&[("b", true)]),
            sorts(&[("n", true), ("b", false)]),
        ] {
            for preds in [
                vec![],
                vec![Predicate::new("n", Op::Gte, vec![Value::Int(1)])],
                vec![Predicate::new(
                    "b",
                    Op::Like,
                    vec![Value::Text("x*".into())],
                )],
            ] {
                for limit in [1, 4, 9] {
                    let spec = QuerySpec {
                        predicates: preds.clone(),
                        sort: sort.clone(),
                        limit,
                        ..QuerySpec::default()
                    };
                    store
                        .with_read_conn(|c| {
                            differential_walk(
                                c,
                                res,
                                &spec,
                                &rows,
                                |r| r.rowid,
                                id_value_of,
                                |r| spec_matches(res, r, &spec.predicates, id_value_of),
                                |_: &Connection, k, p| {
                                    Ok(by_rowid
                                        .get(&k)
                                        .is_some_and(|r| spec_matches(res, r, p, id_value_of)))
                                },
                            )
                            .unwrap_or_else(|e| panic!("{} {spec:?}: {e}", res.name));
                            Ok(())
                        })
                        .unwrap();
                    cases += 1;
                }
            }
        }
    }
    assert!(cases >= 90, "only {cases} cases");
}

/// The cursor of an identity resource is its identity's values: a page
/// resumes right after its last row even when that row was rewritten under a
/// new key (a new `rowid`), with no row repeated or skipped.
#[test]
fn identity_cursor_survives_its_row_changing_key() {
    let rows = id_rows();
    let store = ReadStore::open(None).unwrap();
    id_setup(&store, &rows);
    let spec = QuerySpec {
        sort: sorts(&[("n", false)]),
        limit: 5,
        ..QuerySpec::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(10_000),
        explain: false,
        split: None,
    };
    let all = |_: &Connection, _: i64, _: &[Predicate]| Ok(true);
    let identity_of = |c: &Cursor| c.sort_values[1..].to_vec();
    let (first, _) = store
        .select_keys(&QI_COMPOSITE, &spec, opts, &mut { all })
        .unwrap();
    let last = first.last.clone().unwrap();
    assert_eq!(last.sort_values.len(), 3, "n, a, b");
    // Rewrite the cursor row under a fresh rowid.
    store
        .with_read_conn(|c| {
            c.execute("UPDATE qi SET rowid = 1000 WHERE rowid = ?", [last.key])?;
            Ok(())
        })
        .unwrap();
    let mut seen: Vec<Vec<Value>> = first.rows.iter().map(identity_of).collect();
    let mut spec = QuerySpec {
        cursor: Some(last),
        ..spec
    };
    loop {
        let (page, _) = store
            .select_keys(&QI_COMPOSITE, &spec, opts, &mut { all })
            .unwrap();
        seen.extend(page.rows.iter().map(identity_of));
        if !page.has_more {
            break;
        }
        spec.cursor = page.last;
    }
    let mut want: Vec<(i64, i64, String)> = rows.iter().map(|r| (r.n, r.a, r.b.clone())).collect();
    want.sort_by(|x, y| {
        x.0.cmp(&y.0)
            .then(compiler::key_cmp(x.1, y.1))
            .then(x.2.as_bytes().cmp(y.2.as_bytes()))
    });
    let want: Vec<Vec<Value>> = want
        .into_iter()
        .map(|(_, a, b)| vec![Value::Int(a), Value::Text(b)])
        .collect();
    assert_eq!(seen, want);
}

/// An identity field must be declared; an identity field need not be
/// API-sortable, but a requested sort on it still must be.
#[test]
fn identity_fields_are_declared_tie_breakers_not_api_sorts() {
    const BAD: ResourceDecl = ResourceDecl {
        identity: &["nope"],
        ..QI_COMPOSITE
    };
    assert!(matches!(
        validate(&BAD, &QuerySpec::default()),
        Err(ReadModelError::UnknownField { .. })
    ));
    validate(&QI_COMPOSITE, &QuerySpec::default()).unwrap();
    assert!(matches!(
        validate(
            &QI_COMPOSITE,
            &QuerySpec {
                sort: sorts(&[("a", false)]),
                ..QuerySpec::default()
            }
        ),
        Err(ReadModelError::UnsortableField { .. })
    ));
    // Sorting on an identity field does not repeat it as a tie-breaker.
    assert_eq!(
        order_criteria(&QI_COMPOSITE, &sorts(&[("b", true)])),
        sorts(&[("b", true), ("a", false)])
    );
}

/// A pushed-down filter no index can seek returns nothing yet walks the
/// whole table: the stats report that work (#3759) instead of
/// `rows_scanned = 0`, and a seek reports no full-scan rows.
#[test]
fn stats_report_rows_visited_by_a_non_seekable_filter() {
    let store = ReadStore::open(None).unwrap();
    let rows = rows();
    setup(&store, &rows);
    let opts = ReadOptions {
        budget: RowBudget(10_000),
        explain: false,
        split: None,
    };
    let run = |p: Predicate| {
        let spec = QuerySpec {
            predicates: vec![p],
            limit: 5,
            ..QuerySpec::default()
        };
        store
            .select_keys(
                &QT,
                &spec,
                opts,
                &mut |_: &Connection, _: i64, _: &[Predicate]| Ok(true),
            )
            .unwrap()
            .1
    };
    // `name` has no index: the miss scans every row and returns none.
    let scan = run(Predicate::new(
        "name",
        Op::Eq,
        vec![Value::Text("no such name".into())],
    ));
    assert_eq!(scan.rows_scanned, 0);
    // SQLite counts the scan's `Next` steps: one per row after the first.
    assert!(scan.fullscan_steps + 1 >= rows.len() as u64, "{scan:?}");
    assert!(scan.vm_steps > scan.fullscan_steps, "{scan:?}");
    // A key seek visits no full-scan rows and does far less work.
    let seek = run(Predicate::new("keyf", Op::Eq, vec![Value::Int(4)]));
    assert_eq!(seek.rows_scanned, 1);
    assert_eq!(seek.fullscan_steps, 0, "{seek:?}");
    assert!(seek.vm_steps < scan.vm_steps, "{seek:?} vs {scan:?}");
    // The counters are per search, not cumulative over the cached statement.
    let again = run(Predicate::new(
        "name",
        Op::Eq,
        vec![Value::Text("no such name".into())],
    ));
    assert_eq!(again.fullscan_steps, scan.fullscan_steps);
    assert_eq!(again.vm_steps, scan.vm_steps);
}

/// Shards of an identity resource key rows by shard-local rowids: the merge
/// must drop replicas of one identity (different rowids) and keep distinct
/// identities that share a rowid, naming each row's source shard (#3759).
#[test]
fn merged_identity_pages_deduplicate_by_identity_not_rowid() {
    let mk = |rowid: i64, a: i64, b: &str| IdRow {
        rowid,
        a,
        b: b.to_owned(),
        t: format!("{a}/{b}"),
        n: 0,
    };
    let shard0 = vec![mk(1, 1, "x"), mk(2, 2, "x")];
    // (1, "x") replicated under rowid 7; (3, "x") shares rowid 1 with shard 0.
    let shard1 = vec![mk(7, 1, "x"), mk(1, 3, "x")];
    for res in [&QI_COMPOSITE, &QI_TEXT] {
        let spec = QuerySpec {
            limit: 10,
            ..QuerySpec::default()
        };
        let opts = ReadOptions {
            budget: RowBudget(10_000),
            explain: false,
            split: None,
        };
        let pages = [&shard0, &shard1]
            .iter()
            .map(|rows| {
                let s = ReadStore::open(None).unwrap();
                id_setup(&s, rows);
                s.select_keys(
                    res,
                    &spec,
                    opts,
                    &mut |_: &Connection, _: i64, _: &[Predicate]| Ok(true),
                )
                .unwrap()
            })
            .collect();
        let (got, _, sources) = merge_key_pages_sourced(res, &spec, pages);
        let mut got: Vec<(usize, i64)> = sources.into_iter().zip(got.items).collect();
        got.sort();
        assert_eq!(got, vec![(0, 1), (0, 2), (1, 1)], "{}", res.name);
    }
}

/// A non-key beyond arm (`a = ? AND b > ?`) orders from its own criterion
/// on: the equality-fixed `a` prefix stays out of its `ORDER BY`, so an
/// index on the sort columns serves it without a temporary sort (#3759
/// review).
#[test]
fn non_key_beyond_arm_omits_fixed_prefix_from_order() {
    let spec = QuerySpec {
        predicates: Vec::new(),
        sort: Vec::new(),
        cursor: Some(Cursor {
            sort_values: vec![Value::Int(3), Value::Text("x".into())],
            key: 1,
        }),
        direction: PageDirection::After,
        limit: 10,
    };
    let q = compiler::compile(&QI_COMPOSITE, &spec, None, 11).unwrap();
    let arm = q
        .sql
        .split("UNION ALL")
        .find(|a| a.contains("\"b\" > ?") || a.contains("b > ?"))
        .unwrap_or_else(|| panic!("no b-beyond arm: {}", q.sql));
    let order = arm
        .split("ORDER BY")
        .nth(1)
        .unwrap()
        .split("LIMIT")
        .next()
        .unwrap();
    assert!(
        order.trim_start().starts_with("nano_sort_v1 "),
        "fixed prefix in arm order: {arm}"
    );
    assert!(
        !order.contains("nano_sort_v "),
        "fixed prefix in arm order: {arm}"
    );
}
