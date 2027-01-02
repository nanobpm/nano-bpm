//! Differential, EXPLAIN and budget tests for the `message_subscriptions`
//! family declarations (ADR 0073 acceptance).

use super::*;
use crate::ReadStore;
use crate::query::testing::{differential_walk, plan_scans, spec_matches};
use crate::query::{ALL_OPS, Value};

const N: i64 = 60;

/// Deterministic rows: small value domains so every Eq / In hits several.
fn seed(c: &Connection) -> Result<(), ReadModelError> {
    for i in 0..N {
        c.execute(
            "INSERT INTO message_subscriptions (subscription_key, instance_key, \
             element_instance_key, element_id, message_name, correlation_key, created_at_ms) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                1000 + (i * 37) % N,
                10 + i % 7,
                500 + i % 11,
                format!("el{}", i % 5),
                format!("msg{}", i % 4),
                format!("ck{}", i % 6),
                i,
            ],
        )?;
        c.execute(
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1)",
            rusqlite::params![
                2000 + i % 9,
                1000 + (i * 13) % N,
                10 + i % 7,
                500 + i % 11,
                format!("el{}", i % 5),
                format!("msg{}", i % 4),
                format!("ck{}", i % 6),
                i,
            ],
        )?;
    }
    Ok(())
}

/// A sample value of `field` that matches some seeded rows.
fn sample(field: &FieldDecl, n: i64) -> Value {
    match field.name {
        "messageSubscriptionKey" | "subscriptionKey" => Value::Int(1000 + n),
        "processInstanceKey" => Value::Int(10 + n),
        "elementInstanceKey" => Value::Int(500 + n),
        "messageKey" => Value::Int(2000 + n),
        "elementId" => Value::Text(format!("el{n}")),
        "messageName" => Value::Text(format!("msg{n}")),
        "correlationKey" => Value::Text(format!("ck{n}")),
        other => panic!("no sample for {other}"),
    }
}

/// Every declared predicate the gateway pushes: `$eq` and `$in` per field.
fn predicates(resource: &ResourceDecl) -> Vec<Predicate> {
    let mut out = Vec::new();
    for f in resource.fields {
        assert_eq!(f.ops, EQ_OPS, "{}: only $eq/$in are pushed", f.name);
        out.push(Predicate::new(f.name, Op::Eq, vec![sample(f, 1)]));
        out.push(Predicate::new(
            f.name,
            Op::In,
            vec![sample(f, 0), sample(f, 3)],
        ));
    }
    out
}

/// Every row of `resource`'s table as `(key, field values)`.
fn snapshot(c: &Connection, resource: &ResourceDecl) -> Vec<(i64, Vec<Value>)> {
    let cols: Vec<&str> = resource.fields.iter().map(|f| f.column).collect();
    let sql = format!(
        "SELECT {}, {} FROM {}",
        resource.key_column,
        cols.join(", "),
        resource.table
    );
    let mut stmt = c.prepare(&sql).unwrap();
    stmt.query_map([], |r| {
        let mut vals = Vec::new();
        for (i, f) in resource.fields.iter().enumerate() {
            vals.push(match f.ty {
                ColumnType::Text => Value::Text(r.get(i + 1)?),
                _ => Value::Int(r.get(i + 1)?),
            });
        }
        Ok((r.get(0)?, vals))
    })
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn with_seeded(f: impl FnOnce(&Connection) -> Result<(), ReadModelError>) {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed(c)?;
            f(c)
        })
        .unwrap();
}

#[test]
fn layer_matches_the_in_memory_reference_for_every_operator_field_and_sort() {
    with_seeded(|c| {
        for resource in RESOURCES {
            let rows = snapshot(c, resource);
            let value_of = |r: &(i64, Vec<Value>), name: &str| {
                let at = resource.fields.iter().position(|f| f.name == name).unwrap();
                r.1[at].clone()
            };
            let sorts: Vec<Option<&FieldDecl>> = std::iter::once(None)
                .chain(resource.fields.iter().map(Some))
                .collect();
            for p in predicates(resource) {
                for sort in &sorts {
                    for desc in [false, true] {
                        let spec = QuerySpec {
                            predicates: vec![p.clone()],
                            sort: sort
                                .map(|f| crate::query::Sort {
                                    field: f.name.to_string(),
                                    descending: desc,
                                })
                                .into_iter()
                                .collect(),
                            limit: 4,
                            ..QuerySpec::default()
                        };
                        let preds = spec.predicates.clone();
                        differential_walk(
                            c,
                            resource,
                            &spec,
                            &rows,
                            |r| r.0,
                            value_of,
                            |r| spec_matches(resource, r, &preds, value_of),
                            |_, _, _| Ok(true),
                        )
                        .unwrap_or_else(|e| panic!("{} {p:?} {sort:?}: {e}", resource.name));
                    }
                }
            }
        }
        Ok(())
    });
}

#[test]
fn candidate_readers_return_exactly_the_matching_rows_in_key_order() {
    with_seeded(|c| {
        for p in predicates(&MESSAGE_SUBSCRIPTIONS) {
            let got: Vec<i64> = open_subscription_rows(c, vec![p.clone()], 1000)?
                .iter()
                .map(|r| r.subscription_key as i64)
                .collect();
            let mut want: Vec<i64> = snapshot(c, &MESSAGE_SUBSCRIPTIONS)
                .into_iter()
                .filter(|r| {
                    spec_matches(
                        &MESSAGE_SUBSCRIPTIONS,
                        r,
                        std::slice::from_ref(&p),
                        |r, n| {
                            let at = MESSAGE_SUBSCRIPTIONS
                                .fields
                                .iter()
                                .position(|f| f.name == n)
                                .unwrap();
                            r.1[at].clone()
                        },
                    )
                })
                .map(|r| r.0)
                .collect();
            want.sort();
            assert!(!want.is_empty(), "{p:?} matches nothing");
            assert_eq!(got, want, "{p:?}");
        }
        for p in predicates(&CORRELATED_MESSAGE_SUBSCRIPTIONS) {
            let got = correlations(c, vec![p.clone()], 1000, false)?;
            let rowids: Vec<i64> = snapshot(c, &CORRELATED_MESSAGE_SUBSCRIPTIONS)
                .into_iter()
                .filter(|r| {
                    spec_matches(
                        &CORRELATED_MESSAGE_SUBSCRIPTIONS,
                        r,
                        std::slice::from_ref(&p),
                        |r, n| {
                            let at = CORRELATED_MESSAGE_SUBSCRIPTIONS
                                .fields
                                .iter()
                                .position(|f| f.name == n)
                                .unwrap();
                            r.1[at].clone()
                        },
                    )
                })
                .map(|r| r.0)
                .collect();
            assert!(!rowids.is_empty(), "{p:?} matches nothing");
            let mut want = Vec::new();
            for id in rowids {
                want.push(c.query_row(
                    &format!(
                        "SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS} FROM {HIST} WHERE rowid = ?1"
                    ),
                    [id],
                    map_correlated_message_subscription,
                )?);
            }
            let key = |r: &CorrelatedMessageSubscriptionRow| (r.message_key, r.subscription_key);
            assert_eq!(
                got.iter().map(key).collect::<Vec<_>>(),
                want.iter().map(key).collect::<Vec<_>>(),
                "{p:?}"
            );
        }
        Ok(())
    });
}

#[test]
fn every_declared_filter_is_served_by_an_index_never_a_table_scan() {
    with_seeded(|c| {
        c.execute_batch("ANALYZE")?;
        for resource in RESOURCES {
            for p in predicates(resource) {
                let (sql, params) = candidate_sql(resource, vec![p.clone()], 10, None)?;
                let plan = crate::query::read::explain(c, &sql, &params)?;
                assert!(
                    !plan_scans(&plan, resource.table),
                    "{} {p:?} scans: {plan:?}",
                    resource.name
                );
                assert!(
                    plan.iter()
                        .any(|l| l.contains(resource.table) && l.contains("USING")),
                    "{} {p:?} uses no index: {plan:?}",
                    resource.name
                );
            }
        }
        Ok(())
    });
}

#[test]
fn a_filter_wider_than_the_budget_fails_closed() {
    with_seeded(|c| {
        assert!(matches!(
            open_subscription_rows(c, vec![], 10),
            Err(ReadModelError::RowBudgetExceeded { budget: 10 })
        ));
        assert!(matches!(
            correlations(c, vec![], 10, false),
            Err(ReadModelError::RowBudgetExceeded { budget: 10 })
        ));
        // One match over the budget fails closed ...
        assert!(matches!(
            open_subscription_rows(c, vec![], N as usize - 1),
            Err(ReadModelError::RowBudgetExceeded { .. })
        ));
        assert!(matches!(
            correlations(c, vec![], N as usize - 1, false),
            Err(ReadModelError::RowBudgetExceeded { .. })
        ));
        // ... while exactly `budget` matches fit.
        assert_eq!(
            open_subscription_rows(c, vec![], N as usize)?.len(),
            N as usize
        );
        assert_eq!(
            correlations(c, vec![], N as usize, false)?.len(),
            N as usize
        );
        Ok(())
    });
}

#[test]
fn unfiltered_candidate_reads_need_no_temporary_sort() {
    with_seeded(|c| {
        c.execute_batch("ANALYZE")?;
        for resource in RESOURCES {
            let (sql, params) = candidate_sql(resource, vec![], 10, None)?;
            let plan = crate::query::read::explain(c, &sql, &params)?;
            assert!(
                !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "{} sorts: {plan:?}",
                resource.name
            );
        }
        Ok(())
    });
}

/// Settled-history reads (`instance_scoped_only`) on a start-heavy history
/// are served by the instance-scoped partial indexes, filtered or not, so
/// the excluded message-start rows are never walked to reach `LIMIT`.
#[test]
fn settled_history_reads_use_the_instance_scoped_partial_indexes() {
    with_seeded(|c| {
        for i in 0..2000i64 {
            c.execute(
                "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
                 instance_key, element_instance_key, element_id, message_name, correlation_key, \
                 correlation_time_ms, partition_id) VALUES (?1, ?1, 0, 0, 'start', ?2, '', 0, 1)",
                rusqlite::params![9000 + i, format!("msg{}", i % 4)],
            )?;
        }
        c.execute_batch("ANALYZE")?;
        let cases = [
            (vec![], "qx_correlated_message_subscriptions_scoped"),
            (
                vec![Predicate::new(
                    "messageName",
                    Op::Eq,
                    vec![Value::Text("msg1".into())],
                )],
                "qx_correlated_message_subscriptions_scoped_name",
            ),
        ];
        for (preds, index) in cases {
            let (sql, params) = candidate_sql(
                &CORRELATED_MESSAGE_SUBSCRIPTIONS,
                preds,
                10,
                Some(INSTANCE_SCOPED),
            )?;
            let plan = crate::query::read::explain(c, &sql, &params)?;
            assert!(
                crate::query::testing::plan_uses_index(&plan, index),
                "{sql}: {plan:?}"
            );
        }
        assert_eq!(correlations(c, vec![], N as usize, true)?.len(), N as usize);
        Ok(())
    });
}

#[test]
fn high_partition_keys_are_matched_by_their_stored_bits() {
    with_seeded(|c| {
        let high: u64 = (5000u64 << 51) | 7;
        c.execute(
            "INSERT INTO message_subscriptions (subscription_key, instance_key, \
             element_instance_key, element_id, message_name, correlation_key, created_at_ms) \
             VALUES (?1, ?1, ?1, 'e', 'm', 'c', 0)",
            [high as i64],
        )?;
        let got = open_subscription_rows(
            c,
            vec![Predicate::new(
                "messageSubscriptionKey",
                Op::In,
                vec![Value::Int(high as i64)],
            )],
            10,
        )?;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].subscription_key, high);
        Ok(())
    });
}

#[test]
fn only_equality_operators_are_pushed() {
    for resource in RESOURCES {
        for f in resource.fields {
            for op in ALL_OPS {
                assert_eq!(
                    f.ops.contains(op),
                    matches!(op, Op::Eq | Op::In),
                    "{}",
                    f.name
                );
            }
        }
    }
}

#[test]
fn correlation_definitions_read_the_snapshots_by_primary_key() {
    with_seeded(|c| {
        c.execute(
            "INSERT INTO message_correlation_definitions VALUES (7, 8, 9, '42', 0), (7, 10, 9, '43', 0)",
            [],
        )?;
        let got = correlation_definitions(c, &[(9, 7, 8), (9, 7, 9), (9, 7, 10)])?;
        assert_eq!(got.len(), 2);
        assert_eq!(got.get(&(7, 8)).map(String::as_str), Some("42"));
        assert_eq!(got.get(&(7, 10)).map(String::as_str), Some("43"));
        // The snapshot of another instance is not this correlation's.
        assert!(correlation_definitions(c, &[(1, 7, 8)])?.is_empty());
        // More correlations than one chunk binds.
        let many: Vec<_> = (0..(FETCH_CHUNK as u64)).map(|i| (9, 7, i)).collect();
        assert_eq!(correlation_definitions(c, &many)?.len(), 2);
        Ok(())
    });
}

#[test]
fn process_instances_by_keys_returns_only_present_keys() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            assert!(process_instances_by_keys(c, &[1, 2, 3])?.is_empty());
            Ok::<_, ReadModelError>(())
        })
        .unwrap();
}

#[test]
fn a_multi_value_in_never_sorts_before_the_limit() {
    // A secondary-index `$in` yields no global key order: the limit must
    // bound the read before any ordering (no TEMP B-TREE in the plan).
    with_seeded(|c| {
        c.execute_batch("ANALYZE")?;
        for resource in RESOURCES {
            for f in resource.fields {
                let p = Predicate::new(f.name, Op::In, vec![sample(f, 0), sample(f, 3)]);
                let (sql, params) = candidate_sql(resource, vec![p], 10, None)?;
                let plan = crate::query::read::explain(c, &sql, &params)?;
                assert!(
                    !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                    "{} {}: {plan:?}",
                    resource.name,
                    f.name
                );
            }
        }
        Ok(())
    });
}

#[test]
fn filter_lists_over_the_parameter_bound_in_combination_are_rejected() {
    // Each list alone fits; together (plus LIMIT) they exceed the bound.
    let half = MAX_CANDIDATE_PARAMS / 2 + 1;
    let ints = |n: usize| (0..n as i64).map(Value::Int).collect::<Vec<_>>();
    let preds = vec![
        Predicate::new("messageSubscriptionKey", Op::In, ints(half)),
        Predicate::new("processInstanceKey", Op::In, ints(half)),
    ];
    let err = candidate_sql(&MESSAGE_SUBSCRIPTIONS, preds.clone(), 10, None);
    assert!(
        matches!(&err, Err(ReadModelError::InvalidValue { reason, .. }) if *reason == TOO_MANY_VALUES),
        "{err:?}"
    );
    with_seeded(|c| {
        assert!(matches!(
            open_subscription_rows(c, preds, 10),
            Err(ReadModelError::InvalidValue { reason, .. }) if reason == TOO_MANY_VALUES
        ));
        // Exactly at the bound still reads.
        let at = vec![Predicate::new(
            "messageSubscriptionKey",
            Op::In,
            ints(MAX_CANDIDATE_PARAMS - 1),
        )];
        assert!(open_subscription_rows(c, at, 10_000).is_ok());
        Ok(())
    });
}

#[test]
fn instance_scoped_history_excludes_start_correlations_before_the_budget() {
    with_seeded(|c| {
        let all = correlations(c, vec![], 10_000, false)?;
        let starts = all.iter().filter(|r| r.element_instance_key == 0).count();
        c.execute(
            "UPDATE correlated_message_subscriptions SET element_instance_key = 0 \
             WHERE rowid = (SELECT MIN(rowid) FROM correlated_message_subscriptions)",
            [],
        )?;
        let total = all.len();
        // The start row no longer counts: a budget of total-1-starts fits.
        let scoped = correlations(c, vec![], total - 1 - starts, true)?;
        assert!(scoped.iter().all(|r| r.element_instance_key != 0));
        assert_eq!(scoped.len(), total - 1 - starts);
        assert!(matches!(
            correlations(c, vec![], total - 1 - starts, false),
            Err(ReadModelError::RowBudgetExceeded { .. })
        ));
        Ok(())
    });
}

#[test]
fn open_subscription_keys_returns_only_open_keys() {
    with_seeded(|c| {
        let open: std::collections::HashSet<u64> = (0..N).map(|i| (1000 + i) as u64).collect();
        let probe: Vec<u64> = vec![1000, 1001, 999, 5000, (-7i64) as u64];
        let got = open_subscription_keys(c, &probe)?;
        let want: std::collections::HashSet<u64> =
            probe.iter().copied().filter(|k| open.contains(k)).collect();
        assert_eq!(got, want);
        assert!(open_subscription_keys(c, &[])?.is_empty());
        Ok(())
    });
}

fn seed_start_subscriptions(c: &Connection) -> Result<(), ReadModelError> {
    for i in 0..5i64 {
        c.execute(
            "INSERT INTO process_definitions (key, process_id, version, name) \
             VALUES (?1, ?2, ?3, NULL)",
            rusqlite::params![100 + i, format!("p{}", i % 2), i + 1],
        )?;
        c.execute(
            "INSERT INTO message_start_subscriptions (message_name, process_definition_key, \
             process_id, start_element_id) VALUES (?1, ?2, ?3, 'start')",
            rusqlite::params![format!("start{i}"), 100 + i, format!("p{}", i % 2)],
        )?;
    }
    Ok(())
}

#[test]
fn tool_start_subscriptions_read_only_named_tools_under_the_budget() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_start_subscriptions(c)?;
            // NULL (the seed) and empty tool names are not tools.
            for (message, tool) in [("start0", "a"), ("start1", ""), ("start3", "b")] {
                c.execute(
                    "UPDATE message_start_subscriptions SET tool_name = ?1 WHERE message_name = ?2",
                    rusqlite::params![tool, message],
                )?;
            }
            let mut got: Vec<Option<String>> = tool_start_subscriptions(c, None, 2)?
                .into_iter()
                .map(|r| r.tool_name)
                .collect();
            got.sort();
            assert_eq!(got, [Some("a".to_string()), Some("b".to_string())]);
            assert!(matches!(
                tool_start_subscriptions(c, None, 1),
                Err(ReadModelError::RowBudgetExceeded { budget: 1 })
            ));
            // A named read admits only that tool, so other tools never spend
            // its budget.
            let named = tool_start_subscriptions(c, Some("b"), 1)?;
            assert_eq!(named.len(), 1);
            assert_eq!(named[0].tool_name.as_deref(), Some("b"));
            assert!(tool_start_subscriptions(c, Some("zz"), 1)?.is_empty());
            assert!(tool_start_subscriptions(c, Some(""), 1)?.is_empty());
            // Both forms seek the partial tool-name index, never the table.
            for (sql, want) in [
                (
                    "EXPLAIN QUERY PLAN SELECT * FROM message_start_subscriptions \
                     WHERE tool_name <> '' LIMIT 1",
                    "USING INDEX idx_message_start_subscriptions_tool",
                ),
                (
                    "EXPLAIN QUERY PLAN SELECT * FROM message_start_subscriptions \
                     WHERE tool_name <> '' AND tool_name = 'b' LIMIT 1",
                    "SEARCH message_start_subscriptions USING INDEX \
                     idx_message_start_subscriptions_tool (tool_name=?)",
                ),
            ] {
                let plan: Vec<String> = c
                    .prepare(sql)?
                    .query_map([], |r| r.get::<_, String>(3))?
                    .collect::<Result<_, _>>()?;
                assert!(plan.iter().any(|p| p.contains(want)), "{plan:?}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn start_subscriptions_push_the_message_name_and_honour_the_budget() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_start_subscriptions(c)?;
            assert_eq!(message_start_subscriptions(c, None, 5)?.len(), 5);
            assert!(matches!(
                message_start_subscriptions(c, None, 4),
                Err(ReadModelError::RowBudgetExceeded { budget: 4 })
            ));
            let names = vec!["start1".to_string(), "start3".into(), "absent".into()];
            let mut got: Vec<String> = message_start_subscriptions(c, Some(&names), 2)?
                .into_iter()
                .map(|r| r.message_name)
                .collect();
            got.sort();
            assert_eq!(got, ["start1", "start3"]);
            assert!(message_start_subscriptions(c, Some(&[]), 0)?.is_empty());
            let plan = crate::query::read::explain(
                c,
                "SELECT message_name FROM message_start_subscriptions \
                 WHERE message_name IN (?, ?) LIMIT ?",
                &[
                    Value::Text("start1".into()),
                    Value::Text("start3".into()),
                    Value::Int(3),
                ],
            )?;
            assert!(
                !plan_scans(&plan, "message_start_subscriptions"),
                "message-name read must be keyed: {plan:?}"
            );
            Ok(())
        })
        .unwrap();
}

/// #4136 review: a restricted read pushes the visible process ids into the
/// SQL, so hidden start subscriptions are never loaded and never charged
/// against the budget (p0 has 3 subscriptions, p1 has 2: a budget of 2 holds
/// every visible p1 row even though the table holds 5).
#[test]
fn start_subscriptions_charge_only_visible_rows() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_start_subscriptions(c)?;
            let p1 = ["p1".to_string()];
            let got = message_start_subscriptions_visible(c, None, 2, Some(&p1))?;
            assert_eq!(got.len(), 2);
            assert!(got.iter().all(|r| r.process_id == "p1"));
            assert!(message_start_subscriptions_visible(c, None, 0, Some(&[]))?.is_empty());
            let p0 = ["p0".to_string()];
            assert!(matches!(
                message_start_subscriptions_visible(c, None, 2, Some(&p0)),
                Err(ReadModelError::RowBudgetExceeded { budget: 2 })
            ));
            let names = vec!["start0".to_string(), "start1".into(), "start3".into()];
            let mut named: Vec<String> =
                message_start_subscriptions_visible(c, Some(&names), 2, Some(&p1))?
                    .into_iter()
                    .map(|r| r.message_name)
                    .collect();
            named.sort();
            assert_eq!(named, ["start1", "start3"]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn process_definitions_by_keys_returns_only_the_referenced_definitions() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_start_subscriptions(c)?;
            let mut got = process_definitions_by_keys(c, &[100, 102, 104, 999])?;
            got.sort_by_key(|d| d.key);
            let keys: Vec<u64> = got.iter().map(|d| d.key).collect();
            assert_eq!(keys, [100, 102, 104]);
            // `p0` has versions 1, 3, 5: only key 104 (v5) is the latest.
            let latest: Vec<bool> = got.iter().map(|d| d.is_latest).collect();
            assert_eq!(latest, [false, false, true]);
            Ok(())
        })
        .unwrap();
}

/// Duplicate keys or names that straddle a `FETCH_CHUNK` boundary must not
/// select the same row in two chunks (duplicate results, inflated totals,
/// a false budget overrun).
#[test]
fn chunked_reads_return_each_row_once_for_duplicates_across_chunks() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            seed_start_subscriptions(c)?;
            let names = vec!["start1".to_string(); FETCH_CHUNK + 1];
            assert_eq!(message_start_subscriptions(c, Some(&names), 1)?.len(), 1);
            let keys = vec![100u64; FETCH_CHUNK + 1];
            assert_eq!(process_definitions_by_keys(c, &keys)?.len(), 1);
            assert!(process_instances_by_keys(c, &keys)?.is_empty());
            Ok(())
        })
        .unwrap();
}

/// The reference order of [`CorrelationOrder`]: the gateway's `sort_items`
/// over `SortVal`s (unsigned keys, byte-ordered text), ties broken by
/// `(message_key, subscription_key)` ascending.
fn reference_cmp(
    order: CorrelationOrder,
    descending: bool,
    a: &CorrelatedMessageSubscriptionRow,
    b: &CorrelatedMessageSubscriptionRow,
) -> std::cmp::Ordering {
    let v = |r: &CorrelatedMessageSubscriptionRow| -> (u64, String) {
        match order {
            CorrelationOrder::MessageKey => (r.message_key, String::new()),
            CorrelationOrder::SubscriptionKey => (r.subscription_key, String::new()),
            CorrelationOrder::InstanceKey => (r.instance_key, String::new()),
            CorrelationOrder::ElementInstanceKey => (r.element_instance_key, String::new()),
            CorrelationOrder::ElementId => (0, r.element_id.clone()),
            CorrelationOrder::MessageName => (0, r.message_name.clone()),
            CorrelationOrder::CorrelationKey => (0, r.correlation_key.clone()),
            CorrelationOrder::CorrelationTime => (r.correlation_time_ms, String::new()),
            CorrelationOrder::PartitionId => (r.partition_id as u64, String::new()),
        }
    };
    let ord = v(a).cmp(&v(b));
    let ord = if descending { ord.reverse() } else { ord };
    ord.then((a.message_key, a.subscription_key).cmp(&(b.message_key, b.subscription_key)))
}

/// #4126: walking the history in bounded ordered chunks from each row (both
/// directions, both sort directions, with and without a pushed filter)
/// yields exactly the reference order, including high-partition (negative
/// stored) keys, which sort after every non-negative key.
#[test]
fn ordered_correlation_walks_match_the_reference_sort() {
    with_seeded(|c| {
        // High-partition keys: stored negative, ordered last (unsigned).
        let high = ((5000u64 << 51) | 3) as i64;
        c.execute(
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) VALUES (?1, ?1, ?1, ?1, 'el1', 'msg1', 'ck1', 7, 2)",
            [high],
        )?;
        // Groups that share an index-served key: a negative and positive
        // subscription key under one message key (unsigned tie order within
        // a group), and an instance group wider than a chunk (a `LIMIT`
        // splits it).
        let ins = "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) VALUES (?1, ?2, ?3, 1, 'el1', 'msg1', 'ck1', 7, 2)";
        for sub in [1i64, 2] {
            c.execute(ins, [high, sub, 9])?;
        }
        for i in 0..9i64 {
            c.execute(ins, [9000 + i, 9000 + i, 42])?;
        }
        let orders = [
            CorrelationOrder::MessageKey,
            CorrelationOrder::SubscriptionKey,
            CorrelationOrder::InstanceKey,
            CorrelationOrder::ElementInstanceKey,
            CorrelationOrder::ElementId,
            CorrelationOrder::MessageName,
            CorrelationOrder::CorrelationKey,
            CorrelationOrder::CorrelationTime,
            CorrelationOrder::PartitionId,
        ];
        let filters = [
            vec![],
            vec![Predicate::new(
                "messageName",
                Op::In,
                vec![Value::Text("msg1".into()), Value::Text("msg2".into())],
            )],
        ];
        for preds in &filters {
            let all = correlations(c, preds.clone(), 10_000, false)?;
            for order in orders {
                for descending in [false, true] {
                    let mut want = all.clone();
                    want.sort_by(|a, b| reference_cmp(order, descending, a, b));
                    // Forward, in chunks of 7.
                    let mut got = Vec::new();
                    loop {
                        let chunk = correlations_in_order(
                            c,
                            preds,
                            order,
                            descending,
                            false,
                            got.last().map(|r| order.row_pos(r)).as_ref(),
                            (7, 10_000),
                            &mut Allowance::for_rows(100_000),
                        )?;
                        let done = chunk.len() < 7;
                        got.extend(chunk);
                        if done {
                            break;
                        }
                    }
                    assert_eq!(got, want, "{order:?} desc={descending} {preds:?}");
                    // From every row, one step in each direction.
                    for (i, row) in want.iter().enumerate() {
                        let next = correlations_in_order(
                            c,
                            preds,
                            order,
                            descending,
                            false,
                            Some(&order.row_pos(row)),
                            (1, 10_000),
                            &mut Allowance::for_rows(100_000),
                        )?;
                        assert_eq!(next.first(), want.get(i + 1), "{order:?} after {i}");
                        let prev = correlations_in_order(
                            c,
                            preds,
                            order,
                            descending,
                            true,
                            Some(&order.row_pos(row)),
                            (1, 10_000),
                            &mut Allowance::for_rows(100_000),
                        )?;
                        let expected = i.checked_sub(1).and_then(|j| want.get(j));
                        assert_eq!(prev.first(), expected, "{order:?} before {i}");
                    }
                }
            }
        }
        Ok(())
    });
}

/// A position holds only a value its column can: anything else is no
/// position, and a key column's value is the key's own.
#[test]
fn a_correlation_position_has_its_columns_type() {
    let (int, text) = (Value::Int(5), Value::Text("x".into()));
    for (field, is_text) in [
        ("messageKey", false),
        ("subscriptionKey", false),
        ("processInstanceKey", false),
        ("elementInstanceKey", false),
        ("elementId", true),
        ("messageName", true),
        ("correlationKey", true),
        ("correlationTime", false),
        ("partitionId", false),
    ] {
        let order = CorrelationOrder::from_field(field).expect("walkable");
        let fits = |v: &Value| order.pos(v.clone(), (1, 2)).is_some();
        assert_eq!(
            (fits(&int), fits(&text), fits(&Value::Null)),
            (!is_text, is_text, false),
            "{field}"
        );
    }
    let at = |order: CorrelationOrder| order.pos(int.clone(), (1, 2)).map(|p| p.at);
    assert_eq!(at(CorrelationOrder::MessageKey), Some(Value::Int(1)));
    assert_eq!(at(CorrelationOrder::SubscriptionKey), Some(Value::Int(2)));
    assert_eq!(at(CorrelationOrder::InstanceKey), Some(int.clone()));
}

#[test]
fn correlation_by_key_reads_one_row_by_primary_key() {
    with_seeded(|c| {
        let all = correlations(c, vec![], 10_000, false)?;
        let row = &all[3];
        assert_eq!(
            correlation_by_key(c, row.message_key, row.subscription_key)?.as_ref(),
            Some(row)
        );
        assert_eq!(correlation_by_key(c, 1, 1)?, None);
        Ok(())
    });
}

#[test]
fn ordered_correlation_reads_reject_residual_predicates() {
    with_seeded(|c| {
        let like = Predicate::new("messageName", Op::Like, vec![Value::Text("m*".into())]);
        assert!(matches!(
            correlations_in_order(
                c,
                &[like],
                CorrelationOrder::MessageKey,
                false,
                false,
                None,
                (5, 10_000),
                &mut Allowance::for_rows(100_000),
            ),
            Err(ReadModelError::InvalidValue { .. })
        ));
        Ok(())
    });
}

/// #4126, #4692 review: a cursor walk binds its filter's values one by one
/// while [`CorrelationOrder::seek_params`] and the `LIMIT` leave room, and as
/// one list beyond that, so no chunk or cursor page of a search fails with too
/// many values.
#[test]
fn a_cursor_walk_accepts_every_filter_a_search_accepts() {
    with_seeded(|c| {
        let from = correlations(c, vec![], 10_000, false)?[0].clone();
        let keys = |n: usize| {
            Predicate::new(
                "subscriptionKey",
                Op::In,
                (0..n).map(|i| Value::Int(i as i64)).collect(),
            )
        };
        for field in [
            "messageKey",
            "subscriptionKey",
            "processInstanceKey",
            "elementInstanceKey",
            "elementId",
            "messageName",
            "correlationKey",
            "correlationTime",
            "partitionId",
        ] {
            let order = CorrelationOrder::from_field(field).expect("walkable");
            let room = MAX_CANDIDATE_PARAMS - 1 - order.seek_params();
            let read = |n: usize| {
                let from = order.row_pos(&from);
                correlations_in_order(
                    c,
                    &[keys(n)],
                    order,
                    false,
                    false,
                    Some(&from),
                    (5, 10_000),
                    &mut Allowance::for_rows(100_000),
                )
            };
            assert!(read(room).is_ok(), "{field}: {room} values fit");
            // More are bound as one list, up to what any search accepts.
            for n in [room + 1, MAX_CANDIDATE_PARAMS - 1] {
                assert!(read(n).is_ok(), "{field}: {n} values are folded");
            }
            assert!(
                matches!(
                    read(MAX_CANDIDATE_PARAMS),
                    Err(ReadModelError::InvalidValue { .. })
                ),
                "{field}: too many values"
            );
        }
        Ok(())
    });
}

/// #4126 review: every read of an index-served walk (the default
/// `messageKey` order and `processInstanceKey`) is an index range or
/// equality seek, in both signed halves, bounded or not, in both
/// directions: never a full scan of the history, never a temp B-tree sort.
#[test]
fn index_served_walks_neither_scan_nor_sort_the_history() {
    with_seeded(|c| {
        for order in [CorrelationOrder::MessageKey, CorrelationOrder::InstanceKey] {
            assert!(order.index_served());
            let (column, _) = order.column();
            let mut plans = Vec::new();
            for negative in [false, true] {
                for bounded in [false, true] {
                    for ascending in [false, true] {
                        let sql = index_range_sql(HIST, &[], column, negative, bounded, ascending);
                        let mut params = Vec::new();
                        if bounded {
                            params.push(Value::Int(5));
                        }
                        params.push(Value::Int(10));
                        plans.push((sql.clone(), crate::query::explain(c, &sql, &params)?));
                    }
                }
            }
            let sql = index_group_sql(HIST, &[], column);
            plans.push((
                sql.clone(),
                crate::query::explain(c, &sql, &[Value::Int(5), Value::Int(10)])?,
            ));
            for (sql, plan) in plans {
                assert!(
                    crate::query::testing::plan_is_page_bounded(&plan),
                    "{order:?}: {sql}: {plan:?}"
                );
                assert!(
                    plan.iter().any(|l| l.contains("SEARCH")),
                    "{order:?}: {sql}: {plan:?}"
                );
            }
        }
        for order in [
            CorrelationOrder::SubscriptionKey,
            CorrelationOrder::ElementInstanceKey,
            CorrelationOrder::ElementId,
            CorrelationOrder::MessageName,
            CorrelationOrder::CorrelationKey,
            CorrelationOrder::CorrelationTime,
            CorrelationOrder::PartitionId,
        ] {
            assert!(!order.index_served(), "{order:?}");
        }
        Ok(())
    });
}

/// #4126 review: an index-served walk reads a tie group (rows sharing the
/// order key) whole, so the group read is bounded by the caller's budget: a
/// group larger than it fails with `RowBudgetExceeded` after reading
/// `budget + 1` rows instead of loading the whole group, for both orders.
#[test]
fn index_served_group_reads_are_bounded_by_the_group_budget() {
    with_seeded(|c| {
        let all = correlations(c, vec![], 10_000, false)?;
        for order in [CorrelationOrder::MessageKey, CorrelationOrder::InstanceKey] {
            let key = |r: &CorrelatedMessageSubscriptionRow| match order {
                CorrelationOrder::InstanceKey => r.instance_key,
                _ => r.message_key,
            };
            let mut sizes = std::collections::HashMap::<u64, usize>::new();
            for r in &all {
                *sizes.entry(key(r)).or_default() += 1;
            }
            let (&big, &size) = sizes.iter().max_by_key(|(_, n)| **n).expect("seeded");
            assert!(size >= 2, "{order:?}: the seed needs a tie group");
            let from = all.iter().find(|r| key(r) == big).expect("in group");
            let from = &order.row_pos(from);
            for backwards in [false, true] {
                let read = |budget| {
                    correlations_in_order(
                        c,
                        &[],
                        order,
                        false,
                        backwards,
                        Some(from),
                        (1, budget),
                        &mut Allowance::for_rows(100_000),
                    )
                };
                assert!(
                    matches!(
                        read(size - 1),
                        Err(ReadModelError::RowBudgetExceeded { budget }) if budget == size - 1
                    ),
                    "{order:?}: a group of {size} exceeds a budget of {}",
                    size - 1
                );
                assert!(read(size).is_ok(), "{order:?}: a group of {size} fits");
            }
        }
        Ok(())
    });
}

/// Seeds a skewed table: one message name across many correlation keys, so
/// a single-column index would walk every row of the name (#3894).
fn seed_one_name_many_keys(c: &Connection) -> Result<(), ReadModelError> {
    for i in 0..2000i64 {
        c.execute(
            "INSERT INTO message_subscriptions (subscription_key, instance_key, \
             element_instance_key, element_id, message_name, correlation_key, created_at_ms) \
             VALUES (?1, 1, ?1, 'el', 'hot', ?2, 0)",
            rusqlite::params![50_000 + i, format!("k{i}")],
        )?;
        c.execute(
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) VALUES (?1, ?1, 1, ?1, 'el', 'hot', ?2, 0, 1)",
            rusqlite::params![50_000 + i, format!("k{i}")],
        )?;
    }
    Ok(())
}

/// Each resource and the composite index that must serve its
/// `messageName` + `correlationKey` search.
const NAME_KEY_INDEXES: [(&ResourceDecl, &str); 2] = [
    (
        &MESSAGE_SUBSCRIPTIONS,
        "qx_message_subscriptions_name_correlation_key",
    ),
    (
        &CORRELATED_MESSAGE_SUBSCRIPTIONS,
        "qx_correlated_message_subscriptions_name_correlation_key",
    ),
];

/// Asserts the combined filter seeks the composite index and returns the
/// one matching row within a budget far below the name's row count.
fn assert_name_key_search_uses_composite(c: &Connection) -> Result<(), ReadModelError> {
    seed_one_name_many_keys(c)?;
    c.execute_batch("ANALYZE")?;
    for (resource, index) in NAME_KEY_INDEXES {
        let preds = vec![
            Predicate::new("messageName", Op::Eq, vec![Value::Text("hot".into())]),
            Predicate::new("correlationKey", Op::Eq, vec![Value::Text("k7".into())]),
        ];
        let (sql, params) = candidate_sql(resource, preds, 10, None)?;
        let plan = crate::query::read::explain(c, &sql, &params)?;
        assert!(
            // The history's ascending and `_desc` twins seek alike.
            crate::query::testing::plan_uses_index(&plan, index)
                || crate::query::testing::plan_uses_index(&plan, &format!("{index}_desc")),
            "{}: {plan:?}",
            resource.name
        );
        assert!(
            plan.iter()
                .any(|l| l.contains("message_name=? AND correlation_key=?")),
            "{} does not seek both columns: {plan:?}",
            resource.name
        );
    }
    let name_key = || {
        vec![
            Predicate::new("messageName", Op::Eq, vec![Value::Text("hot".into())]),
            Predicate::new("correlationKey", Op::Eq, vec![Value::Text("k7".into())]),
        ]
    };
    assert_eq!(open_subscription_rows(c, name_key(), 10)?.len(), 1);
    assert_eq!(correlations(c, name_key(), 10, false)?.len(), 1);
    Ok(())
}

#[test]
fn name_and_correlation_key_searches_seek_the_composite_index() {
    with_seeded(assert_name_key_search_uses_composite);
}

/// A store opened by a build without the #3894 composite index gains it on
/// reopen (indexes apply at every open, so no schema version bump), and the
/// reopened store serves the combined search through it.
#[test]
fn reopening_an_older_store_adds_the_name_correlation_key_index() {
    let (store, dir) = crate::query::resources::tests::reopen_without_indexes(
        "3894",
        &["qx_message_subscriptions_name_correlation_key"],
    );
    drop(store);
    let c = Connection::open(dir.join("rm.sqlite")).unwrap();
    assert_name_key_search_uses_composite(&c).unwrap();
    drop(c);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Seeds a start-heavy history (2000 message-start correlations) and one
/// non-interrupting subscription with a long instance-scoped history, then
/// `ANALYZE`s: the shape the settled reads must not walk or sort (#4142
/// review).
fn seed_start_heavy_and_long_history(c: &Connection) -> Result<(), ReadModelError> {
    for i in 0..2000i64 {
        c.execute(
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) VALUES (?1, ?1, 0, 0, 'start', ?2, '', 0, 1)",
            rusqlite::params![9000 + i, format!("msg{}", i % 4)],
        )?;
    }
    for i in 0..500i64 {
        c.execute(
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) VALUES (?1, 77777, 11, 501, 'el1', 'msg1', \
             'ck1', 0, 1)",
            [20000 + i],
        )?;
    }
    c.execute_batch("ANALYZE")?;
    Ok(())
}

/// #4142 review: every settled read in subscription-key order — each
/// signed half, bounded or not, in both directions, under every pushed
/// filter — is served by the instance-scoped subscription-key index with no
/// temp sort, so neither the start-heavy prefix nor a filtered candidate
/// set is sorted before `LIMIT`.
#[test]
fn settled_subscription_key_walks_use_the_scoped_index_and_never_sort() {
    with_seeded(|c| {
        seed_start_heavy_and_long_history(c)?;
        let mut filters = vec![vec![]];
        filters.extend(
            predicates(&CORRELATED_MESSAGE_SUBSCRIPTIONS)
                .into_iter()
                .map(|p| vec![p]),
        );
        for preds in filters {
            let where_ =
                crate::query::predicate_clauses(&CORRELATED_MESSAGE_SUBSCRIPTIONS, &preds)?;
            for negative in [false, true] {
                for bounded in [false, true] {
                    for ascending in [false, true] {
                        let mut clauses = where_.clauses.clone();
                        clauses.push(INSTANCE_SCOPED.to_owned());
                        clauses.push(format!(
                            "subscription_key {} 0",
                            if negative { "<" } else { ">=" }
                        ));
                        let mut params = where_.params.clone();
                        if bounded {
                            clauses.push(format!(
                                "subscription_key {} ?",
                                if ascending { ">" } else { "<" }
                            ));
                            params.push(Value::Int(5));
                        }
                        params.push(Value::Int(10));
                        let sql = subscription_range_sql(
                            HIST,
                            CORRELATED_MESSAGE_SUBSCRIPTION_COLS,
                            &clauses,
                            ascending,
                            Some(settled_key_order_index(
                                &CORRELATED_MESSAGE_SUBSCRIPTIONS,
                                &preds,
                            )),
                        );
                        let plan = crate::query::explain(c, &sql, &params)?;
                        assert!(
                            crate::query::testing::plan_uses_index(
                                &plan,
                                settled_key_order_index(&CORRELATED_MESSAGE_SUBSCRIPTIONS, &preds)
                            ) && !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                            "{preds:?}: {sql}: {plan:?}"
                        );
                    }
                }
            }
        }
        Ok(())
    });
}

/// #4142 review: the batched latest-correlation read seeks each key's
/// newest matching row (`ORDER BY rowid DESC LIMIT 1` on the scoped
/// subscription-key index) instead of aggregating its whole history, under
/// every pushed filter, and still returns exactly the newest matching row.
#[test]
fn latest_settled_correlations_seek_one_row_per_key() {
    with_seeded(|c| {
        seed_start_heavy_and_long_history(c)?;
        let mut filters = vec![vec![]];
        filters.extend(
            predicates(&CORRELATED_MESSAGE_SUBSCRIPTIONS)
                .into_iter()
                .map(|p| vec![p]),
        );
        for preds in &filters {
            let on_key = preds.iter().any(|p| p.field == "subscriptionKey");
            let where_ = crate::query::predicate_clauses(&CORRELATED_MESSAGE_SUBSCRIPTIONS, preds)?;
            let (row, key) = if on_key {
                (Vec::new(), where_.clauses.clone())
            } else {
                (where_.clauses.clone(), Vec::new())
            };
            let mut clauses = row;
            clauses.push(INSTANCE_SCOPED.to_owned());
            clauses.push("subscription_key = wanted.subscription_key".to_owned());
            let mut params = vec![Value::Int(77777), Value::Int(1001)];
            params.extend(where_.params.clone());
            let sql = latest_settled_sql(HIST, true, 2, &clauses, &key);
            let plan = crate::query::explain(c, &sql, &params)?;
            assert!(
                crate::query::testing::plan_uses_index(
                    &plan,
                    "qx_correlated_message_subscriptions_scoped_subscription"
                ) && !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "{preds:?}: {sql}: {plan:?}"
            );
        }
        let got = latest_settled_correlations(c, &[], &[77777], &mut Allowance::for_rows(100_000))?;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].message_key, 20499, "the newest correlation wins");
        let none = latest_settled_correlations(
            c,
            &[Predicate::new(
                "messageName",
                Op::Eq,
                vec![Value::Text("nope".into())],
            )],
            &[77777],
            &mut Allowance::for_rows(100_000),
        )?;
        assert!(none.is_empty());
        let in_key = |keys: Vec<i64>| {
            latest_settled_correlations(
                c,
                &[Predicate::new(
                    "subscriptionKey",
                    Op::In,
                    keys.into_iter().map(Value::Int).collect(),
                )],
                &[77777],
                &mut Allowance::for_rows(100_000),
            )
        };
        assert_eq!(in_key(vec![77777, 5])?.len(), 1, "a key the filter admits");
        assert!(in_key(vec![5])?.is_empty(), "a key the filter excludes");
        Ok(())
    });
}

/// #4142 review: a single-value equality on any indexed history column
/// seeks its own `(column, subscription_key)` scoped index, so a selective
/// filter with no match reads no unrelated history; every mapped index is
/// declared with exactly those columns under the scoped predicate.
#[test]
fn selective_equalities_pick_their_own_key_order_index() {
    for (column, name) in SCOPED_KEY_ORDER_INDEXES {
        let decl = INDEXES.iter().find(|i| i.name == name).expect("declared");
        assert_eq!(decl.columns, &[column, "subscription_key"]);
        assert_eq!(decl.where_clause, Some(INSTANCE_SCOPED));
        let f = CORRELATED_MESSAGE_SUBSCRIPTIONS
            .fields
            .iter()
            .find(|f| f.column == column)
            .expect("field");
        let v = match f.ty {
            ColumnType::Text => Value::Text("x".into()),
            _ => Value::Int(1),
        };
        for op in [Op::Eq, Op::In] {
            let preds = vec![Predicate::new(f.name, op, vec![v.clone()])];
            assert_eq!(
                settled_key_order_index(&CORRELATED_MESSAGE_SUBSCRIPTIONS, &preds),
                name
            );
        }
        let multi = vec![Predicate::new(f.name, Op::In, vec![v.clone(), v.clone()])];
        assert_eq!(
            settled_key_order_index(&CORRELATED_MESSAGE_SUBSCRIPTIONS, &multi),
            "qx_correlated_message_subscriptions_scoped_subscription"
        );
    }
}

/// A store written by a build before #3995 (no open-table sort indexes, and
/// the filter indexes on their old single-column / pair shapes) is upgraded
/// at reopen: the new indexes are created, the reshaped ones rebuilt, and
/// every admitted open shape is page-bounded again. Indexes apply at every
/// open, so no schema version bump is involved.
#[test]
fn reopening_a_pre_3995_store_bounds_every_admitted_open_shape() {
    use crate::query::testing::shape_is_page_bounded;
    let added: Vec<&str> = INDEXES
        .iter()
        .filter(|i| i.table == "message_subscriptions")
        .map(|i| i.name)
        .collect();
    let (store, dir) = crate::query::resources::tests::reopen_without_indexes("3995", &added);
    drop(store);
    let path = dir.join("rm.sqlite");
    {
        // The pre-#3995 shapes of the indexes it reshaped.
        let c = Connection::open(&path).unwrap();
        for n in &added {
            c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                .unwrap();
        }
        c.execute_batch(
            "CREATE INDEX qx_message_subscriptions_message_name \
               ON message_subscriptions (message_name);
             CREATE INDEX qx_message_subscriptions_correlation_key \
               ON message_subscriptions (correlation_key);
             CREATE INDEX qx_message_subscriptions_element_id \
               ON message_subscriptions (element_id);
             CREATE INDEX qx_message_subscriptions_name_correlation_key \
               ON message_subscriptions (message_name, correlation_key);",
        )
        .unwrap();
        for a in OPEN_ADMITTED_SHAPES {
            if a.filter.is_none() && a.sort.is_none() {
                assert!(
                    !shape_is_page_bounded(&c, &MESSAGE_SUBSCRIPTIONS, a).unwrap(),
                    "the old store already bounds the default page"
                );
            }
        }
    }
    let store = ReadStore::open(Some(&path)).unwrap();
    store
        .with_read_conn(|c| {
            for a in OPEN_ADMITTED_SHAPES {
                assert!(
                    shape_is_page_bounded(c, &MESSAGE_SUBSCRIPTIONS, a)?,
                    "{a:?} unbounded after reopen"
                );
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The native ordered read of the open table (`open_subscriptions_in_order`)
/// must follow an index for every filter column, in both signed halves and
/// both directions: no temp B-tree sort before `LIMIT` (#4234 review).
#[test]
fn open_ordered_halves_follow_an_index_without_sorting() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            let filters: &[&[&str]] = &[
                &[],
                &["message_name = ?"],
                &["correlation_key = ?"],
                &["element_id = ?"],
                &["message_name = ?", "correlation_key = ?"],
                &["element_id = ?", "correlation_key = ?"],
            ];
            for filter in filters {
                for negative in [true, false] {
                    for ascending in [true, false] {
                        let mut clauses: Vec<String> =
                            filter.iter().map(|s| (*s).to_owned()).collect();
                        clauses.extend(signed_half_clauses(&MESSAGE_SUBSCRIPTIONS, negative));
                        // Also under the name a split store reads it by.
                        for table in [OPEN, "main.message_subscriptions"] {
                            let sql = subscription_range_sql(
                                table,
                                MESSAGE_SUBSCRIPTION_COLS,
                                &clauses,
                                ascending,
                                None,
                            );
                            let mut params: Vec<Value> =
                                filter.iter().map(|_| Value::Text("x".into())).collect();
                            params.push(Value::Int(10));
                            let plan = crate::query::read::explain(c, &sql, &params)?;
                            let text = format!("{plan:?}");
                            assert!(
                                !text.contains("TEMP B-TREE"),
                                "{table} {filter:?} negative={negative} asc={ascending} sorts: {plan:?}"
                            );
                            if !filter.is_empty() {
                                assert!(!plan_scans(&plan, OPEN), "{filter:?} scans: {plan:?}");
                            }
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
}

/// R9309 (#4136): the visibility restriction resolves each correlation's
/// process id in the same SQL read, before tie grouping and the budget: a
/// hidden tie group larger than the group budget is never read, rows without a
/// projected instance are hidden, and the unrestricted read still fails on it.
#[test]
fn visibility_is_resolved_in_sql_before_the_group_budget() {
    with_seeded(|c| {
        c.execute_batch(
            "INSERT INTO process_definitions (key, process_id, version) VALUES \
               (70, 'vis', 1), (71, 'hid', 1);
             INSERT INTO process_instances (key, process_id, process_definition_id, \
               process_definition_key, version, state, start_date_ms, has_incident, tags) \
             VALUES (10, 'vis', 'vis', '70', 1, 0, 0, 0, ''), \
                    (11, 'hid', 'hid', '71', 1, 0, 0, 0, '');",
        )?;
        // A hidden tie group (instance 11) far over the group budget.
        for i in 0..50i64 {
            c.execute(
                "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
                 instance_key, element_instance_key, element_id, message_name, correlation_key, \
                 correlation_time_ms, partition_id) VALUES (?1, ?1, 11, 1, 'e', 'm', 'k', 0, 1)",
                [9000 + i],
            )?;
        }
        // One of instance 11's correlations consumed under the visible
        // definition (#2045 snapshot): it is visible.
        c.execute(
            "INSERT INTO message_correlation_definitions VALUES (9000, 9000, 11, '70', 0)",
            [],
        )?;
        c.execute(
            "INSERT INTO message_correlation_definitions \
             SELECT message_key, subscription_key, instance_key, '70', 0 \
             FROM correlated_message_subscriptions WHERE instance_key = 10",
            [],
        )?;
        let visible = vec!["vis".to_owned()];
        let expect: Vec<(u64, u64)> = {
            let mut v: Vec<(u64, u64)> = correlations(c, vec![], 10_000, false)?
                .into_iter()
                .filter(|r| r.instance_key == 10 || r.message_key == 9000)
                .map(|r| (r.message_key, r.subscription_key))
                .collect();
            v.sort_unstable();
            v
        };
        let keys = |rows: Vec<CorrelatedMessageSubscriptionRow>| {
            let mut v: Vec<(u64, u64)> = rows
                .into_iter()
                .map(|r| (r.message_key, r.subscription_key))
                .collect();
            v.sort_unstable();
            v
        };
        assert_eq!(
            keys(correlations_visible(c, vec![], 20, false, Some(&visible))?),
            expect
        );
        assert!(matches!(
            correlations(c, vec![], 20, false),
            Err(ReadModelError::RowBudgetExceeded { .. })
        ));
        for order in [CorrelationOrder::InstanceKey, CorrelationOrder::MessageKey] {
            let read = correlations_in_order_visible(
                c,
                &[],
                (order, false, false),
                None,
                (1000, 20),
                Some(&visible),
                &mut Allowance::for_rows(100_000),
            )?;
            assert_eq!(keys(read), expect, "{order:?}");
        }
        assert!(matches!(
            correlations_in_order(
                c,
                &[],
                CorrelationOrder::InstanceKey,
                false,
                false,
                None,
                (15, 20),
                &mut Allowance::for_rows(100_000),
            ),
            Err(ReadModelError::RowBudgetExceeded { .. })
        ));
        // #4692 review: a recovery can record no definition, and a snapshot can
        // outlive its definition. What the instance runs now proves nothing.
        c.execute(
            "INSERT INTO message_correlation_definitions VALUES (9001, 9001, 11, '99', 0)",
            [],
        )?;
        let hidden = vec!["hid".to_owned()];
        assert!(correlations_visible(c, vec![], 20, false, Some(&hidden))?.is_empty());
        // No visible process: nothing is read.
        assert!(correlations_visible(c, vec![], 20, false, Some(&[]))?.is_empty());
        Ok(())
    });
}

/// R9316 (#4136): a correlation whose instance (and consumption-time
/// snapshot's instance) is not projected on this shard, as when the message
/// and the instance are on different partitions, is hidden from a caller
/// limited to certain processes and is not counted, but is visible to a
/// caller who may read every process. Once its process is recorded on the row
/// (#4692), it is visible to the readers of that process.
#[test]
fn cross_shard_correlation_is_hidden_from_a_limited_caller_only() {
    with_seeded(|c| {
        c.execute_batch(
            "INSERT INTO process_definitions (key, process_id, version) VALUES (70, 'vis', 1);
             INSERT INTO process_instances (key, process_id, process_definition_id, \
               process_definition_key, version, state, start_date_ms, has_incident, tags) \
             VALUES (10, 'vis', 'vis', '70', 1, 0, 0, 0, '');
             INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
               instance_key, element_instance_key, element_id, message_name, correlation_key, \
               correlation_time_ms, partition_id) VALUES \
               (8000, 8000, 10, 1, 'e', 'm', 'k', 0, 1);
             INSERT INTO message_correlation_definitions VALUES (8000, 8000, 10, '70', 0);",
        )?;
        let visible = vec!["vis".to_owned()];
        let all_before = correlations(c, vec![], 10_000, false)?.len();
        let limited_before = correlations_visible(c, vec![], 10_000, false, Some(&visible))?.len();
        // The cross-shard row: its instance 999 is projected on another shard.
        c.execute_batch(
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
               instance_key, element_instance_key, element_id, message_name, correlation_key, \
               correlation_time_ms, partition_id) VALUES (8001, 8001, 999, 1, 'e', 'm', 'k', 0, 1);
             INSERT INTO message_correlation_definitions VALUES (8001, 8001, 999, '70', 0);",
        )?;
        let has = |rows: &[CorrelatedMessageSubscriptionRow], k: u64| {
            rows.iter().any(|r| r.message_key == k)
        };
        let all = correlations(c, vec![], 10_000, false)?;
        assert!(has(&all, 8000) && has(&all, 8001));
        assert_eq!(all.len(), all_before + 1);
        let limited = correlations_visible(c, vec![], 10_000, false, Some(&visible))?;
        assert!(has(&limited, 8000));
        assert!(!has(&limited, 8001));
        assert_eq!(limited.len(), limited_before);
        // #4692: once its process is recorded, the row is judged by it alone.
        let hid = vec!["hid".to_owned()];
        for (process, sees, not) in [("vis", &visible, &hid), ("hid", &hid, &visible)] {
            c.execute(
                "UPDATE correlated_message_subscriptions SET process_definition_id = ?1 \
                 WHERE message_key IN (8000, 8001)",
                [process],
            )?;
            let read = |to| correlations_visible(c, vec![], 10_000, false, Some(to));
            let (seen, unseen) = (read(sees)?, read(not)?);
            assert!(has(&seen, 8000) && has(&seen, 8001), "{process}");
            assert!(!has(&unseen, 8000) && !has(&unseen, 8001), "{process}");
        }
        Ok(())
    });
}

/// #4136: the consumption-time snapshot stores the definition key as unsigned
/// text, `process_definitions.key` as its signed bit pattern. A key at or
/// above 2^63 must still join, so a correlation consumed under `pa` before the
/// instance migrated to `pb` stays visible to a `pa`-only reader. A plain
/// `CAST(.. AS INTEGER)` saturates to `i64::MAX` and hides it.
#[test]
fn high_bit_snapshot_definition_key_is_attributed() {
    for def_key in [
        (5000u64 << 51) | 3,
        1u64 << 63,
        u64::MAX,
        9_999_999_999_999_999_999,
    ] {
        with_seeded(|c| {
            c.execute(
                "INSERT INTO process_definitions (key, process_id, version) VALUES (?1, 'pa', 1)",
                [def_key as i64],
            )?;
            c.execute_batch(
                "INSERT INTO process_definitions (key, process_id, version) VALUES (71, 'pb', 1);
                 INSERT INTO process_instances (key, process_id, process_definition_id, \
                   process_definition_key, version, state, start_date_ms, has_incident, tags) \
                 VALUES (11, 'pb', 'pb', '71', 1, 0, 0, 0, '');
                 INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
                   instance_key, element_instance_key, element_id, message_name, correlation_key, \
                   correlation_time_ms, partition_id) VALUES (8100, 8100, 11, 1, 'e', 'm', 'k', 0, 1);",
            )?;
            c.execute(
                "INSERT INTO message_correlation_definitions VALUES (8100, 8100, 11, ?1, 0)",
                [def_key.to_string()],
            )?;
            let pa = vec!["pa".to_owned()];
            let pb = vec!["pb".to_owned()];
            let rows = correlations_visible(c, vec![], 10_000, false, Some(&pa))?;
            assert!(rows.iter().any(|r| r.message_key == 8100), "key {def_key}");
            let rows = correlations_visible(c, vec![], 10_000, false, Some(&pb))?;
            assert!(!rows.iter().any(|r| r.message_key == 8100), "key {def_key}");
            Ok(())
        });
    }
}

/// #4136 review: a filter at the candidate read's own bound is accepted by
/// every ordered subscription read, which binds a seek or a key batch on top
/// of it, and selects the same rows as the same filter without its padding.
#[test]
fn ordered_subscription_reads_accept_every_candidate_filter() {
    const FULL: usize = MAX_CANDIDATE_PARAMS - 1;
    let text = |values: &[&str], n: usize| -> Vec<Value> {
        (values.len()..n)
            .map(|i| Value::Text(format!("absent{i}")))
            .chain(values.iter().map(|v| Value::Text((*v).to_owned())))
            .collect()
    };
    let ints = |values: &[i64], n: usize| -> Vec<Value> {
        (values.len()..n)
            .map(|i| Value::Int(-1 - i as i64))
            .chain(values.iter().copied().map(Value::Int))
            .collect()
    };
    let filters = |key: &str, n: usize| -> Vec<Vec<Predicate>> {
        let names = ["msg1", "msg2"];
        let keys = [1003, 1004, 1013, 1026];
        let n = n.max(8);
        vec![
            vec![Predicate::new("messageName", Op::In, text(&names, n))],
            vec![Predicate::new(key, Op::In, ints(&keys, n))],
            vec![
                Predicate::new("elementId", Op::Eq, vec![Value::Text("el1".into())]),
                Predicate::new("messageName", Op::In, text(&names, n - 1)),
            ],
            vec![
                Predicate::new(key, Op::In, ints(&keys, n / 2)),
                Predicate::new("messageName", Op::In, text(&names, n - n / 2)),
            ],
        ]
    };
    with_seeded(|c| {
        let from = SubscriptionPos {
            at: Value::Int(1002),
            subscription_key: 1002,
        };
        let walk = SubscriptionWalk {
            order: SubscriptionOrder::SubscriptionKey,
            descending: false,
            backwards: false,
            from: Some(&from),
            limit: 1000,
        };
        let batch: Vec<u64> = (1000..1500).collect();
        let open = |p: &[Predicate]| -> Result<Vec<u64>, ReadModelError> {
            let read = open_subscriptions_in_order(c, p, walk, &mut Allowance::for_rows(100_000))?;
            Ok(read.rows.iter().map(|r| r.subscription_key).collect())
        };
        let settled = |p: &[Predicate]| -> Result<Vec<(u64, u64)>, ReadModelError> {
            let mut rows: Vec<_> =
                settled_correlations_in_order(c, p, walk, &mut Allowance::for_rows(100_000))?
                    .iter()
                    .map(|r| (r.subscription_key, r.message_key))
                    .collect();
            rows.sort_unstable();
            Ok(rows)
        };
        let latest = |p: &[Predicate]| -> Result<Vec<(u64, u64)>, ReadModelError> {
            let mut rows: Vec<_> =
                latest_settled_correlations(c, p, &batch, &mut Allowance::for_rows(100_000))?
                    .iter()
                    .map(|r| (r.subscription_key, r.message_key))
                    .collect();
            rows.sort_unstable();
            Ok(rows)
        };
        let key = "messageSubscriptionKey";
        for (wide, narrow) in filters(key, FULL).iter().zip(filters(key, 0)) {
            let got = open(wide)?;
            assert!(!got.is_empty(), "vacuous: {narrow:?}");
            assert_eq!(got, open(&narrow)?, "{narrow:?}");
        }
        let key = "subscriptionKey";
        for (wide, narrow) in filters(key, FULL).iter().zip(filters(key, 0)) {
            let got = settled(wide)?;
            assert!(!got.is_empty(), "vacuous: {narrow:?}");
            assert_eq!(got, settled(&narrow)?, "{narrow:?}");
            let got = latest(wide)?;
            assert!(!got.is_empty(), "vacuous: {narrow:?}");
            assert_eq!(got, latest(&narrow)?, "{narrow:?}");
        }
        // One value more than a candidate read accepts stays rejected.
        let over = [Predicate::new("messageName", Op::In, text(&[], FULL + 1))];
        for err in [open(&over).err(), settled(&over).err(), latest(&over).err()] {
            assert!(
                matches!(&err, Some(ReadModelError::InvalidValue { reason, .. }) if *reason == TOO_MANY_VALUES),
                "{err:?}"
            );
        }
        Ok(())
    });
}

/// The folded list keeps the per-key seek of the batched latest read.
#[test]
fn a_folded_list_keeps_the_latest_correlation_seek() {
    with_seeded(|c| {
        let names = (0..MAX_CANDIDATE_PARAMS - 1)
            .map(|i| Value::Text(format!("msg{i}")))
            .collect();
        let preds = [Predicate::new("messageName", Op::In, names)];
        let where_ = bounded_clauses(&CORRELATED_MESSAGE_SUBSCRIPTIONS, &preds, 2)?;
        assert_eq!(where_.params.len(), 1, "one parameter for the whole list");
        let mut clauses = where_.clauses;
        clauses.push(INSTANCE_SCOPED.to_owned());
        clauses.push("subscription_key = wanted.subscription_key".to_owned());
        let mut params = vec![Value::Int(1000), Value::Int(1001)];
        params.extend(where_.params);
        let sql = latest_settled_sql(HIST, true, 2, &clauses, &[]);
        let plan = crate::query::explain(c, &sql, &params)?;
        assert!(
            crate::query::testing::plan_uses_index(
                &plan,
                "qx_correlated_message_subscriptions_scoped_subscription"
            ) && !plan.iter().any(|l| l.contains("ORDER BY")),
            "{plan:?}"
        );
        Ok(())
    });
}

/// #4692: an allowance over every store pays for the work on one that is not
/// split, also when the read finds no row; another does not.
#[test]
fn an_allowance_over_every_store_pays_for_a_read_without_rows() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            for i in 0..3_000 {
                c.execute(
                    "INSERT INTO correlated_message_subscriptions (message_key, \
                     subscription_key, instance_key, element_instance_key, element_id, \
                     message_name, correlation_key, correlation_time_ms, partition_id) \
                     VALUES (?1, ?1, 10, 11, 'e', 'm', 'k', 0, 1)",
                    [i],
                )?;
            }
            let every = [Predicate::new(
                "elementId",
                Op::Eq,
                vec![Value::Text("e".into())],
            )];
            let hidden = ["no".to_string()];
            let few = || {
                let mut left = Allowance::for_rows(10);
                left.charge(&QueryStats {
                    vm_steps: left.steps() - 2_000,
                    ..QueryStats::default()
                });
                left
            };
            let order = (CorrelationOrder::MessageKey, false, false);
            let both = |left: &mut Allowance| {
                let mut again = *left;
                let by_row = correlations_by_row(c, &every, None, 5, Some(&hidden), left);
                let sorted = correlations_in_order_visible(
                    c,
                    &every,
                    order,
                    None,
                    (5, 100),
                    Some(&hidden),
                    &mut again,
                );
                [(by_row, *left), (sorted, again)]
            };
            for (read, left) in both(&mut few()) {
                assert!(read.unwrap().is_empty());
                assert_eq!(left, few());
            }
            for (read, left) in both(&mut few().over_every_store()) {
                assert!(matches!(
                    read,
                    Err(ReadModelError::RowBudgetExceeded { budget: 10 })
                ));
                assert!(left.is_spent());
            }
            Ok(())
        })
        .unwrap();
}
