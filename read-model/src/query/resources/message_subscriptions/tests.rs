//! Differential, EXPLAIN and budget tests for the `message_subscriptions`
//! family declarations (ADR 0073 acceptance).

use super::*;
use crate::ReadStore;
use crate::query::testing::{differential_walk, explain_spec, plan_scans, spec_matches};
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
                            sort: sort.map(|f| crate::query::Sort {
                                field: f.name.to_string(),
                                descending: desc,
                            }),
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
                            |r| sort.map_or(Value::Int(r.0), |f| value_of(r, f.name)),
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
            let got: Vec<i64> = open_subscriptions(c, vec![p.clone()], 1000)?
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
            let got = correlations(c, vec![p.clone()], 1000)?;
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
                let spec = QuerySpec {
                    predicates: vec![p.clone()],
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = explain_spec(c, resource, &spec)?;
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
            open_subscriptions(c, vec![], 10),
            Err(ReadModelError::RowBudgetExceeded { budget: 10 })
        ));
        assert!(matches!(
            correlations(c, vec![], 10),
            Err(ReadModelError::RowBudgetExceeded { budget: 10 })
        ));
        assert_eq!(
            open_subscriptions(c, vec![], N as usize + 1)?.len(),
            N as usize
        );
        assert_eq!(correlations(c, vec![], N as usize + 1)?.len(), N as usize);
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
fn correlation_definition_reads_the_snapshot_by_primary_key() {
    with_seeded(|c| {
        c.execute(
            "INSERT INTO message_correlation_definitions VALUES (7, 8, 9, '42')",
            [],
        )?;
        assert_eq!(correlation_definition(c, 7, 8)?, Some("42".into()));
        assert_eq!(correlation_definition(c, 7, 9)?, None);
        Ok(())
    });
}
