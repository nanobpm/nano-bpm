//! Registry tests: declared indexes apply, reapply and rebuild, and every
//! family's resource shapes pass the plan guard or its ratchet.
use std::collections::BTreeSet;

use super::*;
use crate::ReadStore;
use crate::query::INDEX_PREFIX;

const PROBE: IndexDecl = IndexDecl {
    name: "qx_probe_jobs_key",
    table: "jobs",
    columns: &["key"],
    where_clause: None,
};

#[test]
fn declared_names_are_prefixed_and_unique() {
    let mut seen = BTreeSet::new();
    let mut resources = BTreeSet::new();
    for f in FAMILIES {
        for i in f.indexes {
            assert!(i.name.starts_with(INDEX_PREFIX), "{} lacks prefix", i.name);
            assert!(seen.insert(i.name), "duplicate index {}", i.name);
        }
        for r in f.resources {
            assert!(resources.insert(r.name), "duplicate resource {}", r.name);
        }
    }
    assert_eq!(FAMILIES.len(), 7);
}

#[test]
fn indexes_apply_to_the_schema_and_reapply_idempotently() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            apply_indexes(c)?;
            apply_indexes(c)?;
            apply(c, [PROBE, PROBE].iter())?;
            let n: i64 = c.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?",
                [PROBE.name],
                |r| r.get(0),
            )?;
            assert_eq!(n, 1);
            Ok(())
        })
        .unwrap();
}

fn columns_of(c: &Connection, name: &str) -> Vec<String> {
    let mut st = c
        .prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")
        .unwrap();
    st.query_map([name], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<String>>>()
        .unwrap()
}

#[test]
fn a_same_named_index_with_other_columns_is_rebuilt() {
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            // A stale index under the declared name, on the wrong columns.
            c.execute_batch(&format!(
                "CREATE INDEX main.\"{}\" ON jobs (key, state)",
                PROBE.name
            ))?;
            apply(c, [PROBE].iter())?;
            assert_eq!(columns_of(c, PROBE.name), vec!["key".to_string()]);
            // A stale partial index under the declared name is rebuilt too.
            c.execute_batch(&format!(
                "DROP INDEX main.\"{0}\"; CREATE INDEX main.\"{0}\" ON jobs (key) \
                 WHERE key > 0",
                PROBE.name
            ))?;
            apply(c, [PROBE].iter())?;
            let sql: String = c.query_row(
                "SELECT sql FROM sqlite_master WHERE name = ?1",
                [PROBE.name],
                |r| r.get(0),
            )?;
            assert!(!sql.contains("WHERE"), "{sql}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn unchanged_expression_and_desc_indexes_are_not_rebuilt() {
    const EXPR: IndexDecl = IndexDecl {
        name: "qx_probe_jobs_expr",
        table: "jobs",
        columns: &["(key < 0)", "key DESC"],
        where_clause: Some("key > 0"),
    };
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            apply(c, [EXPR].iter())?;
            let sql: String = c.query_row(
                "SELECT sql FROM sqlite_master WHERE name = ?1",
                [EXPR.name],
                |r| r.get(0),
            )?;
            assert_eq!(sql, EXPR.stored_sql());
            // `apply` rebuilds iff the stored text differs: equal text
            // means a reopen keeps the index as is.
            apply(c, [EXPR].iter())?;
            // Every declared index is stored exactly as declared.
            apply_indexes(c)?;
            for f in FAMILIES {
                for i in f.indexes {
                    let s: String = c.query_row(
                        "SELECT sql FROM sqlite_master WHERE name = ?1",
                        [i.name],
                        |r| r.get(0),
                    )?;
                    assert_eq!(s, i.stored_sql(), "{}", i.name);
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn file_store_reopens_with_its_indexes() {
    let dir = std::env::temp_dir().join(format!("qx-reopen-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rm.sqlite");
    for _ in 0..2 {
        let store = ReadStore::open(Some(&path)).unwrap();
        store.with_read_conn(|c| Ok(apply_indexes(c)?)).unwrap();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The generic `EXPLAIN` plan guard (#3887) over every resource's
/// filter × sort shapes: admitted shapes are page-bounded, and the
/// count of unbounded ones matches the ratchet exactly.
#[test]
fn every_resource_shape_is_page_bounded_or_ratcheted() {
    use crate::query::testing::{query_shapes, shape_is_page_bounded};
    let store = ReadStore::open(None).unwrap();
    let mut failures = Vec::new();
    store
        .with_read_conn(|c| {
            for f in FAMILIES {
                for r in f.resources {
                    let admitted = FAMILIES
                        .iter()
                        .flat_map(|f| f.admitted.iter())
                        .find(|(n, _)| *n == r.name)
                        .map_or(&[][..], |(_, s)| *s);
                    let shapes = query_shapes(r);
                    for a in admitted {
                        if !shapes.contains(a) {
                            failures.push(format!("{}: admitted {a:?} is not a shape", r.name));
                        } else if !shape_is_page_bounded(c, r, a)? {
                            failures.push(format!("{}: admitted {a:?} is unbounded", r.name));
                        }
                    }
                    let mut unbounded = 0usize;
                    for s in &shapes {
                        if !shape_is_page_bounded(c, r, s)? {
                            unbounded += 1;
                        }
                    }
                    let want = FAMILIES
                        .iter()
                        .flat_map(|f| f.unbounded_ratchet.iter())
                        .find(|(n, _, _)| *n == r.name)
                        .map_or(0, |(_, n, _)| *n);
                    if unbounded != want {
                        failures.push(format!(
                            "{}: {unbounded} unbounded shapes, ratchet says {want}",
                            r.name
                        ));
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    for (n, _, _) in FAMILIES.iter().flat_map(|f| f.unbounded_ratchet.iter()) {
        assert!(
            FAMILIES
                .iter()
                .any(|f| f.resources.iter().any(|r| r.name == *n)),
            "ratchet names unknown resource {n}"
        );
    }
    for (n, _) in FAMILIES.iter().flat_map(|f| f.admitted.iter()) {
        assert!(
            FAMILIES
                .iter()
                .any(|f| f.resources.iter().any(|r| r.name == *n)),
            "admitted list names unknown resource {n}"
        );
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The upgrade path shared by every family's index-upgrade test: writes a
/// store, drops `names` (a store written by an older build that lacked
/// them), reopens it and asserts each index is back. Indexes apply at every
/// open, so no schema version bump is involved. Returns the reopened store
/// and the directory to remove once the caller is done with it.
pub(super) fn reopen_without_indexes(tag: &str, names: &[&str]) -> (ReadStore, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("qx-upgrade-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rm.sqlite");
    drop(ReadStore::open(Some(&path)).unwrap());
    {
        let c = Connection::open(&path).unwrap();
        for n in names {
            c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                .unwrap();
        }
    }
    let store = ReadStore::open(Some(&path)).unwrap();
    store
        .with_read_conn(|c| {
            for n in names {
                let k: i64 = c.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                    [n],
                    |r| r.get(0),
                )?;
                assert_eq!(k, 1, "{n} missing after reopen");
            }
            Ok(())
        })
        .unwrap();
    (store, dir)
}

/// The generic cost-scaling guard (#3982) over one family: every
/// single-field filter and sort shape of its resources is flat in
/// non-matching history or on its `cost_gaps` allow-list (and every listed
/// shape still needs its entry), and the count of non-flat two-field
/// combinations matches its `pair_cost_ratchet` exactly.
fn family_costs_are_flat_or_listed(name: &str) {
    use crate::query::cost_scaling::{
        CostVerdict, HISTORY, cost_shapes, eq_floor_shapes, eq_range_shapes, measure, pair_shapes,
    };
    let family = FAMILIES.iter().find(|f| f.name == name).unwrap();
    let store = ReadStore::open(None).unwrap();
    let mut failures = Vec::new();
    // Every measured resource with the name its gaps and ratchet are keyed
    // on: the family's own resources, then each twin under its base.
    let measured: Vec<(&str, &ResourceDecl)> = family
        .resources
        .iter()
        .map(|r| (r.name, r))
        .chain(family.cost_twins.iter().map(|(base, t)| (*base, t)))
        .collect();
    for (base, t) in family.cost_twins {
        assert!(
            family
                .resources
                .iter()
                .any(|r| r.name == *base && std::ptr::eq(r.fields, t.fields)),
            "cost twin {} must share the fields of family resource {base}",
            t.name
        );
    }
    // Per (gap key, shape): whether any measured resource grew on it, so a
    // gap is stale only when it is flat on the base and every twin.
    let mut grew: Vec<(String, String, bool)> = Vec::new();
    store
        .with_read_conn(|c| {
            for &(key, r) in &measured {
                let listed = |id: &str| {
                    family
                        .cost_gaps
                        .iter()
                        .any(|g| g.resource == key && g.shape == id)
                };
                let shapes = cost_shapes(r);
                for s in &shapes {
                    let v = measure(c, r, s, HISTORY).unwrap_or_else(|e| panic!("{} {}: {e}", r.name, s.id()));
                    if !v.is_flat() && !listed(&s.id()) {
                        failures.push(format!(
                            "{} `{}` is not flat in history ({v:?}): fix it, or list it in COST_GAPS with a reason and an issue",
                            r.name,
                            s.id()
                        ));
                    }
                    match grew.iter_mut().find(|(k, id, _)| k == key && *id == s.id()) {
                        Some(e) => e.2 |= !v.is_flat(),
                        None => grew.push((key.to_string(), s.id(), !v.is_flat())),
                    }
                }
                let mut grows = 0usize;
                for s in pair_shapes(r) {
                    let v = measure(c, r, &s, HISTORY).unwrap_or_else(|e| panic!("{} {}: {e}", r.name, s.id()));
                    if !v.is_flat() {
                        grows += 1;
                    }
                }
                let want = family
                    .pair_cost_ratchet
                    .iter()
                    .find(|(n, _, _)| *n == key)
                    .map_or(0, |(_, n, _)| *n);
                if grows != want {
                    failures.push(format!(
                        "{}: {grows} two-field combinations grow, PAIR_COST_RATCHET says {want}",
                        r.name
                    ));
                }
                for s in eq_floor_shapes(r) {
                    let v = measure(c, r, &s, HISTORY).unwrap_or_else(|e| panic!("{} {}: {e}", r.name, s.id()));
                    if matches!(v, CostVerdict::Grows { .. }) {
                        failures.push(format!(
                            "{} `{}` is not flat in the size of its group ({v:?})",
                            r.name,
                            s.id()
                        ));
                    }
                }
                let mut grows = 0usize;
                for s in eq_range_shapes(r) {
                    let v = measure(c, r, &s, HISTORY).unwrap_or_else(|e| panic!("{} {}: {e}", r.name, s.id()));
                    if !v.is_flat() {
                        grows += 1;
                    }
                }
                let want = family
                    .eq_range_cost_ratchet
                    .iter()
                    .find(|(n, _, _)| *n == key)
                    .map_or(0, |(_, n, _)| *n);
                if grows != want {
                    failures.push(format!(
                        "{}: {grows} `$eq` x range combinations grow, EQ_RANGE_COST_RATCHET says {want}",
                        r.name
                    ));
                }
                for g in family.cost_gaps.iter().filter(|g| g.resource == key) {
                    if !shapes.iter().any(|s| s.id() == g.shape) {
                        failures.push(format!("{}: COST_GAPS names unknown shape `{}`", r.name, g.shape));
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    for (key, id, grows) in &grew {
        if !grows
            && family
                .cost_gaps
                .iter()
                .any(|g| g.resource == key && g.shape == id)
        {
            failures.push(format!(
                "{key} `{id}` is flat now: drop its COST_GAPS entry"
            ));
        }
    }
    for g in family.cost_gaps {
        assert!(
            family.resources.iter().any(|r| r.name == g.resource),
            "COST_GAPS names resource {} outside family {name}",
            g.resource
        );
        assert!(
            g.issue.starts_with("https://github.com/") && !g.reason.is_empty(),
            "{} `{}` needs a reason and an issue URL",
            g.resource,
            g.shape
        );
    }
    for (n, _, _) in family
        .pair_cost_ratchet
        .iter()
        .chain(family.eq_range_cost_ratchet)
    {
        assert!(
            family.resources.iter().any(|r| r.name == *n),
            "PAIR_COST_RATCHET names resource {n} outside family {name}"
        );
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The cost-scaling guard at the deepest offset page the REST layer admits
/// (#3984): for each resource of `name`, its first sort shape not on the
/// `cost_gaps` allow-list that its fixture can seed, read as a page of
/// [`MAX_RESULT_WINDOW`](crate::query::MAX_RESULT_WINDOW) rows, costs the
/// same over `2 × window` and `8 × window` rows of history: the read stops
/// at the window, so capping `page.from + limit` caps the offset cost.
fn family_max_offset_is_flat(name: &str) {
    use crate::query::MAX_RESULT_WINDOW;
    use crate::query::cost_scaling::{CostShape, CostVerdict, cost_shapes, measure_max_offset};
    let family = FAMILIES.iter().find(|f| f.name == name).unwrap();
    let store = ReadStore::open(None).unwrap();
    let mut failures = Vec::new();
    let (mut measured, mut candidates) = (0usize, 0usize);
    store
        .with_read_conn(|c| {
            for r in family.resources {
                let listed = |id: &str| {
                    family
                        .cost_gaps
                        .iter()
                        .any(|g| g.resource == r.name && g.shape == id)
                };
                // The first ascending sort shape the fixture can seed.
                for shape in cost_shapes(r).into_iter().filter(|s| {
                    matches!(
                        s,
                        CostShape::Sort {
                            descending: false,
                            ..
                        }
                    ) && !listed(&s.id())
                }) {
                    candidates += 1;
                    let v = measure_max_offset(c, r, &shape, MAX_RESULT_WINDOW.saturating_mul(2))
                        .unwrap_or_else(|e| panic!("{} {}: {e}", r.name, shape.id()));
                    match v {
                        CostVerdict::Unseedable(_) => continue,
                        CostVerdict::Flat { .. } => measured += 1,
                        CostVerdict::Grows { .. } => failures.push(format!(
                            "{} `{}` at the max offset grows with history ({v:?})",
                            r.name,
                            shape.id()
                        )),
                    }
                    break;
                }
            }
            Ok(())
        })
        .unwrap();
    assert!(failures.is_empty(), "{failures:#?}");
    // A family whose every sort is a listed gap (#4001) has nothing flat to
    // measure; otherwise an all-unseedable derivation would pass vacuously.
    assert!(
        candidates == 0 || measured > 0,
        "family {name}: no resource measured at the max offset"
    );
}

/// One test per family, so they run in parallel; the list is pinned to
/// [`FAMILIES`] so a new family cannot be left unguarded.
macro_rules! cost_guard_tests {
    ($($test:ident, $offset:ident => $family:literal),* $(,)?) => {
        $(
            #[test]
            fn $test() {
                family_costs_are_flat_or_listed($family);
            }

            #[test]
            fn $offset() {
                family_max_offset_is_flat($family);
            }
        )*

        #[test]
        fn every_family_has_a_cost_guard_test() {
            let guarded = [$($family),*];
            let all: Vec<&str> = FAMILIES.iter().map(|f| f.name).collect();
            assert_eq!(guarded.to_vec(), all);
        }
    };
}

cost_guard_tests! {
    cost_guard_jobs, max_offset_guard_jobs => "jobs",
    cost_guard_message_subscriptions, max_offset_guard_message_subscriptions => "message_subscriptions",
    cost_guard_decisions, max_offset_guard_decisions => "decisions",
    cost_guard_process, max_offset_guard_process => "process",
    cost_guard_element_instances, max_offset_guard_element_instances => "element_instances",
    cost_guard_remaining, max_offset_guard_remaining => "remaining",
    cost_guard_agent_wait, max_offset_guard_agent_wait => "agent_wait",
}

/// Red first (#3982): the guard fails on the pre-#3978 jobs `state` filter.
/// Before #3978 the open-jobs partial indexes did not exist, so `state IN
/// (CREATED, ACTIVATED)` walked the whole covering key-order index
/// (`SCAN jobs USING COVERING INDEX qx_jobs_key_order`). The old
/// index-only plan check passed that plan; the cost guard and the tightened
/// `plan_scans` both reject it.
#[test]
fn cost_guard_catches_the_pre_3978_jobs_state_filter() {
    use crate::query::cost_scaling::{CostShape, HISTORY, measure_variant};
    use crate::query::testing::{explain_spec, plan_scans};
    use crate::query::{Op, PageDirection, Predicate, QuerySpec, Value};
    let shape = CostShape::Filter {
        field: "state",
        op: Op::In,
    };
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            // Variant 0: history outside the open-jobs partial index.
            assert!(
                measure_variant(c, &jobs::JOBS, &shape, HISTORY, 0)
                    .unwrap()
                    .is_flat()
            );
            // Back to the pre-#3978 (and pre-#3880) index set.
            for i in jobs::INDEXES.iter().filter(|i| i.where_clause.is_some()) {
                c.execute_batch(&format!("DROP INDEX main.\"{}\"", i.name))?;
            }
            let v = measure_variant(c, &jobs::JOBS, &shape, HISTORY, 0).unwrap();
            assert!(!v.is_flat(), "{v:?}");
            let spec = QuerySpec {
                predicates: vec![Predicate::new(
                    "state",
                    Op::In,
                    jobs::OPEN_STATES.iter().map(|s| Value::Int(*s)).collect(),
                )],
                direction: PageDirection::After,
                limit: 50,
                ..QuerySpec::default()
            };
            let plan = explain_spec(c, &jobs::JOBS, &spec)?;
            assert!(
                plan.iter()
                    .any(|l| l.trim() == "SCAN jobs USING COVERING INDEX qx_jobs_key_order"),
                "{plan:?}"
            );
            assert!(plan_scans(&plan, "jobs"), "{plan:?}");
            Ok(())
        })
        .unwrap();
}

/// Every family's declared index exists after each way the store gets a fresh
/// schema: open, a replay reset and a below-floor reseed (#3933). The indexes
/// live outside `SCHEMA`, so a rebuild that only recreated `SCHEMA` silently
/// left every search to scan and sort until the next restart.
#[test]
fn every_declared_index_survives_reset_and_reseed() {
    let missing = |s: &ReadStore| -> Vec<&'static str> {
        let present: BTreeSet<String> = s
            .with_read_conn(|c| {
                let mut st = c.prepare("SELECT name FROM sqlite_master WHERE type = 'index'")?;
                let rows = st.query_map([], |r| r.get(0))?;
                Ok(rows.collect::<Result<_, _>>()?)
            })
            .unwrap();
        FAMILIES
            .iter()
            .flat_map(|f| f.indexes.iter())
            .map(|i| i.name)
            .filter(|n| !present.contains(*n))
            .collect()
    };
    let s = ReadStore::open(None).unwrap();
    assert_eq!(missing(&s), Vec::<&str>::new(), "after open");
    s.reset().unwrap();
    assert_eq!(missing(&s), Vec::<&str>::new(), "after reset");
    s.reset_for_reseed().unwrap();
    assert_eq!(missing(&s), Vec::<&str>::new(), "after reseed");
}

/// Upgrade (#3999): a store written before the process-instance admitted
/// shapes lacks their indexes, so an admitted shape sorts every match; a
/// reopen applies the indexes and bounds every admitted shape by the page.
#[test]
fn reopening_a_pre_3999_store_bounds_every_admitted_process_instance_shape() {
    use super::process::{INDEXES, PROCESS_INSTANCES, PROCESS_INSTANCES_ADMITTED_SHAPES};
    use crate::query::testing::shape_is_page_bounded;
    let added: Vec<&str> = INDEXES
        .iter()
        .filter(|i| {
            i.name.starts_with("qx_process_instances_state_")
                && i.name != "qx_process_instances_state_unsigned_key"
                || i.name.starts_with("qx_process_instances_has_incident_")
                    && i.name != "qx_process_instances_has_incident_desc"
                || i.name.starts_with("qx_process_instances_suspended_")
                    && i.name != "qx_process_instances_suspended_state_unsigned_key"
        })
        .map(|i| i.name)
        .collect();
    assert_eq!(added.len(), 19, "{added:?}");
    let (store, dir) = reopen_without_indexes("3999", &added);
    drop(store);
    let path = dir.join("rm.sqlite");
    {
        let c = Connection::open(&path).unwrap();
        for n in &added {
            c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                .unwrap();
        }
        for a in PROCESS_INSTANCES_ADMITTED_SHAPES {
            assert!(
                !shape_is_page_bounded(&c, &PROCESS_INSTANCES, a).unwrap(),
                "the old store already bounds {a:?}"
            );
        }
    }
    let store = ReadStore::open(Some(&path)).unwrap();
    store
        .with_read_conn(|c| {
            for a in PROCESS_INSTANCES_ADMITTED_SHAPES {
                assert!(
                    shape_is_page_bounded(c, &PROCESS_INSTANCES, a)?,
                    "{a:?} unbounded after reopen"
                );
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Upgrade (#4001): a store written before the element-instance admitted
/// shapes lacks their indexes (and has the older `(col, key)` filter
/// indexes), so an admitted shape sorts every match; a reopen applies the
/// declared indexes and bounds every admitted shape by the page.
#[test]
fn reopening_a_pre_4001_store_bounds_every_admitted_element_instance_shape() {
    use super::element_instances::{ADMITTED_SHAPES, ELEMENT_INSTANCES, INDEXES};
    use crate::query::testing::shape_is_page_bounded;
    let unsigned: Vec<&str> = INDEXES
        .iter()
        .filter(|i| i.columns.contains(&"(element_instance_key < 0)"))
        .map(|i| i.name)
        .collect();
    assert_eq!(unsigned.len(), 26, "{unsigned:?}");
    let (store, dir) = reopen_without_indexes("4001", &unsigned);
    drop(store);
    let path = dir.join("rm.sqlite");
    {
        let c = Connection::open(&path).unwrap();
        for n in &unsigned {
            c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                .unwrap();
        }
        // The pre-#4001 filter indexes: `(col, key)`.
        for (n, col) in [
            ("qx_ei_definition_key", "process_definition_key"),
            ("qx_ei_definition_id", "process_definition_id"),
            ("qx_ei_element_id", "element_id"),
            ("qx_ei_type", "element_type"),
            ("qx_ei_state", "state"),
            ("qx_ei_has_incident", "has_incident"),
            ("qx_ei_tenant", "tenant_id"),
            ("qx_ei_start", "start_date_ms"),
        ] {
            c.execute_batch(&format!(
                "CREATE INDEX \"{n}\" ON element_instances ({col}, element_instance_key)"
            ))
            .unwrap();
        }
        for a in ADMITTED_SHAPES {
            assert!(
                !shape_is_page_bounded(&c, &ELEMENT_INSTANCES, a).unwrap(),
                "the old store already bounds {a:?}"
            );
        }
    }
    let store = ReadStore::open(Some(&path)).unwrap();
    store
        .with_read_conn(|c| {
            for a in ADMITTED_SHAPES {
                assert!(
                    shape_is_page_bounded(c, &ELEMENT_INSTANCES, a)?,
                    "{a:?} unbounded after reopen"
                );
            }
            Ok(())
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// #4657: the `$eq` x one-sided range pairs real requests use are served
/// by a composite index (`$eq` column, then the range column): page and
/// count cost work proportional to the matches, on every range operator,
/// whatever the history carrying only one side.
#[test]
fn served_eq_range_pairs_do_not_scale_with_history() {
    use crate::query::cost_scaling::{CostShape, HISTORY, RANGE_OPS, measure};
    const SERVED: &[(&str, &str, &str)] = &[
        ("jobs", "type", "creationTime"),
        ("jobs", "type", "lastUpdateTime"),
        ("jobs", "processInstanceKey", "creationTime"),
        ("jobs_cold", "type", "lastUpdateTime"),
        ("jobs_cold", "processInstanceKey", "creationTime"),
        ("element_instances", "processInstanceKey", "startDate"),
        ("element_instances", "processDefinitionKey", "startDate"),
        ("element_instances", "elementId", "startDate"),
        ("decision_instances", "processInstanceKey", "evaluationDate"),
        (
            "decision_instances",
            "decisionDefinitionKey",
            "evaluationDate",
        ),
        (
            "decision_instances",
            "decisionDefinitionId",
            "evaluationDate",
        ),
        ("decision_instances", "state", "evaluationDate"),
    ];
    let resources: Vec<&ResourceDecl> = FAMILIES
        .iter()
        .flat_map(|f| {
            f.resources
                .iter()
                .chain(f.cost_twins.iter().map(|(_, t)| t))
        })
        .collect();
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            let mut grows = Vec::new();
            for &(name, eq, range) in SERVED {
                let r = resources.iter().find(|r| r.name == name).unwrap();
                for op in RANGE_OPS {
                    let shape = CostShape::EqRange { eq, range, op: *op };
                    let v = measure(c, r, &shape, HISTORY).unwrap();
                    if !v.is_flat() {
                        grows.push(format!("{name} {}: {v:?}", shape.id()));
                    }
                }
            }
            assert!(grows.is_empty(), "{grows:#?}");
            Ok(())
        })
        .unwrap();
}

/// #4182: the two-field `$eq` pairs the REST clients send cost work
/// proportional to the matches, whatever the history carrying only one side.
/// The job searches filter `state` by a set of stored codes (REST `CREATED`
/// is two), so `open_job_searches_do_not_scale_with_completed_history` and
/// its closed-state sibling measure them instead. Likewise REST `ACTIVE` is
/// `state` with `suspended`, so the server's
/// `definition_and_state_searches_do_not_scale_with_other_states` measures
/// `processDefinitionKey` with `state`.
#[test]
fn served_eq_pairs_do_not_scale_with_history() {
    use crate::query::cost_scaling::{CostShape, HISTORY, measure};
    const SERVED: &[(&str, &str, &str)] = &[
        ("element_instances", "processInstanceKey", "elementId"),
        ("element_instances", "processInstanceKey", "state"),
        ("process_instances", "processDefinitionId", "state"),
        ("messageSubscriptions", "processInstanceKey", "messageName"),
        ("incidents", "processInstanceKey", "state"),
        ("user_tasks", "processInstanceKey", "state"),
    ];
    let resources: Vec<&ResourceDecl> = FAMILIES
        .iter()
        .flat_map(|f| {
            f.resources
                .iter()
                .chain(f.cost_twins.iter().map(|(_, t)| t))
        })
        .collect();
    let store = ReadStore::open(None).unwrap();
    store
        .with_read_conn(|c| {
            let mut grows = Vec::new();
            for &(name, a, b) in SERVED {
                let r = resources.iter().find(|r| r.name == name).unwrap();
                let shape = CostShape::Pair { a, b };
                let v = measure(c, r, &shape, HISTORY).unwrap();
                if !v.is_flat() {
                    grows.push(format!("{name} {}: {v:?}", shape.id()));
                }
            }
            assert!(grows.is_empty(), "{grows:#?}");
            Ok(())
        })
        .unwrap();
}

/// Upgrade (#4182): a store written before the pair indexes gets their new
/// shapes at open and loses the retired ones; its rows stay.
#[test]
fn reopening_a_pre_4182_store_reshapes_the_pair_indexes() {
    let dir = std::env::temp_dir().join(format!("nano-rm-4182-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("rm.sqlite");
    let shapes = |store: &ReadStore| {
        store
            .with_read_conn(|c| {
                let mut stmt = c.prepare(
                    "SELECT name, sql FROM sqlite_master WHERE type = 'index' \
                     AND sql IS NOT NULL ORDER BY name",
                )?;
                let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok(rows.collect::<Result<Vec<(String, String)>, _>>()?)
            })
            .unwrap()
    };
    let fresh = shapes(&ReadStore::open(Some(&path)).unwrap());
    let old = [
        ("idx_jobs_instance", "jobs(instance_key)"),
        ("idx_jobs_cold_instance", "jobs_cold(instance_key)"),
        ("idx_jobs_open", "jobs(instance_key) WHERE state IN (0, 1)"),
        (
            "idx_element_instances_instance",
            "element_instances(instance_key)",
        ),
        (
            "idx_message_subscriptions_instance",
            "message_subscriptions(instance_key)",
        ),
        (
            "idx_process_instances_definition",
            "process_instances(process_definition_key)",
        ),
    ];
    {
        let c = Connection::open(&path).unwrap();
        c.execute_batch("DROP INDEX qx_jobs_closed_instance; DROP INDEX qx_jobs_open_instance; DELETE FROM meta WHERE k = 'schema_version';")
            .unwrap();
        for (name, on) in old {
            c.execute_batch(&format!(
                "DROP INDEX IF EXISTS {name}; CREATE INDEX {name} ON {on};"
            ))
            .unwrap();
        }
        c.execute(
            "INSERT INTO element_instances (element_instance_key, instance_key, \
             process_definition_id, process_definition_key, element_id, element_type, \
             state, start_date_ms, has_incident, tenant_id) \
             VALUES (1, 2, 'p', '3', 'e', 'SERVICE_TASK', 0, 0, 0, 't')",
            [],
        )
        .unwrap();
    }
    let store = ReadStore::open(Some(&path)).unwrap();
    let reopened = shapes(&store);
    let differing: Vec<_> = reopened
        .iter()
        .filter(|i| !fresh.contains(i))
        .chain(fresh.iter().filter(|i| !reopened.contains(i)))
        .collect();
    assert!(differing.is_empty(), "{differing:#?}");
    let rows: i64 = store
        .with_read_conn(|c| {
            Ok(c.query_row("SELECT COUNT(*) FROM element_instances", [], |r| r.get(0))?)
        })
        .unwrap();
    assert_eq!(rows, 1);
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// #5229: an equality beside a presence floor costs the same however large the
/// group is, whether nearly all of its rows have a value or only a few. The
/// family guards measure every such pair; this one that they find the pairs.
#[test]
fn a_floor_behind_an_equality_is_flat_when_dense_and_when_sparse() {
    use crate::query::cost_scaling::{
        CostVerdict, HISTORY, eq_floor_shapes, measure_variant, variant_count,
    };
    const WANT: &[(&str, &str)] = &[
        ("jobs", "filter type Eq + creationTime Gt 0"),
        ("jobs", "filter processInstanceKey Eq + creationTime Gt 0"),
        // Served by partial indexes, for some values only.
        ("jobs", "filter state Eq + creationTime Gt 0"),
        (
            "jobs",
            "filter hasFailedWithRetriesLeft Eq + creationTime Gt 0",
        ),
        ("agent_instances", "filter status Eq + creationDate Gt 0"),
        // No index leads with the instance and continues in key order.
        (
            "element_instances",
            "filter processInstanceKey Eq + startDate Gt 0",
        ),
    ];
    let store = ReadStore::open(None).unwrap();
    let mut measured = Vec::new();
    let mut grows = Vec::new();
    store
        .with_read_conn(|c| {
            for r in FAMILIES.iter().flat_map(|f| f.resources) {
                for s in eq_floor_shapes(r) {
                    if !WANT.contains(&(r.name, s.id().as_str())) {
                        continue;
                    }
                    for variant in 0..variant_count(r, &s) {
                        match measure_variant(c, r, &s, HISTORY, variant).unwrap() {
                            CostVerdict::Flat { .. } => {
                                measured.push(format!("{} {} #{variant}", r.name, s.id()));
                            }
                            v => grows.push(format!("{} {} #{variant}: {v:?}", r.name, s.id())),
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert!(grows.is_empty(), "{}", grows.join("\n"));
    for (name, id) in WANT {
        for variant in 0..2 {
            let want = format!("{name} {id} #{variant}");
            assert!(measured.contains(&want), "{want} in {measured:#?}");
        }
    }
}
