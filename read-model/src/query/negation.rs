//! Seeking a negated filter (#4180).
//!
//! SQLite cannot seek `col <> ?`, so a `$neq`/`$notIn` whose matches are few
//! walks every excluded row. The matches *are* seekable as the open ranges
//! between the excluded values (`col < v OR col > v`), but that plan loses
//! the page order: it reads and sorts the whole match set, which is most of
//! the table when the filter is not selective.
//!
//! Neither plan is right for both cases and nothing in the query tells them
//! apart, so [`choose`] looks: it reads at most [`SPARSE_ROWS`] entries of
//! the ranges. If they end there, the read is *driven* by the ranges and
//! sorts at most that many rows. Otherwise the ordinary order walk runs, and
//! stops at its `LIMIT`. Both plans keep the original predicate, so the
//! choice can only change what a read costs, never what it returns.

use rusqlite::Connection;

use super::ReadModelError;
use super::compiler::{Predicate, ROWID, operand};
use super::field::{ColumnType, Op, ResourceDecl, Value};
use super::step_budget::{is_interrupt, steps_for_rows, with_step_budget};
use crate::store::history::sources;

/// The most matches a range-driven read may sort.
pub const SPARSE_ROWS: u64 = 1_000;

/// The most excluded values rewritten into ranges: each adds an arm to a
/// compound `SELECT`, which SQLite limits to 500.
const MAX_EXCLUDED: usize = 64;

/// VM instructions of the read's budget required per row the ranges may
/// drive, so a driven read cannot spend a budget the order walk would fit.
const BUDGET_STEPS_PER_ROW: u64 = 128;

/// Alias of the key a [`Driver`] yields; no table has such a column.
const DRIVER_KEY: &str = "nano_drv_k";

/// The key subquery that drives a read, with its bound values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Driver {
    sql: String,
    pub(crate) params: Vec<Value>,
}

impl Driver {
    /// The `FROM` source: `CROSS JOIN` pins the driver as the outer loop.
    pub(crate) fn source_sql(&self, resource: &ResourceDecl) -> String {
        format!("({}) CROSS JOIN {}", self.sql, resource.table)
    }

    /// The `WHERE` term joining the table to the driver.
    pub(crate) fn join_sql(&self, resource: &ResourceDecl) -> String {
        format!("{}.{} = {DRIVER_KEY}", resource.table, resource.key_column)
    }
}

/// The ranges `predicate` selects, or `None` when it is not a negation the
/// field pushes down. The arms are disjoint, so no key repeats, and like the
/// negation itself none of them matches NULL.
fn ranges(resource: &ResourceDecl, predicate: &Predicate) -> Option<Driver> {
    let f = resource.field(&predicate.field)?;
    if !matches!(predicate.op, Op::Neq | Op::NotIn) || !f.ops.contains(&predicate.op) {
        return None;
    }
    let mut excluded = predicate.values.clone();
    excluded.sort();
    excluded.dedup();
    if excluded.is_empty() || excluded.len() > MAX_EXCLUDED {
        return None;
    }
    let c = operand(f.column);
    let mut terms = Vec::new();
    let mut params: Vec<Value> = Vec::new();
    let split = resource
        .guards
        .iter()
        .find(|g| g.field == f.name && g.seeks_both_sides);
    // The guard's own values are seeked one by one: beside its `IN`, a range
    // could be planned as a filter over every guarded row.
    let beside = split.map_or_else(String::new, |g| {
        for v in g.values.iter().map(|v| Value::Int(*v)) {
            if !excluded.contains(&v) {
                terms.push(format!("{} AND {c} = ?", g.sql(&c)));
                params.push(v);
            }
        }
        format!("{} AND ", g.complement_sql(&c))
    });
    terms.push(format!("{beside}{c} < ?"));
    params.extend(excluded.first().cloned());
    for pair in excluded.windows(2) {
        terms.push(format!("{beside}{c} > ? AND {c} < ?"));
        params.extend(pair.iter().cloned());
    }
    terms.push(format!("{beside}{c} > ?"));
    params.extend(excluded.last().cloned());
    let sql = terms
        .iter()
        .map(|t| {
            format!(
                "SELECT {} AS {DRIVER_KEY} FROM {} WHERE {t}",
                resource.key_column, resource.table
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    Some(Driver { sql, params })
}

/// Whether an equality on a key field already narrows the read to that key's
/// rows, so probing the negation would only add work.
fn scoped_by_key(resource: &ResourceDecl, predicates: &[Predicate]) -> bool {
    predicates.iter().any(|p| {
        matches!(p.op, Op::Eq | Op::In)
            && resource
                .field(&p.field)
                .is_some_and(|f| f.ty == ColumnType::Key && f.ops.contains(&p.op))
    })
}

/// The driver for a read of `predicates` (already validated) that may spend
/// `steps` VM instructions: the first negation with few enough matches, or
/// `None` for the ordinary plan. Also returns the steps the probes spent,
/// at most a quarter of `steps`.
pub(crate) fn choose(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    steps: u64,
) -> Result<(Option<Driver>, Probe), ReadModelError> {
    let mut probe = Probe::default();
    // A bare `rowid` cannot be told apart across the join.
    if resource.key_column == ROWID || scoped_by_key(resource, predicates) {
        return Ok((None, probe));
    }
    let rows = SPARSE_ROWS.min(steps / BUDGET_STEPS_PER_ROW);
    let mut left = (steps / 4).min(steps_for_rows(SPARSE_ROWS));
    for driver in predicates.iter().filter_map(|p| ranges(resource, p)) {
        // A view over a history segment (ADR 0075) is read whole for each key.
        if !sources::is_indexed(conn, resource.table) {
            break;
        }
        let mut stmt = conn.prepare_cached(&format!("{} LIMIT ?", driver.sql))?;
        stmt.reset_status(rusqlite::StatementStatus::VmStep);
        let mut params = driver.params.clone();
        params.push(Value::Int(
            i64::try_from(rows.saturating_add(1)).unwrap_or(i64::MAX),
        ));
        let mut seen = 0u64;
        let (r, spent) = with_step_budget(left, || -> Result<(), ReadModelError> {
            let mut rs = stmt.query(rusqlite::params_from_iter(params.iter()))?;
            while rs.next()?.is_some() {
                seen = seen.saturating_add(1);
            }
            Ok(())
        });
        let vm = stmt.reset_status(rusqlite::StatementStatus::VmStep);
        probe.vm_steps = probe
            .vm_steps
            .saturating_add(u64::try_from(vm).unwrap_or(0));
        probe.budget_steps = probe.budget_steps.saturating_add(spent.steps);
        left = left.saturating_sub(spent.steps);
        match r {
            Ok(()) if seen <= rows => return Ok((Some(driver), probe)),
            Ok(()) => {}
            // No index seeks these ranges: the order walk is no worse.
            Err(e) if spent.exhausted && is_interrupt(&e) => return Ok((None, probe)),
            Err(e) => return Err(e),
        }
    }
    Ok((None, probe))
}

/// What [`choose`] spent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Probe {
    /// VM instructions executed, for the read's stats.
    pub(crate) vm_steps: u64,
    /// Instructions charged, in budget granules.
    pub(crate) budget_steps: u64,
}

impl Probe {
    /// What a budget that counts every instruction pays, also those of a probe
    /// too short for the progress handler.
    pub(crate) fn cost(&self) -> u64 {
        self.vm_steps.max(self.budget_steps)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReadStore;
    use crate::query::read::explain;
    use crate::query::resources::jobs::{CLOSED_STATES, JOBS, OPEN_STATES};
    use crate::query::step_budget::steps_for_rows;
    use crate::query::{
        PageDirection, QuerySpec, QueryStats, ReadOptions, RowBudget, Sort, candidate_keys,
        count_matching, select_page,
    };

    /// `n` jobs with ascending keys, `(type, state)` picked by `cell`.
    fn seed(c: &Connection, n: i64, cell: impl Fn(i64) -> (String, i64)) {
        for k in 1..=n {
            let (ty, state) = cell(k);
            c.execute(
                "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                 job_type, state, retries, process_definition_id, process_definition_key, \
                 created_at_ms) VALUES (?1, 1, 2, 'e', ?2, ?3, 3, 'p', '7', 0)",
                rusqlite::params![k, ty, state],
            )
            .unwrap();
        }
    }

    fn page(c: &Connection, spec: &QuerySpec) -> (Vec<i64>, QueryStats) {
        let opts = ReadOptions {
            budget: RowBudget(1_000_000),
            explain: false,
            split: None,
        };
        let (p, stats) = select_page(
            c,
            &JOBS,
            spec,
            opts,
            |_, _, _| Ok(true),
            |_, k| Ok(k.to_vec()),
        )
        .unwrap();
        (p.items, stats)
    }

    fn spec(p: Predicate) -> QuerySpec {
        QuerySpec {
            predicates: vec![p],
            limit: 20,
            ..QuerySpec::default()
        }
    }

    fn driver(c: &Connection, p: &[Predicate]) -> Option<Driver> {
        choose(c, &JOBS, p, u64::MAX).unwrap().0
    }

    /// Every set of stored state codes, one unknown to this build included,
    /// is excluded exactly: the driven read, the count and a plain filter in
    /// Rust agree in both sort directions and across pages.
    #[test]
    fn a_driven_read_returns_exactly_the_negation() {
        let codes: Vec<i64> = OPEN_STATES
            .iter()
            .chain(CLOSED_STATES)
            .copied()
            .chain([9])
            .collect();
        let state = |k: i64| codes[usize::try_from(k).unwrap() % codes.len()];
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 60, |k| ("t".into(), state(k)));
                for mask in 1u32..(1 << codes.len()) {
                    let out: Vec<i64> = (0..codes.len())
                        .filter(|i| mask & (1 << i) != 0)
                        .map(|i| codes[i])
                        .collect();
                    // Repeated and unordered values change nothing.
                    let values = out.iter().rev().chain(&out).map(|v| Value::Int(*v));
                    let p = Predicate::new("state", Op::NotIn, values.collect());
                    assert!(driver(c, std::slice::from_ref(&p)).is_some());
                    for descending in [false, true] {
                        let mut want: Vec<i64> =
                            (1..=60).filter(|k| !out.contains(&state(*k))).collect();
                        if descending {
                            want.reverse();
                        }
                        assert_eq!(
                            count_matching(c, &JOBS, std::slice::from_ref(&p)).unwrap(),
                            want.len() as u64
                        );
                        let mut s = QuerySpec {
                            sort: vec![Sort {
                                field: "jobKey".into(),
                                descending,
                            }],
                            limit: 7,
                            direction: PageDirection::After,
                            ..spec(p.clone())
                        };
                        let mut got = Vec::new();
                        loop {
                            let (r, _) = select_page(
                                c,
                                &JOBS,
                                &s,
                                ReadOptions {
                                    budget: RowBudget(10_000),
                                    explain: false,
                                    split: None,
                                },
                                |_, _, _| Ok(true),
                                |_, k| Ok(k.to_vec()),
                            )
                            .unwrap();
                            got.extend(r.items);
                            if !r.has_more {
                                break;
                            }
                            s.cursor = r.last;
                        }
                        assert_eq!(got, want, "excluding {out:?}, descending {descending}");
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    /// A driven read that also mixes open and closed states (#4190, split
    /// into arms when not driven) returns and counts each match once.
    #[test]
    fn a_driven_read_composes_with_a_mixed_state_filter() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 60, |k| {
                    (["a", "b"][usize::from(k % 2 == 0)].into(), k % 6)
                });
                let p = vec![
                    Predicate::new("state", Op::In, vec![Value::Int(0), Value::Int(3)]),
                    Predicate::new("type", Op::Neq, vec![Value::Text("a".into())]),
                ];
                assert!(driver(c, &p).is_some());
                let want: Vec<i64> = (1..=60).filter(|k| k % 6 == 0).collect();
                assert_eq!(count_matching(c, &JOBS, &p).unwrap(), want.len() as u64);
                let s = QuerySpec {
                    predicates: p,
                    limit: 20,
                    ..QuerySpec::default()
                };
                assert_eq!(page(c, &s).0, want);
                Ok(())
            })
            .unwrap();
    }

    /// Both sides of the choice, on either side of [`SPARSE_ROWS`]: few
    /// matches behind a large history are read through the ranges, and a
    /// negation matching most rows keeps the order walk, which stops at its
    /// `LIMIT`. Neither page costs more as the other rows grow.
    #[test]
    fn sparse_matches_are_sought_and_dense_ones_stop_at_the_limit() {
        let ty = |v: &str| Predicate::new("type", Op::Neq, vec![Value::Text(v.into())]);
        let run = |n: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |k| {
                        let t = if k > n - 5 { "rare" } else { "bulk" };
                        (t.into(), 4)
                    });
                    assert!(driver(c, &[ty("bulk")]).is_some());
                    assert!(driver(c, &[ty("rare")]).is_none());
                    let (keys, sparse) = page(c, &spec(ty("bulk")));
                    assert_eq!(keys, (n - 4..=n).collect::<Vec<_>>());
                    let (same, scan) = candidate_keys(c, &JOBS, &spec(ty("bulk"))).unwrap();
                    assert_eq!(same, keys);
                    let (keys, dense) = page(c, &spec(ty("rare")));
                    assert_eq!(keys, (1..=20).collect::<Vec<_>>());
                    Ok((sparse.vm_steps, dense.vm_steps, scan.vm_steps))
                })
                .unwrap()
        };
        assert_eq!(run(2_000), run(8_000));
    }

    /// The boundary itself: [`SPARSE_ROWS`] matches drive the read, one more
    /// does not, and a small step budget lowers the bound.
    #[test]
    fn the_choice_turns_at_the_bound() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                let n = i64::try_from(SPARSE_ROWS).unwrap();
                seed(c, n, |_| ("a".into(), 4));
                let p = [Predicate::new(
                    "type",
                    Op::Neq,
                    vec![Value::Text("b".into())],
                )];
                assert!(driver(c, &p).is_some());
                let (small, probe) = choose(c, &JOBS, &p, steps_for_rows(100)).unwrap();
                assert!(small.is_none());
                assert!(probe.budget_steps < steps_for_rows(100));
                Ok(())
            })
            .unwrap();
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                let n = i64::try_from(SPARSE_ROWS).unwrap() + 1;
                seed(c, n, |_| ("a".into(), 4));
                let p = Predicate::new("type", Op::Neq, vec![Value::Text("b".into())]);
                assert!(driver(c, &[p]).is_none());
                Ok(())
            })
            .unwrap();
    }

    /// Reads the ranges cannot help keep the ordinary plan: a key equality
    /// already narrows them, and a long exclusion list would exceed SQLite's
    /// compound limit.
    #[test]
    fn ineligible_reads_are_not_driven() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                let not =
                    |n: i64| Predicate::new("state", Op::NotIn, (0..n).map(Value::Int).collect());
                let max = i64::try_from(MAX_EXCLUDED).unwrap();
                assert!(driver(c, &[not(max)]).is_some());
                assert!(driver(c, &[not(max + 1)]).is_none());
                let key = Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(1)]);
                assert!(driver(c, &[key, not(1)]).is_none());
                Ok(())
            })
            .unwrap();
    }

    /// Every arm of a split column's ranges seeks an index; none scans.
    #[test]
    fn state_ranges_seek_on_both_sides() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for v in OPEN_STATES.iter().chain(CLOSED_STATES) {
                    let p = Predicate::new("state", Op::Neq, vec![Value::Int(*v)]);
                    let d = ranges(&JOBS, &p).unwrap();
                    let plan = explain(c, &d.sql, &d.params)?;
                    assert!(
                        !plan.iter().any(|l| l.contains("SCAN jobs")),
                        "{v}: {plan:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}
