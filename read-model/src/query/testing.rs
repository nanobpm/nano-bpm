//! Test harnesses for the query layer, shared by every family migration.
//!
//! * [`differential_walk`] runs a search through the layer and through an
//!   in-memory reference (the family's existing matcher plus a sort), walking
//!   every page forwards (`searchAfter`) and backwards (`searchBefore`), and
//!   reports the first difference in results, order or `has_more`.
//! * [`explain_spec`], [`plan_uses_index`] and [`plan_scans`] read
//!   `EXPLAIN QUERY PLAN` for a compiled search, so a family can assert each
//!   declared filter is served by its index and never by a table scan.
//!
//! They return `Result<_, String>` (not panics) so they can live in the
//! library for downstream crates' tests; callers `unwrap()` in tests.

use rusqlite::Connection;

use super::ReadModelError;
use super::compiler::{Cursor, PageDirection, Predicate, QuerySpec, Sort, compile, eval_predicate};
use super::field::{ColumnType, Op, ResourceDecl, Value};
use super::read::{ReadOptions, RowBudget, explain, select_page};

/// `EXPLAIN QUERY PLAN` of the first phase-1 statement for `spec`.
pub fn explain_spec(
    conn: &Connection,
    resource: &ResourceDecl,
    spec: &QuerySpec,
) -> Result<Vec<String>, ReadModelError> {
    let q = compile(resource, spec, None, spec.limit.saturating_add(1))?;
    explain(conn, &q.sql, &q.params)
}

/// Whether the plan reads through `index` (covering or not).
///
/// The name must match as a whole token: `qx_a` does not match a plan line
/// that reads through `qx_ab`, for either the plain or the covering form,
/// whether the name is followed by its constraint list or ends the line.
pub fn plan_uses_index(plan: &[String], index: &str) -> bool {
    plan.iter().any(|l| {
        ["USING INDEX ", "USING COVERING INDEX "]
            .iter()
            .any(|lead| {
                l.match_indices(lead).any(|(at, m)| {
                    let rest = &l[at + m.len()..];
                    rest.strip_prefix(index)
                        .is_some_and(|after| after.is_empty() || after.starts_with(' '))
                })
            })
    })
}

/// Whether the plan walks all of `table`: a `SCAN` of the table itself, or
/// of any of its indexes (covering or not). An index walk with no seek
/// constraint reads every entry, so it costs O(table) just like a table
/// scan (#3982: the pre-#3978 jobs `state` filter read
/// `SCAN jobs USING COVERING INDEX qx_jobs_key_order` and passed a check
/// that only flagged index-less scans). A `SEARCH` (a seek) is not a scan.
pub fn plan_scans(plan: &[String], table: &str) -> bool {
    plan.iter().any(|l| {
        let l = l.trim();
        l == format!("SCAN {table}") || l.starts_with(&format!("SCAN {table} "))
    })
}

/// The reference semantics of a conjunction of predicates over one row,
/// given how to read a field's value from it.
pub fn spec_matches<R>(
    resource: &ResourceDecl,
    row: &R,
    preds: &[Predicate],
    value_of: impl Fn(&R, &str) -> Value,
) -> bool {
    preds.iter().all(|p| {
        resource
            .field(&p.field)
            .is_some_and(|f| eval_predicate(f.ty, &value_of(row, &p.field), p))
    })
}

/// In-memory reference order: rows the `matcher` admits, sorted by
/// `(sort values, key_of)` in `spec`'s direction, where `sort_of(row, field)`
/// reads one sort criterion's value. Ignores the cursor.
pub fn reference_order<R>(
    resource: &ResourceDecl,
    rows: &[R],
    spec: &QuerySpec,
    key_of: impl Fn(&R) -> i64,
    sort_of: impl Fn(&R, &str) -> Value,
    matcher: impl Fn(&R) -> bool,
) -> Vec<(Vec<Value>, i64)> {
    let criteria = super::compiler::order_criteria(resource, &spec.sort);
    let mut out: Vec<(Vec<Value>, i64)> = rows
        .iter()
        .filter(|r| matcher(r))
        .map(|r| {
            let k = key_of(r);
            let s = if criteria.is_empty() {
                vec![Value::Int(k)]
            } else {
                criteria.iter().map(|s| sort_of(r, &s.field)).collect()
            };
            (s, k)
        })
        .collect();
    out.sort_by(|a, b| super::compiler::row_order(resource, spec, (&a.0, a.1), (&b.0, b.1)));
    out
}

/// Walks every page of `spec` through the layer, forwards then backwards,
/// and compares each page with the reference.
#[allow(clippy::too_many_arguments, reason = "test harness entry point")]
pub fn differential_walk<R>(
    conn: &Connection,
    resource: &ResourceDecl,
    spec: &QuerySpec,
    rows: &[R],
    key_of: impl Fn(&R) -> i64,
    sort_of: impl Fn(&R, &str) -> Value,
    matcher: impl Fn(&R) -> bool,
    mut residual: impl FnMut(&Connection, i64, &[Predicate]) -> Result<bool, ReadModelError>,
) -> Result<(), String> {
    if spec.limit == 0 {
        return Err("differential_walk needs a page size > 0".into());
    }
    let reference = reference_order(resource, rows, spec, key_of, sort_of, matcher);
    let opts = ReadOptions {
        budget: RowBudget(rows.len().saturating_add(spec.limit).saturating_add(2)),
        explain: false,
        split: None,
    };
    let mut run = |s: &QuerySpec| {
        select_page(conn, resource, s, opts, &mut residual, |_, keys| {
            Ok(keys.to_vec())
        })
        .map_err(|e| format!("layer failed: {e}"))
    };
    let keys = |xs: &[(Vec<Value>, i64)]| xs.iter().map(|(_, k)| *k).collect::<Vec<_>>();

    // Forwards.
    let mut cursor: Option<Cursor> = None;
    let mut at = 0usize;
    loop {
        let s = QuerySpec {
            cursor: cursor.clone(),
            direction: PageDirection::After,
            ..spec.clone()
        };
        let (page, _) = run(&s)?;
        let end = (at + spec.limit).min(reference.len());
        let want = keys(&reference[at..end]);
        if page.items != want {
            return Err(format!(
                "forward page at {at}: layer {:?} != reference {want:?}",
                page.items
            ));
        }
        let more = end < reference.len();
        if page.has_more != more {
            return Err(format!(
                "forward page at {at}: has_more {} != {more}",
                page.has_more
            ));
        }
        if !more {
            break;
        }
        cursor = page.last;
        at = end;
    }

    // Backwards from past the last row: the first backward page has no
    // cursor, so every row (including the last) is checked backwards too.
    let mut cursor: Option<Cursor> = None;
    let mut end = reference.len();
    while end > 0 {
        let s = QuerySpec {
            cursor: cursor.clone(),
            direction: PageDirection::Before,
            ..spec.clone()
        };
        let (page, _) = run(&s)?;
        let start = end.saturating_sub(spec.limit);
        let want = keys(&reference[start..end]);
        if page.items != want {
            return Err(format!(
                "backward page ending {end}: layer {:?} != reference {want:?}",
                page.items
            ));
        }
        if page.has_more != (start > 0) {
            return Err(format!(
                "backward page ending {end}: has_more {}",
                page.has_more
            ));
        }
        if start == 0 {
            break;
        }
        match page.first {
            Some(c) => cursor = Some(c),
            None => return Err(format!("backward page ending {end}: no first cursor")),
        }
        end = start;
    }
    Ok(())
}

/// One filter × sort shape of a resource: at most one `$eq` filter field,
/// an optional sort field and its direction. The plan guard (#3887)
/// enumerates every shape a resource admits with [`query_shapes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueryShape {
    /// The `$eq` filter field (`None`: no filter).
    pub filter: Option<&'static str>,
    /// The sort field (`None`: default key order).
    pub sort: Option<&'static str>,
    pub descending: bool,
}

/// Every shape of `resource`: no filter or one `$eq` on each field that
/// pushes `$eq`, × default order or each sortable field, × ASC/DESC (the
/// default order has no DESC form).
pub fn query_shapes(resource: &ResourceDecl) -> Vec<QueryShape> {
    let filters: Vec<Option<&'static str>> = std::iter::once(None)
        .chain(
            resource
                .fields
                .iter()
                .filter(|f| f.ops.contains(&Op::Eq))
                .map(|f| Some(f.name)),
        )
        .collect();
    let sorts: Vec<Option<&'static str>> = std::iter::once(None)
        .chain(
            resource
                .fields
                .iter()
                .filter(|f| f.sortable)
                .map(|f| Some(f.name)),
        )
        .collect();
    let mut out = Vec::new();
    for sort in &sorts {
        for descending in [false, true] {
            if sort.is_none() && descending {
                continue;
            }
            for filter in &filters {
                out.push(QueryShape {
                    filter: *filter,
                    sort: *sort,
                    descending,
                });
            }
        }
    }
    out
}

/// A first-page [`QuerySpec`] for `shape` in `direction`, with a sample
/// filter value of the field's type.
pub fn shape_spec(
    resource: &ResourceDecl,
    shape: &QueryShape,
    direction: PageDirection,
) -> QuerySpec {
    let predicates = shape
        .filter
        .and_then(|name| resource.field(name))
        .map(|f| {
            let v = match f.ty {
                ColumnType::Text => Value::Text("x".into()),
                _ => Value::Int(1),
            };
            vec![Predicate::new(f.name, Op::Eq, vec![v])]
        })
        .unwrap_or_default();
    QuerySpec {
        predicates,
        sort: shape
            .sort
            .map(|field| Sort {
                field: field.into(),
                descending: shape.descending,
            })
            .into_iter()
            .collect(),
        cursor: None,
        direction,
        limit: 10,
    }
}

/// Whether `plan` bounds its index work by the page: no temp B-tree sort
/// (which reads every match before `LIMIT`) and no bare table scan.
pub fn plan_is_page_bounded(plan: &[String]) -> bool {
    !plan.iter().any(|l| {
        let l = l.trim_start();
        l.contains("USE TEMP B-TREE") || (l.starts_with("SCAN") && !l.contains("USING"))
    })
}

/// Whether `plan` is exactly a bare scan of `table` with no temp sort: an
/// unfiltered walk in rowid order, which `LIMIT` stops.
pub fn plan_is_rowid_walk(plan: &[String], table: &str) -> bool {
    matches!(plan, [l] if l.trim_start() == format!("SCAN {table}"))
}

/// Whether `plan` seeks an index on `column = ?`. An indexed scan whose
/// index does not constrain the `$eq` filter column still walks every row
/// past non-matching ones, so a sparse match reads the whole table to fill
/// (or empty) a page: only a seek on the filter column bounds that work.
/// A non-identifier column (an expression) shows as `<expr>=?`. When
/// `rowid_alias` is set (the caller verified `column` is the table's
/// `INTEGER PRIMARY KEY`), SQLite reports the lookup as `rowid=?`, which
/// also counts as a seek on `column`.
pub fn plan_seeks_eq(plan: &[String], column: &str, rowid_alias: bool) -> bool {
    if rowid_alias && plan_seeks_eq(plan, "rowid", false) {
        return true;
    }
    let ident = !column.is_empty()
        && column
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_');
    let needle = if ident {
        format!("{column}=?")
    } else {
        "<expr>=?".to_string()
    };
    plan.iter().any(|l| {
        let l = l.trim_start();
        l.starts_with("SEARCH")
            && l.match_indices(&needle).any(|(i, _)| {
                let prev = l[..i].chars().next_back();
                !prev.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
            })
    })
}

/// Whether `shape`'s first page is page-bounded in both directions
/// (`searchAfter` and `searchBefore`).
pub fn shape_is_page_bounded(
    conn: &Connection,
    resource: &ResourceDecl,
    shape: &QueryShape,
) -> Result<bool, ReadModelError> {
    for direction in [PageDirection::After, PageDirection::Before] {
        let plan = explain_spec(conn, resource, &shape_spec(resource, shape, direction))?;
        let filter = shape.filter.and_then(|n| resource.field(n));
        let seeks = match filter {
            None => true,
            Some(f) => {
                // A prefix-guarded field (#4363) seeks its expression index
                // on the prefix only: rows sharing it are still tested in
                // full before the LIMIT, so the seek is not page-bounded.
                if resource.prefix_guards.iter().any(|g| g.field == f.name) {
                    false
                } else {
                    let alias = is_rowid_alias(conn, resource.table, f.column)?;
                    plan_seeks_eq(&plan, f.column, alias)
                }
            }
        };
        // An unfiltered, unsorted page of a `rowid`-keyed resource walks the
        // table itself in rowid (key) order and stops at `LIMIT` (#3996):
        // the bare scan reads the page, not the history.
        let rowid_walk = filter.is_none()
            && shape.sort.is_none()
            && resource.key_column == crate::query::compiler::ROWID
            && plan_is_rowid_walk(&plan, resource.table);
        if !(plan_is_page_bounded(&plan) || rowid_walk) || !seeks {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether `column` is `table`'s rowid alias: its sole primary-key column,
/// declared `INTEGER`.
pub fn is_rowid_alias(
    conn: &Connection,
    table: &str,
    column: &str,
) -> Result<bool, ReadModelError> {
    let mut stmt = conn.prepare("SELECT name, type, pk FROM pragma_table_info(?1)")?;
    let rows = stmt.query_map([table], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
        ))
    })?;
    let mut pks = Vec::new();
    for row in rows {
        let (name, ty, pk) = row?;
        if pk > 0 {
            pks.push((name, ty));
        }
    }
    Ok(matches!(&pks[..], [(n, t)] if n == column && t.eq_ignore_ascii_case("INTEGER")))
}

#[cfg(test)]
mod plan_match_tests {
    use super::plan_uses_index;

    #[test]
    fn index_name_matches_as_a_whole_token_only() {
        for lead in ["USING INDEX", "USING COVERING INDEX"] {
            let mid = vec![format!("SEARCH t {lead} qx_ab (x>?)")];
            let end = vec![format!("SCAN t {lead} qx_ab")];
            for plan in [&mid, &end] {
                assert!(!plan_uses_index(plan, "qx_a"), "{plan:?}");
                assert!(plan_uses_index(plan, "qx_ab"), "{plan:?}");
            }
        }
        assert!(!plan_uses_index(&["SCAN t".into()], "qx_a"));
    }

    #[test]
    fn a_full_index_walk_counts_as_a_scan() {
        use super::plan_scans;
        // The pre-#3978 jobs `state` plan (#3982): a walk of a whole
        // covering index is a scan, not a seek.
        let walk = vec!["SCAN jobs USING COVERING INDEX qx_jobs_key_order".to_string()];
        assert!(plan_scans(&walk, "jobs"));
        assert!(plan_scans(&["SCAN jobs USING INDEX qx_a".into()], "jobs"));
        assert!(plan_scans(&["SCAN jobs".into()], "jobs"));
        assert!(!plan_scans(&["SCAN jobsx".into()], "jobs"));
        let seek = vec!["SEARCH jobs USING INDEX qx_s (state=?)".to_string()];
        assert!(!plan_scans(&seek, "jobs"));
    }

    #[test]
    fn only_a_lone_bare_scan_is_a_rowid_walk() {
        use super::plan_is_rowid_walk;
        assert!(plan_is_rowid_walk(&["SCAN t".into()], "t"));
        assert!(!plan_is_rowid_walk(&["SCAN tt".into()], "t"));
        assert!(!plan_is_rowid_walk(
            &["SCAN t".into(), "USE TEMP B-TREE FOR ORDER BY".into()],
            "t"
        ));
        assert!(!plan_is_rowid_walk(&["SCAN t USING INDEX i".into()], "t"));
    }

    #[test]
    fn eq_filter_needs_a_seek_on_its_column() {
        use super::plan_seeks_eq;
        let scan = vec!["SCAN jobs USING INDEX qx_jobs_open_key_order".to_string()];
        assert!(!plan_seeks_eq(&scan, "state", false));
        let seek = vec!["SEARCH jobs USING INDEX qx_s (state=? AND key>?)".to_string()];
        assert!(plan_seeks_eq(&seek, "state", false));
        let other = vec!["SEARCH jobs USING INDEX qx_s (job_state=?)".to_string()];
        assert!(!plan_seeks_eq(&other, "state", false));
        let expr = vec!["SEARCH t USING INDEX qx_e (<expr>=?)".to_string()];
        assert!(plan_seeks_eq(&expr, "json_extract(v,'$.a')", false));
    }

    #[test]
    fn integer_primary_key_lookup_is_a_seek_only_for_a_rowid_alias() {
        use super::{is_rowid_alias, plan_seeks_eq};
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE a (k INTEGER PRIMARY KEY, v INTEGER);
             CREATE TABLE b (k INT PRIMARY KEY, v INTEGER);",
        )
        .unwrap();
        assert!(is_rowid_alias(&c, "a", "k").unwrap());
        assert!(!is_rowid_alias(&c, "a", "v").unwrap());
        assert!(!is_rowid_alias(&c, "b", "k").unwrap());
        let plan = vec!["SEARCH a USING INTEGER PRIMARY KEY (rowid=?)".to_string()];
        assert!(plan_seeks_eq(&plan, "k", true));
        assert!(!plan_seeks_eq(&plan, "k", false));
    }
}
