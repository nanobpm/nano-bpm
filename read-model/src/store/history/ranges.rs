//! The ranges the hot store records per segment, table and column, so a query
//! can leave out a segment without opening it (ADR 0075, Q3).
//!
//! A range only ever excludes rows of its own table by its own column: the
//! instance keys of a segment say nothing about the job keys in it. Whatever is
//! not recorded is unknown, and unknown overlaps with everything.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use rusqlite::{Connection, params};

use super::{Cell, Segment, Unit};
use crate::query::resources::FAMILIES;
use crate::query::{ColumnType, Op, Predicate, ResourceDecl, Value};
use crate::store::PROCESS_INSTANCE_HISTORY_TABLES;

/// The row with `tbl = ''` has in `hi` the last batch that was recorded. Only
/// when that is the segment's last batch are its ranges known, and a table
/// without a row then holds nothing. So a batch from a build that records no
/// ranges, or a catalogue restored from the mirror, makes them unknown.
pub(super) const DDL: &str = "
CREATE TABLE IF NOT EXISTS split_ranges (
    segment INTEGER NOT NULL, tbl TEXT NOT NULL, col TEXT NOT NULL,
    lo INTEGER, hi INTEGER, PRIMARY KEY (segment, tbl, col)
) WITHOUT ROWID;
";

/// The columns with a range, per table: every declared plain integer column.
/// A field can also stand for an expression or a literal, which is no column.
pub(super) fn ranged(table: &str) -> impl Iterator<Item = (&'static str, ColumnType)> + '_ {
    FAMILIES
        .iter()
        .flat_map(|f| {
            f.resources
                .iter()
                .chain(f.cost_twins.iter().map(|(_, t)| t))
        })
        .filter(move |r| r.table == table)
        .flat_map(|r| r.fields)
        .filter(|f| f.ty != ColumnType::Text)
        .filter(|f| {
            !f.column.starts_with(|c: char| c.is_ascii_digit())
                && f.column
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
        .map(|f| (f.column, f.ty))
}

/// Engine keys order unsigned.
fn order(ty: ColumnType, a: i64, b: i64) -> Ordering {
    match ty {
        ColumnType::Key => (a as u64).cmp(&(b as u64)),
        _ => a.cmp(&b),
    }
}

/// Lowest and highest value; `None` when every value is NULL.
type Bounds = Option<(i64, i64)>;

fn widen(ty: ColumnType, at: Bounds, lo: i64, hi: i64) -> Bounds {
    let (mut a, mut b) = at.unwrap_or((lo, hi));
    if order(ty, lo, a).is_lt() {
        a = lo;
    }
    if order(ty, hi, b).is_gt() {
        b = hi;
    }
    Some((a, b))
}

/// Says that every batch of the new `segment` will be recorded.
pub(super) fn begin(conn: &Connection, segment: u64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO split_ranges VALUES (?1, '', '', NULL, 0)",
        [segment as i64],
    )?;
    Ok(())
}

/// Forgets a dropped segment.
pub(super) fn forget(conn: &Connection, segment: u64) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM split_ranges WHERE segment = ?1",
        [segment as i64],
    )?;
    Ok(())
}

/// Widens the ranges of `segment` by `units`, in the commit that releases them.
/// `segment` is as it was before them; `seq` is their batch.
pub(super) fn record(
    conn: &Connection,
    segment: &Segment,
    seq: u64,
    units: &[Unit],
) -> rusqlite::Result<()> {
    let known = Ranges::load(conn, segment)?;
    if !known.complete {
        return Ok(());
    }
    let mut seen: BTreeMap<(&str, &'static str), (ColumnType, Bounds)> = BTreeMap::new();
    for t in units
        .iter()
        .flat_map(|u| &u.rows)
        .filter(|t| !t.rows.is_empty())
    {
        for (col, ty) in ranged(&t.table) {
            // Values that are not known: so is the segment, as the last
            // recorded batch stays behind.
            let Some(i) = t.columns.iter().position(|c| c == col) else {
                return Ok(());
            };
            let at = seen.entry((t.table.as_str(), col)).or_insert((ty, None));
            for row in &t.rows {
                if let Some(Cell::Int(v)) = row.get(i) {
                    at.1 = widen(ty, at.1, *v, *v);
                }
            }
        }
    }
    for ((table, col), (ty, mut bounds)) in seen {
        if let Some((lo, hi)) = known.bounds(table, col).flatten() {
            bounds = widen(ty, bounds, lo, hi);
        }
        conn.prepare_cached("INSERT OR REPLACE INTO split_ranges VALUES (?1, ?2, ?3, ?4, ?5)")?
            .execute(params![
                segment.id as i64,
                table,
                col,
                bounds.map(|b| b.0),
                bounds.map(|b| b.1)
            ])?;
    }
    conn.execute(
        "UPDATE split_ranges SET hi = ?2 WHERE segment = ?1 AND tbl = ''",
        [segment.id as i64, seq as i64],
    )?;
    Ok(())
}

/// What is recorded about one segment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ranges {
    complete: bool,
    columns: BTreeMap<(String, String), Bounds>,
}

impl Ranges {
    pub(super) fn load(conn: &Connection, segment: &Segment) -> rusqlite::Result<Self> {
        let mut out = Self::default();
        let mut stmt =
            conn.prepare_cached("SELECT tbl, col, lo, hi FROM split_ranges WHERE segment = ?1")?;
        let mut rows = stmt.query([segment.id as i64])?;
        while let Some(r) = rows.next()? {
            let table: String = r.get(0)?;
            let (lo, hi): (Option<i64>, Option<i64>) = (r.get(2)?, r.get(3)?);
            if table.is_empty() {
                out.complete = hi == Some(segment.last_seq as i64);
                continue;
            }
            out.columns.insert((table, r.get(1)?), lo.zip(hi));
        }
        Ok(out)
    }

    fn bounds(&self, table: &str, column: &str) -> Option<Bounds> {
        self.columns
            .get(&(table.to_owned(), column.to_owned()))
            .copied()
    }

    /// Whether the segment provably holds no row of `table` with `value` in
    /// `column`. `false` whenever that is not known.
    pub(crate) fn lacks(&self, table: &str, column: &str, value: i64) -> bool {
        if !self.complete {
            return false;
        }
        let Some((_, ty)) = ranged(table).find(|(c, _)| *c == column) else {
            return false;
        };
        match self.bounds(table, column) {
            Some(Some((lo, hi))) => order(ty, value, lo).is_lt() || order(ty, value, hi).is_gt(),
            // Only NULLs, or no rows at all.
            Some(None) | None => true,
        }
    }

    /// Whether every row of the segment provably comes after a row whose
    /// `column` is `worst`, when `table` is read in the order of `column`.
    pub(crate) fn all_after(
        &self,
        table: &str,
        column: &str,
        descending: bool,
        worst: i64,
    ) -> bool {
        if !self.complete {
            return false;
        }
        let Some((_, ty)) = ranged(table).find(|(c, _)| *c == column) else {
            return false;
        };
        match self.bounds(table, column) {
            None => true,
            // A sorted column is NOT NULL (`FieldDecl::sortable`).
            Some(None) => false,
            Some(Some((lo, hi))) => {
                if descending {
                    order(ty, hi, worst).is_lt()
                } else {
                    order(ty, lo, worst).is_gt()
                }
            }
        }
    }

    /// Whether the segment provably holds no row of `resource` that matches
    /// all of `predicates`. `false` whenever that is not known.
    pub fn excludes(&self, resource: &ResourceDecl, predicates: &[Predicate]) -> bool {
        self.complete
            && predicates.iter().any(|p| {
                let Some(f) = resource.field(&p.field) else {
                    return false;
                };
                if !ranged(resource.table).any(|(c, _)| c == f.column) {
                    return false;
                }
                // Recorded for every row of the table, so none means no rows.
                let Some(bounds) = self.bounds(resource.table, f.column) else {
                    return true;
                };
                misses(f.ty, bounds, p)
            })
    }
}

/// Whether no value within `bounds` can satisfy `p`.
fn misses(ty: ColumnType, bounds: Bounds, p: &Predicate) -> bool {
    let compares = !matches!(p.op, Op::IsNull | Op::Neq | Op::NotIn | Op::Like);
    let Some((lo, hi)) = bounds else {
        // Only NULLs, which no comparison selects.
        return compares;
    };
    let out_of = |v: &Value, below: bool, above: bool, strict: bool| {
        let Value::Int(v) = v else { return false };
        let (l, h) = (order(ty, *v, lo), order(ty, *v, hi));
        (below && (l.is_lt() || strict && l.is_eq()))
            || (above && (h.is_gt() || strict && h.is_eq()))
    };
    match p.op {
        Op::Eq | Op::In => p.values.iter().all(|v| out_of(v, true, true, false)),
        Op::Lt => p.values.iter().any(|v| out_of(v, true, false, true)),
        Op::Lte => p.values.iter().any(|v| out_of(v, true, false, false)),
        Op::Gt => p.values.iter().any(|v| out_of(v, false, true, true)),
        Op::Gte => p.values.iter().any(|v| out_of(v, false, true, false)),
        _ => false,
    }
}

/// How the rows of one history table are told apart in every store (Q2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Identity {
    /// The declared key column holds a value the engine or its log assigned, or
    /// one derived from such values, so every store has the same one.
    EngineKey,
    /// The store assigned the key itself, so it means nothing elsewhere. These
    /// columns together identify the row.
    Columns(&'static [&'static str]),
}

/// The identity of the rows of each searchable history table.
pub const IDENTITIES: &[(&str, Identity)] = &[
    ("process_instances", Identity::EngineKey),
    ("element_instances", Identity::EngineKey),
    ("jobs", Identity::EngineKey),
    ("jobs_cold", Identity::EngineKey),
    ("incidents", Identity::EngineKey),
    ("user_tasks", Identity::EngineKey),
    ("message_subscriptions", Identity::EngineKey),
    ("agent_instances", Identity::EngineKey),
    // Derived from the scope and the name, not counted.
    ("variables", Identity::EngineKey),
    // The log position of the record.
    ("audit_logs", Identity::EngineKey),
    (
        "decision_instances",
        Identity::Columns(&["decision_evaluation_key", "idx"]),
    ),
    (
        "correlated_message_subscriptions",
        Identity::Columns(&["message_key", "subscription_key"]),
    ),
];

/// The identity of `resource`'s rows, `None` when its table never moves.
pub fn identity(resource: &ResourceDecl) -> Option<Identity> {
    PROCESS_INSTANCE_HISTORY_TABLES
        .iter()
        .find(|(t, _)| *t == resource.table)?;
    IDENTITIES
        .iter()
        .find(|(t, _)| *t == resource.table)
        .map(|(_, i)| *i)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::history::TableRows;
    use crate::store::history::UnitId;

    fn table(name: &str, columns: &[&str], rows: &[&[i64]]) -> TableRows {
        TableRows {
            table: name.to_owned(),
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(|v| Cell::Int(*v)).collect())
                .collect(),
        }
    }

    fn unit(key: u64, rows: Vec<TableRows>) -> Unit {
        Unit {
            id: UnitId::Instance(key),
            instance_key: key,
            ancestors: Vec::new(),
            epoch: 0,
            revision: 0,
            created: 0,
            end_ms: 0,
            definition: None,
            rows,
        }
    }

    fn resource(table: &str) -> &'static ResourceDecl {
        FAMILIES
            .iter()
            .flat_map(|f| f.resources)
            .find(|r| r.table == table)
            .unwrap()
    }

    /// The name of the field that reads `resource`'s key column.
    fn key_field(resource: &ResourceDecl) -> &'static str {
        let f = resource.fields.iter();
        f.filter(|f| f.column == resource.key_column)
            .map(|f| f.name)
            .next()
            .unwrap()
    }

    fn key_is(resource: &ResourceDecl, key: i64) -> Vec<Predicate> {
        vec![Predicate::new(
            key_field(resource),
            Op::Eq,
            vec![Value::Int(key)],
        )]
    }

    /// Every declared integer column of `t`, all with the value `v`.
    fn full(t: &str, v: i64) -> TableRows {
        let columns: Vec<&str> = ranged(t).map(|(c, _)| c).collect();
        let row = vec![v; columns.len()];
        table(t, &columns, &[&row])
    }

    fn catalogue() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(DDL).unwrap();
        begin(&conn, 1).unwrap();
        conn
    }

    fn at(last_seq: u64) -> Segment {
        Segment {
            id: 1,
            last_seq,
            ..Segment::default()
        }
    }

    #[test]
    fn a_lookup_of_job_20_finds_the_segment_of_instance_10() {
        let conn = catalogue();
        let units = [unit(
            10,
            vec![full("process_instances", 10), full("jobs", 20)],
        )];
        record(&conn, &at(0), 1, &units).unwrap();
        let r = Ranges::load(&conn, &at(1)).unwrap();
        let (instances, jobs) = (resource("process_instances"), resource("jobs"));
        assert!(!r.excludes(jobs, &key_is(jobs, 20)));
        assert!(r.excludes(jobs, &key_is(jobs, 10)));
        assert!(!r.excludes(instances, &key_is(instances, 10)));
        assert!(r.excludes(instances, &key_is(instances, 20)));
        // Every searchable history table by its own key.
        for f in FAMILIES.iter().flat_map(|f| f.resources) {
            if !matches!(identity(f), Some(Identity::EngineKey)) {
                continue;
            }
            let conn = catalogue();
            let units = [unit(10, vec![full("jobs_cold", 10), full(f.table, 20)])];
            record(&conn, &at(0), 1, &units).unwrap();
            let r = Ranges::load(&conn, &at(1)).unwrap();
            assert!(!r.excludes(f, &key_is(f, 20)), "{}", f.name);
            assert!(r.excludes(f, &key_is(f, 21)), "{}", f.name);
        }
    }

    #[test]
    fn what_is_not_recorded_excludes_nothing() {
        let conn = catalogue();
        let jobs = resource("jobs");
        let units = [unit(10, vec![full("jobs", 20)])];
        record(&conn, &at(0), 1, &units).unwrap();
        // A build without ranges handed batch 2 to the segment.
        let r = Ranges::load(&conn, &at(2)).unwrap();
        assert!(!r.excludes(jobs, &key_is(jobs, 999)));
        // Batch 3 cannot make up for it.
        record(&conn, &at(2), 3, &units).unwrap();
        let r = Ranges::load(&conn, &at(3)).unwrap();
        assert!(!r.excludes(jobs, &key_is(jobs, 999)));
        // Nor is a segment from before the ranges known.
        forget(&conn, 1).unwrap();
        let r = Ranges::load(&conn, &at(0)).unwrap();
        assert!(!r.excludes(jobs, &key_is(jobs, 999)));
    }

    #[test]
    fn engine_keys_are_compared_unsigned_and_bounds_are_inclusive() {
        let conn = catalogue();
        let jobs = resource("jobs");
        for (i, k) in [5, -7].into_iter().enumerate() {
            let units = [unit(1, vec![full("jobs", k)])];
            record(&conn, &at(i as u64), i as u64 + 1, &units).unwrap();
        }
        let r = Ranges::load(&conn, &at(2)).unwrap();
        for (k, out) in [(4, true), (5, false), (9, false), (-7, false), (-6, true)] {
            assert_eq!(r.excludes(jobs, &key_is(jobs, k)), out, "{k}");
        }
    }

    /// Q2: a resource whose key a store assigns must say what identifies a row.
    #[test]
    fn every_resource_that_can_be_in_the_history_declares_its_identity() {
        for f in FAMILIES {
            for r in f
                .resources
                .iter()
                .chain(f.cost_twins.iter().map(|(_, t)| t))
            {
                let moves = PROCESS_INSTANCE_HISTORY_TABLES
                    .iter()
                    .any(|(t, _)| *t == r.table);
                assert_eq!(
                    identity(r).is_some(),
                    moves,
                    "{}: list its table in IDENTITIES",
                    r.name
                );
                if r.key_column == "rowid" && moves {
                    assert!(matches!(identity(r), Some(Identity::Columns(_))));
                }
            }
        }
    }
}
