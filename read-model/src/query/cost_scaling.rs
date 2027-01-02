//! The generic cost-scaling guard (#3982): a declared filter or sort must
//! cost the same however much non-matching history the table holds.
//!
//! An `EXPLAIN QUERY PLAN` test proves only that a search reads through an
//! index, not that the index is selective: a filter that walks a whole
//! covering index passes it, yet costs O(history) (#3978: the jobs `state`
//! filter walked `qx_jobs_key_order`). This guard measures cost instead. For
//! every [`CostShape`] of a [`ResourceDecl`] (each declared filter field ×
//! pushed operator, and each sortable field in both directions) it seeds a
//! fresh store with a fixed matching set plus `n` non-matching rows, runs the
//! compiled phase-1 query (both page directions) and the count query to
//! completion, and reads SQLite's VM steps ([`QueryStats::vm_steps`](super::QueryStats::vm_steps)). Comparing `n`
//! with `4n` is deterministic: no wall clock is involved.
//!
//! The fixture is derived from the declarations and the table's own schema
//! (`pragma_table_info`), never written per family: the target column takes
//! the shape's matching / non-matching values, every other `NOT NULL`
//! column without a default a distinct per-row value. A field declared as
//! an expression over several columns is seeded through the
//! [`ExprSeed`](super::field::ExprSeed) declared next to it (#4181): the
//! fixture decides each row's `1`/`0`, the seed writes the columns, and the
//! guard checks the declared expression reads back exactly those values.

use rusqlite::Connection;

use super::ReadModelError;
use super::compiler::{
    PageDirection, Predicate, QuerySpec, ROWID, Sort, compile, is_presence_floor,
    sought_behind_equality,
};
use super::field::{ColumnType, ExprSeed, FieldDecl, Op, ResourceDecl, Value};
use super::negation::SPARSE_ROWS;
use super::read::{
    ReadOptions, RowBudget, count_matching_capped_stats, count_matching_stats, exact_where,
    select_page,
};
use super::step_budget::{STEP_GRANULARITY, STEPS_PER_ROW};

/// Rows every filter shape matches (the fixed matching set).
pub const MATCHING: usize = 20;

/// Page size the guard reads (smaller than [`MATCHING`], so a page stops at
/// its `LIMIT` when the shape is index-ordered).
pub const PAGE: usize = 10;

/// Allowed growth from `n` to `4n` non-matching rows, in percent.
pub const MAX_GROWTH_PERCENT: u64 = 10;

/// One measured shape of a resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CostShape {
    /// A single predicate `field op value`, default key order.
    Filter { field: &'static str, op: Op },
    /// Two `$eq` predicates, default key order: the matching set carries
    /// both values, every non-matching row exactly one of them (the
    /// adversarial history for an index on only one of the two fields).
    Pair { a: &'static str, b: &'static str },
    /// A `$eq` on `eq` plus a one-sided range `op` on `range`, default key
    /// order (#4577): the matching set carries both, every non-matching row
    /// exactly one of them (the adversarial history for an index on only
    /// one of the two fields, or one the planner prefers for the `$eq`).
    EqRange {
        eq: &'static str,
        range: &'static str,
        op: Op,
    },
    /// A `$eq` on `eq` plus the presence floor `floor op 0`, where an index
    /// seeks the floor behind the `$eq` (#5229), default key order. Measured
    /// over a group of rows that all have a value and grows, and over one
    /// where only a fixed few have.
    EqFloor {
        eq: &'static str,
        floor: &'static str,
        op: Op,
    },
    /// No filter, sorted by `field`.
    Sort {
        field: &'static str,
        descending: bool,
    },
}

impl CostShape {
    /// The stable id an allow-list entry names: `filter <field> <Op>` or
    /// `sort <field> asc|desc`.
    pub fn id(&self) -> String {
        match self {
            Self::Filter { field, op } => format!("filter {field} {op:?}"),
            Self::Pair { a, b } => format!("filter {a} Eq + {b} Eq"),
            Self::EqRange { eq, range, op } => format!("filter {eq} Eq + {range} {op:?}"),
            Self::EqFloor { eq, floor, op } => format!("filter {eq} Eq + {floor} {op:?} 0"),
            Self::Sort { field, descending } => {
                format!("sort {field} {}", if *descending { "desc" } else { "asc" })
            }
        }
    }
}

/// Every single-field cost shape of `resource`: each field × each operator
/// it pushes, then each sortable field ascending and descending.
pub fn cost_shapes(resource: &ResourceDecl) -> Vec<CostShape> {
    let mut out = Vec::new();
    for f in resource.fields {
        for op in f.ops {
            out.push(CostShape::Filter {
                field: f.name,
                op: *op,
            });
        }
    }
    for f in resource.fields.iter().filter(|f| f.sortable) {
        for descending in [false, true] {
            out.push(CostShape::Sort {
                field: f.name,
                descending,
            });
        }
    }
    out
}

/// Every two-field `$eq` combination of `resource` (fields that push `$eq`).
pub fn pair_shapes(resource: &ResourceDecl) -> Vec<CostShape> {
    let eq: Vec<&'static str> = resource
        .fields
        .iter()
        .filter(|f| f.ops.contains(&Op::Eq))
        .map(|f| f.name)
        .collect();
    let mut out = Vec::new();
    for (i, a) in eq.iter().enumerate() {
        for b in &eq[i + 1..] {
            out.push(CostShape::Pair { a, b });
        }
    }
    out
}

/// The one-sided range operators an [`CostShape::EqRange`] measures.
pub const RANGE_OPS: &[Op] = &[Op::Gt, Op::Gte, Op::Lt, Op::Lte];

/// Every `$eq` × one-sided range combination of `resource` (#4577): each
/// field that pushes `$eq` with each other non-key field that pushes a
/// range operator, per operator.
pub fn eq_range_shapes(resource: &ResourceDecl) -> Vec<CostShape> {
    let mut out = Vec::new();
    for eq in resource.fields.iter().filter(|f| f.ops.contains(&Op::Eq)) {
        for range in resource
            .fields
            .iter()
            .filter(|f| f.name != eq.name && f.ty != ColumnType::Key)
        {
            for op in RANGE_OPS.iter().filter(|op| range.ops.contains(op)) {
                out.push(CostShape::EqRange {
                    eq: eq.name,
                    range: range.name,
                    op: *op,
                });
            }
        }
    }
    out
}

/// Every `$eq` × presence floor combination of `resource` that an index seeks
/// (#5229): the planner can then read the whole group and sort it.
pub fn eq_floor_shapes(resource: &ResourceDecl) -> Vec<CostShape> {
    let mut out = Vec::new();
    for shape in eq_range_shapes(resource) {
        let CostShape::EqRange { eq, range, op } = shape else {
            continue;
        };
        if has_dense_floor(resource, range, op) && !eq_floor_sides(resource, eq, range).is_empty() {
            out.push(CostShape::EqFloor {
                eq,
                floor: range,
                op,
            });
        }
    }
    out
}

/// The `(matching, other)` values of `eq` an [`CostShape::EqFloor`] is measured
/// with: those whose group an index seeks `floor` in. A partial index serves
/// only the values of its guard, so this asks for each orientation, not once per
/// field. The one definition of which pairs and values the guards cover.
fn eq_floor_sides(resource: &ResourceDecl, eq: &str, floor: &str) -> Vec<(Cell, Cell)> {
    let (Some(e), Some(f)) = (resource.field(eq), resource.field(floor)) else {
        return Vec::new();
    };
    let mut sides: Vec<(Cell, Cell)> = guard_sides(resource, eq)
        .into_iter()
        .map(|(m, x)| (Cell::Int(m), Cell::Int(x)))
        .collect();
    if sides.is_empty() {
        sides.push((band(e.ty, false, 0), band(e.ty, true, 0)));
    }
    sides.retain(|(m, _)| {
        sought_behind_equality(resource, &[Predicate::new(eq, Op::Eq, vec![m.value()])], f)
    });
    sides
}

/// The outcome of measuring one shape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CostVerdict {
    /// Cost at `n` and `4n` non-matching rows stays within
    /// [`MAX_GROWTH_PERCENT`].
    Flat { small: u64, large: u64 },
    /// Cost grows with non-matching history.
    Grows { small: u64, large: u64 },
    /// The generic fixture cannot express the shape (the field reads an
    /// expression that is not a single table column, or the operator cannot
    /// leave `n` rows non-matching on this column).
    Unseedable(String),
}

impl CostVerdict {
    pub fn is_flat(&self) -> bool {
        matches!(self, Self::Flat { .. })
    }
}

/// One allow-listed single-field shape (see `Family::cost_gaps`).
#[derive(Clone, Copy, Debug)]
pub struct CostGap {
    pub resource: &'static str,
    /// The [`CostShape::id`].
    pub shape: &'static str,
    pub reason: &'static str,
    /// URL of the issue tracking the fix.
    pub issue: &'static str,
}

/// Non-matching rows of the small fixture (the large one holds four times
/// as many).
pub const HISTORY: usize = 250;

/// The fewest non-matching rows a shape that a sparse filter may drive is
/// measured over. Its page first tries the ordinary plan for one granule of
/// VM steps ([`trial_steps`](super::negation::trial_steps)), and only then
/// pays for the driven read. A history that fits the trial would compare a
/// read before that one step up with a read after it. A walk spends at least
/// two steps a row, so this many rows never fit.
const TRIAL_HISTORY: usize = STEP_GRANULARITY as usize / 2;
const _: () = assert!((PAGE as u64 + 1) * STEPS_PER_ROW <= STEP_GRANULARITY);

/// Why a shape could not be measured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CostError {
    /// The generic fixture cannot express the shape (see
    /// [`CostVerdict::Unseedable`]).
    Unseedable(String),
    /// Seeding or running the queries failed: a defect, never allow-listed.
    Failed(String),
}

impl From<CostError> for String {
    fn from(e: CostError) -> Self {
        match e {
            CostError::Unseedable(s) | CostError::Failed(s) => s,
        }
    }
}

fn failed(e: impl std::fmt::Display) -> CostError {
    CostError::Failed(e.to_string())
}

/// One column of the resource table.
#[derive(Clone, Debug)]
struct Column {
    name: String,
    integer: bool,
    not_null: bool,
    has_default: bool,
    /// The key, or the sole column of a UNIQUE index.
    unique: bool,
    /// A pseudo-target: an expression field seeded through its declared
    /// [`ExprSeed`] (its cells are the `1`/`0` the expression must read).
    seed: Option<ExprSeed>,
}

fn table_columns(conn: &Connection, table: &str) -> Result<Vec<Column>, ReadModelError> {
    let mut stmt =
        conn.prepare("SELECT name, type, \"notnull\", dflt_value FROM pragma_table_info(?1)")?;
    let rows = stmt.query_map([table], |r| {
        let ty: String = r.get(1)?;
        Ok(Column {
            name: r.get(0)?,
            integer: ty.to_ascii_uppercase().contains("INT"),
            not_null: r.get::<_, i64>(2)? != 0,
            has_default: r.get::<_, Option<String>>(3)?.is_some(),
            unique: false,
            seed: None,
        })
    })?;
    let mut cols: Vec<Column> = rows.collect::<Result<_, _>>()?;
    let mut uq = conn.prepare(
        "SELECT ii.name FROM pragma_index_list(?1) il, pragma_index_info(il.name) ii \
         WHERE il.\"unique\" = 1 GROUP BY il.name HAVING COUNT(*) = 1",
    )?;
    let unique: Vec<String> = uq
        .query_map([table], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    for c in &mut cols {
        c.unique = unique.contains(&c.name);
    }
    Ok(cols)
}

/// Whether a UNIQUE index of `table` covers only columns `a` and `b` (so
/// the pair of values identifies at most one row).
fn unique_together(
    conn: &Connection,
    table: &str,
    a: &str,
    b: &str,
) -> Result<bool, ReadModelError> {
    let mut stmt = conn.prepare(
        "SELECT COUNT(*) = SUM(ii.name IN (?2, ?3)) FROM pragma_index_list(?1) il, \
         pragma_index_info(il.name) ii WHERE il.\"unique\" = 1 GROUP BY il.name",
    )?;
    let rows = stmt.query_map([table, a, b], |r| r.get::<_, bool>(0))?;
    for r in rows {
        if r? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The table column a field's declared column reads: the column itself, or
/// the one table column an expression (`MAX(created_at_ms, 0)`, or
/// `IFNULL(MAX(end_ms, 0), -1)`) mentions monotonically. `None` when it reads no column or several.
fn target_column<'a>(field: &FieldDecl, columns: &'a [Column]) -> Option<&'a Column> {
    if let Some(c) = columns.iter().find(|c| c.name == field.column) {
        return Some(c);
    }
    let tokens: Vec<&str> = field
        .column
        .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
        .filter(|t| !t.is_empty())
        .collect();
    let mut hits = columns.iter().filter(|c| tokens.contains(&c.name.as_str()));
    let one = hits.next()?;
    // Only a clamp (`MAX(col, 0)`) is known to preserve the column's order
    // and equality on the non-negative values the fixture writes.
    // `IFNULL(MAX(col, 0), -1)` (#4577: a nullable column read NOT NULL,
    // absent as `-1`) reads the same on every value the fixture writes.
    let expr = field.column.trim().to_ascii_uppercase();
    let max = format!("MAX({}, 0)", one.name.to_ascii_uppercase());
    let clamp = expr == max || expr == format!("IFNULL({max}, -1)");
    (hits.next().is_none() && clamp).then_some(one)
}

/// The value the fixture writes into the target column of row `i`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Cell {
    Null,
    Int(i64),
    Text(String),
    /// No fixture value: [`seed`] writes its distinct per-row filler.
    Filler,
}

impl Cell {
    fn value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Int(i) => Value::Int(*i),
            Self::Text(s) => Value::Text(s.clone()),
            Self::Filler => Value::Null,
        }
    }
}

/// A seeded fixture: the target cells of the matching and the non-matching
/// rows, and the predicate (if any) that selects exactly the matching ones.
struct Plan {
    matching: Vec<Cell>,
    non_matching: Vec<Cell>,
    predicate: Option<Predicate>,
    /// The matching set itself grows, so the count is the capped one.
    dense: bool,
}

/// A fixture over one or more target columns: per row, one cell per target.
struct Fixture {
    targets: Vec<Column>,
    rows: Vec<Vec<Cell>>,
    predicates: Vec<Predicate>,
    /// See [`Plan::dense`].
    dense: bool,
}

/// The stored codes of a field the guards partition (#3978): the matching
/// code (the first guard's first value) and every history code the fixture
/// measures against it, one fixture variant each. The history codes are, in
/// order and deduplicated: another guard's first value (history outside the
/// matching guard's partial index), another value of the matching guard
/// (non-matching rows *inside* that partial index), and a value no guard
/// covers (the other side of a single-guard field such as a boolean). A
/// `sole` guard does not count as covering: it serves that other side.
fn guard_codes(resource: &ResourceDecl, field: &str) -> Option<(i64, Vec<i64>)> {
    let guarded: Vec<&super::field::LiteralGuard> = resource
        .guards
        .iter()
        .filter(|g| g.field == field && !g.sole)
        .collect();
    let first = guarded.first()?;
    let m = *first.values.first()?;
    let mut history = Vec::new();
    for g in guarded.iter().skip(1) {
        if let Some(x) = g.values.iter().find(|v| **v != m) {
            history.push(*x);
            break;
        }
    }
    if let Some(x) = first.values.iter().find(|v| **v != m) {
        history.push(*x);
    }
    let covered = |v: i64| guarded.iter().any(|g| g.values.contains(&v));
    let mut outside = 0i64;
    while covered(outside) {
        outside = outside.saturating_add(1);
    }
    history.push(outside);
    let mut seen = Vec::new();
    for x in history {
        if x != m && !seen.contains(&x) {
            seen.push(x);
        }
    }
    Some((m, seen))
}

/// Every `(matching, history)` orientation of a guarded field's codes: each
/// history code of [`guard_codes`] against the guard's code, then the same
/// pairs swapped, so a query matching the uncovered side (`= 0` of an
/// `IN (1)` guard, which cannot use the guard's partial indexes) is measured
/// too. The one definition every guarded fixture picks its codes from. Empty
/// for an unguarded field.
pub(crate) fn guard_sides(resource: &ResourceDecl, field: &str) -> Vec<(i64, i64)> {
    let Some((m, history)) = guard_codes(resource, field) else {
        return Vec::new();
    };
    let forward = history.iter().map(|x| (m, *x));
    forward.chain(history.iter().map(|x| (*x, m))).collect()
}

/// The presence floor `field op 0` the gateway writes for `$exists: true`,
/// when `op` is the one it uses: `> 0` over an absent value stored as `0`,
/// `>= 0` over a NULL the column reads as a negative sentinel
/// (`IFNULL(.., -1)`, #4577). Returns the stored absent cell. The compiler
/// plans bounds `<= 0` without the selective range hint (#3983), so this plan
/// gets its own fixture: fixed present rows over growing absent history.
fn presence_floor(resource: &ResourceDecl, field: &str, op: Op) -> Option<Cell> {
    if !zero_floor_field(resource, field) {
        return None;
    }
    let sentinel = resource
        .field(field)
        .is_some_and(|f| f.column.starts_with("IFNULL("));
    match op {
        Op::Gt => Some(Cell::Int(0)),
        Op::Gte if sentinel => Some(Cell::Null),
        _ => None,
    }
}

/// How many fixture variants `shape` is measured over: one per orientation
/// of a guarded `$eq` side ([`guard_sides`]; a pair crosses both sides'),
/// plus a dense one for a negation ([`dense_negation`]), up to two more for a
/// range that can be a presence floor (sparse, [`presence_floor`], and dense,
/// [`dense_floor`]), two for a sort (distinct values, then two growing tie
/// groups), one otherwise. A shape is flat only when every variant is.
pub fn variant_count(resource: &ResourceDecl, shape: &CostShape) -> usize {
    match *shape {
        // An expression field: each of `1` and `0` as the matching side.
        CostShape::Filter { field, .. } if resource.seed(field).is_some() => 2,
        CostShape::Sort { .. } => 2,
        CostShape::Filter {
            field,
            op: Op::Eq | Op::In,
        } => guard_sides(resource, field).len().max(1),
        // A negation is also measured over a growing matching set
        // ([`dense_negation`]).
        CostShape::Filter {
            field,
            op: Op::Neq | Op::NotIn,
        } => guard_sides(resource, field).len().max(1).saturating_add(1),
        CostShape::Filter { field, op } => {
            let sparse = presence_floor(resource, field, op).is_some();
            let dense = has_dense_floor(resource, field, op);
            1 + usize::from(sparse) + usize::from(dense)
        }
        // A seeded side is measured with each of `1` and `0` as its
        // matching value, crossed with every guard variant.
        CostShape::Pair { a, b } => {
            let n = |f| guard_sides(resource, f).len().max(1);
            let sides = if pair_seeded(resource, a, b) { 2 } else { 1 };
            n(a).saturating_mul(n(b)).saturating_mul(sides)
        }
        CostShape::EqRange { eq, .. } => {
            let n = guard_sides(resource, eq).len().max(1);
            let sides = if resource.seed(eq).is_some() { 2 } else { 1 };
            n.saturating_mul(sides)
        }
        CostShape::EqFloor { eq, floor, op } => {
            let n = eq_floor_sides(resource, eq, floor).len();
            let sparse = presence_floor(resource, floor, op).is_some();
            n.saturating_mul(1 + usize::from(sparse))
        }
    }
}

/// Whether either field of a pair is an expression seeded through an
/// [`ExprSeed`] (its fixture variants double: matching `1`, then `0`).
fn pair_seeded(resource: &ResourceDecl, a: &str, b: &str) -> bool {
    resource.seed(a).is_some() || resource.seed(b).is_some()
}

/// Whether a `>` filter on `field` is also measured as a zero floor:
/// an integer, non-key field (a key range is planned unsigned, never as a
/// floor).
fn zero_floor_field(resource: &ResourceDecl, field: &str) -> bool {
    resource
        .field(field)
        .is_some_and(|f| !matches!(f.ty, ColumnType::Text | ColumnType::Key))
}

/// Whether `field op 0` is planned as a presence floor, and so also measured
/// over a growing matching set ([`dense_floor`]). `>= 0` is one on every
/// integer field, not only where the gateway writes it for `$exists: true`. A
/// `$like` prefix is planned the same way (#4208).
fn has_dense_floor(resource: &ResourceDecl, field: &str, op: Op) -> bool {
    if op == Op::Like {
        return resource
            .field(field)
            .is_some_and(|f| f.ops.contains(&Op::Like));
    }
    zero_floor_field(resource, field)
        && resource
            .field(field)
            .is_some_and(|f| f.ops.contains(&op) && is_presence_floor(f, &floor(f.name, op)))
}

/// The predicate `field op 0`, or the `$like` of every high [`band`] value.
fn floor(field: &str, op: Op) -> Predicate {
    let value = match op {
        Op::Like => Value::Text("m*".into()),
        _ => Value::Int(0),
    };
    Predicate::new(field, op, vec![value])
}

/// The fixture of a [`CostShape::Pair`].
#[allow(clippy::too_many_arguments, reason = "one fixture's inputs")]
fn pair_fixture(
    resource: &ResourceDecl,
    joint_unique: bool,
    a: &FieldDecl,
    b: &FieldDecl,
    ta: Column,
    tb: Column,
    n: usize,
    variant: usize,
) -> Result<Fixture, CostError> {
    if ta.name == tb.name {
        return Err(CostError::Unseedable(
            "both fields read the same column".into(),
        ));
    }
    // A seeded side alternates its matching value: odd variants match `0`
    // (the false side, e.g. `suspended = 0`), even ones `1`.
    let seeded = ta.seed.is_some() || tb.seed.is_some();
    let (variant, false_side) = if seeded {
        (variant / 2, variant % 2 == 1)
    } else {
        (variant, false)
    };
    // Every orientation of `a` crossed with every orientation of `b`.
    let a_sides = guard_sides(resource, a.name).len().max(1);
    let (va, vb) = (variant % a_sides, variant / a_sides);
    // (matching cell, non-matching cell of row i) for one field.
    let side = |f: &FieldDecl, t: &Column, variant: usize| -> (Cell, Box<dyn Fn(usize) -> Cell>) {
        if t.seed.is_some() {
            let (m, x) = if false_side { (0, 1) } else { (1, 0) };
            return (Cell::Int(m), Box::new(move |_| Cell::Int(x)));
        }
        if let Some(&(m, x)) = guard_sides(resource, f.name).get(variant) {
            return (Cell::Int(m), Box::new(move |_| Cell::Int(x)));
        }
        let ty = f.ty;
        if t.unique || joint_unique {
            (band(ty, false, 0), Box::new(move |i| band(ty, true, i)))
        } else {
            (band(ty, false, 0), Box::new(move |_| band(ty, true, 0)))
        }
    };
    let (ma, xa) = side(a, &ta, va);
    let (mb, xb) = side(b, &tb, vb);
    let matching = if ta.unique || tb.unique || joint_unique {
        1
    } else {
        MATCHING
    };
    let mut rows: Vec<Vec<Cell>> = (0..matching)
        .map(|_| vec![ma.clone(), mb.clone()])
        .collect();
    // False side of a latest-in-group seed grouped by the other field's
    // column (e.g. `processDefinitionId = p AND isLatestVersion = 0`): a
    // group holds exactly one latest row, so the matching group gets one
    // latest (non-matching) row, and every history row is the latest of
    // its own distinct group.
    let grouped_by = |t: &Column, o: &Column| matches!(t.seed, Some(ExprSeed::LatestInGroup { group, .. }) if group == o.name);
    if false_side && (grouped_by(&tb, &ta) || grouped_by(&ta, &tb)) {
        let b_is_seed = grouped_by(&tb, &ta);
        let ga = |g: Cell, l: Cell| if b_is_seed { vec![g, l] } else { vec![l, g] };
        let mg = if b_is_seed { &ma } else { &mb };
        let distinct = |i: usize| -> Cell {
            let ty = if b_is_seed { a.ty } else { b.ty };
            band(ty, true, i)
        };
        rows.push(ga(mg.clone(), Cell::Int(1)));
        for i in 0..n {
            rows.push(ga(distinct(i), Cell::Int(1)));
        }
    } else {
        for i in 0..n {
            // A unique column can never repeat the matching value.
            // Both unique: neither matching value can be reused, so every
            // history row is distinct on both sides.
            if ta.unique && tb.unique {
                rows.push(vec![xa(i), xb(i)]);
                continue;
            }
            let keep_a = i % 2 == 0 && !ta.unique || tb.unique;
            rows.push(if keep_a {
                vec![ma.clone(), xb(i)]
            } else {
                vec![xa(i), mb.clone()]
            });
        }
    }
    let predicates = vec![
        Predicate::new(a.name, Op::Eq, vec![ma.value()]),
        Predicate::new(b.name, Op::Eq, vec![mb.value()]),
    ];
    Ok(Fixture {
        targets: vec![ta, tb],
        rows,
        predicates,
        dense: false,
    })
}

/// The fixture of a [`CostShape::EqRange`]: `MATCHING` rows carry the `$eq`
/// value and an in-range value; the history alternates rows carrying only
/// the `$eq` value (out of range) and rows carrying only an in-range value.
#[allow(clippy::too_many_arguments, reason = "one fixture's inputs")]
fn eq_range_fixture(
    resource: &ResourceDecl,
    eq: &FieldDecl,
    te: Column,
    tr: Column,
    range: &'static str,
    op: Op,
    n: usize,
    variant: usize,
) -> Result<Fixture, CostError> {
    if te.name == tr.name {
        return Err(CostError::Unseedable(
            "both fields read the same column".into(),
        ));
    }
    if tr.unique || tr.seed.is_some() {
        return Err(CostError::Unseedable(
            "the range side cannot repeat its in-range values".into(),
        ));
    }
    let plan = shape_plan(resource, &CostShape::Filter { field: range, op }, &tr, n, 0)?;
    let in_range = |i: usize| -> Cell {
        plan.matching
            .get(i % plan.matching.len().max(1))
            .cloned()
            .unwrap_or(Cell::Filler)
    };
    let (variant, false_side) = if te.seed.is_some() {
        (variant / 2, variant % 2 == 1)
    } else {
        (variant, false)
    };
    let (me, xe): (Cell, Box<dyn Fn(usize) -> Cell>) = if te.seed.is_some() {
        let (m, x) = if false_side { (0, 1) } else { (1, 0) };
        (Cell::Int(m), Box::new(move |_| Cell::Int(x)))
    } else if let Some(&(m, x)) = guard_sides(resource, eq.name).get(variant) {
        (Cell::Int(m), Box::new(move |_| Cell::Int(x)))
    } else {
        let ty = eq.ty;
        if te.unique {
            (band(ty, false, 0), Box::new(move |i| band(ty, true, i)))
        } else {
            (band(ty, false, 0), Box::new(move |_| band(ty, true, 0)))
        }
    };
    let matching = if te.unique { 1 } else { MATCHING };
    let mut rows: Vec<Vec<Cell>> = (0..matching)
        .map(|i| vec![me.clone(), in_range(i)])
        .collect();
    for i in 0..n {
        // A unique `$eq` column can never repeat its matching value.
        let out_of_range = plan.non_matching.get(i).cloned().unwrap_or(Cell::Filler);
        rows.push(if i % 2 == 0 && !te.unique {
            vec![me.clone(), out_of_range]
        } else {
            vec![xe(i), in_range(i)]
        });
    }
    let mut predicates = vec![Predicate::new(eq.name, Op::Eq, vec![me.value()])];
    predicates.extend(plan.predicate);
    Ok(Fixture {
        targets: vec![te, tr],
        rows,
        predicates,
        dense: false,
    })
}

/// The fixture of a [`CostShape::EqFloor`]. Even variants are dense, odd ones
/// sparse, for each of [`eq_floor_sides`]. Half of the history
/// has lower keys than the matches and half has higher ones, so neither page
/// direction starts at a match.
#[allow(clippy::too_many_arguments, reason = "one fixture's inputs")]
fn eq_floor_fixture(
    resource: &ResourceDecl,
    eq: &FieldDecl,
    te: Column,
    ff: &FieldDecl,
    tf: Column,
    op: Op,
    n: usize,
    variant: usize,
) -> Result<Fixture, CostError> {
    if te.name == tf.name || te.unique || tf.unique || te.seed.is_some() || tf.seed.is_some() {
        return Err(CostError::Unseedable(
            "the rows of a group cannot be written column by column".into(),
        ));
    }
    let absent = presence_floor(resource, ff.name, op);
    let (side, sparse) = match absent {
        Some(_) => (variant / 2, variant % 2 == 1),
        None => (variant, false),
    };
    let (group, other) = eq_floor_sides(resource, eq.name, ff.name)
        .into_iter()
        .nth(side)
        .ok_or_else(|| failed("no index seeks this side of the floor"))?;
    let matches = if sparse {
        MATCHING
    } else {
        n.saturating_add(DENSE_BASE)
    };
    // Values fall as keys rise, as in [`dense_floor`].
    let matching = (0..matches)
        .rev()
        .map(|i| vec![group.clone(), band(ff.ty, false, i)]);
    // Rows of another group that have a value, so the floor on its own matches
    // many, and in a sparse group its rows without one.
    let history: Vec<Vec<Cell>> = (0..n)
        .flat_map(|i| {
            let outside = vec![other.clone(), band(ff.ty, false, i)];
            let unset = absent
                .clone()
                .filter(|_| sparse)
                .map(|a| vec![group.clone(), a]);
            std::iter::once(outside).chain(unset)
        })
        .collect();
    let (before, after) = history.split_at(history.len() / 2);
    let rows = before
        .iter()
        .cloned()
        .chain(matching)
        .chain(after.iter().cloned())
        .collect();
    Ok(Fixture {
        targets: vec![te, tf],
        rows,
        predicates: vec![
            Predicate::new(eq.name, Op::Eq, vec![group.value()]),
            floor(ff.name, op),
        ],
        dense: !sparse,
    })
}

/// Value of the "low" (`lo = true`) or "high" band at position `i`. Integer
/// bands are disjoint and ordered (low < high); text bands are `m…` (high)
/// and `a…` (low), so `m*` matches only the high band.
fn band(ty: ColumnType, lo: bool, i: usize) -> Cell {
    let i = i64::try_from(i).unwrap_or(i64::MAX);
    match (ty, lo) {
        (ColumnType::Text, true) => Cell::Text(format!("a{i:08}")),
        (ColumnType::Text, false) => Cell::Text(format!("m{i:08}")),
        (_, true) => Cell::Int(1 + i),
        (_, false) => Cell::Int(1_000_000_000 + i),
    }
}

/// Matching rows the dense fixture holds besides those asked for, so its
/// smallest run already exceeds [`SPARSE_ROWS`].
const DENSE_BASE: usize = SPARSE_ROWS as usize;

/// Rows a dense fixture's capped count may count.
const DENSE_COUNT_CAP: u64 = 500;
const _: () = assert!(DENSE_COUNT_CAP < SPARSE_ROWS);

/// The dense fixture of a negated filter (#4180): a growing set of matches
/// and a fixed excluded one. The page must stop at its `LIMIT` instead of
/// sorting the matches, and the capped count at its cap. It is the only
/// fixture a unique column has: at most one row can fail `!=`, so the
/// matching set is the table and an exact count is O(table) by definition.
fn dense_negation(resource: &ResourceDecl, f: &FieldDecl, op: Op, unique: bool, n: usize) -> Plan {
    let n = n.saturating_add(DENSE_BASE);
    let excluded = if unique { 1 } else { MATCHING };
    let (hit, miss) = match guard_sides(resource, f.name).first() {
        Some(&(m, x)) => (Cell::Int(m), Cell::Int(x)),
        None => (band(f.ty, false, 0), band(f.ty, true, 0)),
    };
    let value = miss.value();
    Plan {
        matching: (0..n)
            .map(|i| {
                if unique {
                    band(f.ty, false, i)
                } else {
                    hit.clone()
                }
            })
            .collect(),
        non_matching: vec![miss; excluded],
        predicate: Some(Predicate::new(f.name, op, vec![value])),
        dense: true,
    }
}

/// The dense fixture of a presence floor (#5108): every row has a value and
/// the set grows, as on a store whose rows nearly all carry the field. The
/// page must stop at its `LIMIT` instead of sorting the matches, and the
/// capped count at its cap. Values fall as keys rise, so reading the range in
/// its own order never happens to give the page.
fn dense_floor(f: &FieldDecl, op: Op, n: usize) -> Plan {
    let n = n.saturating_add(DENSE_BASE);
    Plan {
        matching: (0..n).rev().map(|i| band(f.ty, false, i)).collect(),
        non_matching: Vec::new(),
        predicate: Some(floor(f.name, op)),
        dense: true,
    }
}

fn shape_plan(
    resource: &ResourceDecl,
    shape: &CostShape,
    target: &Column,
    n: usize,
    variant: usize,
) -> Result<Plan, CostError> {
    let (field, op) = match *shape {
        CostShape::Pair { .. } | CostShape::EqRange { .. } | CostShape::EqFloor { .. } => {
            return Err(failed("a pair has its own fixture"));
        }
        CostShape::Sort { .. } if target.seed.is_some() => {
            return Err(CostError::Unseedable(
                "an expression field is not sortable".into(),
            ));
        }
        CostShape::Sort { .. } => {
            // Every row is a candidate; the page must stop at its LIMIT.
            // Variant 0 writes distinct values; variant 1 (a non-unique
            // column only) two values, so each tie group grows with `n` and
            // an index that cannot order the ties must sort a whole group.
            let ty = sort_ty(resource, shape);
            let tied = variant == 1 && !target.unique;
            return Ok(Plan {
                matching: Vec::new(),
                non_matching: (0..n)
                    .map(|i| band(ty, i % 2 == 0, if tied { 0 } else { i }))
                    .collect(),
                predicate: None,
                dense: false,
            });
        }
        CostShape::Filter { field, op } => (field, op),
    };
    let f = resource
        .field(field)
        .ok_or_else(|| failed("undeclared field"))?;
    let unique = target.unique;
    let ty = f.ty;
    // An expression field (#4181): variant 0 matches the rows reading `1`
    // over history reading `0`, variant 1 the reverse.
    if target.seed.is_some() {
        if !matches!(op, Op::Eq | Op::In) {
            return Err(CostError::Unseedable(format!(
                "an expression field is seeded for `$eq`/`$in` only, not {op:?}"
            )));
        }
        let m = i64::from(variant == 0);
        return Ok(Plan {
            matching: (0..MATCHING).map(|_| Cell::Int(m)).collect(),
            non_matching: (0..n).map(|_| Cell::Int(1 - m)).collect(),
            predicate: Some(Predicate::new(field, op, vec![Value::Int(m)])),
            dense: false,
        });
    }
    if matches!(op, Op::Neq | Op::NotIn)
        && (unique || variant.saturating_add(1) == variant_count(resource, shape))
    {
        return Ok(dense_negation(resource, f, op, unique, n));
    }
    // A field with literal guards (#3978) is only ever filtered on the
    // stored codes the guards partition, one orientation per variant.
    if matches!(op, Op::Eq | Op::In | Op::Neq | Op::NotIn)
        && let Some(&(m, x)) = guard_sides(resource, f.name).get(variant)
    {
        // `=`/`IN` name the matching code, `!=`/`NOT IN` the history's.
        let pick = if matches!(op, Op::Eq | Op::In) { m } else { x };
        return Ok(Plan {
            matching: (0..MATCHING).map(|_| Cell::Int(m)).collect(),
            non_matching: (0..n).map(|_| Cell::Int(x)).collect(),
            predicate: Some(Predicate::new(field, op, vec![Value::Int(pick)])),
            dense: false,
        });
    }
    // The last variant of a range that can be a floor: growing matches.
    if has_dense_floor(resource, field, op)
        && variant.saturating_add(1) == variant_count(resource, shape)
    {
        return Ok(dense_floor(f, op, n));
    }
    // The presence-floor variant: fixed present matches over growing absent
    // history (`$exists: true`).
    if variant == 1
        && let Some(absent) = presence_floor(resource, field, op)
    {
        return Ok(Plan {
            matching: (0..MATCHING).map(|i| band(ty, false, i)).collect(),
            non_matching: (0..n).map(|_| absent.clone()).collect(),
            predicate: Some(floor(field, op)),
            dense: false,
        });
    }
    let same = |lo: bool, k: usize| -> Vec<Cell> {
        if unique {
            (0..k).map(|i| band(ty, lo, i)).collect()
        } else {
            (0..k).map(|_| band(ty, lo, 0)).collect()
        }
    };
    let hi = |i| band(ty, false, i).value();
    let lo = |i| band(ty, true, i).value();
    let (matching, non_matching, values) = match op {
        Op::Eq if unique => (same(false, 1), same(true, n), vec![hi(0)]),
        Op::In if unique => (same(false, 2), same(true, n), vec![hi(0), hi(1)]),
        Op::Eq => (same(false, MATCHING), same(true, n), vec![hi(0)]),
        // A second value no row carries, so the IN list is a real list.
        Op::In => (
            same(false, MATCHING),
            same(true, n),
            vec![hi(0), hi(MATCHING + 1)],
        ),
        Op::Neq | Op::NotIn => (same(false, MATCHING), same(true, n), vec![lo(0)]),
        // Low band below the threshold, high band above it.
        Op::Gt | Op::Gte => {
            let m: Vec<Cell> = (0..MATCHING).map(|i| band(ty, false, i)).collect();
            let nm: Vec<Cell> = (0..n).map(|i| band(ty, true, i)).collect();
            (m, nm, vec![hi(0)])
        }
        Op::Lt | Op::Lte => {
            let m: Vec<Cell> = (0..MATCHING).map(|i| band(ty, true, i)).collect();
            let nm: Vec<Cell> = (0..n).map(|i| band(ty, false, i)).collect();
            (m, nm, vec![hi(0)])
        }
        Op::Like => (
            (0..MATCHING).map(|i| band(ty, false, i)).collect(),
            (0..n).map(|i| band(ty, true, i)).collect(),
            vec![Value::Text("m*".into())],
        ),
        Op::IsNull | Op::IsNotNull if target.not_null || unique => {
            return Err(CostError::Unseedable("the column is NOT NULL".into()));
        }
        Op::IsNull => (
            (0..MATCHING).map(|_| Cell::Null).collect(),
            same(true, n),
            Vec::new(),
        ),
        Op::IsNotNull => (
            same(false, MATCHING),
            (0..n).map(|_| Cell::Null).collect(),
            Vec::new(),
        ),
    };
    // `Gt`/`Lt` exclude the boundary value itself: move it past the band.
    let values = match op {
        Op::Gt => vec![lo(n)],
        Op::Gte => vec![hi(0)],
        Op::Lt => vec![hi(0)],
        Op::Lte => vec![lo(MATCHING)],
        _ => values,
    };
    // A prefix-guarded field (#4363) is indexed on its first `len`
    // characters only: every row shares that prefix, so the measured work is
    // the collision scan a prefix seek still owes before its LIMIT.
    let (matching, non_matching, values) =
        match resource.prefix_guards.iter().find(|g| g.field == f.name) {
            Some(g) => {
                let pad = "p".repeat(usize::try_from(g.len).unwrap_or(0));
                let cell = |c: Cell| match c {
                    Cell::Text(t) => Cell::Text(format!("{pad}{t}")),
                    c => c,
                };
                let value = |v: Value| match v {
                    Value::Text(t) => Value::Text(format!("{pad}{t}")),
                    v => v,
                };
                (
                    matching.into_iter().map(cell).collect(),
                    non_matching.into_iter().map(cell).collect(),
                    values.into_iter().map(value).collect(),
                )
            }
            None => (matching, non_matching, values),
        };
    Ok(Plan {
        matching,
        non_matching,
        predicate: Some(Predicate::new(field, op, values)),
        dense: false,
    })
}

fn sort_ty(resource: &ResourceDecl, shape: &CostShape) -> ColumnType {
    let name = match shape {
        CostShape::Sort { field, .. } | CostShape::Filter { field, .. } => *field,
        CostShape::Pair { a, .. } => *a,
        CostShape::EqRange { eq, .. } | CostShape::EqFloor { eq, .. } => *eq,
    };
    resource.field(name).map_or(ColumnType::Integer, |f| f.ty)
}

/// A seeded expression and the value each fixture row must read from it.
type SeedCheck = (String, Vec<i64>);

/// Replaces every expression pseudo-target of `fixture` by the table
/// columns its [`ExprSeed`] writes, so each row's expression reads the
/// `1`/`0` its pseudo-cell asked for. Returns the rewritten fixture and, per
/// seeded expression, the exact value every row (sentinels included) must
/// read, in row order (checked row by row after seeding, NULL-aware).
fn expand_seeds(
    columns: &[Column],
    mut fixture: Fixture,
) -> Result<(Fixture, Vec<SeedCheck>), CostError> {
    let mut checks = Vec::new();
    while let Some(k) = fixture.targets.iter().position(|t| t.seed.is_some()) {
        let pseudo = fixture.targets.remove(k);
        let mut flags = Vec::with_capacity(fixture.rows.len());
        for row in &mut fixture.rows {
            if k >= row.len() {
                return Err(failed("a fixture row is missing a target cell"));
            }
            flags.push(row.remove(k) == Cell::Int(1));
        }
        let column = |name: &str| -> Result<Column, CostError> {
            columns
                .iter()
                .find(|c| c.name == name)
                .cloned()
                .ok_or_else(|| failed(format!("seed column `{name}` is not in the table")))
        };
        let width = fixture.targets.len();
        let at = |targets: &[Column], name: &str| targets.iter().position(|t| t.name == name);
        match pseudo.seed {
            None => return Err(failed("not a seeded target")),
            Some(ExprSeed::NotNull { column: name }) => {
                let c = column(name)?;
                if c.not_null || at(&fixture.targets, name).is_some() {
                    return Err(CostError::Unseedable(format!(
                        "`{name}` is NOT NULL or written by another field"
                    )));
                }
                fixture.targets.push(c);
                for (row, flag) in fixture.rows.iter_mut().zip(&flags) {
                    row.push(if *flag { Cell::Int(1) } else { Cell::Null });
                }
            }
            Some(ExprSeed::LatestInGroup { group, version }) => {
                let (g, v) = (column(group)?, column(version)?);
                seed_latest(&mut fixture, width, &flags, g, v)?;
            }
        }
        // Rows a seed appended (sentinels) hold their group's latest version.
        let mut want: Vec<i64> = flags.iter().map(|f| i64::from(*f)).collect();
        want.resize(fixture.rows.len(), 1);
        checks.push((pseudo.name, want));
    }
    Ok((fixture, checks))
}

/// Writes the `group`/`version` columns so exactly the `flags` rows hold
/// their group's greatest version, adding a sentinel row (all other cells
/// filler) above any non-latest row that has no latest row in its group.
fn seed_latest(
    fixture: &mut Fixture,
    width: usize,
    flags: &[bool],
    g: Column,
    v: Column,
) -> Result<(), CostError> {
    let at = |name: &str| fixture.targets.iter().position(|t| t.name == name);
    let int =
        |i: usize, base: i64| Cell::Int(base.saturating_add(i64::try_from(i).unwrap_or(i64::MAX)));
    match (at(&g.name), at(&v.name)) {
        (Some(_), Some(_)) => Err(CostError::Unseedable(
            "both the group and the version column are written by other fields".into(),
        )),
        // The group is the other field's column: within a group, the one
        // latest row gets a version above every non-latest row's.
        (Some(gk), None) => {
            fixture.targets.push(v);
            for (i, (row, flag)) in fixture.rows.iter_mut().zip(flags).enumerate() {
                row.push(int(i, if *flag { 1_000_000_000 } else { 1 }));
            }
            let mut groups: Vec<(Cell, usize, usize)> = Vec::new();
            for (row, flag) in fixture.rows.iter().zip(flags) {
                let cell = row.get(gk).cloned().unwrap_or(Cell::Null);
                let e = match groups.iter_mut().find(|(c, _, _)| *c == cell) {
                    Some(e) => e,
                    None => {
                        groups.push((cell, 0, 0));
                        groups
                            .last_mut()
                            .ok_or_else(|| failed("empty group list"))?
                    }
                };
                if *flag {
                    e.1 += 1;
                } else {
                    e.2 += 1;
                }
            }
            if groups
                .iter()
                .any(|(c, l, o)| *c == Cell::Null || *l > 1 || (*o > 0 && *l == 0))
            {
                return Err(CostError::Unseedable(
                    "the fixture's groups cannot hold exactly one latest row each".into(),
                ));
            }
            Ok(())
        }
        // Free groups: every latest row its own group; non-latest rows share
        // one group below a single sentinel, or (the version written by the
        // other field) each its own group below its own sentinel.
        (None, vk) => {
            let g_int = g.integer;
            let text = |s: String, i: usize| {
                if g_int {
                    int(i, 7_000_000_000)
                } else {
                    Cell::Text(format!("{s}{i:08}"))
                }
            };
            let pinned = |row: &Vec<Cell>| match vk.and_then(|k| row.get(k)) {
                Some(Cell::Int(x)) => Ok(Some(*x)),
                None => Ok(None),
                Some(_) => Err(CostError::Unseedable("a non-integer version".into())),
            };
            let shared = vk.is_none();
            fixture.targets.push(g);
            if shared {
                fixture.targets.push(v);
            }
            let mut sentinels = Vec::new();
            let rows = fixture.rows.len();
            for (i, (row, flag)) in fixture.rows.iter_mut().zip(flags).enumerate() {
                let version = pinned(row)?;
                if *flag {
                    row.push(text("g".into(), i));
                    if shared {
                        row.push(Cell::Int(1));
                    }
                } else if shared {
                    row.push(text("z".into(), 0));
                    row.push(int(i, 1));
                } else {
                    let x = version.ok_or_else(|| failed("missing pinned version"))?;
                    row.push(text("z".into(), i.saturating_add(1)));
                    let mut s = vec![Cell::Filler; width];
                    if let Some(c) = vk.and_then(|k| s.get_mut(k)) {
                        *c = Cell::Int(x.saturating_add(1));
                    }
                    s.push(text("z".into(), i.saturating_add(1)));
                    sentinels.push(s);
                }
            }
            if shared && flags.iter().any(|f| !*f) {
                let mut s = vec![Cell::Filler; width];
                s.push(text("z".into(), 0));
                s.push(int(rows, 2_000_000_000));
                sentinels.push(s);
            }
            fixture.rows.extend(sentinels);
            Ok(())
        }
    }
}

/// Inserts the fixture rows: matching first, then non-matching, each with a
/// distinct key (unless the target is the key) and a distinct value in every
/// other `NOT NULL` column without a default.
fn seed(
    conn: &Connection,
    resource: &ResourceDecl,
    columns: &[Column],
    fixture: &Fixture,
) -> Result<Vec<i64>, CostError> {
    let explicit: Vec<&Column> = columns
        .iter()
        .filter(|c| {
            fixture.targets.iter().any(|t| t.name == c.name)
                || (resource.key_column != ROWID && c.name == resource.key_column)
                || (c.not_null && !c.has_default)
        })
        .collect();
    let names: Vec<String> = explicit.iter().map(|c| format!("\"{}\"", c.name)).collect();
    let marks = vec!["?"; explicit.len()].join(", ");
    let sql = format!(
        "INSERT INTO \"{}\" ({}) VALUES ({marks})",
        resource.table,
        names.join(", ")
    );
    let mut stmt = conn.prepare(&sql).map_err(failed)?;
    let mut rowids = Vec::with_capacity(fixture.rows.len());
    for (i, cells) in fixture.rows.iter().enumerate() {
        let row: Vec<Value> = explicit
            .iter()
            .map(|c| {
                let at = fixture.targets.iter().position(|t| t.name == c.name);
                if let Some(cell) = at
                    .and_then(|k| cells.get(k))
                    .filter(|c| **c != Cell::Filler)
                {
                    cell.value()
                } else {
                    let i = i64::try_from(i).unwrap_or(i64::MAX);
                    // Keys well clear of the bands a key target uses.
                    if c.integer {
                        Value::Int(5_000_000_000 + i)
                    } else if c.name.ends_with("_json") {
                        Value::Text("{}".into())
                    } else {
                        Value::Text(format!("v{i:08}"))
                    }
                }
            })
            .collect();
        stmt.execute(rusqlite::params_from_iter(row.iter()))
            .map_err(|e| failed(format!("seeding {}: {e}", resource.table)))?;
        rowids.push(conn.last_insert_rowid());
    }
    Ok(rowids)
}

/// Checks that every seeded row reads exactly the value its seed wrote for
/// `expr` (a NULL where `0` is due is drift too), so a count-preserving
/// drift such as `MAX` swapped for `MIN` cannot mismeasure silently.
fn check_seeded(
    conn: &Connection,
    resource: &ResourceDecl,
    expr: &str,
    rowids: &[i64],
    want: &[i64],
) -> Result<(), CostError> {
    if rowids.len() != want.len() {
        return Err(failed(format!(
            "the seed of `{expr}` covers {} rows, the fixture wrote {}",
            want.len(),
            rowids.len()
        )));
    }
    let sql = format!(
        "SELECT ({expr}) IS ?1 FROM \"{}\" WHERE rowid = ?2",
        resource.table
    );
    let mut stmt = conn.prepare(&sql).map_err(failed)?;
    for (row, (id, w)) in rowids.iter().zip(want).enumerate() {
        let ok: i64 = stmt.query_row([*w, *id], |r| r.get(0)).map_err(failed)?;
        if ok != 1 {
            return Err(failed(format!(
                "the seed of `{expr}` wrote {w} in fixture row {row}, the expression reads otherwise"
            )));
        }
    }
    Ok(())
}

/// VM steps of `shape` over a store holding its matching set plus `n`
/// non-matching rows: the first page in both directions, plus the count
/// query for a filter. Runs inside a transaction on `conn` that it rolls
/// back, so `conn` (an empty store with the declared indexes) is left as it
/// was and the next shape starts from the same empty table.
pub fn shape_cost(
    conn: &Connection,
    resource: &ResourceDecl,
    shape: &CostShape,
    n: usize,
    variant: usize,
) -> Result<u64, CostError> {
    shape_cost_window(conn, resource, shape, n, variant, PAGE)
}

/// [`shape_cost`] with the page reading `window` rows instead of [`PAGE`].
/// An offset page is served by reading `from + limit` keys and dropping the
/// first `from` (#3984), so its deepest allowed read is
/// [`MAX_RESULT_WINDOW`](super::MAX_RESULT_WINDOW) rows.
pub fn shape_cost_window(
    conn: &Connection,
    resource: &ResourceDecl,
    shape: &CostShape,
    n: usize,
    variant: usize,
    window: usize,
) -> Result<u64, CostError> {
    let tx = conn.unchecked_transaction().map_err(failed)?;
    let out = (|| -> Result<u64, CostError> {
        let conn: &Connection = &tx;
        let columns = table_columns(conn, resource.table).map_err(failed)?;
        let target_of = |name: &str| -> Result<(&'static FieldDecl, Column), CostError> {
            let f = resource
                .field(name)
                .ok_or_else(|| failed("undeclared field"))?;
            if let Some(seed) = resource.seed(name) {
                return Ok((
                    f,
                    Column {
                        name: f.column.into(),
                        integer: true,
                        not_null: true,
                        has_default: false,
                        unique: false,
                        seed: Some(seed),
                    },
                ));
            }
            let mut t = target_column(f, &columns)
                .ok_or_else(|| {
                    CostError::Unseedable(format!("`{}` is not a single table column", f.column))
                })?
                .clone();
            t.unique |= t.name == resource.key_column;
            Ok((f, t))
        };
        let fixture = match shape {
            CostShape::Pair { a, b } => {
                let (fa, ta) = target_of(a)?;
                let (fb, tb) = target_of(b)?;
                // A seed writing the other field's column ties the two: the
                // seed's group column identifies at most one latest row.
                let shares = |s: &Column, o: &Column| s.seed.is_some_and(|x| x.writes(&o.name));
                let joint = shares(&ta, &tb)
                    || shares(&tb, &ta)
                    || unique_together(conn, resource.table, &ta.name, &tb.name).map_err(failed)?;
                pair_fixture(resource, joint, fa, fb, ta, tb, n, variant)?
            }
            CostShape::EqRange { eq, range, op } => {
                let (fe, te) = target_of(eq)?;
                let (_, tr) = target_of(range)?;
                eq_range_fixture(resource, fe, te, tr, range, *op, n, variant)?
            }
            CostShape::EqFloor { eq, floor, op } => {
                let (fe, te) = target_of(eq)?;
                let (ff, tf) = target_of(floor)?;
                eq_floor_fixture(resource, fe, te, ff, tf, *op, n, variant)?
            }
            CostShape::Sort { field, .. } | CostShape::Filter { field, .. } => {
                let (_, target) = target_of(field)?;
                let plan = shape_plan(resource, shape, &target, n, variant)?;
                Fixture {
                    targets: vec![target],
                    rows: plan
                        .matching
                        .into_iter()
                        .chain(plan.non_matching)
                        .map(|c| vec![c])
                        .collect(),
                    predicates: plan.predicate.into_iter().collect(),
                    dense: plan.dense,
                }
            }
        };
        let (fixture, checks) = expand_seeds(&columns, fixture)?;
        let rowids = seed(conn, resource, &columns, &fixture)?;
        for (expr, want) in checks {
            check_seeded(conn, resource, &expr, &rowids, &want)?;
        }
        let sort = match shape {
            CostShape::Sort { field, descending } => Some(Sort {
                field: (*field).into(),
                descending: *descending,
            }),
            CostShape::Filter { .. }
            | CostShape::Pair { .. }
            | CostShape::EqRange { .. }
            | CostShape::EqFloor { .. } => None,
        };
        let predicates = fixture.predicates;
        let mut total = 0u64;
        for direction in [PageDirection::After, PageDirection::Before] {
            let spec = QuerySpec {
                predicates: predicates.clone(),
                sort: sort.clone().into_iter().collect(),
                cursor: None,
                direction,
                limit: window,
            };
            let q = compile(resource, &spec, None, window.saturating_add(1)).map_err(failed)?;
            // A predicate left to the in-memory matcher (a pushed-down
            // superset such as `$like`) makes paging traverse non-matching
            // rows until a page fills: a `LIMIT` query cannot measure that,
            // so the shape must be a tracked gap, never reported flat.
            if !q.residual.is_empty() {
                return Err(CostError::Unseedable(
                    "a residual predicate is decided in memory: paging traverses non-matching history"
                        .into(),
                ));
            }
            // The read API itself, so its choice of plan is measured too.
            let opts = ReadOptions {
                budget: RowBudget(usize::MAX),
                explain: false,
                split: None,
            };
            let (_, stats) = select_page(
                conn,
                resource,
                &spec,
                opts,
                |_, _, _| Ok(true),
                |_, keys| Ok(keys.to_vec()),
            )
            .map_err(failed)?;
            total = total.saturating_add(stats.vm_steps);
        }
        // A predicate with no exact SQL form (a pushed-down superset such as
        // `$like`) has no count query: its total is decided elsewhere.
        if !predicates.is_empty() && exact_where(resource, &predicates).is_ok() {
            let stats = if fixture.dense {
                count_matching_capped_stats(conn, resource, &predicates, DENSE_COUNT_CAP)
                    .map(|(_, _, stats)| stats)
            } else {
                count_matching_stats(conn, resource, &predicates).map(|(_, stats)| stats)
            }
            .map_err(failed)?;
            total = total.saturating_add(stats.vm_steps);
        }
        Ok(total)
    })();
    drop(tx);
    out
}

/// Measures `shape` at `n` and `4n` non-matching rows, over every fixture
/// variant ([`variant_count`]): the first growing variant decides.
pub fn measure(
    conn: &Connection,
    resource: &ResourceDecl,
    shape: &CostShape,
    n: usize,
) -> Result<CostVerdict, String> {
    let mut verdict = CostVerdict::Flat { small: 0, large: 0 };
    for variant in 0..variant_count(resource, shape) {
        verdict = measure_variant(conn, resource, shape, n, variant)?;
        if !verdict.is_flat() {
            return Ok(verdict);
        }
    }
    Ok(verdict)
}

/// Measures one fixture `variant` of `shape` at `n` and `4n` non-matching
/// rows, `n` raised to [`TRIAL_HISTORY`] for a negation or a floor.
pub fn measure_variant(
    conn: &Connection,
    resource: &ResourceDecl,
    shape: &CostShape,
    n: usize,
    variant: usize,
) -> Result<CostVerdict, String> {
    let n = match *shape {
        CostShape::Filter {
            op: Op::Neq | Op::NotIn | Op::Gt,
            ..
        } => n.max(TRIAL_HISTORY),
        // Every variant of a floor (`> 0` or `>= 0`) or a `$like`.
        CostShape::Filter { field, op } if has_dense_floor(resource, field, op) => {
            n.max(TRIAL_HISTORY)
        }
        CostShape::EqFloor { .. } => n.max(TRIAL_HISTORY),
        _ => n,
    };
    let small = match shape_cost(conn, resource, shape, n, variant) {
        Ok(s) => s,
        Err(CostError::Unseedable(why)) => return Ok(CostVerdict::Unseedable(why)),
        Err(CostError::Failed(e)) => return Err(e),
    };
    let large =
        shape_cost(conn, resource, shape, n.saturating_mul(4), variant).map_err(String::from)?;
    let limit = small.saturating_add(small.saturating_mul(MAX_GROWTH_PERCENT) / 100);
    Ok(if large <= limit {
        CostVerdict::Flat { small, large }
    } else {
        CostVerdict::Grows { small, large }
    })
}

/// Measures `shape` (variant 0) as the deepest offset page the REST layer
/// admits (#3984): a page reading [`MAX_RESULT_WINDOW`](super::MAX_RESULT_WINDOW)
/// rows, over `n` and `4n` rows of history. `n` must exceed the window, so
/// the flat verdict proves the read stops at the window however much history
/// lies beyond it.
pub fn measure_max_offset(
    conn: &Connection,
    resource: &ResourceDecl,
    shape: &CostShape,
    n: usize,
) -> Result<CostVerdict, String> {
    let window = super::MAX_RESULT_WINDOW;
    if n <= window {
        return Err(format!(
            "history {n} does not exceed the result window {window}"
        ));
    }
    let small = match shape_cost_window(conn, resource, shape, n, 0, window) {
        Ok(s) => s,
        Err(CostError::Unseedable(why)) => return Ok(CostVerdict::Unseedable(why)),
        Err(CostError::Failed(e)) => return Err(e),
    };
    let large = shape_cost_window(conn, resource, shape, n.saturating_mul(4), 0, window)
        .map_err(String::from)?;
    let limit = small.saturating_add(small.saturating_mul(MAX_GROWTH_PERCENT) / 100);
    Ok(if large <= limit {
        CostVerdict::Flat { small, large }
    } else {
        CostVerdict::Grows { small, large }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shape_ids_are_stable() {
        let f = CostShape::Filter {
            field: "state",
            op: Op::Eq,
        };
        assert_eq!(f.id(), "filter state Eq");
        let s = CostShape::Sort {
            field: "type",
            descending: true,
        };
        assert_eq!(s.id(), "sort type desc");
    }

    /// #4202 review: a single-guard field (a boolean) matches its stored
    /// value against the other one, and a multi-value guard is also measured
    /// against non-matching rows inside its own partial index.
    #[test]
    fn guard_codes_cover_every_history_side() {
        use crate::query::resources::jobs::JOBS;
        assert_eq!(
            guard_codes(&JOBS, "hasFailedWithRetriesLeft"),
            Some((1, vec![0]))
        );
        let (m, h) = guard_codes(&JOBS, "state").unwrap();
        assert_eq!(m, 0);
        assert_eq!(h[0], 2, "across guards: a closed state");
        assert_eq!(h[1], 1, "within the open guard");
        assert!(h.len() == 3 && !JOBS.guards.iter().any(|g| g.values.contains(&h[2])));
        let sort = CostShape::Sort {
            field: "type",
            descending: false,
        };
        assert_eq!(variant_count(&JOBS, &sort), 2);
    }

    /// #4202 review: a guarded filter is measured with each side as the
    /// matching one, so `hasFailedWithRetriesLeft = 0` (outside the `IN (1)`
    /// partial index, on its own since #4218) is covered, not only `= 1`.
    #[test]
    fn guarded_filter_measures_both_matching_sides() {
        use crate::query::resources::jobs::JOBS;
        let shape = CostShape::Filter {
            field: "hasFailedWithRetriesLeft",
            op: Op::Eq,
        };
        assert_eq!(variant_count(&JOBS, &shape), 2);
        let target = Column {
            name: "x".into(),
            integer: true,
            not_null: true,
            has_default: false,
            unique: false,
            seed: None,
        };
        let picks: Vec<String> = (0..2)
            .map(|v| {
                let p = shape_plan(&JOBS, &shape, &target, 4, v).unwrap();
                format!("{:?}", p.predicate.unwrap())
            })
            .collect();
        assert_ne!(picks[0], picks[1], "both sides matched: {picks:?}");
    }

    /// #4202 review: `> 0` (a presence floor) is planned without the selective
    /// range hint, so it is measured against growing zero-valued history too.
    #[test]
    fn lower_bound_is_measured_as_a_zero_floor() {
        use crate::query::resources::jobs::JOBS;
        let shape = CostShape::Filter {
            field: "creationTime",
            op: Op::Gt,
        };
        assert_eq!(variant_count(&JOBS, &shape), 3);
        let target = Column {
            name: "x".into(),
            integer: true,
            not_null: true,
            has_default: false,
            unique: false,
            seed: None,
        };
        let p = shape_plan(&JOBS, &shape, &target, 4, 1).unwrap();
        assert!(p.non_matching.iter().all(|c| c.value() == Value::Int(0)));
        assert!(p.matching.iter().all(|c| c.value() != Value::Int(0)));
        assert_eq!(
            format!("{:?}", p.predicate.unwrap()),
            format!(
                "{:?}",
                Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)])
            )
        );
    }

    /// #4664 review: a guarded `$eq` side is measured in every orientation in
    /// the range and pair fixtures too, so `hasFailedWithRetriesLeft = 0`
    /// (outside the partial composite indexes) is covered, not only `= 1`,
    /// and a pair of guarded fields crosses both sides' orientations.
    #[test]
    fn combined_shapes_measure_every_guard_orientation() {
        use std::collections::BTreeSet;

        use crate::query::resources::jobs::JOBS;
        let column = |name: &str| Column {
            name: name.into(),
            integer: true,
            not_null: true,
            has_default: false,
            unique: false,
            seed: None,
        };
        let field = |name: &str| JOBS.field(name).unwrap();
        let (retries, state) = ("hasFailedWithRetriesLeft", "state");
        let first = |f: &Fixture, k: usize| f.rows[0][k].clone();

        let shape = CostShape::EqRange {
            eq: retries,
            range: "creationTime",
            op: Op::Gte,
        };
        let matched: Vec<Cell> = (0..variant_count(&JOBS, &shape))
            .map(|v| {
                let f = eq_range_fixture(
                    &JOBS,
                    field(retries),
                    column("r"),
                    column("t"),
                    "creationTime",
                    Op::Gte,
                    4,
                    v,
                )
                .unwrap();
                first(&f, 0)
            })
            .collect();
        assert_eq!(matched, [Cell::Int(1), Cell::Int(0)]);

        let shape = CostShape::Pair {
            a: state,
            b: retries,
        };
        let crossed: BTreeSet<String> = (0..variant_count(&JOBS, &shape))
            .map(|v| {
                let f = pair_fixture(
                    &JOBS,
                    false,
                    field(state),
                    field(retries),
                    column("s"),
                    column("r"),
                    4,
                    v,
                )
                .unwrap();
                format!("{:?}", (first(&f, 0), first(&f, 1)))
            })
            .collect();
        let want: BTreeSet<String> = guard_sides(&JOBS, state)
            .iter()
            .flat_map(|(s, _)| [0, 1].map(|r| format!("{:?}", (Cell::Int(*s), Cell::Int(r)))))
            .collect();
        assert_eq!(crossed, want);
    }

    /// #5108: every range that can be a presence floor is also measured over
    /// a growing matching set, `>= 0` on a field without a sentinel included.
    #[test]
    fn a_floor_is_measured_over_growing_matches() {
        use crate::query::resources::decisions::DECISION_DEFINITIONS;
        use crate::query::resources::jobs::JOBS;
        for (r, field, op, variants) in [
            (&JOBS, "creationTime", Op::Gt, 3),
            (&JOBS, "creationTime", Op::Gte, 2),
            (&JOBS, "endTime", Op::Gte, 3),
            (&DECISION_DEFINITIONS, "version", Op::Gt, 3),
            (&DECISION_DEFINITIONS, "name", Op::Like, 2),
        ] {
            let shape = CostShape::Filter { field, op };
            assert_eq!(variant_count(r, &shape), variants, "{field} {op:?}");
            let target = Column {
                name: "x".into(),
                integer: true,
                not_null: true,
                has_default: false,
                unique: false,
                seed: None,
            };
            let rows = |n| {
                let p = shape_plan(r, &shape, &target, n, variants - 1).unwrap();
                assert!(p.dense && p.non_matching.is_empty());
                assert_eq!(p.predicate, Some(floor(field, op)));
                p.matching.len()
            };
            assert_eq!(rows(400) - rows(100), 300);
            assert!(rows(0) as u64 >= SPARSE_ROWS);
        }
        for (field, op) in [("creationTime", Op::Lt), ("jobKey", Op::Gt)] {
            let shape = CostShape::Filter { field, op };
            assert_eq!(variant_count(&JOBS, &shape), 1, "{field} {op:?}");
        }
    }

    /// #5108: no page size makes SQLite sort the matches of a presence floor.
    /// Its choice depends on the bound `LIMIT`, and the guard reads one page
    /// size only, so the plans of the others are checked here.
    #[test]
    fn no_page_size_sorts_the_matches_of_a_floor() {
        use crate::query::read::explain;
        use crate::query::resources::FAMILIES;
        let store = crate::ReadStore::open(None).unwrap();
        let mut floors = 0;
        let mut sorted = Vec::new();
        let resources = FAMILIES
            .iter()
            .flat_map(|f| f.resources.iter().chain(f.cost_twins.iter().map(|t| &t.1)));
        for r in resources {
            for shape in cost_shapes(r) {
                let CostShape::Filter { field, op } = shape else {
                    continue;
                };
                if !has_dense_floor(r, field, op) {
                    continue;
                }
                floors += 1;
                for direction in [PageDirection::After, PageDirection::Before] {
                    for rows in (1..=51).chain([101, 1_001]) {
                        let spec = QuerySpec {
                            predicates: vec![floor(field, op)],
                            direction,
                            ..QuerySpec::default()
                        };
                        let q = compile(r, &spec, None, rows).unwrap();
                        let plan = store
                            .with_read_conn(|c| explain(c, &q.sql, &q.params))
                            .unwrap();
                        if plan.iter().any(|l| l.contains("TEMP B-TREE")) {
                            sorted.push(format!("{} {} {direction:?} {rows}", r.name, shape.id()));
                        }
                    }
                }
            }
        }
        assert!(floors > 0);
        assert!(sorted.is_empty(), "{}", sorted.join("\n"));
    }

    /// #5229 review: a pair that only a partial index serves is found, with
    /// exactly the values of its guard.
    #[test]
    fn eq_floor_shapes_include_partial_indexes() {
        use crate::query::resources::jobs::{CLOSED_STATES, JOBS};
        let shapes: Vec<String> = eq_floor_shapes(&JOBS).iter().map(CostShape::id).collect();
        for (eq, values) in [
            ("state", CLOSED_STATES),
            ("hasFailedWithRetriesLeft", &[1][..]),
        ] {
            let id = format!("filter {eq} Eq + creationTime Gt 0");
            assert!(shapes.contains(&id), "{id} in {shapes:?}");
            let sides = eq_floor_sides(&JOBS, eq, "creationTime");
            assert!(!sides.is_empty());
            for (m, _) in sides {
                assert!(
                    matches!(m.value(), Value::Int(v) if values.contains(&v)),
                    "{eq} {m:?}"
                );
            }
        }
    }

    /// #5229: on trial, no page size makes SQLite sort the group of an equality
    /// beside a floor, in either direction.
    #[test]
    fn no_page_size_sorts_a_group_on_trial() {
        use crate::query::compiler::{FloorPlan, compile_driven};
        use crate::query::read::explain;
        use crate::query::resources::FAMILIES;
        let store = crate::ReadStore::open(None).unwrap();
        let mut sorted = Vec::new();
        let mut checked = 0;
        for r in FAMILIES
            .iter()
            .flat_map(|f| f.resources.iter().chain(f.cost_twins.iter().map(|t| &t.1)))
        {
            for shape in eq_floor_shapes(r) {
                let CostShape::EqFloor { eq, floor: f, op } = shape else {
                    continue;
                };
                let mut values: Vec<Value> = eq_floor_sides(r, eq, f)
                    .iter()
                    .map(|(m, _)| m.value())
                    .collect();
                values.dedup();
                for value in values {
                    checked += 1;
                    for direction in [PageDirection::After, PageDirection::Before] {
                        for rows in (1..=51).chain([101, 1_001]) {
                            let spec = QuerySpec {
                                predicates: vec![
                                    Predicate::new(eq, Op::Eq, vec![value.clone()]),
                                    floor(f, op),
                                ],
                                direction,
                                ..QuerySpec::default()
                            };
                            let q = compile_driven(r, &spec, None, rows, None, FloorPlan::Walk)
                                .unwrap();
                            let plan = store
                                .with_read_conn(|c| explain(c, &q.sql, &q.params))
                                .unwrap();
                            if plan.iter().any(|l| l.contains("TEMP B-TREE")) {
                                sorted.push(format!(
                                    "{} {} {value:?} {direction:?} {rows}",
                                    r.name,
                                    shape.id()
                                ));
                            }
                        }
                    }
                }
            }
        }
        assert!(checked > 0);
        assert!(sorted.is_empty(), "{}", sorted.join("\n"));
    }

    /// #4664 review: `endTime >= 0` (its `$exists: true`) is measured over
    /// growing NULL-end history with a fixed set of present ends.
    #[test]
    fn a_sentinel_field_is_measured_as_a_presence_floor() {
        use crate::query::resources::jobs::JOBS;
        let shape = CostShape::Filter {
            field: "endTime",
            op: Op::Gte,
        };
        assert_eq!(variant_count(&JOBS, &shape), 3);
        let target = Column {
            name: "end_ms".into(),
            integer: true,
            not_null: false,
            has_default: false,
            unique: false,
            seed: None,
        };
        let p = shape_plan(&JOBS, &shape, &target, 4, 1).unwrap();
        assert_eq!(p.non_matching, vec![Cell::Null; 4]);
        assert!(!p.matching.contains(&Cell::Null));
        assert_eq!(
            p.predicate,
            Some(Predicate::new("endTime", Op::Gte, vec![Value::Int(0)]))
        );
    }

    /// #4181: expression fields are seeded through their declared
    /// [`ExprSeed`], in single and pair shapes, and measured.
    #[test]
    fn expression_fields_are_measured() {
        use crate::query::resources::process::{PROCESS_DEFINITIONS, PROCESS_INSTANCES};
        let store = crate::ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                let suspended = CostShape::Filter {
                    field: "suspended",
                    op: Op::Eq,
                };
                assert_eq!(variant_count(&PROCESS_INSTANCES, &suspended), 2);
                for v in 0..2 {
                    let got = measure_variant(c, &PROCESS_INSTANCES, &suspended, HISTORY, v);
                    assert!(got.as_ref().is_ok_and(CostVerdict::is_flat), "{v}: {got:?}");
                }
                for shape in pair_shapes(&PROCESS_DEFINITIONS)
                    .into_iter()
                    .chain(cost_shapes(&PROCESS_DEFINITIONS))
                {
                    let got = measure(c, &PROCESS_DEFINITIONS, &shape, HISTORY);
                    assert!(
                        matches!(
                            got,
                            Ok(CostVerdict::Flat { .. } | CostVerdict::Grows { .. })
                        ),
                        "{}: {got:?}",
                        shape.id()
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    /// #4181: a seed that disagrees with its field's declared expression is
    /// a defect the guard reports, never a silent mismeasurement.
    #[test]
    fn a_seed_drifting_from_its_expression_fails() {
        use crate::query::resources::process::PROCESS_INSTANCES;
        let drifted = ResourceDecl {
            prefix_guards: &[],
            seeds: &[super::super::field::FieldSeed {
                field: "suspended",
                seed: ExprSeed::NotNull {
                    column: "end_date_ms",
                },
            }],
            ..PROCESS_INSTANCES
        };
        let shape = CostShape::Filter {
            field: "suspended",
            op: Op::Eq,
        };
        let store = crate::ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                let got = measure_variant(c, &drifted, &shape, HISTORY, 0);
                assert!(
                    got.as_ref().is_err_and(|e| e.contains("expression reads")),
                    "{got:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    /// A resource whose `field` reads `column` instead of its declared
    /// expression (the seed unchanged): a drifted expression.
    fn with_column(base: ResourceDecl, field: &str, column: &'static str) -> ResourceDecl {
        let fields: Vec<FieldDecl> = base
            .fields
            .iter()
            .map(|f| {
                let mut f = *f;
                if f.name == field {
                    f.column = column;
                }
                f
            })
            .collect();
        ResourceDecl {
            fields: Box::leak(fields.into_boxed_slice()),
            ..base
        }
    }

    fn assert_drift_fails(resource: &ResourceDecl, shape: &CostShape, variants: usize) {
        let store = crate::ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for v in 0..variants {
                    let got = measure_variant(c, resource, shape, HISTORY, v);
                    assert!(
                        got.as_ref().is_err_and(|e| e.contains("expression reads")),
                        "{v}: {got:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    /// #4181: a drift that keeps the count of rows reading `1` (`MAX`
    /// swapped for `MIN`: one row per group still reads `1`) is caught row
    /// by row.
    #[test]
    fn a_count_preserving_drift_fails() {
        use crate::query::resources::process::PROCESS_DEFINITIONS;
        // `isLatestVersion` is a projected column since #4236; re-declare it
        // as the latest-in-group expression, drifted to MIN, with its seed.
        let drifted = ResourceDecl {
            prefix_guards: &[],
            seeds: &[super::super::field::FieldSeed {
                field: "isLatestVersion",
                seed: ExprSeed::LatestInGroup {
                    group: "process_id",
                    version: "version",
                },
            }],
            ..with_column(
                PROCESS_DEFINITIONS,
                "isLatestVersion",
                "version = (SELECT MIN(l.version) FROM process_definitions l \
                 WHERE l.process_id = process_definitions.process_id)",
            )
        };
        let pair = CostShape::Pair {
            a: "version",
            b: "isLatestVersion",
        };
        assert_drift_fails(&drifted, &pair, variant_count(&drifted, &pair));
    }

    /// #4181: an expression reading NULL where the seed wrote `0` is drift.
    #[test]
    fn a_null_where_zero_is_due_fails() {
        use crate::query::resources::process::PROCESS_INSTANCES;
        let drifted = with_column(
            PROCESS_INSTANCES,
            "suspended",
            "(CASE WHEN suspended_date_ms IS NOT NULL THEN 1 END)",
        );
        let shape = CostShape::Filter {
            field: "suspended",
            op: Op::Eq,
        };
        assert_drift_fails(&drifted, &shape, 2);
    }

    /// #4181: a pair with a seeded side is measured with both `1` and `0`
    /// as that side's matching value (e.g. `state = … AND suspended = 0`).
    #[test]
    fn seeded_pairs_measure_both_matching_values() {
        use crate::query::resources::process::{PROCESS_DEFINITIONS, PROCESS_INSTANCES};
        let store = crate::ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                let mut seen = 0;
                for r in [&PROCESS_INSTANCES, &PROCESS_DEFINITIONS] {
                    for shape in pair_shapes(r) {
                        let CostShape::Pair { a, b } = shape else {
                            continue;
                        };
                        if !pair_seeded(r, a, b) {
                            continue;
                        }
                        seen += 1;
                        let n = variant_count(r, &shape);
                        assert!(n >= 2 && n.is_multiple_of(2), "{}: {n}", shape.id());
                        for v in 0..n {
                            let got = measure_variant(c, r, &shape, HISTORY, v);
                            assert!(
                                matches!(
                                    got,
                                    Ok(CostVerdict::Flat { .. } | CostVerdict::Grows { .. })
                                ),
                                "{} variant {v}: {got:?}",
                                shape.id()
                            );
                        }
                    }
                }
                assert!(seen > 0, "no seeded pair measured");
                Ok(())
            })
            .unwrap();
    }
}
