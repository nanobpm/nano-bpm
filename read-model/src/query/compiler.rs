//! The compiler: one API for every resource, filter -> SQL `WHERE`,
//! `ORDER BY` and keyset pagination (`sort > ? OR (sort = ? AND key after ?)`,
//! `LIMIT n + 1`; ties break by ascending unsigned key).
//!
//! Predicates on undeclared fields are rejected (fail closed). Predicates whose
//! operator the field does not push down are returned as the *residual*: the
//! read API evaluates them in memory over the pushed-down candidate set.

use std::collections::BTreeMap;

use super::ReadModelError;
use super::field::{
    ColumnType, FieldDecl, IndexDecl, LiteralGuard, MixedArms, Op, ResourceDecl, Value,
};
use super::negation::Driver;
use super::resources::indexes_on;

/// One filter predicate: `field op values`.
///
/// Arity: `IsNull`/`IsNotNull` take no value, `In`/`NotIn` any number, every
/// other operator exactly one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Predicate {
    pub field: String,
    pub op: Op,
    pub values: Vec<Value>,
}

impl Predicate {
    pub fn new(field: impl Into<String>, op: Op, values: Vec<Value>) -> Self {
        Self {
            field: field.into(),
            op,
            values,
        }
    }
}

/// The sort key of a search. The key column is always the final tie-breaker,
/// ascending in unsigned order whatever the sort direction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sort {
    pub field: String,
    pub descending: bool,
}

/// A keyset position: the sort values and key of a row on a page boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    /// One value per ordering criterion, in [`order_criteria`] order: the
    /// requested [`QuerySpec::sort`] followed by every identity field of the
    /// resource not already sorted on. E.g. with identity `(a, b)` and sort
    /// `[n]` it holds `(n, a, b)`; with no sort it holds `(a, b)`. Only for a
    /// resource without an identity and with no sort does it hold the key
    /// itself (as the selected sort value), which is not compared.
    pub sort_values: Vec<Value>,
    pub key: i64,
}

/// Whether the cursor is a `searchAfter` or a `searchBefore`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum PageDirection {
    #[default]
    After,
    Before,
}

/// A search request against one resource.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QuerySpec {
    /// Conjunction of predicates.
    pub predicates: Vec<Predicate>,
    /// Ordered sort criteria, compared lexicographically (#3759). Empty
    /// sorts by the key column ascending.
    pub sort: Vec<Sort>,
    pub cursor: Option<Cursor>,
    pub direction: PageDirection,
    /// Page size (`n`); the layer fetches `n + 1` to learn whether more exist.
    pub limit: usize,
}

/// A compiled key-selection query (phase 1 of the two-phase read).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledQuery {
    /// `SELECT key, sort FROM table WHERE … ORDER BY … LIMIT ?`.
    pub sql: String,
    /// Bound parameters, in order (the last one is the LIMIT).
    pub params: Vec<Value>,
    /// Predicates left for the in-memory matcher.
    pub residual: Vec<Predicate>,
}

/// Checks a predicate's values against its field: arity, NULLs and type.
fn check_values(f: &FieldDecl, p: &Predicate) -> Result<(), ReadModelError> {
    let bad = |reason| ReadModelError::InvalidValue {
        field: p.field.clone(),
        reason,
    };
    match p.op {
        Op::IsNull | Op::IsNotNull => {
            if !p.values.is_empty() {
                return Err(bad("null tests take no value"));
            }
        }
        Op::In | Op::NotIn => {}
        _ => {
            if p.values.len() != 1 {
                return Err(bad("operator takes exactly one value"));
            }
        }
    }
    for v in &p.values {
        match (v, f.ty) {
            (Value::Int(_), ColumnType::Integer | ColumnType::Key)
            | (Value::Text(_), ColumnType::Text) => {}
            (Value::Null, _) => return Err(bad("NULL is only expressible with IsNull")),
            _ => return Err(bad("value type does not match the field")),
        }
    }
    if p.op == Op::Like && f.ty != ColumnType::Text {
        return Err(bad("like applies to text fields only"));
    }
    Ok(())
}

/// Checks a cursor's sort value against its (sortable, so NOT NULL) sort
/// field: a NULL or mistyped value would make both SQL comparisons NULL and
/// silently return an empty page while rows remain.
fn check_cursor_value(f: &FieldDecl, v: &Value) -> Result<(), ReadModelError> {
    let bad = |reason| ReadModelError::InvalidValue {
        field: f.name.to_owned(),
        reason,
    };
    match (v, f.ty) {
        (Value::Int(_), ColumnType::Integer | ColumnType::Key)
        | (Value::Text(_), ColumnType::Text) => Ok(()),
        (Value::Null, _) => Err(bad("cursor sort value must not be NULL")),
        _ => Err(bad("cursor sort value type does not match the sort field")),
    }
}

/// A declared column may be a SQL expression (`n = 1 OR n = 2`): wrap
/// anything but a plain identifier in parentheses before an operator is
/// applied to it, so operator precedence can never change its meaning.
pub(crate) fn operand(column: &str) -> String {
    let plain = !column.is_empty()
        && column
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '.');
    if plain {
        column.to_owned()
    } else {
        format!("({column})")
    }
}

/// The selectivity the planner assumes for a pushed range term (see
/// [`predicate_clauses`]).
const RANGE_LIKELIHOOD: &str = "0.001";

/// Result-column alias of the selected sort value (see [`compile`]).
const SORT_ALIAS: &str = "nano_sort_v";
/// The key column alias inside a multi-arm cursor query (see [`compile`]).
const KEY_ALIAS: &str = "nano_key_v";

/// `c IN (?, …)` over `n` bound values.
fn in_term(c: &str, n: usize) -> String {
    format!("{c} IN ({})", placeholders(n))
}

fn placeholders(n: usize) -> String {
    vec!["?"; n].join(", ")
}

/// Validates `spec` against `resource` exactly as [`compile`] does (unknown
/// or unsortable fields, mistyped predicate and cursor values) without
/// touching a store. A reader that may answer from no store at all (an
/// observer's empty sharded read model) calls this so an invalid spec is
/// rejected identically everywhere, never answered with an empty page.
pub fn validate(resource: &ResourceDecl, spec: &QuerySpec) -> Result<(), ReadModelError> {
    compile(resource, spec, None, 0).map(|_| ())
}

/// The SQL `WHERE` terms of `predicates` (ANDed), their bound parameters and
/// the predicates the SQL cannot express (left for the in-memory matcher).
pub struct WhereClauses {
    pub clauses: Vec<String>,
    pub params: Vec<Value>,
    pub residual: Vec<Predicate>,
}

/// Compiles `predicates` into [`WhereClauses`]: the one predicate compiler
/// behind [`compile`] and the layer's count and membership reads, so they
/// can never disagree on what a predicate selects. For rows only counted or
/// ordered by the caller; [`compile`] tells [`ordered_clauses`] its own order.
pub fn predicate_clauses(
    resource: &ResourceDecl,
    predicates: &[Predicate],
) -> Result<WhereClauses, ReadModelError> {
    ordered_clauses(resource, predicates, true, FloorPlan::Seek, &[])
}

/// Which presence floors ([`is_presence_floor`]) are planned as `likely`, and
/// presence tests ([`is_presence_test`]) hidden from the planner, so that the
/// read keeps its page order and filters them. Never changes which rows match.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FloorPlan {
    /// None, for a count: it has no order to keep, so the hint would only make
    /// it walk the absent rows (#5108).
    Seek,
    /// All but those an index reaches behind an equality
    /// ([`sought_behind_equality`]), for a page that runs to its end: the seek
    /// reads only the rows of the group that have a value.
    Page,
    /// All, for a page on trial, which stops early where the walk is long. In a
    /// group of mostly valued rows the seek would sort them all (#5229).
    Walk,
}

/// [`predicate_clauses`] of rows read in key order (or only counted) when
/// `key_ordered`, with the presence floors and tests planned by `floors`, for a
/// page in `order` (empty for a count). They only decide on planner terms, never
/// which rows match: `key_ordered` whether a `sole` [`LiteralGuard`]'s is emitted.
fn ordered_clauses(
    resource: &ResourceDecl,
    predicates: &[Predicate],
    key_ordered: bool,
    floors: FloorPlan,
    order: &[Sort],
) -> Result<WhereClauses, ReadModelError> {
    let sole = key_ordered && predicates.len() == 1;
    // The column a page is ordered by first.
    let lead = order
        .first()
        .and_then(|s| resource.field(&s.field))
        .map(|f| f.column);
    let walked = |f: &FieldDecl| match floors {
        FloorPlan::Seek => false,
        FloorPlan::Page => !sought_behind_equality(resource, predicates, f),
        FloorPlan::Walk => true,
    };
    let mut clauses: Vec<String> = Vec::new();
    let mut params: Vec<Value> = Vec::new();
    let mut residual = Vec::new();

    for p in predicates {
        let f = resource
            .field(&p.field)
            .ok_or_else(|| ReadModelError::UnknownField {
                resource: resource.name,
                field: p.field.clone(),
            })?;
        check_values(f, p)?;
        if !f.ops.contains(&p.op) {
            residual.push(p.clone());
            continue;
        }
        let c = &operand(f.column);
        let n = p.values.len();
        // A range on a declared (so indexed) field is planned as selective
        // (#3983): with no `ANALYZE` statistics SQLite otherwise prefers
        // walking the key-order index and testing every row, a cost that
        // grows with the rows outside the range. `likelihood` is a planner
        // hint only; SQLite still uses the wrapped term for an index seek.
        // A presence floor of a page is planned as the opposite
        // ([`is_presence_floor`]), unless an index reaches it behind an equality.
        let range = |op: &str| match f.ty {
            ColumnType::Key => unsigned_cmp_sql(c, op),
            _ if is_presence_floor(f, p) => {
                if walked(f) {
                    format!("likely({c} {op} ?)")
                } else {
                    format!("{c} {op} ?")
                }
            }
            _ => format!("likelihood({c} {op} ?, {RANGE_LIKELIHOOD})"),
        };
        // The only filter of a count is spelled as a range, which its index seeks
        // (#4194). Beside others, and in a page, it stays a plain test.
        let seek = if sole && floors == FloorPlan::Seek {
            presence_range(resource, f, p)
        } else {
            None
        };
        let present = format!("{c} IS NOT NULL");
        let clause = match p.op {
            _ if seek.is_some() => seek.unwrap_or_default(),
            // Kept in the order walk like a presence floor: for a small `LIMIT`
            // SQLite would else seek the values and sort every match. It derives
            // that seek from the bare column, whatever the likelihood, so the
            // `+` hides it. `negation` seeks the values when they are few (#4194).
            // Left bare where that seek is the order walk, or where a partial
            // index holds the present rows in another order.
            _ if presence_range(resource, f, p).is_some()
                && lead != Some(f.column)
                && !has_partial_index(resource, &present, Some(f.column))
                && walked(f) =>
            {
                format!("+{present}")
            }
            Op::NotIn if n == 0 => present,
            Op::Eq => format!("{c} = ?"),
            // Value operators never match an absent value (like the
            // `nano-search` matchers): `$neq`/`$notIn` exclude NULL.
            Op::Neq => format!("({c} IS NOT NULL AND {c} <> ?)"),
            Op::Gt => range(">"),
            Op::Gte => range(">="),
            Op::Lt => range("<"),
            Op::Lte => range("<="),
            Op::In if n == 0 => "0".to_owned(),
            Op::In => in_term(c, n),
            Op::NotIn => format!("({c} IS NOT NULL AND {c} NOT IN ({}))", placeholders(n)),
            // Seeks the pattern's literal prefix (#4208). Only a pattern with
            // more after it than `*` also needs the in-memory matcher.
            Op::Like => {
                let Some(Value::Text(pattern)) = p.values.first() else {
                    continue;
                };
                let seek = LikeSeek::of(pattern);
                if !seek.exact {
                    residual.push(p.clone());
                }
                // It may match nearly every row or almost none, so a page keeps
                // its order like beside a presence floor, and `negation` seeks
                // the prefix when its rows are few. A count seeks at once.
                let (terms, values) = if floors == FloorPlan::Seek {
                    seek.terms(c, range)
                } else if !seek.whole && seek.prefix.is_empty() && lead != Some(f.column) {
                    (vec![format!("+{present}")], Vec::new())
                } else {
                    seek.terms(c, |op| format!("likely({c} {op} ?)"))
                };
                clauses.extend(terms);
                params.extend(values);
                continue;
            }
            // An index of the absent values may hold nearly every row, so only
            // a sole filter reads it: beside others it would displace theirs,
            // and the `+` keeps SQLite from proving it usable (#4194).
            Op::IsNull if !sole && has_partial_index(resource, &format!("{c} IS NULL"), None) => {
                format!("+{c} IS NULL")
            }
            Op::IsNull => format!("{c} IS NULL"),
            Op::IsNotNull => present,
        };
        clauses.push(clause);
        if floors == FloorPlan::Walk {
            clauses.extend(unsigned_walk_term(resource, f, p));
        }
        // A redundant literal term implied by the bound values, so a partial
        // index on the same predicate is usable (#3978; see `LiteralGuard`).
        if matches!(p.op, Op::Eq | Op::In) {
            for g in resource.guards.iter().filter(|g| g.field == f.name) {
                if g.implied_by(&p.values) && (sole || !g.sole) {
                    clauses.push(g.sql(c));
                }
                // One value outside a guard that seeks both sides seeks the
                // complement's partial index, which the field leads (#4208).
                // Only a sole filter read in key order: beside others, or in
                // another order, that index would displace theirs.
                if sole && g.seeks_both_sides && g.excludes_one(&p.values) {
                    clauses.push(g.complement_sql(c));
                }
            }
        }
        match (p.op, f.ty) {
            (Op::Gt | Op::Gte | Op::Lt | Op::Lte, ColumnType::Key) => {
                for _ in 0..3 {
                    params.extend(p.values.iter().cloned());
                }
            }
            _ => params.extend(p.values.iter().cloned()),
        }
        // A redundant prefix term so an expression index on the prefix
        // serves the equality (#4363; see `PrefixGuard`).
        if matches!(p.op, Op::Eq | Op::In) && n > 0 {
            for g in resource
                .prefix_guards
                .iter()
                .filter(|g| g.field == f.name && g.applies(resource, predicates))
            {
                let (term, param) = g.term(c, &p.values);
                clauses.push(term);
                params.push(param);
            }
        }
    }
    Ok(WhereClauses {
        clauses,
        params,
        residual,
    })
}

/// How a conjunction whose `IN` mixes the values of several [`LiteralGuard`]s
/// is read (#4190): once per arm, each arm on its guard's partial index.
struct MixedSplit {
    /// The bound `IN` term, as [`predicate_clauses`] writes it.
    term: String,
    /// Disjoint literal terms. ANDed one at a time to the `WHERE`, they select
    /// each matching row exactly once, and each implies its guard.
    arms: Vec<MixedArm>,
}

/// One arm of a [`MixedSplit`].
struct MixedArm {
    term: String,
    /// The `WHERE` of its guard's partial indexes, which `term` contains.
    guard: String,
}

impl MixedSplit {
    /// `clauses` with the bound `IN` made inert to the planner (unary `+`).
    /// It still filters, but next to an arm's literal term SQLite could weigh
    /// it instead, and miss the arm's partial index.
    fn inert_clauses(&self, clauses: &[String]) -> Vec<String> {
        clauses
            .iter()
            .map(|c| {
                if *c == self.term {
                    format!("+{c}")
                } else {
                    c.clone()
                }
            })
            .collect()
    }
}

/// The [`MixedSplit`] of `predicates`, `None` when they need none. Only an
/// `IN` whose every value belongs to a guard that allows splitting
/// ([`MixedArms`]) qualifies; the first such predicate is split.
fn mixed_split(resource: &ResourceDecl, predicates: &[Predicate]) -> Option<MixedSplit> {
    predicates.iter().find_map(|p| predicate_split(resource, p))
}

/// [`mixed_split`] of one predicate.
fn predicate_split(resource: &ResourceDecl, p: &Predicate) -> Option<MixedSplit> {
    let f = resource.field(&p.field)?;
    if p.op != Op::In || !f.ops.contains(&p.op) {
        return None;
    }
    // The distinct bound values under each guard they belong to.
    let mut groups: Vec<(&LiteralGuard, Vec<i64>)> = Vec::new();
    for v in &p.values {
        let Value::Int(v) = v else { return None };
        let g = resource
            .guards
            .iter()
            .find(|g| g.field == f.name && g.mixed != MixedArms::Whole && g.values.contains(v))?;
        match groups.iter_mut().find(|(h, _)| std::ptr::eq(*h, g)) {
            Some((_, vs)) if vs.contains(v) => {}
            Some((_, vs)) => vs.push(*v),
            None => groups.push((g, vec![*v])),
        }
    }
    if groups.len() < 2 {
        return None;
    }
    let c = operand(f.column);
    let mut arms = Vec::new();
    for (g, values) in groups {
        let guard = g.sql(&c);
        match g.mixed {
            // The bound `IN` still narrows the guard's set to `values`.
            MixedArms::Whole | MixedArms::Together => arms.push(MixedArm {
                term: guard.clone(),
                guard,
            }),
            MixedArms::PerValue => {
                arms.extend(values.iter().map(|v| MixedArm {
                    term: format!("{c} = {v} AND {guard}"),
                    guard: guard.clone(),
                }));
            }
        }
    }
    Some(MixedSplit {
        term: in_term(&c, p.values.len()),
        arms,
    })
}

/// The SQL a count of a mixed filter reads: one row per match, as the `UNION
/// ALL` of the [`MixedSplit`] arms sharing `w.params`, with no trailing
/// `LIMIT`. `None` when `predicates` need no split. `w` is their compiled form;
/// the caller must have checked that it left nothing residual.
pub(crate) fn matching_rows_sql(
    resource: &ResourceDecl,
    predicates: &[Predicate],
    w: &WhereClauses,
) -> Option<String> {
    let split = mixed_split(resource, predicates)?;
    let clauses = split.inert_clauses(&w.clauses).join(" AND ");
    // Not quoted, as in `compile`: the name can be `main.<table>` (ADR 0075).
    let base = format!("SELECT 1 FROM {} WHERE {clauses}", resource.table);
    let mut next = w.params.len().saturating_add(1);
    let base = number_placeholders(&base, w.params.len(), &mut next);
    let arms: Vec<String> = split
        .arms
        .iter()
        .map(|arm| format!("{base} AND {}", arm.term))
        .collect();
    Some(arms.join(" UNION ALL "))
}

/// The sign of the key that `p` holds equal, a redundant term. With it, the
/// index serving the sort by that key, `((k < 0), k, <key order>)`, also walks
/// the rows of one `k` in key order, where no index leads with `k` itself and
/// does (`processInstanceKey` on `element_instances`, #5229).
fn unsigned_walk_term(resource: &ResourceDecl, f: &FieldDecl, p: &Predicate) -> Option<String> {
    let (ColumnType::Key, Op::Eq, [Value::Int(key)]) = (f.ty, p.op, p.values.as_slice()) else {
        return None;
    };
    let (k, sign) = (f.column, format!("({} < 0)", f.column));
    let key_sign = format!("({} < 0)", resource.key_column);
    let order = [key_sign.as_str(), resource.key_column];
    let walks = |lead: &[&str]| {
        indexes_on(resource.table).any(|idx| {
            idx.where_clause.is_none()
                && idx
                    .columns
                    .strip_prefix(lead)
                    .is_some_and(|rest| rest.starts_with(&order))
        })
    };
    (!walks(&[k]) && walks(&[sign.as_str(), k]))
        .then(|| format!("{sign} = {}", i64::from(*key < 0)))
}

/// Whether a declared index seeks `floor` behind equalities of `predicates`
/// ([`indexes_behind_equality`]). It finds the few rows of a large group that
/// have a value, so a page that must run to its end leaves the floor without a
/// hint: as `likely`, SQLite would walk the whole group in key order instead
/// (#5108).
pub(crate) fn sought_behind_equality(
    resource: &ResourceDecl,
    predicates: &[Predicate],
    floor: &FieldDecl,
) -> bool {
    indexes_behind_equality(resource, predicates, floor)
        .next()
        .is_some()
}

/// How a declared index finds the group of some equalities, ordered by a floor.
pub(crate) struct GroupIndex<'a> {
    /// The equalities on the index's leading columns, and the one that makes a
    /// partial index usable.
    pub(crate) group: Vec<&'a Predicate>,
    /// The literal terms that do, one for each part of the group; the parts are
    /// disjoint. A single empty one for a whole index.
    pub(crate) arms: Vec<String>,
    /// The `IN` of `group` that `arms` splits ([`MixedSplit`]), if they do.
    pub(crate) split: Option<&'a Predicate>,
}

/// The declared indexes that lead with columns `predicates` hold equal and
/// continue with the column of `floor`, for the rows the predicates admit or,
/// when an `IN` mixes guards, for some of them.
pub(crate) fn indexes_behind_equality<'a>(
    resource: &ResourceDecl,
    predicates: &'a [Predicate],
    floor: &FieldDecl,
) -> impl Iterator<Item = GroupIndex<'a>> {
    let equal: Vec<(&'static str, &Predicate)> = predicates
        .iter()
        .filter(|p| matches!(p.op, Op::Eq | Op::In))
        .filter_map(|p| {
            let f = resource.field(&p.field)?;
            f.ops.contains(&p.op).then_some((f.column, p))
        })
        .collect();
    indexes_on(resource.table).filter_map(move |idx| {
        let plain = |c: &&'static str| c.strip_suffix(" DESC").unwrap_or(c);
        let at = idx.columns.iter().position(|c| plain(c) == floor.column)?;
        let lead = idx.columns.get(..at).filter(|l| !l.is_empty())?;
        if !lead
            .iter()
            .all(|c| equal.iter().any(|(e, _)| *e == plain(c)))
        {
            return None;
        }
        let (arms, of, split) = match idx.where_clause {
            None => (vec![String::new()], None, None),
            Some(w) => {
                let implied = equal.iter().find(|(c, p)| {
                    resource.guards.iter().any(|g| {
                        g.field == p.field
                            && !g.sole
                            && g.implied_by(&p.values)
                            && g.sql(&operand(c)) == w
                    })
                });
                match implied {
                    Some((_, p)) => (vec![w.to_owned()], Some(*p), None),
                    None => equal.iter().find_map(|(_, p)| {
                        let split = predicate_split(resource, p)?;
                        split.arms.iter().any(|a| a.guard == w).then(|| {
                            let terms = split.arms.into_iter().map(|a| a.term).collect();
                            (terms, Some(*p), Some(*p))
                        })
                    })?,
                }
            }
        };
        let group = equal
            .iter()
            .filter(|(c, p)| {
                lead.iter().any(|l| plain(l) == *c) || of.is_some_and(|q| std::ptr::eq(q, *p))
            })
            .map(|(_, p)| *p)
            .collect();
        Some(GroupIndex { group, arms, split })
    })
}

/// Whether `p` is a presence floor on `f`: a lower bound at or below zero on
/// a non-key column (the gateway spells `$exists: true` and its "0 means
/// absent" guard as `> 0`). It usually matches nearly every row, so it is
/// planned as `likely` in a page (but see [`FloorPlan`]), keeping the
/// key-ordered scan that stops at `LIMIT` (#3983). With no hint at all SQLite
/// assumes that a range drops most rows, and for a small `LIMIT` it then reads
/// the range and sorts every match (#5108). When it matches few rows
/// that scan walks the whole history, so [`negation`](super::negation) probes
/// for that case and drives the read through the matches (#5072).
pub(crate) fn is_presence_floor(f: &FieldDecl, p: &Predicate) -> bool {
    f.ty != ColumnType::Key
        && matches!(p.op, Op::Gt | Op::Gte)
        && matches!(p.values.as_slice(), [Value::Int(v)] if *v <= 0)
}

/// Whether an index of `resource` holds just the rows that pass `where_clause`,
/// other than one leading with the column `except`.
fn has_partial_index(resource: &ResourceDecl, where_clause: &str, except: Option<&str>) -> bool {
    indexes_on(resource.table).any(|idx| {
        idx.where_clause == Some(where_clause) && (except.is_none() || lead_column(idx) != except)
    })
}

/// The leading column of `idx`, without its direction.
fn lead_column(idx: &IndexDecl) -> Option<&'static str> {
    idx.columns
        .first()
        .map(|c| c.strip_suffix(" DESC").unwrap_or(c))
}

/// Whether `p` only tests that a nullable value is present: `IS NOT NULL`, or a
/// `NOT IN` that excludes nothing. Like [`is_presence_floor`] it may match
/// nearly every row or almost none.
pub(crate) fn is_presence_test(p: &Predicate) -> bool {
    p.op == Op::IsNotNull || (p.op == Op::NotIn && p.values.is_empty())
}

/// The presence test `p` on `f` as the literal range of every value of the
/// column's type, which selects the same rows and which SQLite can seek, unlike
/// `IS NOT NULL` on an expression (#4194). `None` when `p` is no such test, or
/// no index leads with the column.
pub(crate) fn presence_range(
    resource: &ResourceDecl,
    f: &FieldDecl,
    p: &Predicate,
) -> Option<String> {
    if !is_presence_test(p) || !f.ops.contains(&p.op) {
        return None;
    }
    let least = match f.ty {
        ColumnType::Integer => "-9223372036854775808",
        ColumnType::Text => "''",
        ColumnType::Key => return None,
    };
    let c = operand(f.column);
    let present = format!("{c} IS NOT NULL");
    indexes_on(resource.table)
        .any(|idx| {
            lead_column(idx) == Some(f.column) && idx.where_clause.is_none_or(|w| w == present)
        })
        .then(|| format!("{c} >= {least}"))
}

/// The `FROM` source of a read of `resource`, through `driver` when there is
/// one: its join term leads `clauses`. The driver repeats values the predicates
/// bind, so the placeholders of both are then numbered and share one binding per
/// distinct value, which leaves `params` no longer than it was: a filter at
/// SQLite's variable limit can be driven too. An anonymous `?` after them takes
/// the next number.
pub(crate) fn drive(
    resource: &ResourceDecl,
    driver: Option<&Driver>,
    clauses: &mut Vec<String>,
    params: &mut Vec<Value>,
) -> String {
    match driver {
        None => resource.table.to_owned(),
        Some(d) => {
            let values: Vec<Value> = d.params.iter().chain(params.iter()).cloned().collect();
            let mut numbers: BTreeMap<&Value, usize> = BTreeMap::new();
            params.clear();
            // In the order of the placeholders, as the source precedes the `WHERE`.
            let mut shared = values.iter().map(|v| {
                *numbers.entry(v).or_insert_with(|| {
                    params.push(v.clone());
                    params.len()
                })
            });
            let source = renumber(&d.source_sql(resource), &mut shared);
            for c in clauses.iter_mut() {
                *c = renumber(c, &mut shared);
            }
            clauses.insert(0, d.join_sql(resource));
            source
        }
    }
}

/// Result-column alias of the `i`-th selected sort value (the first is
/// [`SORT_ALIAS`], so a single-field sort compiles exactly as before).
fn sort_alias(i: usize) -> String {
    if i == 0 {
        SORT_ALIAS.to_owned()
    } else {
        format!("{SORT_ALIAS}{i}")
    }
}

/// The full ordering criteria of a search: the requested `sort`, then each
/// of `resource`'s [identity](ResourceDecl::identity) fields not already
/// sorted on, ascending. With no identity the key alone breaks ties. The one
/// definition the compiler, the read API, the shard merge and the reference
/// harness order and position cursors by.
pub fn order_criteria(resource: &ResourceDecl, sort: &[Sort]) -> Vec<Sort> {
    let mut out = sort.to_vec();
    for id in resource.identity {
        if !out.iter().any(|s| s.field == *id) {
            out.push(Sort {
                field: (*id).to_owned(),
                descending: false,
            });
        }
    }
    out
}

/// Resolves `spec`'s ordering criteria ([`order_criteria`]) to their
/// declared fields and directions: every field must exist and appear at most
/// once, and a requested sort field must be sortable (identity fields are
/// tie-breakers, not API sorts).
fn sort_fields(
    resource: &ResourceDecl,
    spec: &QuerySpec,
) -> Result<Vec<(&'static FieldDecl, bool)>, ReadModelError> {
    let criteria = order_criteria(resource, &spec.sort);
    let mut out: Vec<(&'static FieldDecl, bool)> = Vec::with_capacity(criteria.len());
    for (i, s) in criteria.iter().enumerate() {
        let f = resource
            .field(&s.field)
            .ok_or_else(|| ReadModelError::UnknownField {
                resource: resource.name,
                field: s.field.clone(),
            })?;
        if i < spec.sort.len() && !f.sortable {
            return Err(ReadModelError::UnsortableField {
                resource: resource.name,
                field: s.field.clone(),
            });
        }
        if out.iter().any(|(g, _)| g.name == f.name) {
            return Err(ReadModelError::InvalidValue {
                field: s.field.clone(),
                reason: "a field may appear in the sort only once",
            });
        }
        out.push((f, s.descending));
    }
    Ok(out)
}

/// Compiles `spec` into the phase-1 key query, positioned at `cursor` (which
/// overrides `spec.cursor`, so the read API can advance through candidate
/// chunks) and fetching at most `fetch` rows.
///
/// A multi-field sort orders lexicographically by its criteria, each in its
/// own direction, then by the ascending unsigned key. Its cursor compiles to
/// one disjoint arm per criterion (`s1 = v1 AND … AND s(i-1) = v(i-1) AND si
/// beyond vi`) plus the all-ties arm (`every si = vi AND key beyond`), so
/// every arm stays a seekable range (#3759).
pub fn compile(
    resource: &ResourceDecl,
    spec: &QuerySpec,
    cursor: Option<&Cursor>,
    fetch: usize,
) -> Result<CompiledQuery, ReadModelError> {
    compile_driven(resource, spec, cursor, fetch, None, FloorPlan::Page)
}

/// [`compile`], reading the table through `driver`'s keys when there is one
/// (#4180), and planning its presence floors by `floors`. The rows and their order
/// are exactly [`compile`]'s.
pub(crate) fn compile_driven(
    resource: &ResourceDecl,
    spec: &QuerySpec,
    cursor: Option<&Cursor>,
    fetch: usize,
    driver: Option<&Driver>,
    floors: FloorPlan,
) -> Result<CompiledQuery, ReadModelError> {
    let key = resource.key_column;
    let order = order_criteria(resource, &spec.sort);
    let key_ordered = match order.as_slice() {
        [] => true,
        [s] => resource.field(&s.field).is_some_and(|f| f.column == key),
        _ => false,
    };
    let WhereClauses {
        mut clauses,
        mut params,
        residual,
    } = ordered_clauses(resource, &spec.predicates, key_ordered, floors, &order)?;
    let from = drive(resource, driver, &mut clauses, &mut params);

    let criteria = sort_fields(resource, spec)?;
    let fields: Vec<&'static FieldDecl> = criteria.iter().map(|(f, _)| *f).collect();
    // A `rowid` key is never negative (SQLite assigns rowids from 1 and no
    // writer sets one explicitly), so its unsigned order is its signed
    // order: ordering by the bare `rowid` lets any index, which ends in the
    // rowid, serve the tie order without a temp sort (#3996). `rowid` cannot
    // appear in an index expression, so `(rowid < 0)` would always sort.
    let rowid_key = key == ROWID;
    // A `searchBefore` walks backwards: flip the scan, the caller reverses.
    let backwards = spec.direction == PageDirection::Before;
    // Each criterion's scan direction.
    let ascending: Vec<bool> = criteria.iter().map(|(_, d)| *d == backwards).collect();
    let dir_of = |asc: bool| if asc { "ASC" } else { "DESC" };
    // Ties on the sort values always break by ascending key (the reference
    // `sort_items` contract), whatever the sort direction.
    let key_dir = if backwards { "DESC" } else { "ASC" };

    // Engine keys are `u64` stored as `i64`: unsigned order puts the
    // non-negative half first, then the (high-partition) negative half.
    let key_order = |k: &str| {
        if rowid_key {
            format!("{k} {key_dir}")
        } else {
            format!("({k} < 0) {key_dir}, {k} {key_dir}")
        }
    };
    // `ORDER BY` terms of the criteria from `from` on, by their aliases.
    let sort_terms = |from: usize| -> Vec<String> {
        fields
            .iter()
            .zip(&ascending)
            .enumerate()
            .skip(from)
            .map(|(i, (f, asc))| {
                let a = sort_alias(i);
                let d = dir_of(*asc);
                if f.ty == ColumnType::Key {
                    format!("({a} < 0) {d}, {a} {d}")
                } else {
                    format!("{a} {d}")
                }
            })
            .collect()
    };
    let order_by = |k: &str| {
        let mut terms = sort_terms(0);
        terms.push(key_order(k));
        format!(" ORDER BY {}", terms.join(", "))
    };
    let limit = Value::Int(i64::try_from(fetch).unwrap_or(i64::MAX));

    // The cursor compiles to disjoint, seekable arms in scan order (#3881):
    // an `OR` across the unsigned halves (or across "sort value beyond" and
    // "tie, key beyond") makes SQLite scan the ordering index from its start,
    // so a deep page would cost work proportional to the preceding history.
    //
    // Each arm also carries its own `ORDER BY`: within a key arm the key's
    // unsigned half is fixed, and within a tie arm the sort values are too,
    // so those arms order by the bare key. Ordering them by the full tuple
    // would make SQLite sort the whole arm range before `LIMIT` whenever the
    // index cannot prove the fixed terms constant (#3987 review).
    let key_only = format!(" ORDER BY {KEY_ALIAS} {key_dir}");
    let arms: Vec<(String, Vec<Value>, Option<String>)> = match cursor.or(spec.cursor.as_ref()) {
        None => vec![(String::new(), Vec::new(), None)],
        Some(cur) => {
            let key_arms = if rowid_key {
                rowid_beyond_arms(key, cur.key, backwards)
            } else {
                unsigned_beyond_arms(key, cur.key, backwards)
            };
            if fields.is_empty() {
                key_arms
                    .into_iter()
                    .map(|a| (a, Vec::new(), Some(key_only.clone())))
                    .collect()
            } else {
                if cur.sort_values.len() != fields.len() {
                    return Err(ReadModelError::InvalidValue {
                        field: fields
                            .first()
                            .map(|f| f.name.to_owned())
                            .unwrap_or_default(),
                        reason: "the cursor must carry one sort value per sort field",
                    });
                }
                for (f, v) in fields.iter().zip(&cur.sort_values) {
                    check_cursor_value(f, v)?;
                }
                // The equality terms fixing the first `n` criteria at the
                // cursor. A key sort orders by `({s} < 0), {s}`, so its
                // ordering indexes lead with the sign term: the tie states
                // the (constant) sign too, so it seeks through the equality
                // prefix instead of filtering a scope row by row (#3884).
                let ties = |n: usize| -> (Vec<String>, Vec<Value>) {
                    let mut terms = Vec::new();
                    let mut vals = Vec::new();
                    for (f, v) in fields.iter().zip(&cur.sort_values).take(n) {
                        let s = operand(f.column);
                        terms.push(match (f.ty, v) {
                            (ColumnType::Key, Value::Int(x)) => {
                                format!("({s} < 0) = {} AND {s} = ?", i32::from(*x < 0))
                            }
                            _ => format!("{s} = ?"),
                        });
                        vals.push(v.clone());
                    }
                    (terms, vals)
                };
                let with = |mut terms: Vec<String>, arm: String| {
                    terms.push(arm);
                    terms.join(" AND ")
                };
                let (all_ties, all_vals) = ties(fields.len());
                // With a unique identity among the criteria, "every
                // criterion ties" is the cursor row itself: there is no key
                // tie arm, so a cursor whose row changed key (or vanished)
                // still resumes right after its identity.
                let tie_arms = if resource.identity.is_empty() {
                    key_arms
                } else {
                    Vec::new()
                };
                let mut arms: Vec<(String, Vec<Value>, Option<String>)> = tie_arms
                    .into_iter()
                    .map(|a| {
                        (
                            with(all_ties.clone(), a),
                            all_vals.clone(),
                            Some(key_only.clone()),
                        )
                    })
                    .collect();
                // Then each criterion's "beyond" arm, innermost first.
                let criteria = fields.iter().zip(&ascending).zip(&cur.sort_values);
                for (i, ((f, asc), v)) in criteria.enumerate().rev() {
                    let (pre, pre_vals) = ties(i);
                    let s = operand(f.column);
                    match (f.ty, v) {
                        (ColumnType::Key, Value::Int(x)) => {
                            // Each beyond arm fixes the sort value's unsigned
                            // half, so it orders without the (constant) sign
                            // term: SQLite cannot prove it constant through
                            // the alias and would sort the whole arm range
                            // before `LIMIT` (#3884 review).
                            let mut terms = vec![format!("{} {}", sort_alias(i), dir_of(*asc))];
                            terms.extend(sort_terms(i.saturating_add(1)));
                            terms.push(key_order(KEY_ALIAS));
                            let beyond_order = format!(" ORDER BY {}", terms.join(", "));
                            arms.extend(unsigned_beyond_arms(&s, *x, !*asc).into_iter().map(|a| {
                                (
                                    with(pre.clone(), a),
                                    pre_vals.clone(),
                                    Some(beyond_order.clone()),
                                )
                            }));
                        }
                        _ => {
                            let cmp = if *asc { ">" } else { "<" };
                            let mut vals = pre_vals;
                            vals.push(v.clone());
                            // Order from criterion `i` on: the fixed prefix
                            // is constant in this arm, and keeping it in the
                            // `ORDER BY` can force a temporary sort (#3759 review).
                            let mut terms = sort_terms(i);
                            terms.push(key_order(KEY_ALIAS));
                            let beyond_order = format!(" ORDER BY {}", terms.join(", "));
                            arms.push((
                                with(pre, format!("{s} {cmp} ?")),
                                vals,
                                Some(beyond_order),
                            ));
                        }
                    }
                }
                arms
            }
        }
    };

    // A mixed guarded `IN` in key order reads one arm per partial index
    // (#4190), crossed with the cursor's arms. Under another sort it stays
    // whole: that sort's own index gives the page order, which the guards'
    // partial indexes do not, so an arm could sort all its matches. A driven
    // read already has few rows, which each arm would only read again.
    let split = if key_ordered && driver.is_none() {
        mixed_split(resource, &spec.predicates)
    } else {
        None
    };
    let (clauses, arms) = match split {
        None => (clauses, arms),
        Some(split) => {
            let mut crossed = Vec::new();
            for s in &split.arms {
                for (arm, vals, order) in &arms {
                    let term = if arm.is_empty() {
                        s.term.clone()
                    } else {
                        format!("{} AND {arm}", s.term)
                    };
                    crossed.push((term, vals.clone(), order.clone()));
                }
            }
            (split.inert_clauses(&clauses), crossed)
        }
    };

    // The sort values are selected under aliases and ordered by them:
    // SQLite reads a bare integer-literal `ORDER BY` term as a result-column
    // position, so ordering by a constant-expression column (`"0"`, `"1"`)
    // directly would fail or silently sort by the wrong column. With no sort
    // the key itself is the (single) selected sort value.
    let select_sorts = if fields.is_empty() {
        format!("{} AS {SORT_ALIAS}", operand(key))
    } else {
        fields
            .iter()
            .enumerate()
            .map(|(i, f)| format!("{} AS {}", operand(f.column), sort_alias(i)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let arm_sql = |arm: &str, key_alias: &str| {
        let mut sql = format!("SELECT {key}{key_alias}, {select_sorts} FROM {from}");
        let mut all: Vec<&str> = clauses.iter().map(String::as_str).collect();
        if !arm.is_empty() {
            all.push(arm);
        }
        if !all.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&all.join(" AND "));
        }
        sql
    };
    let sql = if let [(arm, arm_params, arm_order)] = arms.as_slice() {
        // A lone cursor arm keeps its own `ORDER BY` too: a key arm fixes the
        // key's unsigned half, and ordering it by the full `(key < 0), key`
        // tuple would sort the whole range before the cursor ahead of `LIMIT`
        // (a `searchBefore` deep page, #3922).
        let mut sql = match arm_order {
            Some(o) => {
                let mut sql = arm_sql(arm, &format!(" AS {KEY_ALIAS}"));
                sql.push_str(o);
                sql
            }
            None => {
                let mut sql = arm_sql(arm, "");
                sql.push_str(&order_by(key));
                sql
            }
        };
        sql.push_str(" LIMIT ?");
        params.extend(arm_params.iter().cloned());
        params.push(limit);
        sql
    } else {
        // Each arm seeks its own range and stops after `fetch` rows; the outer
        // sort merges at most `arms * fetch` rows. The key is aliased so the
        // outer `ORDER BY` can name it (a subquery exposes no `rowid`).
        //
        // The predicate values are bound ONCE and referenced from every arm
        // by number (`?1`..`?P`): repeating them per arm would multiply the
        // bindings by the arm count, so a filter near the supported value cap
        // that fits on the first page would exceed SQLite's variable limit
        // when paginated (#3987 review). Arm values and the shared limit take
        // the following numbers.
        let pred_count = params.len();
        // Those of a driven read are numbered already ([`drive`]).
        let unnumbered = if driver.is_some() { 0 } else { pred_count };
        let mut next = pred_count + 1;
        let limit_no = next;
        next += 1;
        params.push(limit);
        let mut parts = Vec::with_capacity(arms.len());
        for (arm, arm_params, arm_order) in &arms {
            let raw = arm_sql(arm, &format!(" AS {KEY_ALIAS}"));
            let mut sql = number_placeholders(&raw, unnumbered, &mut next);
            match arm_order {
                Some(o) => sql.push_str(o),
                None => sql.push_str(&order_by(KEY_ALIAS)),
            }
            sql.push_str(&format!(" LIMIT ?{limit_no}"));
            parts.push(format!("SELECT * FROM ({sql})"));
            params.extend(arm_params.iter().cloned());
        }
        format!(
            "SELECT * FROM ({}){} LIMIT ?{limit_no}",
            parts.join(" UNION ALL "),
            order_by(KEY_ALIAS)
        )
    };
    let (sql, params) = within_variable_limit(sql, params);
    Ok(CompiledQuery {
        sql,
        params,
        residual,
    })
}

/// Rewrites the anonymous `?` placeholders of `sql` (outside quoted spans)
/// to numbered ones: the first `pred_count` map to `?1`..`?pred_count` (the
/// shared predicate bindings), the rest take fresh numbers from `next`.
fn number_placeholders(sql: &str, pred_count: usize, next: &mut usize) -> String {
    let fresh = std::iter::repeat_with(|| {
        let n = *next;
        *next += 1;
        n
    });
    renumber(sql, &mut (1..=pred_count).chain(fresh))
}

/// `sql` with each anonymous `?` outside quoted spans given the next of
/// `numbers`. A placeholder that has a number keeps it.
fn renumber(sql: &str, numbers: &mut impl Iterator<Item = usize>) -> String {
    map_placeholders(sql, |n| n.or_else(|| numbers.next()))
}

/// `sql` with the number of each placeholder outside quoted spans, `None` for an
/// anonymous one, replaced by what `number` makes of it, in order.
fn map_placeholders(sql: &str, mut number: impl FnMut(Option<usize>) -> Option<usize>) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let mut quote: Option<char> = None;
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        out.push(ch);
        match (quote, ch) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(ch),
            (None, '?') => {
                let mut digits = String::new();
                while let Some(d) = chars.next_if(char::is_ascii_digit) {
                    digits.push(d);
                }
                if let Some(n) = number(digits.parse().ok()) {
                    out.push_str(&n.to_string());
                }
            }
            (None, _) => {}
        }
    }
    out
}

/// SQLite's default `SQLITE_MAX_VARIABLE_NUMBER`, which the builds used here keep.
const MAX_VARIABLES: usize = 32_766;

/// A statement and its bindings, as they are when SQLite takes that many, else
/// with one binding per distinct value. So a filter that repeats its values is
/// readable by every plan, not only by a driven one ([`drive`], #5173). What has
/// too many distinct values too stays as it is, for SQLite to refuse. Only for a
/// finished statement: a `LIMIT` may then share its binding with a filter value,
/// so neither can be taken away from it.
pub(crate) fn within_variable_limit(sql: String, params: Vec<Value>) -> (String, Vec<Value>) {
    if params.len() <= MAX_VARIABLES {
        return (sql, params);
    }
    let mut numbers: BTreeMap<&Value, usize> = BTreeMap::new();
    let mut distinct: Vec<Value> = Vec::new();
    // By the old number, less one.
    let shared: Vec<usize> = params
        .iter()
        .map(|v| {
            *numbers.entry(v).or_insert_with(|| {
                distinct.push(v.clone());
                distinct.len()
            })
        })
        .collect();
    if distinct.len() > MAX_VARIABLES {
        return (sql, params);
    }
    // SQLite gives an anonymous placeholder the number after the largest so far.
    let mut largest = 0_usize;
    let sql = map_placeholders(&sql, |n| {
        let n = n.unwrap_or_else(|| largest.saturating_add(1));
        largest = largest.max(n);
        shared.get(n.saturating_sub(1)).copied()
    });
    (sql, distinct)
}

/// The disjoint arms, in scan order, of "`col` lies strictly beyond `cursor`
/// in unsigned order", forwards (`>`) or, when `backwards`, (`<`). Each arm
/// is a single seekable range on an ordering index `((col < 0), col)`: an
/// equality on the half, then a one-sided bound (#3881). The cursor is
/// inlined as an integer literal (no injection surface: it is an `i64`).
fn unsigned_beyond_arms(col: &str, cursor: i64, backwards: bool) -> Vec<String> {
    match (backwards, cursor >= 0) {
        (false, true) => vec![
            format!("({col} < 0) = 0 AND {col} > {cursor}"),
            format!("({col} < 0) = 1"),
        ],
        (false, false) => vec![format!("({col} < 0) = 1 AND {col} > {cursor}")],
        (true, true) => vec![format!("({col} < 0) = 0 AND {col} < {cursor}")],
        (true, false) => vec![
            format!("({col} < 0) = 1 AND {col} < {cursor}"),
            format!("({col} < 0) = 0"),
        ],
    }
}

/// The `rowid` key column name: never negative, so ordered signed.
pub const ROWID: &str = "rowid";

/// [`unsigned_beyond_arms`] for a [`ROWID`] key, which is never negative:
/// one seekable range on the rowid. A negative cursor (never issued for a
/// rowid) keeps the unsigned meaning: every rowid precedes it.
fn rowid_beyond_arms(col: &str, cursor: i64, backwards: bool) -> Vec<String> {
    match (backwards, cursor >= 0) {
        (false, true) => vec![format!("{col} > {cursor}")],
        (true, true) => vec![format!("{col} < {cursor}")],
        (false, false) => vec!["0".to_owned()],
        (true, false) => vec![format!("{col} >= 0")],
    }
}

/// SQL for "`col` `op` `?`" in unsigned order, for engine keys stored as
/// `i64` (`op` is one of `<`, `<=`, `>`, `>=`). Binds the value three times.
fn unsigned_cmp_sql(col: &str, op: &str) -> String {
    let strict = op.trim_end_matches('=');
    format!("((({col} < 0) {strict} (? < 0)) OR (({col} < 0) = (? < 0) AND {col} {op} ?))")
}

/// Unsigned order of engine keys stored as `i64`.
pub fn key_cmp(a: i64, b: i64) -> std::cmp::Ordering {
    (a as u64).cmp(&(b as u64))
}

/// The canonical display order of two `(sort values, key)` rows under
/// `spec` (ignoring the page direction): the values of its
/// [`order_criteria`] lexicographically, each in its criterion's direction, ties by ascending unsigned key. The SQL
/// `ORDER BY`, the shard merge and the reference harness all follow this one
/// definition.
pub fn row_order(
    resource: &ResourceDecl,
    spec: &QuerySpec,
    a: (&[Value], i64),
    b: (&[Value], i64),
) -> std::cmp::Ordering {
    row_order_resolved(&resolved_order(resource, spec), a, b)
}

/// `spec`'s ordering criteria ([`order_criteria`]) resolved once to each
/// column's type and direction, so a sort comparator ([`row_order_resolved`])
/// does no allocation or field lookup per comparison.
pub fn resolved_order(resource: &ResourceDecl, spec: &QuerySpec) -> Vec<(ColumnType, bool)> {
    order_criteria(resource, &spec.sort)
        .iter()
        .map(|s| {
            (
                resource
                    .field(&s.field)
                    .map_or(ColumnType::Integer, |f| f.ty),
                s.descending,
            )
        })
        .collect()
}

/// [`row_order`] over criteria already resolved by [`resolved_order`].
pub fn row_order_resolved(
    order: &[(ColumnType, bool)],
    a: (&[Value], i64),
    b: (&[Value], i64),
) -> std::cmp::Ordering {
    const ABSENT: Value = Value::Null;
    for (i, (ty, descending)) in order.iter().enumerate() {
        let o = value_cmp(
            *ty,
            a.0.get(i).unwrap_or(&ABSENT),
            b.0.get(i).unwrap_or(&ABSENT),
        );
        let o = if *descending { o.reverse() } else { o };
        if o.is_ne() {
            return o;
        }
    }
    key_cmp(a.1, b.1)
}

/// The one ordering of two values of a field of type `ty`: unsigned for
/// engine keys, SQLite BINARY order otherwise.
pub fn value_cmp(ty: ColumnType, a: &Value, b: &Value) -> std::cmp::Ordering {
    match (ty, a, b) {
        (ColumnType::Key, Value::Int(x), Value::Int(y)) => key_cmp(*x, *y),
        _ => a.cmp(b),
    }
}

/// One token of a Camunda wildcard pattern.
#[derive(Clone, Copy, PartialEq)]
enum LikeToken {
    /// `*`: any run.
    Any,
    /// `?`: one character.
    One,
    /// A literal character, unescaped. A trailing lone `\` is itself.
    Lit(char),
}

fn like_tokens(pattern: &str) -> Vec<LikeToken> {
    let mut toks = Vec::new();
    let mut it = pattern.chars();
    while let Some(c) = it.next() {
        toks.push(match c {
            '\\' => LikeToken::Lit(it.next().unwrap_or('\\')),
            '*' => LikeToken::Any,
            '?' => LikeToken::One,
            o => LikeToken::Lit(o),
        });
    }
    toks
}

/// The literal prefix every match of the `$like` pattern starts with.
pub fn like_prefix(pattern: &str) -> String {
    like_tokens(pattern)
        .iter()
        .map_while(|t| match t {
            LikeToken::Lit(c) => Some(*c),
            LikeToken::Any | LikeToken::One => None,
        })
        .collect()
}

/// The least string greater than every string starting with `prefix` (in
/// SQLite's BINARY order, which for UTF-8 is code-point order): the prefix
/// with its last character incremented, carrying past `char::MAX`. `None`
/// when no such bound exists (an empty or all-`char::MAX` prefix).
pub fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let next = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32);
        if let Some(n) = next {
            chars.push(n);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

/// What SQL decides of a `$like` pattern (#4208). Plain comparisons, not
/// `GLOB` or `LIKE`: those stop at an embedded NUL or fold case.
struct LikeSeek {
    prefix: String,
    /// The pattern has no wildcard: it matches `prefix` only.
    whole: bool,
    /// The terms select exactly the matches: nothing but `*` follows the
    /// prefix. Otherwise they select a superset.
    exact: bool,
}

impl LikeSeek {
    fn of(pattern: &str) -> Self {
        let prefix = like_prefix(pattern);
        let toks = like_tokens(pattern);
        let rest = toks.get(prefix.chars().count()..).unwrap_or_default();
        Self {
            whole: rest.is_empty(),
            exact: rest.iter().all(|t| *t == LikeToken::Any),
            prefix,
        }
    }

    /// The `WHERE` terms on column `c` and their values; `range` spells
    /// `c <op> ?`.
    fn terms(self, c: &str, range: impl Fn(&str) -> String) -> (Vec<String>, Vec<Value>) {
        if self.whole {
            return (vec![format!("{c} = ?")], vec![Value::Text(self.prefix)]);
        }
        if self.prefix.is_empty() {
            return (vec![format!("{c} IS NOT NULL")], Vec::new());
        }
        let upper = prefix_upper_bound(&self.prefix);
        let mut terms = vec![range(">=")];
        let mut values = vec![Value::Text(self.prefix)];
        if let Some(upper) = upper {
            terms.push(range("<"));
            values.push(Value::Text(upper));
        }
        (terms, values)
    }
}

/// The range of the literal prefix of the `$like` `p` on column `c`, as one term
/// and the values it binds, which [`compile`] binds too. `None` for another
/// operator, and for a pattern without a wildcard, which is an equality.
pub(crate) fn like_range(c: &str, p: &Predicate) -> Option<(String, Vec<Value>)> {
    let (Op::Like, [Value::Text(pattern)]) = (p.op, p.values.as_slice()) else {
        return None;
    };
    let seek = LikeSeek::of(pattern);
    if seek.whole {
        return None;
    }
    if seek.prefix.is_empty() {
        // Every text. Unlike `IS NOT NULL` SQLite can seek it.
        return Some((format!("{c} >= ''"), Vec::new()));
    }
    let (terms, values) = seek.terms(c, |op| format!("{c} {op} ?"));
    Some((terms.join(" AND "), values))
}

/// Camunda wildcard match (`*` any run, `?` one character, `\` escapes).
pub fn like_matches(pattern: &str, text: &str) -> bool {
    let toks = like_tokens(pattern);
    let text: Vec<char> = text.chars().collect();
    // Greedy backtracking with a remembered `*` position: linear for patterns
    // without `*`, O(pattern * text) only in the worst `*` case.
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;
    while ti < text.len() {
        match toks.get(pi) {
            Some(LikeToken::Any) => {
                star = Some((pi, ti));
                pi += 1;
                continue;
            }
            Some(LikeToken::One) => {
                pi += 1;
                ti += 1;
                continue;
            }
            Some(LikeToken::Lit(c)) if text.get(ti) == Some(c) => {
                pi += 1;
                ti += 1;
                continue;
            }
            _ => {}
        }
        match star {
            Some((sp, st)) => {
                star = Some((sp, st + 1));
                pi = sp + 1;
                ti = st + 1;
            }
            None => return false,
        }
    }
    while toks.get(pi) == Some(&LikeToken::Any) {
        pi += 1;
    }
    pi == toks.len()
}

/// The reference (in-memory) semantics of one predicate over a field value:
/// exactly what the compiled SQL computes. Used for residual evaluation and by
/// the differential harness.
pub fn eval_predicate(ty: ColumnType, value: &Value, p: &Predicate) -> bool {
    let first = p.values.first();
    let cmp = |want: fn(std::cmp::Ordering) -> bool| match (value, first) {
        (Value::Null, _) | (_, None) => false,
        (v, Some(x)) => want(value_cmp(ty, v, x)),
    };
    match p.op {
        Op::Eq => cmp(|o| o.is_eq()),
        Op::Neq => *value != Value::Null && first != Some(value),
        Op::Gt => cmp(|o| o.is_gt()),
        Op::Gte => cmp(|o| o.is_ge()),
        Op::Lt => cmp(|o| o.is_lt()),
        Op::Lte => cmp(|o| o.is_le()),
        Op::In => *value != Value::Null && p.values.contains(value),
        Op::NotIn => *value != Value::Null && !p.values.contains(value),
        Op::Like => match (value, first) {
            (Value::Text(t), Some(Value::Text(pat))) => like_matches(pat, t),
            _ => false,
        },
        Op::IsNull => *value == Value::Null,
        Op::IsNotNull => *value != Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Over non-negative rowids the signed `rowid` arms select exactly the
    /// rows the unsigned arms do, for every cursor sign and direction
    /// (#3996), so dropping `(rowid < 0)` from the key order is sound.
    #[test]
    fn rowid_arms_match_unsigned_arms_on_rowids() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE t (v INTEGER)").unwrap();
        for _ in 0..8 {
            c.execute_batch("INSERT INTO t (v) VALUES (0)").unwrap();
        }
        let rows = |arms: Vec<String>| -> Vec<i64> {
            let mut out = Vec::new();
            for a in arms {
                let mut st = c
                    .prepare(&format!("SELECT rowid FROM t WHERE {a} ORDER BY rowid"))
                    .unwrap();
                let got = st.query_map([], |r| r.get::<_, i64>(0)).unwrap();
                out.extend(got.map(Result::unwrap));
            }
            out.sort_unstable();
            out
        };
        for cursor in [-5, -1, 0, 1, 4, 8, 9, i64::MAX, i64::MIN] {
            for backwards in [false, true] {
                assert_eq!(
                    rows(rowid_beyond_arms(ROWID, cursor, backwards)),
                    rows(unsigned_beyond_arms(ROWID, cursor, backwards)),
                    "cursor {cursor} backwards {backwards}"
                );
            }
        }
    }

    /// A `rowid` key orders by the bare rowid; any other key keeps the
    /// unsigned `(key < 0)` half first.
    #[test]
    fn rowid_key_orders_signed() {
        use crate::query::resources::message_subscriptions::CORRELATED_MESSAGE_SUBSCRIPTIONS;
        let spec = QuerySpec {
            predicates: Vec::new(),
            sort: Vec::new(),
            cursor: None,
            direction: PageDirection::After,
            limit: 10,
        };
        let q = compile(&CORRELATED_MESSAGE_SUBSCRIPTIONS, &spec, None, 11).unwrap();
        assert!(q.sql.contains("ORDER BY rowid ASC"), "{}", q.sql);
        assert!(!q.sql.contains("rowid < 0"), "{}", q.sql);
    }
}
