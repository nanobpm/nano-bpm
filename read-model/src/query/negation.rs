//! Seeking a filter that may match most rows or almost none: a negation
//! (#4180), a presence floor (#5072) or the prefix of a `$like` (#4208).
//!
//! SQLite cannot seek `col <> ?`, so a `$neq`/`$notIn` whose matches are few
//! walks every excluded row. The matches *are* seekable as the open ranges
//! between the excluded values (`col < v OR col > v`), but that plan loses
//! the page order: it reads and sorts the whole match set, which is most of
//! the table when the filter is not selective.
//!
//! A presence floor (`col > 0`, see [`is_presence_floor`]) is one such range.
//! It usually matches nearly every row, so the compiler leaves it in the
//! order walk, which passes every absent row when few are present. Any other
//! range is already planned as a seek and needs no choice here, and neither
//! does a floor the ordinary plan seeks: beside a tighter filter on its field
//! ([`superseded`]), or in a count through an index that also serves the
//! equalities ([`index_seeks`]).
//!
//! In a page, such an index has the same two sides within its group (#5229): the
//! seek sorts every row of the group that has a value, and the order walk passes
//! every one that has none. So that floor is probed as a [`scoped`] candidate,
//! which counts the matches of its group only, and its trials walk
//! ([`trial_plan`]). A page that must run to its end seeks, as before.
//!
//! A presence test (`col IS NOT NULL`, see [`presence_range`]) is a floor too: the
//! range of every value of its column (#4194). So is a `$like`: the range of its
//! literal prefix, which one letter can make most of the table. What the pattern
//! asks beyond the prefix is tested on each row either way. "Floor" means any of
//! these below, but only a presence floor is ever [`scoped`].
//!
//! Neither plan is right for both cases and nothing in the query tells them
//! apart, so [`choose`] looks at the [`candidates`]: it reads at most
//! [`SPARSE_ROWS`] entries of the ranges. When an index seeks another filter
//! ([`narrowed`]), a page with a negation, and a count with either, first tries
//! the ordinary plan for [`FIRST_TRIAL`] steps: if that filter leaves it few
//! rows, it ends before a probe would (#5173).
//! Then negations are always probed. A floor usually matches nearly every row, so a
//! page first tries the ordinary plan within [`trial_steps`], which is enough
//! whenever that plan seeks its rows or finds them densely, and probes its
//! floors only when that runs out.
//!
//! A floor with more matches than that, behind a long run of absent rows, suits
//! neither bound: the walk passes every absent row (#5108). So a page that is
//! read in one chunk goes on in turns, a longer trial and then a probe
//! [`widened`] in step, until either plan ends. That costs a small multiple of
//! the cheaper plan, however much the other one would. A page read in many
//! chunks keeps the ordinary plan: a driven one sorts its matches once a chunk.
//!
//! If the entries end within that bound, the read is *driven* by the ranges
//! and sorts at most that many rows; of several such filters the one with the
//! fewest matches drives. Otherwise the ordinary plan runs. Both
//! plans keep the original predicate, so the choice can only change what a
//! read costs, never what it returns.

use rusqlite::Connection;

use super::ReadModelError;
use super::compiler::{
    FloorPlan, GroupIndex, Predicate, ROWID, indexes_behind_equality, is_presence_floor,
    is_presence_test, like_range, operand, presence_range,
};
use super::field::{ColumnType, FieldDecl, Op, ResourceDecl, Value};
use super::resources::indexes_on;
use super::step_budget::{
    STEP_GRANULARITY, STEPS_PER_ROW, is_interrupt, steps_for_rows, with_step_budget,
};
use crate::store::history::sources;

/// The most matches a range-driven read may sort.
pub const SPARSE_ROWS: u64 = 1_000;

/// The most excluded values rewritten into ranges: each adds an arm to a
/// compound `SELECT`, which SQLite limits to 500.
const MAX_EXCLUDED: usize = 64;

/// VM instructions of the read's budget required per row the ranges may
/// drive, so a driven read cannot spend a budget the order walk would fit.
const BUDGET_STEPS_PER_ROW: u64 = 128;

/// The same for a floor probed on its own. The order walk then already ran out
/// of its trial, so less is kept for it: a driven read takes about 20 per row.
const FLOOR_STEPS_PER_ROW: u64 = 32;

/// Alias of the key a [`Driver`] yields; no table has such a column.
const DRIVER_KEY: &str = "nano_drv_k";

/// The key subquery that drives a read, with its bound values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Driver {
    /// The table it reads, as the resource names it.
    table: &'static str,
    /// Of a negation, not of a presence floor.
    pub(crate) negation: bool,
    /// Of a presence floor within the group of an equality ([`scoped`]).
    pub(crate) scoped: bool,
    sql: String,
    /// Each is a value its predicates bind too, so that
    /// [`drive`](super::compiler::drive) can share their bindings.
    pub(crate) params: Vec<Value>,
}

impl Driver {
    /// The `FROM` source: `CROSS JOIN` pins the driver as the outer loop. Where the
    /// key is no primary key but has an index of its own, that index is named:
    /// SQLite could else serve another filter for every key, which costs the square
    /// of the matches (#4208).
    pub(crate) fn source_sql(&self, resource: &ResourceDecl) -> String {
        let by_key = indexes_on(resource.table)
            .find(|i| i.where_clause.is_none() && i.columns == [resource.key_column])
            .map_or_else(String::new, |i| format!(" INDEXED BY {}", i.name));
        format!("({}) CROSS JOIN {}{by_key}", self.sql, resource.table)
    }

    /// The `WHERE` term joining the table to the driver. The `+` keeps a
    /// cursor's key bound out of the driver, which SQLite would then read as a
    /// key range, walking the rows the driver exists to skip.
    pub(crate) fn join_sql(&self, resource: &ResourceDecl) -> String {
        format!("{}.{} = +{DRIVER_KEY}", resource.table, resource.key_column)
    }
}

/// The keys of the rows `term` admits, one arm of a [`Driver`].
fn arm(resource: &ResourceDecl, term: &str) -> String {
    format!(
        "SELECT {} AS {DRIVER_KEY} FROM {} WHERE {term}",
        resource.key_column, resource.table
    )
}

/// The term of the presence floor `floor` on `f`, with a literal: the original
/// predicate already binds the cutoff, and a second binding could pass SQLite's
/// variable limit.
fn floor_term(f: &FieldDecl, floor: &Predicate) -> Option<String> {
    let [Value::Int(cutoff)] = floor.values.as_slice() else {
        return None;
    };
    let op = if floor.op == Op::Gt { ">" } else { ">=" };
    Some(format!("{} {op} {cutoff}", operand(f.column)))
}

/// The ranges `predicate` selects, or `None` when it is not a negation or a
/// floor the field pushes down. The arms are disjoint, so no key repeats, and like the
/// negation itself none of them matches NULL.
fn ranges(resource: &ResourceDecl, predicate: &Predicate) -> Option<Driver> {
    let f = resource.field(&predicate.field)?;
    if !f.ops.contains(&predicate.op) {
        return None;
    }
    if is_presence_test(predicate) {
        return Some(Driver {
            table: resource.table,
            negation: false,
            scoped: false,
            sql: arm(resource, &presence_range(resource, f, predicate)?),
            params: Vec::new(),
        });
    }
    if is_presence_floor(f, predicate) {
        let term = floor_term(f, predicate)?;
        return Some(Driver {
            table: resource.table,
            negation: false,
            scoped: false,
            sql: arm(resource, &term),
            params: Vec::new(),
        });
    }
    if predicate.op == Op::Like {
        let (term, params) = like_range(&operand(f.column), predicate)?;
        return Some(Driver {
            table: resource.table,
            negation: false,
            scoped: false,
            sql: arm(resource, &term),
            params,
        });
    }
    if !matches!(predicate.op, Op::Neq | Op::NotIn) {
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
        for v in g.values {
            // A literal: the predicate binds only the excluded values.
            if !excluded.contains(&Value::Int(*v)) {
                terms.push(format!("{c} = {v} AND {}", g.sql(&c)));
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
        .map(|t| arm(resource, t))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    Some(Driver {
        table: resource.table,
        negation: true,
        scoped: false,
        sql,
        params,
    })
}

/// The rows `floor` selects within the group of the equalities beside it, where
/// a declared index leads with their columns and continues with the floor's
/// (#5229). `None` without such an index, or with more than [`MAX_EXCLUDED`]
/// values. Beside an equality on a key field the group must be one of a key:
/// any other holds more rows than the ordinary plan reads.
fn scoped(resource: &ResourceDecl, predicates: &[Predicate], floor: &Predicate) -> Option<Driver> {
    let f = resource
        .field(&floor.field)
        .filter(|f| is_presence_floor(f, floor) && f.ops.contains(&floor.op))?;
    let bound = floor_term(f, floor)?;
    let key = |p: &&Predicate| {
        resource
            .field(&p.field)
            .is_some_and(|g| g.ty == ColumnType::Key)
    };
    let by_key = scoped_by_key(resource, predicates);
    // The one with the most equalities has the smallest group.
    let GroupIndex { group, arms, split } = indexes_behind_equality(resource, predicates, f)
        .filter(|i| !by_key || i.group.iter().any(key))
        .max_by_key(|i| i.group.len())?;
    let values: usize = group.iter().map(|p| p.values.len()).sum();
    if values.saturating_mul(arms.len()) > MAX_EXCLUDED {
        return None;
    }
    let mut sql = Vec::new();
    let mut params = Vec::new();
    for literal in arms {
        let mut terms = Vec::new();
        for p in &group {
            let c = operand(resource.field(&p.field)?.column);
            let marks = vec!["?"; p.values.len()].join(", ");
            // Inert beside the literal it is split by, as in the page itself.
            let inert = if split.is_some_and(|s| std::ptr::eq(s, *p)) {
                "+"
            } else {
                ""
            };
            terms.push(match p.op {
                Op::Eq => format!("{c} = ?"),
                _ => format!("{inert}{c} IN ({marks})"),
            });
            params.extend(p.values.iter().cloned());
        }
        if !literal.is_empty() {
            terms.push(literal);
        }
        terms.push(bound.clone());
        sql.push(arm(resource, &terms.join(" AND ")));
    }
    Some(Driver {
        table: resource.table,
        negation: false,
        scoped: true,
        sql: sql.join(" UNION ALL "),
        params,
    })
}

/// How a page plans its presence floors. On trial beside a [`scoped`]
/// candidate it walks: the trial ends a long walk, and the seek it would
/// otherwise take is what sorts a dense group.
pub(crate) fn trial_plan(trial: bool, candidates: &[Driver]) -> FloorPlan {
    if trial && candidates.iter().any(|d| d.scoped) {
        FloorPlan::Walk
    } else {
        FloorPlan::Page
    }
}

/// Whether an equality on a key field already narrows the read to that key's
/// rows, so probing the filter would only add work.
fn scoped_by_key(resource: &ResourceDecl, predicates: &[Predicate]) -> bool {
    predicates.iter().any(|p| {
        matches!(p.op, Op::Eq | Op::In)
            && resource
                .field(&p.field)
                .is_some_and(|f| f.ty == ColumnType::Key && f.ops.contains(&p.op))
    })
}

/// The least value a lower bound on an integer column admits.
fn least_admitted(p: &Predicate) -> Option<i64> {
    match (p.op, p.values.as_slice()) {
        (Op::Gt, [Value::Int(v)]) => Some(v.saturating_add(1)),
        (Op::Gte, [Value::Int(v)]) => Some(*v),
        _ => None,
    }
}

/// Whether the ordinary plan seeks inside the presence floor at `at` through
/// another filter on the same field: an equality or a tighter lower bound
/// implies the floor, and an upper bound closes its range. An equal bound
/// that is not itself a floor supersedes it in either order; of equal floors
/// the first stands for the rest. Any other operator on the field decides a
/// presence test, as it never matches an absent value or only matches those.
fn superseded(resource: &ResourceDecl, predicates: &[Predicate], at: usize) -> bool {
    let Some(floor) = predicates.get(at) else {
        return false;
    };
    if is_presence_test(floor) {
        return predicates.iter().enumerate().any(|(i, p)| {
            p.field == floor.field
                && resource
                    .field(&p.field)
                    .is_some_and(|f| f.ops.contains(&p.op))
                && if is_presence_test(p) {
                    i < at
                } else {
                    p.op != Op::Like
                }
        });
    }
    let (Some(f), Some(least)) = (resource.field(&floor.field), least_admitted(floor)) else {
        return false;
    };
    is_presence_floor(f, floor)
        && predicates.iter().enumerate().any(|(i, p)| {
            i != at
                && p.field == floor.field
                && f.ops.contains(&p.op)
                && match p.op {
                    Op::Eq | Op::In => p
                        .values
                        .iter()
                        .all(|v| matches!(v, Value::Int(v) if *v >= least)),
                    Op::Gt | Op::Gte => least_admitted(p).is_some_and(|l| {
                        l > least || (l == least && (i < at || !is_presence_floor(f, p)))
                    }),
                    Op::Lt | Op::Lte => true,
                    _ => false,
                }
        })
}

/// Whether a declared index seeks the presence floor `floor` behind every
/// equality of `predicates`, so an ordinary count reads only rows inside the
/// floor. False when another filter could be seeked too: the planner may then
/// prefer its index.
fn index_seeks(resource: &ResourceDecl, predicates: &[&Predicate], floor: &Predicate) -> bool {
    let Some(f) = resource
        .field(&floor.field)
        .filter(|f| is_presence_floor(f, floor))
    else {
        return false;
    };
    let mut equal: Vec<&Predicate> = Vec::new();
    // Distinct: several equalities on one column take one index column.
    let mut columns: Vec<&str> = Vec::new();
    for p in predicates.iter().copied().filter(|p| *p != floor) {
        let Some(g) = resource.field(&p.field) else {
            return false;
        };
        match p.op {
            Op::Neq | Op::NotIn => {}
            Op::Eq | Op::In if g.ops.contains(&p.op) => {
                equal.push(p);
                if !columns.contains(&g.column) {
                    columns.push(g.column);
                }
            }
            _ => return false,
        }
    }
    indexes_on(resource.table).any(|idx| {
        let Some((lead, rest)) = idx.columns.split_at_checked(columns.len()) else {
            return false;
        };
        rest.first()
            .is_some_and(|c| c.strip_suffix(" DESC").unwrap_or(c) == f.column)
            && columns.iter().all(|c| lead.contains(c))
            && idx.where_clause.is_none_or(|w| {
                equal.iter().any(|p| {
                    resource.guards.iter().any(|guard| {
                        guard.field == p.field
                            && !guard.sole
                            && guard.implied_by(&p.values)
                            && resource
                                .field(&p.field)
                                .is_some_and(|g| guard.sql(&operand(g.column)) == w)
                    })
                })
            })
    })
}

/// What a read is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Purpose {
    Count,
    Page,
}

/// The filters of `predicates` (already validated) that may drive a read, in
/// the order [`choose`] probes them. Empty when only the ordinary plan can
/// serve the read well.
pub(crate) fn candidates(
    resource: &ResourceDecl,
    predicates: &[Predicate],
    purpose: Purpose,
) -> Vec<Driver> {
    // An empty `IN` admits no row, which the ordinary plan sees at once.
    let nothing = predicates.iter().any(|p| {
        p.op == Op::In
            && p.values.is_empty()
            && resource
                .field(&p.field)
                .is_some_and(|f| f.ops.contains(&p.op))
    });
    // A bare `rowid` cannot be told apart across the join.
    if nothing || resource.key_column == ROWID {
        return Vec::new();
    }
    let by_key = scoped_by_key(resource, predicates);
    if by_key && purpose == Purpose::Count {
        return Vec::new();
    }
    let useful: Vec<&Predicate> = predicates
        .iter()
        .enumerate()
        .filter(|(i, _)| !superseded(resource, predicates, *i))
        .map(|(_, p)| p)
        .collect();
    // Negations first: the ordinary plan never seeks one, so they have the
    // first claim on the probes' budget.
    let (negations, floors): (Vec<&Predicate>, Vec<&Predicate>) = useful
        .iter()
        .copied()
        .partition(|p| matches!(p.op, Op::Neq | Op::NotIn) && !is_presence_test(p));
    // The compiler spells a count's only presence test or `$like` as a range.
    let sought = |p: &Predicate| {
        ((is_presence_test(p) || p.op == Op::Like) && predicates.len() == 1)
            || index_seeks(resource, &useful, p)
    };
    let floors = floors
        .into_iter()
        .filter(|p| purpose == Purpose::Page || !sought(p))
        .filter_map(|p| {
            let in_group = (purpose == Purpose::Page)
                .then(|| scoped(resource, predicates, p))
                .flatten();
            // All matches of the floor say nothing of a key's few rows.
            in_group.or_else(|| ranges(resource, p).filter(|_| !by_key))
        });
    negations
        .into_iter()
        .filter(|_| !by_key)
        .filter_map(|p| ranges(resource, p))
        .chain(floors)
        .collect()
}

/// Whether an index leads with the column of a filter that is no negation and
/// no presence floor. Only then can the ordinary plan have few rows to read, so
/// that a probe costs more than the read (#5173).
pub(crate) fn narrowed(resource: &ResourceDecl, predicates: &[Predicate]) -> bool {
    predicates.iter().any(|p| {
        matches!(p.op, Op::Eq | Op::In | Op::Gt | Op::Gte | Op::Lt | Op::Lte)
            && resource.field(&p.field).is_some_and(|f| {
                f.ops.contains(&p.op)
                    && !is_presence_floor(f, p)
                    && indexes_on(resource.table).any(|idx| {
                        idx.columns
                            .first()
                            .is_some_and(|c| c.strip_suffix(" DESC").unwrap_or(c) == f.column)
                    })
            })
    })
}

/// The VM instructions the ordinary plan may take before the first probe: less
/// than a probe that finds too many matches takes (about 5,000), yet enough for
/// about 200 rows. A read that goes on to the probe has lost only this.
const FIRST_TRIAL: u64 = 2 * STEP_GRANULARITY;

/// [`FIRST_TRIAL`], or `None` when it is more than an eighth of the `steps` left
/// for planning.
pub(crate) fn first_trial(steps: u64) -> Option<u64> {
    (FIRST_TRIAL <= steps / 8).then_some(FIRST_TRIAL)
}

/// How much wider each probe of a floor is than the last one, which it passed.
const WIDEN: u64 = 4;

/// The bound of the next probe of a floor that has more than `bound` matches.
pub(crate) fn widened(bound: u64) -> u64 {
    bound.saturating_mul(WIDEN)
}

/// The VM instructions the ordinary plan may spend on `rows` rows before the
/// [`candidates`] are probed for up to `bound` matches, of `steps` left for
/// planning: what a plan that finds its rows without a long walk needs, or once
/// a narrower probe was passed, what reading that many matches could cost. At
/// most an eighth of `steps`.
pub(crate) fn trial_steps(rows: usize, bound: u64, steps: u64) -> u64 {
    let passed = if bound > SPARSE_ROWS {
        bound / WIDEN
    } else {
        0
    };
    u64::try_from(rows)
        .unwrap_or(u64::MAX)
        .min(SPARSE_ROWS)
        .max(passed)
        .saturating_mul(STEPS_PER_ROW)
        .min(steps / 8)
}

/// The most the probes of one store for up to `bound` matches may spend when
/// `steps` are left for them.
fn probe_steps(steps: u64, bound: u64) -> u64 {
    (steps / 4).min(steps_for_rows(bound))
}

/// Whether `planning` steps pay for the probe of a floor: one that runs until
/// the progress handler is called once, as no shorter one can be bounded.
pub(crate) fn can_probe(planning: u64) -> bool {
    probe_steps(planning, SPARSE_ROWS) >= STEP_GRANULARITY
}

/// Which presence floors [`choose`] probes. It always probes negations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Floors {
    /// All, and one with at most this many matches can drive. Admitted as
    /// conservatively as a negation: at most the first trial of the ordinary
    /// plan ran before.
    UpTo(u64),
    /// Like [`Floors::UpTo`], after a trial of the ordinary plan ran out. As
    /// that plan already failed, a floor alone is admitted on fewer steps.
    AfterTrial(u64),
    /// Only to beat a negation that can drive. Otherwise they stay candidates,
    /// for after a trial of the ordinary plan.
    BesideDriver,
}

/// The driver for a read that may spend `steps` VM instructions: the one of
/// `candidates` with the fewest matches, when they are few enough, or `None`
/// for the ordinary plan. Leaves in `candidates` what is still undecided: floors
/// not probed yet, or that passed the bound where a wider one could still be
/// paid. Also returns the steps the probes took: about a quarter of `planning` at most, but
/// up to a quarter of `steps` to find a first negation that can drive, however
/// little planning is left. [`Allowance::choose`](super::read::Allowance::choose)
/// takes what `planning` cannot pay from `steps`.
pub(crate) fn choose(
    conn: &Connection,
    candidates: &mut Vec<Driver>,
    floors: Floors,
    steps: u64,
    planning: u64,
) -> Result<(Option<Driver>, u64), ReadModelError> {
    let mut worked = 0u64;
    // A probe reads up to `limit` keys, and its filter drives the read if it
    // ends sooner. The next one then only has to beat it.
    let (bound, per_row) = match floors {
        Floors::AfterTrial(rows) if candidates.iter().all(|d| !d.negation) => {
            (rows, FLOOR_STEPS_PER_ROW)
        }
        Floors::UpTo(rows) | Floors::AfterTrial(rows) => (rows, BUDGET_STEPS_PER_ROW),
        Floors::BesideDriver => (SPARSE_ROWS, BUDGET_STEPS_PER_ROW),
    };
    let payable = steps / per_row;
    let mut limit = bound.min(payable).saturating_add(1);
    let mut passed = Vec::new();
    // Floors a probe could not finish, or never started, for lack of steps:
    // a later, wider round can still find them narrow (#5108).
    let mut unfinished = Vec::new();
    let mut best = None;
    let share = probe_steps(planning, bound);
    let mut left = share;
    // However little is left, a negation is worth a probe: the ordinary plan can
    // need far more to pass the rows it excludes.
    if candidates.first().is_some_and(|d| d.negation) {
        left = left.max(probe_steps(steps, bound)).max(STEP_GRANULARITY);
    }
    let mut rest = std::mem::take(candidates).into_iter().peekable();
    while let Some(driver) =
        rest.next_if(|d| d.negation || floors != Floors::BesideDriver || best.is_some())
    {
        // Only the first negation found is worth steps of the read.
        if !driver.negation || best.is_some() {
            left = left.min(share.saturating_sub(worked));
        }
        let least = if driver.negation { 1 } else { STEP_GRANULARITY };
        // A view over a history segment (ADR 0075) is read whole for each key.
        if !sources::is_indexed(conn, driver.table) {
            break;
        }
        if left < least {
            unfinished.push(driver);
            break;
        }
        let mut stmt = conn.prepare_cached(&format!("{} LIMIT ?", driver.sql))?;
        stmt.reset_status(rusqlite::StatementStatus::VmStep);
        let mut params = driver.params.clone();
        params.push(Value::Int(i64::try_from(limit).unwrap_or(i64::MAX)));
        let mut seen = 0u64;
        let (r, spent) = with_step_budget(left, || -> Result<(), ReadModelError> {
            let mut rs = stmt.query(rusqlite::params_from_iter(params.iter()))?;
            while rs.next()?.is_some() {
                seen = seen.saturating_add(1);
            }
            Ok(())
        });
        // What ran, also unseen by the progress handler: many short probes must
        // not add up unnoticed, and one must not use up the share of the next.
        let vm = u64::try_from(stmt.reset_status(rusqlite::StatementStatus::VmStep))
            .unwrap_or(0)
            .max(spent.steps);
        worked = worked.saturating_add(vm);
        left = left.saturating_sub(vm);
        match r {
            Ok(()) if seen < limit => {
                limit = seen;
                best = Some(driver);
                if seen == 0 {
                    break;
                }
            }
            Ok(()) if !driver.negation && bound < payable => passed.push(driver),
            Ok(()) => {}
            // No index seeks these ranges: the order walk is no worse.
            Err(e) if spent.exhausted && is_interrupt(&e) => {
                unfinished.push(driver);
                break;
            }
            Err(e) => return Err(e),
        }
    }
    if best.is_none() {
        // Unprobed floors first, so a later round reaches a narrow one before
        // the floor that used up this round's steps. Retained only while a
        // wider round can still be paid, so the rounds end.
        if floors == Floors::BesideDriver || bound < payable {
            candidates.extend(rest.filter(|d| !d.negation));
        }
        if bound < payable {
            candidates.extend(unfinished.into_iter().filter(|d| !d.negation));
        }
        candidates.extend(passed);
    }
    Ok((best, worked))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReadStore;
    use crate::query::compiler::{Cursor, Sort, compile, compile_driven, sought_behind_equality};
    use crate::query::field::FieldDecl;
    use crate::query::read::{
        Allowance, count_matching_stats, cursor_sort_values, exact_where, explain,
    };
    use crate::query::resources::FAMILIES;
    use crate::query::resources::agent_wait::AGENT_INSTANCES;
    use crate::query::resources::decisions::DECISION_INSTANCES;
    use crate::query::resources::jobs::{CLOSED_STATES, CLOSED_WHERE, JOBS, OPEN_STATES};
    use crate::query::step_budget::steps_for_rows;
    use crate::query::{
        PageDirection, QuerySpec, QueryStats, ReadOptions, RowBudget, candidate_keys,
        count_matching, count_matching_capped_stats, count_matching_capped_steps, select_page,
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
        page_of(c, &JOBS, spec)
    }

    fn page_of(c: &Connection, r: &ResourceDecl, spec: &QuerySpec) -> (Vec<i64>, QueryStats) {
        let opts = ReadOptions {
            budget: RowBudget(1_000_000),
            explain: false,
            split: None,
        };
        let (p, stats) =
            select_page(c, r, spec, opts, |_, _, _| Ok(true), |_, k| Ok(k.to_vec())).unwrap();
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
        let mut of = candidates(&JOBS, p, Purpose::Page);
        choose(c, &mut of, Floors::UpTo(SPARSE_ROWS), u64::MAX, u64::MAX)
            .unwrap()
            .0
    }

    /// #4208 review: a driven read looks each row up by its key. An index that
    /// also seeks the driver's own range behind another filter would be read anew
    /// for every match, in a page and in a count.
    #[test]
    fn a_driven_like_looks_rows_up_by_key() {
        use crate::query::resources::decisions::DECISION_DEFINITIONS;
        let predicates = vec![
            Predicate::new("name", Op::Like, vec![Value::Text("m*".into())]),
            Predicate::new("version", Op::Eq, vec![Value::Int(1)]),
        ];
        let mut of = candidates(&DECISION_DEFINITIONS, &predicates, Purpose::Count);
        assert_eq!(of.len(), 1);
        let driver = of.pop();
        let spec = QuerySpec {
            predicates: predicates.clone(),
            ..QuerySpec::default()
        };
        let page = compile_driven(
            &DECISION_DEFINITIONS,
            &spec,
            None,
            21,
            driver.as_ref(),
            FloorPlan::Page,
        )
        .unwrap();
        let mut w = crate::query::predicate_clauses(&DECISION_DEFINITIONS, &predicates).unwrap();
        let from = crate::query::compiler::drive(
            &DECISION_DEFINITIONS,
            driver.as_ref(),
            &mut w.clauses,
            &mut w.params,
        );
        let count = format!(
            "SELECT COUNT(*) FROM {from} WHERE {}",
            w.clauses.join(" AND ")
        );
        let store = ReadStore::open(None).unwrap();
        for (sql, params) in [(&page.sql, &page.params), (&count, &w.params)] {
            let plan = store.with_read_conn(|c| explain(c, sql, params)).unwrap();
            assert!(
                plan.iter().any(|l| l.contains("(decision_key=?)")),
                "{sql}: {plan:#?}"
            );
        }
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

    /// A presence floor on every decision-instance field that has one (#5072):
    /// few present rows behind a growing absent history are read through the
    /// range, a dense floor keeps the order walk, and neither page costs more
    /// as the other rows grow. The bound itself (`> 0` against `>= 0`) and the
    /// page order are exact.
    #[test]
    fn a_presence_floor_is_driven_only_when_sparse() {
        let run = |n: i64, field: &str, present: &dyn Fn(i64) -> bool| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    for k in 1..=n {
                        // Values fall as keys rise: range order is not key order.
                        let v = if present(k) { n + 1 - k } else { 0 };
                        c.execute(
                            "INSERT INTO decision_instances (eval_instance_key, \
                             decision_instance_key, evaluation_date_ms, version, \
                             decision_evaluation_key, idx, decision_id, decision_key, \
                             decision_name, decision_type, decision_requirements_id, \
                             decision_requirements_key, root_decision_key, instance_key, \
                             element_instance_key, state, result_json, inputs_json, \
                             rules_json, tenant_id) \
                             VALUES (?1, ?2, ?3, ?3, 1, 1, 'd', 1, 'd', 't', 'r', 1, 1, 1, \
                             1, 'EVALUATED', '', '', '', '')",
                            rusqlite::params![k.to_string(), k, v],
                        )?;
                    }
                    let floor = |op| Predicate::new(field, op, vec![Value::Int(0)]);
                    let choice = |op| {
                        choose(
                            c,
                            &mut candidates(&DECISION_INSTANCES, &[floor(op)], Purpose::Page),
                            Floors::UpTo(SPARSE_ROWS),
                            u64::MAX,
                            u64::MAX,
                        )
                        .unwrap()
                        .0
                    };
                    let mut steps = Vec::new();
                    for direction in [PageDirection::After, PageDirection::Before] {
                        let s = QuerySpec {
                            direction,
                            ..spec(floor(Op::Gt))
                        };
                        let (keys, stats) = page_of(c, &DECISION_INSTANCES, &s);
                        let mut want: Vec<i64> = (1..=n).filter(|k| present(*k)).collect();
                        if direction == PageDirection::Before {
                            want.drain(..want.len().saturating_sub(20));
                        }
                        want.truncate(20);
                        assert_eq!(keys, want, "{field} {direction:?}");
                        steps.push(stats.vm_steps);
                    }
                    let count = count_matching(c, &DECISION_INSTANCES, &[floor(Op::Gt)]).unwrap();
                    let want = (1..=n).filter(|k| present(*k)).count();
                    assert_eq!(count, want as u64);
                    // `>= 0` admits the absent rows, so it is never sparse here.
                    assert!(choice(Op::Gte).is_none());
                    Ok((choice(Op::Gt).is_some(), steps))
                })
                .unwrap()
        };
        for field in ["evaluationDate", "decisionDefinitionVersion"] {
            let sparse = |n: i64| run(n, field, &|k| k > n - 5);
            let dense = |n: i64| run(n, field, &|_| true);
            assert!(sparse(2_000).0, "{field}");
            assert_eq!(sparse(2_000), sparse(8_000), "{field} sparse");
            assert!(!dense(2_000).0, "{field}");
            assert_eq!(dense(2_000), dense(8_000), "{field} dense");
        }
    }

    /// Matches just past [`SPARSE_ROWS`] do not send a page back to walking the
    /// whole absent history (#5108): no page size costs more as it grows, nor
    /// runs out of a budget that a read of the matches fits. Of two such floors
    /// the one with fewer matches drives.
    #[test]
    fn a_floor_past_the_bound_does_not_walk_the_absent_rows() {
        let floor = |f: &str| Predicate::new(f, Op::Gt, vec![Value::Int(0)]);
        let run = |n: i64, dated: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    // The dated jobs have the highest keys, and values that fall
                    // as keys rise. Three times as many were updated.
                    c.execute(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                         job_type, state, retries, process_definition_id, \
                         process_definition_key, created_at_ms, last_update_ms) \
                         WITH RECURSIVE k(key) AS \
                         (SELECT 1 UNION ALL SELECT key + 1 FROM k WHERE key < ?1 + ?2) \
                         SELECT key, 1, 2, 'e', 'a', 4, 3, 'p', '7', \
                         iif(key > ?1, ?1 + ?2 + 1 - key, 0), key > ?3 FROM k",
                        [n + 2 * dated, dated, n],
                    )?;
                    let first = n + 2 * dated + 1;
                    let mut costs = Vec::new();
                    for p in [
                        vec![floor("creationTime")],
                        vec![floor("lastUpdateTime"), floor("creationTime")],
                    ] {
                        for limit in [1, 5, 10, 20, 50] {
                            let s = QuerySpec {
                                predicates: p.clone(),
                                limit,
                                ..QuerySpec::default()
                            };
                            let want: Vec<i64> = (first..).take(limit).collect();
                            let opts = ReadOptions {
                                budget: RowBudget(5_000),
                                explain: false,
                                split: None,
                            };
                            let (got, stats) = select_page(
                                c,
                                &JOBS,
                                &s,
                                opts,
                                |_, _, _| Ok(true),
                                |_, k| Ok(k.to_vec()),
                            )?;
                            assert_eq!(got.items, want);
                            costs.push(stats.vm_steps);
                            let (keys, stats) = candidate_keys(c, &JOBS, &s)?;
                            assert_eq!(keys, want);
                            costs.push(stats.vm_steps);
                        }
                    }
                    Ok(costs)
                })
                .unwrap()
        };
        let past = i64::try_from(SPARSE_ROWS).unwrap() + 1;
        assert_eq!(run(80_000, past), run(160_000, past));
    }

    /// A page with the least budget there is, as agent and process searches
    /// use, still reads a floor just past [`SPARSE_ROWS`] (#5108).
    #[test]
    fn a_small_budget_reads_a_floor_past_the_bound() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 31_001, |_| ("a".into(), 4));
                c.execute("UPDATE jobs SET created_at_ms = max(key - 30000, 0)", [])?;
                for limit in [5, 50] {
                    let s = QuerySpec {
                        limit,
                        ..spec(Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]))
                    };
                    let opts = ReadOptions {
                        budget: RowBudget(limit + 2),
                        explain: false,
                        split: None,
                    };
                    let (got, _) = select_page(
                        c,
                        &JOBS,
                        &s,
                        opts,
                        |_, _, _| Ok(true),
                        |_, k| Ok(k.to_vec()),
                    )?;
                    assert_eq!(got.items, (30_001..).take(limit).collect::<Vec<_>>());
                }
                Ok(())
            })
            .unwrap();
    }

    /// A count has no order to keep, so a floor beside another filter seeks its
    /// matches, however many absent rows there are (#5108).
    #[test]
    fn a_count_of_a_floor_never_walks_the_absent_rows() {
        let run = |n: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n + 1_500, |_| ("a".into(), 4));
                    c.execute(
                        "UPDATE jobs SET created_at_ms = max(key - ?1, 0), last_update_ms = 5",
                        [n],
                    )?;
                    let p = [
                        Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]),
                        Predicate::new("lastUpdateTime", Op::Gte, vec![Value::Int(0)]),
                    ];
                    let (count, capped, stats) = count_matching_capped_stats(c, &JOBS, &p, 10_000)?;
                    assert_eq!((count, capped), (1_500, false));
                    Ok(stats.vm_steps)
                })
                .unwrap()
        };
        assert_eq!(run(10_000), run(20_000));
    }

    /// The other side: behind a short absent start, a page of a dense floor
    /// walks on instead of reading ever more matches (#5108), also when an
    /// in-memory filter makes it read many chunks.
    #[test]
    fn a_dense_floor_behind_absent_rows_keeps_the_order_walk() {
        let run = |n: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |_| ("a".into(), 4));
                    c.execute(
                        "UPDATE jobs SET created_at_ms = iif(key > 2000, ?1 + 1 - key, 0)",
                        [n],
                    )?;
                    let mut s = spec(Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]));
                    let mut costs = Vec::new();
                    for limit in [5, 50] {
                        s.limit = limit;
                        let (keys, stats) = page(c, &s);
                        assert_eq!(keys, (2_001..).take(limit).collect::<Vec<_>>());
                        costs.push(stats.vm_steps);
                    }
                    let like = vec![Value::Text("*".into())];
                    s.predicates.push(Predicate::new("type", Op::Like, like));
                    let (p, stats) = select_page(
                        c,
                        &JOBS,
                        &s,
                        ReadOptions {
                            budget: RowBudget(100_000),
                            explain: false,
                            split: None,
                        },
                        |_, k, _| Ok(k > 4_000),
                        |_, k| Ok(k.to_vec()),
                    )?;
                    assert_eq!(p.items, (4_001..=4_050).collect::<Vec<_>>());
                    costs.push(stats.vm_steps);
                    Ok(costs)
                })
                .unwrap()
        };
        assert_eq!(run(8_000), run(16_000));
    }

    /// An equality whose index continues into the floor's column keeps its
    /// seek (#5108): few dated rows in a large group are found without walking
    /// the group. The probe cannot stand in for that seek: an equality on a
    /// key field is never probed, and it counts the dated rows of every group.
    #[test]
    fn a_floor_behind_an_equality_is_sought_in_its_index() {
        let run = |n: i64, eq: &Predicate| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    // Group 1 / `a` has five dated jobs, at the end of its keys;
                    // the other one is dated throughout.
                    seed(c, n + 2_000, |k| {
                        ((if k <= n { "a" } else { "b" }).into(), 4)
                    });
                    c.execute(
                        "UPDATE jobs SET created_at_ms = CASE WHEN key > ?1 - 5 THEN key \
                         ELSE 0 END, instance_key = CASE WHEN key > ?1 THEN 2 ELSE 1 END",
                        [n],
                    )?;
                    let p = vec![
                        eq.clone(),
                        Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]),
                    ];
                    let mut costs = Vec::new();
                    for limit in [5, 10, 50] {
                        let (keys, stats) = page(
                            c,
                            &QuerySpec {
                                predicates: p.clone(),
                                limit,
                                ..QuerySpec::default()
                            },
                        );
                        assert_eq!(keys, (n - 4..=n).collect::<Vec<_>>());
                        costs.push(stats.vm_steps);
                    }
                    let (count, _, cost) = count_matching_capped_stats(c, &JOBS, &p, 1_000)?;
                    assert_eq!(count, 5);
                    costs.push(cost.vm_steps);
                    Ok(costs)
                })
                .unwrap()
        };
        for eq in [
            Predicate::new("type", Op::Eq, vec![Value::Text("a".into())]),
            Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(1)]),
        ] {
            assert_eq!(run(2_000, &eq), run(8_000, &eq), "{}", eq.field);
        }
    }

    /// #5229: every plan of a floor behind an equality, its [`scoped`] driver
    /// included, returns exactly the matching rows in page order.
    #[test]
    fn a_floor_in_a_group_returns_exactly_its_matches() {
        // Negative keys are the largest ones, as unsigned.
        let keys = || (1..=180_i64).chain(-60..=-1);
        let ty = |k: i64| ["a", "b", "c"][usize::try_from(k.rem_euclid(3)).unwrap()];
        let state = |k: i64| k.rem_euclid(7);
        let instance = |k: i64| if k.rem_euclid(2) == 0 { 1 } else { -2 };
        let created = |k: i64| if k.rem_euclid(5) < 2 { 500 - k } else { 0 };
        let text = |v: &[&str]| v.iter().map(|t| Value::Text((*t).into())).collect();
        let ints = |v: &[i64]| v.iter().map(|i| Value::Int(*i)).collect();
        let groups: Vec<Vec<Predicate>> = vec![
            vec![Predicate::new("type", Op::Eq, text(&["a"]))],
            vec![Predicate::new("type", Op::In, text(&["a", "c", "a"]))],
            vec![Predicate::new("processInstanceKey", Op::Eq, ints(&[1]))],
            vec![Predicate::new("processInstanceKey", Op::Eq, ints(&[-2]))],
            vec![Predicate::new("state", Op::In, ints(CLOSED_STATES))],
            // Mixes open and closed states, so it is split into arms.
            vec![Predicate::new("state", Op::In, ints(&[0, 3, 4, 6]))],
            vec![
                Predicate::new("state", Op::In, ints(&[0, 3, 4])),
                Predicate::new("type", Op::Eq, text(&["b"])),
            ],
        ];
        let holds = |p: &Predicate, k: i64| {
            let v = match p.field.as_str() {
                "type" => Value::Text(ty(k).into()),
                "state" => Value::Int(state(k)),
                "processInstanceKey" => Value::Int(instance(k)),
                _ => Value::Int(created(k)),
            };
            match (p.op, &v, p.values.as_slice()) {
                (Op::Gt, Value::Int(v), [Value::Int(c)]) => v > c,
                (Op::Gte, Value::Int(v), [Value::Int(c)]) => v >= c,
                _ => p.values.contains(&v),
            }
        };
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 180, |k| (ty(k).into(), state(k)));
                for k in -60..=-1 {
                    c.execute("UPDATE jobs SET key = ?1 WHERE key = ?2", [k, 181 + k])?;
                    c.execute(
                        "INSERT INTO jobs (key, instance_key, element_instance_key, element_id, \
                         job_type, state, retries, process_definition_id, \
                         process_definition_key, created_at_ms) \
                         SELECT ?1, 1, 2, 'e', 'x', 0, 3, 'p', '7', 0",
                        [181 + k],
                    )?;
                }
                for k in keys() {
                    c.execute(
                        "UPDATE jobs SET job_type = ?2, state = ?3, instance_key = ?4, \
                         created_at_ms = ?5 WHERE key = ?1",
                        rusqlite::params![k, ty(k), state(k), instance(k), created(k)],
                    )?;
                }
                for group in &groups {
                    for (op, cutoff) in [(Op::Gt, 0), (Op::Gte, 1), (Op::Gte, 0)] {
                        let mut p = group.clone();
                        p.push(Predicate::new("creationTime", op, vec![Value::Int(cutoff)]));
                        let want: Vec<i64> =
                            keys().filter(|k| p.iter().all(|p| holds(p, *k))).collect();
                        assert!(!want.is_empty());
                        let drivers = candidates(&JOBS, &p, Purpose::Page);
                        let floor = p.last().unwrap();
                        let f = JOBS.field("creationTime").unwrap();
                        assert_eq!(
                            drivers.iter().any(|d| d.scoped),
                            is_presence_floor(f, floor) && sought_behind_equality(&JOBS, group, f),
                            "{p:?}"
                        );
                        for driver in std::iter::once(None).chain(drivers.iter().map(Some)) {
                            for floors in [FloorPlan::Page, FloorPlan::Walk] {
                                let s = QuerySpec {
                                    predicates: p.clone(),
                                    ..QuerySpec::default()
                                };
                                let q = compile_driven(&JOBS, &s, None, 1_000, driver, floors)?;
                                let got = c
                                    .prepare(&q.sql)?
                                    .query_map(rusqlite::params_from_iter(&q.params), |r| r.get(0))?
                                    .collect::<rusqlite::Result<Vec<i64>>>()?;
                                assert_eq!(got, want, "{p:?} {floors:?} {}", q.sql);
                            }
                        }
                        // And over the pages of a whole read.
                        let mut s = QuerySpec {
                            predicates: p.clone(),
                            limit: 7,
                            ..QuerySpec::default()
                        };
                        let mut got = Vec::new();
                        loop {
                            let opts = ReadOptions {
                                budget: RowBudget(10_000),
                                explain: false,
                                split: None,
                            };
                            let (r, _) = select_page(
                                c,
                                &JOBS,
                                &s,
                                opts,
                                |_, _, _| Ok(true),
                                |_, k| Ok(k.to_vec()),
                            )?;
                            got.extend(r.items);
                            if !r.has_more {
                                break;
                            }
                            s.cursor = r.last;
                        }
                        assert_eq!(got, want, "{p:?}");
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    /// #5229: a filter decided in memory beside them (`$like`) changes
    /// neither side: a page costs the same however large the group is.
    #[test]
    fn a_floor_in_a_group_is_flat_beside_a_residual_filter() {
        let run = |n: i64, dated: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |_| ("a".into(), 4));
                    c.execute(
                        "UPDATE jobs SET created_at_ms = ?1 + 1 - key WHERE key > ?1 - ?2",
                        [n, dated],
                    )?;
                    let s = QuerySpec {
                        predicates: vec![
                            Predicate::new("type", Op::Eq, vec![Value::Text("a".into())]),
                            Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]),
                            Predicate::new("elementId", Op::Like, vec![Value::Text("e*".into())]),
                        ],
                        limit: 5,
                        ..QuerySpec::default()
                    };
                    let (keys, stats) = page(c, &s);
                    assert_eq!(keys, (n - dated + 1..=n).take(5).collect::<Vec<_>>());
                    Ok(stats.vm_steps)
                })
                .unwrap()
        };
        assert_eq!(run(4_000, 5), run(16_000, 5));
        assert_eq!(run(4_000, 4_000), run(16_000, 16_000));
    }

    /// A floor the ordinary plan already seeks is not probed (#5072): a
    /// tighter filter on its field, a count of nothing else, or a page sorted
    /// by it. None of these reads costs more as the dated rows grow, and each
    /// returns exactly its matches.
    #[test]
    fn a_floor_the_ordinary_plan_seeks_is_not_probed() {
        let int = |op, v: &[i64]| {
            Predicate::new(
                "creationTime",
                op,
                v.iter().copied().map(Value::Int).collect(),
            )
        };
        let run = |n: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |_| ("a".into(), 4));
                    // Every job is dated, in the reverse of key order.
                    c.execute("UPDATE jobs SET created_at_ms = ?1 + 100 - key", [n])?;
                    let floor = || int(Op::Gt, &[0]);
                    let mut costs = Vec::new();
                    for (tight, want) in [
                        (vec![int(Op::Eq, &[n + 100])], vec![]),
                        (vec![int(Op::Eq, &[n + 99])], vec![1]),
                        (vec![int(Op::In, &[n + 98, n + 99])], vec![1, 2]),
                        (vec![int(Op::Gt, &[n + 97])], vec![1, 2]),
                        (vec![int(Op::Gte, &[n + 98])], vec![1, 2]),
                        (vec![int(Op::Lt, &[102])], vec![n - 1, n]),
                        (vec![int(Op::Lte, &[100])], vec![n]),
                        // `$exists: true` beside a value repeats the floor.
                        (vec![int(Op::Gt, &[n + 98]), floor()], vec![1]),
                    ] {
                        for floor_first in [false, true] {
                            let mut p = tight.clone();
                            p.insert(if floor_first { 0 } else { p.len() }, floor());
                            let (keys, stats) = page(
                                c,
                                &QuerySpec {
                                    predicates: p.clone(),
                                    limit: 20,
                                    ..QuerySpec::default()
                                },
                            );
                            assert_eq!(keys, want, "{p:?}");
                            let (count, _, cost) =
                                count_matching_capped_stats(c, &JOBS, &p, 1_000)?;
                            assert_eq!(count, want.len() as u64, "{p:?}");
                            costs.extend([stats.vm_steps, cost.vm_steps]);
                        }
                    }
                    for p in [vec![floor()], vec![floor(), floor()]] {
                        let (count, capped, cost) = count_matching_capped_stats(c, &JOBS, &p, 10)?;
                        assert_eq!((count, capped), (10, true));
                        costs.push(cost.vm_steps);
                    }
                    for descending in [false, true] {
                        let mut s = spec(floor());
                        s.sort = vec![Sort {
                            field: "creationTime".into(),
                            descending,
                        }];
                        let (keys, stats) = page(c, &s);
                        let mut want: Vec<i64> = (1..=n).collect();
                        if !descending {
                            want.reverse();
                        }
                        want.truncate(20);
                        assert_eq!(keys, want);
                        costs.push(stats.vm_steps);
                    }
                    Ok(costs)
                })
                .unwrap()
        };
        let costs = run(2_000);
        // Reading the probe's `SPARSE_ROWS` entries alone costs more.
        assert!(costs.iter().all(|c| *c < SPARSE_ROWS), "{costs:?}");
        assert_eq!(costs, run(8_000));
    }

    /// The same reads when few rows are dated: without a probe they still
    /// never walk the undated history.
    #[test]
    fn an_unprobed_floor_never_walks_the_absent_rows() {
        let run = |n: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |_| ("a".into(), 4));
                    c.execute(
                        "UPDATE jobs SET created_at_ms = ?1 + 100 - key WHERE key > ?1 - 5",
                        [n],
                    )?;
                    let int = |op, v| Predicate::new("creationTime", op, vec![Value::Int(v)]);
                    let dated: Vec<i64> = (n - 4..=n).collect();
                    let mut costs = Vec::new();
                    for beside in [
                        None,
                        Some(int(Op::Lt, i64::MAX)),
                        Some(int(Op::Lte, i64::MAX)),
                        Some(int(Op::Gt, 1)),
                    ] {
                        let mut p = vec![int(Op::Gt, 0)];
                        p.extend(beside);
                        let (count, _, cost) = count_matching_capped_stats(c, &JOBS, &p, 1_000)?;
                        assert_eq!(count, 5, "{p:?}");
                        costs.push(cost.vm_steps);
                        for (sort, descending) in [
                            (None, false),
                            (Some("creationTime"), false),
                            (Some("creationTime"), true),
                        ] {
                            let s = QuerySpec {
                                predicates: p.clone(),
                                sort: sort
                                    .map(|f| Sort {
                                        field: f.into(),
                                        descending,
                                    })
                                    .into_iter()
                                    .collect(),
                                limit: 20,
                                ..QuerySpec::default()
                            };
                            let (keys, stats) = page(c, &s);
                            let mut want = dated.clone();
                            if sort.is_some() && !descending {
                                want.reverse();
                            }
                            assert_eq!(keys, want, "{s:?}");
                            costs.push(stats.vm_steps);
                        }
                    }
                    Ok(costs)
                })
                .unwrap()
        };
        assert_eq!(run(2_000), run(8_000));
    }

    /// A floor behind an equality is not probed when one compound index seeks
    /// both and gives the page order (#5072): the read costs the same however
    /// many jobs of other types are dated, whether the type has jobs or not.
    #[test]
    fn a_floor_a_compound_index_seeks_is_not_probed() {
        let run = |n: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |k| {
                        ((if k > n - 3 { "rare" } else { "bulk" }).into(), 4)
                    });
                    c.execute("UPDATE jobs SET created_at_ms = key", [])?;
                    let text = |op, v: &[&str]| {
                        let v = v.iter().map(|v| Value::Text((*v).into())).collect();
                        Predicate::new("type", op, v)
                    };
                    let rare: Vec<i64> = (n - 2..=n).collect();
                    let mut costs = Vec::new();
                    for (ty, want) in [
                        (vec![text(Op::Eq, &["missing"])], vec![]),
                        (vec![text(Op::In, &["missing"])], vec![]),
                        (vec![text(Op::Eq, &["rare"])], rare.clone()),
                        // Several equalities on the one leading column.
                        (
                            vec![text(Op::In, &["missing"]), text(Op::In, &["missing"])],
                            vec![],
                        ),
                        (
                            vec![text(Op::Eq, &["rare"]), text(Op::In, &["rare", "bulk"])],
                            rare,
                        ),
                    ] {
                        let floor = Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]);
                        let mut first = vec![floor.clone()];
                        first.extend(ty.iter().cloned());
                        let mut last = ty;
                        last.push(floor);
                        for p in [first, last] {
                            let (count, _, cost) =
                                count_matching_capped_stats(c, &JOBS, &p, 1_000)?;
                            assert_eq!(count, want.len() as u64, "{p:?}");
                            costs.push(cost.vm_steps);
                            for descending in [false, true] {
                                let (keys, stats) = page(
                                    c,
                                    &QuerySpec {
                                        predicates: p.clone(),
                                        sort: vec![Sort {
                                            field: "creationTime".into(),
                                            descending,
                                        }],
                                        limit: 20,
                                        ..QuerySpec::default()
                                    },
                                );
                                let mut want = want.clone();
                                if descending {
                                    want.reverse();
                                }
                                assert_eq!(keys, want, "{p:?}");
                                costs.push(stats.vm_steps);
                            }
                        }
                    }
                    Ok(costs)
                })
                .unwrap()
        };
        let costs = run(2_000);
        assert!(costs.iter().all(|c| *c < SPARSE_ROWS), "{costs:?}");
        assert_eq!(costs, run(8_000));
    }

    /// [`index_seeks`] agrees with the planner on every index it accepts: the
    /// ordinary count seeks the floor behind the index's equalities, beside a
    /// negation or a repeated equality too.
    #[test]
    fn the_planner_uses_every_index_that_seeks_a_floor() {
        let store = ReadStore::open(None).unwrap();
        let mut wrong = Vec::new();
        let mut checked = std::collections::BTreeMap::new();
        let resources = FAMILIES.iter().flat_map(|f| {
            f.resources
                .iter()
                .chain(f.cost_twins.iter().map(|(_, twin)| twin))
        });
        for r in resources.filter(|r| r.key_column != ROWID) {
            let by_column = |c: &str| r.fields.iter().find(|f| f.column == c);
            let mut check = |lead: &[&FieldDecl], range: &str, guarded: bool| {
                let column = range.trim_end_matches(" DESC");
                let Some(f) = by_column(column) else { return };
                let floor = Predicate::new(f.name, Op::Gt, vec![Value::Int(0)]);
                if !f.ops.contains(&Op::Gt)
                    || !is_presence_floor(f, &floor)
                    || lead.iter().any(|g| g.ty == ColumnType::Key)
                {
                    return;
                }
                let value = |g: &FieldDecl, i: i64| match g.ty {
                    ColumnType::Text => Value::Text(format!("v{i}")),
                    _ if guarded => Value::Int(CLOSED_STATES[usize::try_from(i).unwrap()]),
                    _ => Value::Int(1 + i),
                };
                for (op, n) in [(Op::Eq, 1), (Op::In, 1), (Op::In, 3)] {
                    let mut p: Vec<Predicate> = lead
                        .iter()
                        .filter(|g| g.ops.contains(&op))
                        .map(|g| Predicate::new(g.name, op, (0..n).map(|i| value(g, i)).collect()))
                        .collect();
                    if p.len() < lead.len() {
                        continue;
                    }
                    p.push(floor.clone());
                    let not = r.fields.iter().find(|g| {
                        g.ops.contains(&Op::Neq)
                            && g.name != f.name
                            && lead.iter().all(|l| l.name != g.name)
                    });
                    for (not, twice) in [(None, false), (not, false), (None, true)] {
                        let mut p = p.clone();
                        if let Some(g) = not {
                            p.push(Predicate::new(g.name, Op::Neq, vec![value(g, 0)]));
                        }
                        if twice {
                            p.extend(lead.first().map(|_| p[0].clone()));
                        }
                        if !index_seeks(r, &p.iter().collect::<Vec<_>>(), &floor) {
                            continue;
                        }
                        let (filter, params) = exact_where(r, &p).unwrap();
                        let sql = format!("SELECT 1 FROM {}{filter} LIMIT 9", r.table);
                        let plan = store.with_read_conn(|c| explain(c, &sql, &params)).unwrap();
                        let seeks = plan
                            .iter()
                            .filter(|l| l.contains(&format!(" {} ", r.table)))
                            .all(|l| {
                                // One `=` per column, then the floor's column.
                                l.starts_with("SEARCH")
                                    && l.matches("=?").count() >= lead.len()
                                    && l.matches('?').count() > lead.len()
                            });
                        if !seeks {
                            wrong.push(format!("{sql}: {plan:?}"));
                        }
                        *checked.entry((r.name, f.name, lead.len())).or_insert(0) += 1;
                    }
                }
            };
            for idx in indexes_on(r.table) {
                for at in 0..idx.columns.len().min(4) {
                    let lead: Option<Vec<&FieldDecl>> =
                        idx.columns[..at].iter().map(|c| by_column(c)).collect();
                    if let Some(lead) = lead {
                        let guarded = idx.where_clause == Some(CLOSED_WHERE);
                        check(&lead, idx.columns[at], guarded);
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        for want in [
            ("jobs", "creationTime", 0),
            ("jobs", "creationTime", 1),
            ("jobs_cold", "creationTime", 1),
            ("jobs", "endTime", 1),
            ("element_instances", "startDate", 1),
            ("agent_instances", "creationDate", 1),
        ] {
            assert!(checked.contains_key(&want), "{want:?} in {checked:?}");
        }
    }

    /// A bound equal to the floor but not itself a floor (`> 0` beside
    /// `>= 1`) supersedes it in either order: the ordinary plan seeks that
    /// bound, so neither a page nor a count probes the floor. Of two equal
    /// floors exactly one is kept.
    #[test]
    fn an_equivalent_bound_supersedes_the_floor_in_either_order() {
        let int = |op, v| Predicate::new("creationTime", op, vec![Value::Int(v)]);
        for purpose in [Purpose::Page, Purpose::Count] {
            for p in [
                vec![int(Op::Gt, 0), int(Op::Gte, 1)],
                vec![int(Op::Gte, 1), int(Op::Gt, 0)],
            ] {
                assert!(candidates(&JOBS, &p, purpose).is_empty(), "{p:?}");
            }
            let floors = vec![int(Op::Gt, 0), int(Op::Gt, 0)];
            let kept = (0..floors.len())
                .filter(|i| !superseded(&JOBS, &floors, *i))
                .count();
            assert_eq!(kept, 1);
        }
    }

    /// A page the ordinary plan fills cheaply is never probed (#5072): dense
    /// matches in page order, and an in-memory `$like` beside a floor whose
    /// index gives the order.
    #[test]
    fn a_page_the_ordinary_plan_fills_cheaply_is_not_probed() {
        // Fewer than `SPARSE_ROWS`, so a probe would let the floor drive.
        let n = 400;
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for k in 1..=n {
                    seed_row(
                        c,
                        "agent_instances",
                        &[("agent_instance_key", k), ("completion_date_ms", k)],
                    );
                }
                let ordinary = |r: &ResourceDecl, s: &QuerySpec, rows: usize| {
                    let q = compile(r, s, None, rows).unwrap();
                    let mut stmt = c.prepare(&q.sql).unwrap();
                    let mut got = stmt
                        .query(rusqlite::params_from_iter(q.params.iter()))
                        .unwrap();
                    while got.next().unwrap().is_some() {}
                    drop(got);
                    let vm = stmt.get_status(rusqlite::StatementStatus::VmStep);
                    u64::try_from(vm).unwrap()
                };
                let mut s = spec(Predicate::new(
                    "completionDate",
                    Op::Gt,
                    vec![Value::Int(0)],
                ));
                s.limit = 50;
                assert!(!candidates(&AGENT_INSTANCES, &s.predicates, Purpose::Page).is_empty());
                let (keys, stats) = page_of(c, &AGENT_INSTANCES, &s);
                assert_eq!(keys, (1..=50).collect::<Vec<_>>());
                assert_eq!(stats.vm_steps, ordinary(&AGENT_INSTANCES, &s, 51));
                let (keys, stats) = candidate_keys(c, &AGENT_INSTANCES, &s)?;
                assert_eq!(keys.len(), 50);
                assert_eq!(stats.vm_steps, ordinary(&AGENT_INSTANCES, &s, 50));

                seed(c, n, |_| ("x".into(), 4));
                c.execute("UPDATE jobs SET created_at_ms = key", [])?;
                let like = Predicate::new("type", Op::Like, vec![Value::Text("x*".into())]);
                let mut s = spec(Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]));
                s.predicates.push(like);
                s.sort = vec![Sort {
                    field: "creationTime".into(),
                    descending: false,
                }];
                assert!(!candidates(&JOBS, &s.predicates, Purpose::Page).is_empty());
                let (keys, stats) = page_of(c, &JOBS, &s);
                assert_eq!(keys, (1..=20).collect::<Vec<_>>());
                assert_eq!(stats.vm_steps, ordinary(&JOBS, &s, 256));
                Ok(())
            })
            .unwrap();
    }

    /// A row of `table` with `set` columns and a type's zero in the others.
    fn seed_row(c: &Connection, table: &str, set: &[(&str, i64)]) {
        let columns: Vec<(String, String)> = c
            .prepare(&format!(
                "SELECT name, type FROM pragma_table_info('{table}')"
            ))
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let mut values = Vec::new();
        for (name, ty) in &columns {
            values.push(match set.iter().find(|(c, _)| c == name) {
                Some((_, v)) => v.to_string(),
                // Unique, as a text column may be the primary key.
                None if ty == "TEXT" => format!("'x{}'", set[0].1),
                None => "0".into(),
            });
        }
        let names: Vec<&str> = columns.iter().map(|(n, _)| n.as_str()).collect();
        let sql = format!(
            "INSERT INTO {table} ({}) VALUES ({})",
            names.join(", "),
            values.join(", ")
        );
        c.execute(&sql, []).unwrap();
    }

    /// The ordinary plan is given up on the chunk where it turns expensive,
    /// even after cheap ones: an in-memory filter that rejects every row reads
    /// the dense start in order, then the few matches far behind it.
    #[test]
    fn a_later_chunk_that_turns_sparse_is_driven() {
        let run = |n: i64| {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |_| ("a".into(), 4));
                    c.execute(
                        "UPDATE jobs SET created_at_ms = 1 WHERE key <= 300 OR key > ?1 - 5",
                        [n],
                    )?;
                    let mut s = spec(Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]));
                    let like = vec![Value::Text("*".into())];
                    s.predicates.push(Predicate::new("type", Op::Like, like));
                    let opts = ReadOptions {
                        budget: RowBudget(1_000_000),
                        explain: false,
                        split: None,
                    };
                    let mut seen = Vec::new();
                    let (p, stats) = select_page(
                        c,
                        &JOBS,
                        &s,
                        opts,
                        |_, k, _| {
                            seen.push(k);
                            Ok(k > n - 5)
                        },
                        |_, k| Ok(k.to_vec()),
                    )?;
                    assert_eq!(p.items, (n - 4..=n).collect::<Vec<_>>());
                    assert_eq!(seen, (1..=300).chain(n - 4..=n).collect::<Vec<_>>());
                    Ok(stats.vm_steps)
                })
                .unwrap()
        };
        assert_eq!(run(4_000), run(8_000));
    }

    /// An empty `IN` admits no row, so nothing is probed beside it.
    #[test]
    fn an_empty_in_is_not_probed() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 400, |_| ("a".into(), 4));
                c.execute("UPDATE jobs SET created_at_ms = 1, last_update_ms = 1", [])?;
                let floor = Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]);
                // Every row matches, so a probe would read them all.
                let not = Predicate::new("lastUpdateTime", Op::Neq, vec![Value::Int(9)]);
                for field in ["creationTime", "endTime", "type"] {
                    let none = Predicate::new(field, Op::In, vec![]);
                    let p = vec![floor.clone(), not.clone(), none];
                    let (count, _, cost) = count_matching_capped_stats(c, &JOBS, &p, 1_000)?;
                    assert_eq!(count, 0);
                    assert!(cost.vm_steps < 100, "{field}: {cost:?}");
                    let s = QuerySpec {
                        predicates: p,
                        limit: 20,
                        ..QuerySpec::default()
                    };
                    let (keys, stats) = page(c, &s);
                    assert_eq!(keys, Vec::<i64>::new());
                    assert!(stats.vm_steps < 100, "{field}: {stats:?}");
                }
                Ok(())
            })
            .unwrap();
    }

    /// Only a floor probed after a trial of the ordinary plan ran out is
    /// admitted on the relaxed per-row steps: a count, which has only the short
    /// first trial, keeps the conservative admission, so it does not trade a selective
    /// equality seek for a broad floor driver.
    #[test]
    fn only_a_floor_after_a_trial_is_admitted_on_relaxed_steps() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 750, |_| ("a".into(), 4));
                c.execute("UPDATE jobs SET created_at_ms = 1", [])?;
                let floor = Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]);
                // Pays 750 rows at FLOOR_STEPS_PER_ROW, not at BUDGET_STEPS_PER_ROW.
                let steps = 750 * (FLOOR_STEPS_PER_ROW + BUDGET_STEPS_PER_ROW) / 2;
                let pick = |floors| -> Result<bool, ReadModelError> {
                    let mut of = candidates(&JOBS, std::slice::from_ref(&floor), Purpose::Page);
                    Ok(choose(c, &mut of, floors, steps, u64::MAX)?.0.is_some())
                };
                assert!(!pick(Floors::UpTo(SPARSE_ROWS))?);
                assert!(pick(Floors::AfterTrial(SPARSE_ROWS))?);
                Ok(())
            })
            .unwrap();
    }

    /// A round whose steps run out on a wide floor keeps the floors it did not
    /// finish, so a later, wider round still reaches the narrow one.
    #[test]
    fn floors_a_round_cannot_finish_stay_candidates() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 3_003, |_| ("a".into(), 4));
                c.execute("UPDATE jobs SET last_update_ms = 1", [])?;
                c.execute("UPDATE jobs SET created_at_ms = 1 WHERE key <= 900", [])?;
                let wide = Predicate::new("lastUpdateTime", Op::Gt, vec![Value::Int(0)]);
                let narrow = Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]);
                let mut of = candidates(&JOBS, &[wide, narrow], Purpose::Page);
                assert_eq!(of.len(), 2);
                // One probe's worth of planning: the wide floor uses it up.
                let planning = 4 * STEP_GRANULARITY;
                let (best, _) = choose(
                    c,
                    &mut of,
                    Floors::AfterTrial(SPARSE_ROWS),
                    64_000,
                    planning,
                )?;
                assert!(best.is_none());
                assert!(
                    of.iter().any(|d| d.sql.contains("created_at_ms")),
                    "the narrow floor was dropped: {:?}",
                    of.iter().map(|d| &d.sql).collect::<Vec<_>>()
                );
                Ok(())
            })
            .unwrap();
    }

    /// Probes too short for the progress handler to see are charged too, so
    /// any number of them stays within the shared budget.
    #[test]
    fn many_short_probes_stay_within_the_budget() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 50, |_| ("a".into(), 4));
                c.execute("UPDATE jobs SET last_update_ms = iif(key = 1, 8, 7)", [])?;
                let p: Vec<Predicate> = (0..2_000)
                    .map(|_| Predicate::new("lastUpdateTime", Op::Neq, vec![Value::Int(7)]))
                    .collect();
                let steps = steps_for_rows(100);
                let mut of = candidates(&JOBS, &p, Purpose::Page);
                let (best, probe) = choose(c, &mut of, Floors::UpTo(SPARSE_ROWS), steps, steps)?;
                assert!(best.is_some());
                assert!(probe <= steps / 4 + STEP_GRANULARITY, "{probe}");
                Ok(())
            })
            .unwrap();
    }

    /// A negation is probed however few steps a count has (#4180), and a short
    /// probe leaves the rest of its share to the next negation.
    #[test]
    fn a_count_with_few_steps_is_driven_by_a_sparse_negation() {
        let common = Predicate::new("type", Op::Neq, vec![Value::Text("common".into())]);
        let never = Predicate::new("type", Op::Neq, vec![Value::Text("never".into())]);
        let updated = Predicate::new("lastUpdateTime", Op::Neq, vec![Value::Int(7)]);
        for (n, rare, steps, p) in [
            (1_501, 1, 900, vec![common]),
            (10_000, 5, 4_000, vec![never, updated]),
        ] {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |_| ("common".into(), 4));
                    c.execute(
                        "UPDATE jobs SET last_update_ms = iif(key > ?1, 8, 7), \
                         job_type = iif(key > ?1, 'rare', 'common')",
                        [n - rare],
                    )?;
                    let (count, capped, _) = count_matching_capped_steps(c, &JOBS, &p, 100, steps)?;
                    assert_eq!((count, capped), (rare.unsigned_abs(), false), "{p:?}");
                    Ok(())
                })
                .unwrap();
        }
    }

    /// Of several sparse filters the one with the fewest matches drives the
    /// read, wherever it stands in the filter (#5072): a presence floor never
    /// hides a more selective negation, nor the reverse.
    #[test]
    fn the_most_selective_filter_drives() {
        let n = 1_000;
        // `updated` jobs match the negation, `dated` ones the floor.
        for (dated, updated) in [(n, 1), (1, n), (n, 0), (0, n), (n, n)] {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, 2 * n, |_| ("a".into(), 4));
                    c.execute(
                        "UPDATE jobs SET created_at_ms = key <= ?1, \
                         last_update_ms = iif(key <= ?2, 8, 7)",
                        [dated, updated],
                    )?;
                    let floor = Predicate::new("creationTime", Op::Gt, vec![Value::Int(0)]);
                    let not = Predicate::new("lastUpdateTime", Op::Neq, vec![Value::Int(7)]);
                    let best = if dated < updated { &floor } else { &not };
                    let want: Vec<i64> = (1..=dated.min(updated)).collect();
                    for p in [
                        vec![floor.clone(), not.clone()],
                        vec![not.clone(), floor.clone()],
                    ] {
                        assert_eq!(driver(c, &p), ranges(&JOBS, best), "{dated} {updated}");
                        assert_eq!(count_matching(c, &JOBS, &p)?, want.len() as u64);
                        let s = QuerySpec {
                            predicates: p,
                            limit: 20,
                            ..QuerySpec::default()
                        };
                        assert_eq!(page(c, &s).0, want[..want.len().min(20)]);
                    }
                    Ok(())
                })
                .unwrap();
        }
    }

    /// Only a presence floor is a candidate: any other range is already
    /// planned as a seek, and a key range is compared unsigned.
    #[test]
    fn other_ranges_are_not_candidates() {
        let r =
            |f: &str, op, v| ranges(&JOBS, &Predicate::new(f, op, vec![Value::Int(v)])).is_some();
        assert!(r("creationTime", Op::Gt, 0));
        assert!(r("endTime", Op::Gte, 0));
        assert!(!r("creationTime", Op::Gt, 1));
        assert!(!r("creationTime", Op::Lt, 0));
        assert!(!r("jobKey", Op::Gt, 0));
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
                let (small, probe) = choose(
                    c,
                    &mut candidates(&JOBS, &p, Purpose::Page),
                    Floors::UpTo(SPARSE_ROWS),
                    steps_for_rows(100),
                    steps_for_rows(100),
                )
                .unwrap();
                assert!(small.is_none());
                assert!(probe < steps_for_rows(100));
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

    /// Choosing a plan never takes from the budget the plan runs in (#5072): a
    /// count or page whose plan fits its budget is not cut short by the probes,
    /// whether they find a driver or not.
    #[test]
    fn choosing_a_plan_leaves_its_budget_whole() {
        let int = |f: &str, op, v| Predicate::new(f, op, vec![Value::Int(v)]);
        // Two floors matching half the rows each and 100 together: no driver.
        let undriven = vec![int("lastUpdateTime", Op::Gt, 0), int("deadline", Op::Gt, 0)];
        // A floor of few rows, each costly to test, beside negations that are
        // probed first and match more: driven.
        let mut driven = vec![int("creationTime", Op::Gt, 0)];
        driven.extend((0..5).map(|_| int("lastUpdateTime", Op::Neq, 7)));
        driven.extend((0..60).map(|_| int("priority", Op::Lte, 1_000)));
        for (n, p, matches, drives) in [(1_200, undriven, 100, false), (1_000, driven, 900, true)] {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    seed(c, n, |_| ("a".into(), 4));
                    c.execute(
                        "UPDATE jobs SET last_update_ms = key <= ?1 / 2 + 50, \
                         deadline_ms = key > ?1 / 2 - 50, \
                         created_at_ms = key > ?1 - 900, priority = 1",
                        [n],
                    )?;
                    // In the budget's own unit; one granule more is a budget
                    // the statement ends within.
                    let cost = |sql: &str, params: &[Value]| {
                        let mut stmt = c.prepare(sql).unwrap();
                        let ((), spent) = with_step_budget(u64::MAX, || {
                            let mut rows = stmt.query(rusqlite::params_from_iter(params)).unwrap();
                            while rows.next().unwrap().is_some() {}
                        });
                        spent.steps + STEP_GRANULARITY
                    };
                    let (filter, params) = exact_where(&JOBS, &p)?;
                    let steps = cost(&format!("SELECT 1 FROM jobs{filter}"), &params);
                    let mut of = candidates(&JOBS, &p, Purpose::Count);
                    let (chosen, _) = choose(c, &mut of, Floors::UpTo(SPARSE_ROWS), steps, steps)?;
                    assert_eq!(chosen.is_some(), drives);
                    let (count, capped, _) =
                        count_matching_capped_steps(c, &JOBS, &p, 10_000, steps)?;
                    assert_eq!((count, capped), (matches, false), "driven: {drives}");

                    let s = QuerySpec {
                        predicates: p,
                        limit: 1_000,
                        ..QuerySpec::default()
                    };
                    let q =
                        compile_driven(&JOBS, &s, None, 1_001, chosen.as_ref(), FloorPlan::Page)?;
                    let rows = cost(&q.sql, &q.params).div_ceil(STEPS_PER_ROW);
                    let opts = ReadOptions {
                        budget: RowBudget(usize::try_from(rows).unwrap()),
                        explain: false,
                        split: None,
                    };
                    let page = select_page(
                        c,
                        &JOBS,
                        &s,
                        opts,
                        |_, _, _| Ok(true),
                        |_, k| Ok(k.to_vec()),
                    );
                    let (page, _) = page.unwrap_or_else(|e| panic!("driven: {drives}: {e}"));
                    assert_eq!(page.items.len() as u64, matches);
                    Ok(())
                })
                .unwrap();
        }
    }

    /// A floor that drives a read binds no value of its own, so a filter at
    /// SQLite's variable limit stays readable (#5072).
    #[test]
    fn a_driving_floor_leaves_the_variable_limit_alone() {
        // SQLite's default `SQLITE_MAX_VARIABLE_NUMBER`.
        let max = 32_766;
        for (field, op, cutoff) in [
            ("evaluationDate", Op::Gt, 0),
            ("decisionDefinitionVersion", Op::Gte, 0),
            ("evaluationDate", Op::Gte, i64::MIN),
        ] {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    let tenants = (0..max - 1).map(|i| Value::Text(format!("t{i}")));
                    let p = vec![
                        Predicate::new(field, op, vec![Value::Int(cutoff)]),
                        Predicate::new("tenantId", Op::In, tenants.collect()),
                    ];
                    let mut of = candidates(&DECISION_INSTANCES, &p, Purpose::Count);
                    let (best, _) =
                        choose(c, &mut of, Floors::UpTo(SPARSE_ROWS), u64::MAX, u64::MAX)?;
                    assert!(best.is_some());
                    assert_eq!(count_matching(c, &DECISION_INSTANCES, &p)?, 0);
                    Ok(())
                })
                .unwrap();
        }
    }

    /// Every driver repeats values the filter already binds, and shares those
    /// bindings: a filter at SQLite's variable limit stays readable whatever
    /// drives it, over pages and counts (#5229).
    #[test]
    fn no_driver_adds_a_binding() {
        let max = 32_766;
        let int = |field: &str, op, v: &[i64]| {
            Predicate::new(field, op, v.iter().map(|v| Value::Int(*v)).collect())
        };
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c, 4_000, |k| ("a".into(), if k > 3_995 { 2 } else { 4 }));
                c.execute(
                    "UPDATE jobs SET instance_key = 1, \
                     created_at_ms = CASE WHEN key > 3995 THEN key ELSE 0 END",
                    [],
                )?;
                for filter in [
                    vec![
                        int("processInstanceKey", Op::Eq, &[1]),
                        int("creationTime", Op::Gt, &[0]),
                    ],
                    // Split into arms, which each repeat the group's values.
                    vec![
                        int("state", Op::In, &[0, 2, 3]),
                        int("creationTime", Op::Gt, &[0]),
                    ],
                    vec![int("state", Op::Neq, &[4])],
                    // The guard's other values are sought too.
                    vec![int("state", Op::NotIn, &[4, 0])],
                    vec![Predicate::new(
                        "type",
                        Op::Neq,
                        vec![Value::Text("b".into())],
                    )],
                ] {
                    let bound: usize = filter.iter().map(|p| p.values.len()).sum();
                    let ids = (0..max - 2 - bound).map(|i| Value::Text(format!("e{i}")));
                    let ids = ids.chain([Value::Text("e".into())]).collect();
                    let mut p = filter;
                    p.push(Predicate::new("elementId", Op::In, ids));
                    let want: Vec<i64> = if p.iter().any(|p| p.field == "type") {
                        (1..=10).collect()
                    } else {
                        (3_996..=4_000).collect()
                    };
                    let what = &p[..p.len() - 1];
                    let drivers = candidates(&JOBS, &p, Purpose::Page);
                    assert!(!drivers.is_empty(), "{what:?}");
                    let mut s = QuerySpec {
                        predicates: p.clone(),
                        limit: 10,
                        ..QuerySpec::default()
                    };
                    // SQLite parses this many numbered bindings slowly when several
                    // arms repeat them, so one filter covers the arms of a cursor,
                    // and the mixed `IN` is not read undriven.
                    let scoped = p[0].field == "processInstanceKey";
                    let split = p[0].op == Op::In;
                    if !split {
                        assert_eq!(page(c, &s).0, want, "{what:?}");
                    }
                    for d in &drivers {
                        for cursor in [None, Some(0)].into_iter().take(1 + usize::from(scoped)) {
                            s.cursor = cursor.map(|key| Cursor {
                                sort_values: Vec::new(),
                                key,
                            });
                            let q = compile_driven(&JOBS, &s, None, 10, Some(d), FloorPlan::Page)?;
                            assert!(q.params.len() <= max, "{what:?} {}", q.params.len());
                            let got = c
                                .prepare(&q.sql)?
                                .query_map(rusqlite::params_from_iter(&q.params), |r| r.get(0))?
                                .collect::<rusqlite::Result<Vec<i64>>>()?;
                            assert_eq!(got, want, "{what:?} {cursor:?}");
                        }
                    }
                    if split {
                        continue;
                    }
                    let n = if want.len() == 5 { 5 } else { 4_000 };
                    assert_eq!(count_matching(c, &JOBS, &p)?, n, "{what:?}");
                    let counted = count_matching_capped_steps(c, &JOBS, &p, 10_000, u64::MAX)?;
                    assert_eq!((counted.0, counted.1), (n, false), "{what:?}");
                }
                Ok(())
            })
            .unwrap();
    }

    /// A filter that repeats its values up to SQLite's variable limit stays
    /// readable by the plans that no driver shares the bindings of: a first
    /// trial, and the ordinary plan after it (#5173).
    #[test]
    fn repeated_values_leave_the_variable_limit_alone() {
        let text = |v: &str| Value::Text(v.into());
        // Through the one match, and, where there are many, by the ordinary plan.
        for jobs in [1, 4_000] {
            for copies in [32_765, 40_000] {
                let store = ReadStore::open(None).unwrap();
                store
                    .with_read_conn(|c| {
                        seed(c, jobs, |_| ("x".into(), 4));
                        let p = vec![
                            Predicate::new("type", Op::In, vec![text("x"); copies]),
                            Predicate::new("elementId", Op::Neq, vec![text("none")]),
                        ];
                        let all = u64::try_from(jobs).unwrap();
                        let (n, capped, stats) = count_matching_capped_stats(c, &JOBS, &p, 10_000)?;
                        assert_eq!((n, capped), (all, false));
                        assert!(stats.planning_steps > 0, "{stats:?}");
                        assert_eq!(count_matching(c, &JOBS, &p)?, all);

                        let mut s = QuerySpec {
                            predicates: p.clone(),
                            limit: 10,
                            ..QuerySpec::default()
                        };
                        let want: Vec<i64> = (1..=jobs.min(10)).collect();
                        assert_eq!(page(c, &s).0, want);
                        assert_eq!(candidate_keys(c, &JOBS, &s)?.0, want);

                        let mut split = Allowance::for_rows(1_000);
                        let at = cursor_sort_values(c, &JOBS, &p, 1, &[], &mut split)?;
                        assert_eq!(at, Some(vec![Value::Int(1)]));
                        s.cursor = Some(Cursor {
                            sort_values: Vec::new(),
                            key: 1,
                        });
                        let next: Vec<i64> = (2..=jobs.min(11)).collect();
                        assert_eq!(page(c, &s).0, next);
                        Ok(())
                    })
                    .unwrap();
            }
        }
    }

    /// 4,000 jobs with times: few of type `rare`, many of `half`.
    fn narrowed_jobs(c: &Connection) {
        seed(c, 4_000, |k| {
            let ty = match k {
                k if k % 100 == 0 => "rare",
                k if k % 2 == 1 => "half",
                _ => "common",
            };
            (ty.into(), 4)
        });
        c.execute("UPDATE jobs SET last_update_ms = 1, deadline_ms = 1", [])
            .unwrap();
    }

    fn of_type(job_type: &str, rest: &[Predicate]) -> Vec<Predicate> {
        let mut p = vec![Predicate::new(
            "type",
            Op::Eq,
            vec![Value::Text(job_type.into())],
        )];
        p.extend_from_slice(rest);
        p
    }

    fn broad_filters() -> [Vec<Predicate>; 3] {
        let not = Predicate::new("elementId", Op::Neq, vec![Value::Text("none".into())]);
        let floor = |f: &str| Predicate::new(f, Op::Gte, vec![Value::Int(0)]);
        [
            vec![not.clone()],
            vec![floor("lastUpdateTime"), floor("deadline")],
            vec![not, floor("deadline")],
        ]
    }

    /// Where another filter leaves a read few jobs, no probe runs beside it: it
    /// costs what the ordinary plan costs (#5173).
    #[test]
    fn a_narrow_read_is_not_probed() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                narrowed_jobs(c);
                for rest in broad_filters() {
                    let p = of_type("rare", &rest);
                    let (n, _, stats) = count_matching_capped_stats(c, &JOBS, &p, 10_000)?;
                    let (all, uncapped) = count_matching_stats(c, &JOBS, &p)?;
                    assert_eq!(n, all, "{p:?}");
                    for s in [stats, uncapped] {
                        assert_eq!(s.planning_steps, 0, "{p:?} {s:?}");
                        assert!(s.vm_steps < FIRST_TRIAL, "{p:?} {s:?}");
                    }
                    let q = QuerySpec {
                        predicates: p,
                        limit: 20,
                        ..QuerySpec::default()
                    };
                    let (_, s) = page(c, &q);
                    assert_eq!(s.planning_steps, 0, "{q:?} {s:?}");
                    assert!(s.vm_steps < FIRST_TRIAL, "{q:?} {s:?}");
                }
                Ok(())
            })
            .unwrap();
    }

    /// Where the other filter leaves many jobs, the first trial is given up, a
    /// sparse negation still drives the read, and results stay the same (#5173).
    #[test]
    fn a_broad_read_is_probed_after_its_first_trial() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                narrowed_jobs(c);
                c.execute(
                    "UPDATE jobs SET element_id = 'x' WHERE key IN (3997, 3999)",
                    [],
                )?;
                let not = Predicate::new("elementId", Op::Neq, vec![Value::Text("e".into())]);
                let p = of_type("half", &[not]);
                let (n, capped, stats) = count_matching_capped_stats(c, &JOBS, &p, 10_000)?;
                assert_eq!((n, capped), (2, false));
                assert!(stats.planning_steps >= FIRST_TRIAL, "{stats:?}");
                assert!(stats.vm_steps < 2 * FIRST_TRIAL, "{stats:?}");
                assert_eq!(count_matching(c, &JOBS, &p)?, 2);
                let q = QuerySpec {
                    predicates: p,
                    limit: 20,
                    ..QuerySpec::default()
                };
                let (keys, stats) = page(c, &q);
                assert_eq!(keys, [3997, 3999]);
                assert!(stats.vm_steps < 2 * FIRST_TRIAL, "{stats:?}");
                Ok(())
            })
            .unwrap();
    }

    /// Only an index that seeks another filter earns a first trial: a negation or
    /// a floor alone is probed at once.
    #[test]
    fn only_a_sought_filter_narrows() {
        let [not, floors, both] = broad_filters();
        for p in [&not, &floors, &both] {
            assert!(!narrowed(&JOBS, p), "{p:?}");
            assert!(narrowed(&JOBS, &of_type("rare", p)), "{p:?}");
        }
        let since = Predicate::new("creationTime", Op::Gt, vec![Value::Int(5)]);
        assert!(narrowed(&JOBS, &[not[0].clone(), since]));
    }

    /// The reported spend covers a probe that runs past a tiny budget (#5173).
    #[test]
    fn a_tiny_budget_reports_the_whole_probe() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                let p = [Predicate::new(
                    "type",
                    Op::Neq,
                    vec![Value::Text("common".into())],
                )];
                let (_, _, stats) = count_matching_capped_stats(c, &JOBS, &p, 100)?;
                let (n, _, spent) = count_matching_capped_steps(c, &JOBS, &p, 100, 1)?;
                assert_eq!(n, 0);
                assert!(spent > 2, "{spent}");
                assert!(spent >= stats.vm_steps, "{spent} {stats:?}");
                Ok(())
            })
            .unwrap();
    }
}
