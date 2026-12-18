//! The compiler: one API for every resource, filter -> SQL `WHERE`,
//! `ORDER BY` and keyset pagination (`(sort, key) > (?, ?) LIMIT n + 1`).
//!
//! Predicates on undeclared fields are rejected (fail closed). Predicates whose
//! operator the field does not push down are returned as the *residual*: the
//! read API evaluates them in memory over the pushed-down candidate set.

use super::ReadModelError;
use super::field::{ColumnType, FieldDecl, Op, ResourceDecl, Value};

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
/// in the same direction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sort {
    pub field: String,
    pub descending: bool,
}

/// A keyset position: the sort value and key of a row on a page boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    pub sort_value: Value,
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
    /// `None` sorts by the key column ascending.
    pub sort: Option<Sort>,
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
            (Value::Int(_), ColumnType::Integer) | (Value::Text(_), ColumnType::Text) => {}
            (Value::Null, _) => return Err(bad("NULL is only expressible with IsNull")),
            _ => return Err(bad("value type does not match the field")),
        }
    }
    if p.op == Op::Like && f.ty != ColumnType::Text {
        return Err(bad("like applies to text fields only"));
    }
    Ok(())
}

/// Translates a Camunda wildcard pattern into a SQLite `GLOB` pattern
/// (case-sensitive, like the in-memory matcher; `LIKE` is not).
pub fn like_to_glob(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some(e) => push_literal(&mut out, e),
                None => push_literal(&mut out, '\\'),
            },
            '*' => out.push('*'),
            '?' => out.push('?'),
            other => push_literal(&mut out, other),
        }
    }
    out
}

fn push_literal(out: &mut String, c: char) {
    match c {
        '*' => out.push_str("[*]"),
        '?' => out.push_str("[?]"),
        '[' => out.push_str("[[]"),
        other => out.push(other),
    }
}

fn placeholders(n: usize) -> String {
    vec!["?"; n].join(", ")
}

/// Compiles `spec` into the phase-1 key query, positioned at `cursor` (which
/// overrides `spec.cursor`, so the read API can advance through candidate
/// chunks) and fetching at most `fetch` rows.
pub fn compile(
    resource: &ResourceDecl,
    spec: &QuerySpec,
    cursor: Option<&Cursor>,
    fetch: usize,
) -> Result<CompiledQuery, ReadModelError> {
    let key = resource.key_column;
    let mut clauses: Vec<String> = Vec::new();
    let mut params: Vec<Value> = Vec::new();
    let mut residual = Vec::new();

    for p in &spec.predicates {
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
        let c = f.column;
        let n = p.values.len();
        let clause = match p.op {
            Op::Eq => format!("{c} = ?"),
            Op::Neq => format!("{c} IS NOT ?"),
            Op::Gt => format!("{c} > ?"),
            Op::Gte => format!("{c} >= ?"),
            Op::Lt => format!("{c} < ?"),
            Op::Lte => format!("{c} <= ?"),
            Op::In if n == 0 => "0".to_owned(),
            Op::In => format!("{c} IN ({})", placeholders(n)),
            Op::NotIn if n == 0 => "1".to_owned(),
            Op::NotIn => format!("({c} IS NULL OR {c} NOT IN ({}))", placeholders(n)),
            Op::Like => format!("{c} GLOB ?"),
            Op::IsNull => format!("{c} IS NULL"),
            Op::IsNotNull => format!("{c} IS NOT NULL"),
        };
        clauses.push(clause);
        match (p.op, p.values.first()) {
            (Op::Like, Some(Value::Text(pat))) => params.push(Value::Text(like_to_glob(pat))),
            _ => params.extend(p.values.iter().cloned()),
        }
    }

    let sort_field = match &spec.sort {
        None => None,
        Some(s) => {
            let f = resource
                .field(&s.field)
                .ok_or_else(|| ReadModelError::UnknownField {
                    resource: resource.name,
                    field: s.field.clone(),
                })?;
            if !f.sortable {
                return Err(ReadModelError::UnsortableField {
                    resource: resource.name,
                    field: s.field.clone(),
                });
            }
            Some(f)
        }
    };
    let descending = spec.sort.as_ref().is_some_and(|s| s.descending);
    // A `searchBefore` walks backwards: flip the scan, the caller reverses.
    let ascending = descending == (spec.direction == PageDirection::Before);
    let cmp = if ascending { ">" } else { "<" };
    let dir = if ascending { "ASC" } else { "DESC" };

    if let Some(cur) = cursor.or(spec.cursor.as_ref()) {
        match sort_field {
            Some(f) => {
                clauses.push(format!("({}, {key}) {cmp} (?, ?)", f.column));
                params.push(cur.sort_value.clone());
            }
            None => clauses.push(format!("{key} {cmp} ?")),
        }
        params.push(Value::Int(cur.key));
    }

    let select_sort = match sort_field {
        Some(f) => f.column,
        None => key,
    };
    let mut sql = format!("SELECT {key}, {select_sort} FROM {}", resource.table);
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    match sort_field {
        Some(f) => sql.push_str(&format!(" ORDER BY {} {dir}, {key} {dir}", f.column)),
        None => sql.push_str(&format!(" ORDER BY {key} {dir}")),
    }
    sql.push_str(" LIMIT ?");
    params.push(Value::Int(i64::try_from(fetch).unwrap_or(i64::MAX)));
    Ok(CompiledQuery {
        sql,
        params,
        residual,
    })
}

/// Camunda wildcard match (the semantics [`like_to_glob`] compiles).
pub fn like_matches(pattern: &str, text: &str) -> bool {
    #[derive(Clone, Copy, PartialEq)]
    enum Tok {
        Any,
        One,
        Lit(char),
    }
    let mut toks = Vec::new();
    let mut it = pattern.chars();
    while let Some(c) = it.next() {
        toks.push(match c {
            '\\' => Tok::Lit(it.next().unwrap_or('\\')),
            '*' => Tok::Any,
            '?' => Tok::One,
            o => Tok::Lit(o),
        });
    }
    let text: Vec<char> = text.chars().collect();
    // Classic DP over (pattern prefix, text prefix).
    let mut row = vec![false; text.len() + 1];
    row[0] = true;
    for t in &toks {
        let mut next = vec![false; text.len() + 1];
        for j in 0..=text.len() {
            next[j] = match t {
                Tok::Any => row[j] || (j > 0 && next[j - 1]),
                Tok::One => j > 0 && row[j - 1],
                Tok::Lit(c) => j > 0 && row[j - 1] && text[j - 1] == *c,
            };
        }
        row = next;
    }
    row[text.len()]
}

/// The reference (in-memory) semantics of one predicate over a field value:
/// exactly what the compiled SQL computes. Used for residual evaluation and by
/// the differential harness.
pub fn eval_predicate(value: &Value, p: &Predicate) -> bool {
    let first = p.values.first();
    let cmp = |want: fn(std::cmp::Ordering) -> bool| match (value, first) {
        (Value::Null, _) | (_, None) => false,
        (v, Some(x)) => want(v.cmp(x)),
    };
    match p.op {
        Op::Eq => cmp(|o| o.is_eq()),
        Op::Neq => first != Some(value),
        Op::Gt => cmp(|o| o.is_gt()),
        Op::Gte => cmp(|o| o.is_ge()),
        Op::Lt => cmp(|o| o.is_lt()),
        Op::Lte => cmp(|o| o.is_le()),
        Op::In => *value != Value::Null && p.values.contains(value),
        Op::NotIn => !p.values.contains(value),
        Op::Like => match (value, first) {
            (Value::Text(t), Some(Value::Text(pat))) => like_matches(pat, t),
            _ => false,
        },
        Op::IsNull => *value == Value::Null,
        Op::IsNotNull => *value != Value::Null,
    }
}
