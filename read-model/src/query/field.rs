//! Declarations: the fields a resource exposes to search, and the indexes
//! that serve them. Declared together, in one family module, so a field is
//! never pushed down without the index that makes it cheap.

use std::cmp::Ordering;

use rusqlite::ToSql;
use rusqlite::types::{ToSqlOutput, ValueRef};

use super::ReadModelError;

/// The SQLite storage class a field's column expression yields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    Integer,
    /// An engine key: a `u64` stored as `i64`, ordered unsigned (so
    /// high-partition keys sort after the non-negative half).
    Key,
    Text,
}

/// A filter operator. The set mirrors the Camunda search filter algebra
/// (`$eq`, `$neq`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$notIn`, `$like`,
/// `$exists`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    NotIn,
    /// Camunda wildcard match: `*` any run, `?` one character, `\` escapes.
    Like,
    IsNull,
    IsNotNull,
}

/// Every operator, for exhaustive per-operator tests.
pub const ALL_OPS: &[Op] = &[
    Op::Eq,
    Op::Neq,
    Op::Gt,
    Op::Gte,
    Op::Lt,
    Op::Lte,
    Op::In,
    Op::NotIn,
    Op::Like,
    Op::IsNull,
    Op::IsNotNull,
];

/// One searchable field of a resource.
#[derive(Clone, Copy, Debug)]
pub struct FieldDecl {
    /// The API field name (as the search filter / sort spells it).
    pub name: &'static str,
    /// The SQL column (or deterministic expression) the field reads.
    pub column: &'static str,
    pub ty: ColumnType,
    /// Operators the compiler pushes into SQL. A predicate with any other
    /// operator on this field is left to the in-memory matcher (residual).
    pub ops: &'static [Op],
    /// Whether the field may be a sort key. A sortable column must be NOT NULL
    /// (row-value keyset comparison does not order NULLs).
    pub sortable: bool,
}

/// A searchable resource: one table, its unique integer key, its fields.
#[derive(Clone, Copy, Debug)]
pub struct ResourceDecl {
    pub name: &'static str,
    pub table: &'static str,
    /// The unique INTEGER key column (or [`ROWID`](super::compiler::ROWID)):
    /// the row handle phase 2 fetches by and, when [`Self::identity`] is
    /// empty, the keyset tie-breaker.
    pub key_column: &'static str,
    /// A text or composite row identity (#3759): declared field names whose
    /// values together are unique and NOT NULL on every row. When non-empty
    /// they, not the key, break sort ties (each ascending, appended after the
    /// requested sort), so a cursor is positioned by the identity's values
    /// and stays valid even when the row's key (e.g. its `rowid`) changes.
    pub identity: &'static [&'static str],
    pub fields: &'static [FieldDecl],
    /// Literal guards that let SQLite use a partial index (see
    /// [`LiteralGuard`]).
    pub guards: &'static [LiteralGuard],
    /// How the cost-scaling guard seeds a field whose declared column is an
    /// expression over several table columns (see [`FieldSeed`]).
    pub seeds: &'static [FieldSeed],
    /// Redundant prefix terms that let an expression index serve `=`/`IN`
    /// on a long text field (see [`PrefixGuard`]).
    pub prefix_guards: &'static [PrefixGuard],
}

/// How the cost-scaling guard (#3982, #4181) writes table columns so that a
/// field declared as an expression reads `1` or `0` on a row. Declared next
/// to the field; the guard checks after seeding that the field's declared
/// expression agrees with every row it wrote, so a seed cannot drift from
/// its expression.
#[derive(Clone, Copy, Debug)]
pub struct FieldSeed {
    /// The declared field (by name) the seed writes.
    pub field: &'static str,
    pub seed: ExprSeed,
}

/// The shape of a seedable boolean expression field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExprSeed {
    /// `(column IS NOT NULL)`: `1` iff the nullable `column` holds a value.
    NotNull { column: &'static str },
    /// `1` iff the row's `version` is the greatest among the rows sharing
    /// its `group` (a correlated `MAX(version)` per group).
    LatestInGroup {
        group: &'static str,
        version: &'static str,
    },
}

impl ExprSeed {
    /// Whether the seed writes the table column `name`.
    pub fn writes(&self, name: &str) -> bool {
        match *self {
            Self::NotNull { column } => column == name,
            Self::LatestInGroup { group, version } => group == name || version == name,
        }
    }
}

/// A redundant literal `WHERE` term the compiler adds when it is implied.
///
/// Filter values are bound parameters, and SQLite can only use a partial
/// index when the query's `WHERE` provably implies the index's predicate,
/// which it never proves through a `?`. When an `=`/`IN` predicate on
/// `field` uses only values in `values`, the compiler also emits
/// [`LiteralGuard::sql`] (`column IN (v, …)`). The bound values already imply
/// that term, so results are unchanged, and a partial index declared with the
/// same predicate becomes usable (#3978: open-state job searches read the
/// open jobs, not every job ever completed).
#[derive(Clone, Copy, Debug)]
pub struct LiteralGuard {
    /// The declared field (by name) the guard applies to.
    pub field: &'static str,
    /// The integer values the guard covers.
    pub values: &'static [i64],
    /// How an `IN` mixing this guard's values with another guard's is split
    /// (see [`MixedArms`]).
    pub mixed: MixedArms,
    /// Emit the term only when its predicate is the whole filter and the rows
    /// are read in key order or only counted (#4218). For a guard covering the
    /// common side of a flag, whose index holds nearly every row: with no
    /// `ANALYZE` statistics SQLite would otherwise prefer that index to a
    /// selective one (`processInstanceKey`), or sort all of it for another
    /// sort's page.
    pub sole: bool,
    /// The field has no full index, but a pair of partial ones led by its
    /// column: one `WHERE` [`LiteralGuard::sql`], one `WHERE`
    /// [`LiteralGuard::complement_sql`]. A negated filter seeks its matches
    /// on both sides (#4180), and a sole equality with a value outside the
    /// guard's set seeks the second (#4208).
    pub seeks_both_sides: bool,
}

/// The arms a [`LiteralGuard`] contributes when an `IN` on its field spans
/// several guards (#4190). Such an `IN` implies no single guard, so it can
/// use no partial index and walks the whole key order. When every guard it
/// touches allows it, the compiler reads the filter as disjoint arms, each
/// carrying one guard's literal term, and merges their key-ordered rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MixedArms {
    /// Never split: the mixed `IN` stays one term.
    Whole,
    /// One arm for all the guard's values: its partial index is in key order
    /// across them (it does not lead with the field).
    Together,
    /// One arm per value: the partial index leads with the field, so only one
    /// value at a time reads in key order.
    PerValue,
}

impl LiteralGuard {
    /// The literal term, `column IN (v1, v2, …)`, for `column` (the field's
    /// declared column). A partial index serving this guard must use exactly
    /// this string as its `where_clause`.
    pub fn sql(&self, column: &str) -> String {
        let vs: Vec<String> = self.values.iter().map(i64::to_string).collect();
        format!("{column} IN ({})", vs.join(", "))
    }

    /// The literal term selecting every other (non-NULL) value,
    /// `column NOT IN (v1, v2, …)`; an unknown stored code included.
    pub fn complement_sql(&self, column: &str) -> String {
        let vs: Vec<String> = self.values.iter().map(i64::to_string).collect();
        format!("{column} NOT IN ({})", vs.join(", "))
    }

    /// Whether `values` is a single integer outside the guard's set, so
    /// [`complement_sql`](Self::complement_sql) is implied by it.
    pub fn excludes_one(&self, values: &[Value]) -> bool {
        matches!(values, [Value::Int(i)] if !self.values.contains(i))
    }

    /// Whether `values` are all integers inside the guard's set (and there
    /// is at least one), so the literal term is implied by them.
    pub fn implied_by(&self, values: &[Value]) -> bool {
        !values.is_empty()
            && values
                .iter()
                .all(|v| matches!(v, Value::Int(i) if self.values.contains(i)))
    }
}

/// A redundant prefix `WHERE` term the compiler adds to `=`/`IN` on a text
/// field (#4363).
///
/// Values can be long, so a full-value index is large. Instead a family
/// declares an expression index on [`PrefixGuard::expr`] of the column, and
/// the compiler emits, next to the full equality, the same expression of the
/// column compared to the same expression of each bound value. A full match
/// implies a prefix match, so results are unchanged; SQLite seeks the prefix
/// index and checks the full equality on the (few) rows it returns.
#[derive(Clone, Copy, Debug)]
pub struct PrefixGuard {
    /// The declared text field (by name) the guard applies to.
    pub field: &'static str,
    /// Prefix length in characters (SQLite `substr`).
    pub len: u32,
    /// Declared fields (by name) whose pushed `$eq`/`$in` is more selective
    /// than the prefix: when any is present the prefix term is omitted, so
    /// that field's own index serves the search (#4363). With no `ANALYZE`
    /// statistics SQLite otherwise prefers the prefix index and tests every
    /// row sharing the prefix, a cost growing with unrelated rows.
    pub unless_eq: &'static [&'static str],
}

impl PrefixGuard {
    /// Whether the prefix term is emitted for `predicates` that the compiler
    /// pushes on `resource`: not when one of [`Self::unless_eq`] is pushed
    /// as a non-empty `$eq`/`$in`.
    pub fn applies(&self, resource: &ResourceDecl, predicates: &[crate::query::Predicate]) -> bool {
        !predicates.iter().any(|p| {
            matches!(p.op, Op::Eq | Op::In)
                && !p.values.is_empty()
                && self.unless_eq.contains(&p.field.as_str())
                && resource
                    .field(&p.field)
                    .is_some_and(|f| f.ops.contains(&p.op))
        })
    }

    /// `substr(operand, 1, len)`. An index serving this guard must declare
    /// exactly `expr(column)` as its column.
    pub fn expr(&self, operand: &str) -> String {
        format!("substr({operand}, 1, {})", self.len)
    }

    /// The prefix term for the bound `values` of an `$eq`/`$in` on `column`
    /// (non-empty), and its one parameter. A list is bound once more as a
    /// single JSON array, never once per value, so the term adds one
    /// parameter whatever the list length and a large `$in` stays under
    /// SQLite's variable limit (#4400 review).
    pub fn term(&self, column: &str, values: &[Value]) -> (String, Value) {
        let lhs = self.expr(column);
        if let [v] = values {
            return (format!("{lhs} = {}", self.expr("?")), v.clone());
        }
        (
            format!("{lhs} IN (SELECT {} FROM json_each(?))", self.expr("value")),
            json_list(values),
        )
    }
}

/// `values` as the one JSON array parameter of a `json_each(?)` list term.
pub(crate) fn json_list(values: &[Value]) -> Value {
    let list: Vec<serde_json::Value> = values
        .iter()
        .map(|v| match v {
            Value::Null => serde_json::Value::Null,
            Value::Int(i) => serde_json::Value::from(*i),
            Value::Text(t) => serde_json::Value::from(t.as_str()),
        })
        .collect();
    Value::Text(serde_json::Value::Array(list).to_string())
}

impl ResourceDecl {
    /// The declared field called `name`.
    pub fn field(&self, name: &str) -> Option<&'static FieldDecl> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// The declared [`ExprSeed`] of field `name`, if any.
    pub fn seed(&self, name: &str) -> Option<ExprSeed> {
        self.seeds.iter().find(|s| s.field == name).map(|s| s.seed)
    }
}

/// An index a family needs, applied idempotently at store open by
/// `query::resources::apply_indexes` (never part of `SCHEMA`).
#[derive(Clone, Copy, Debug)]
pub struct IndexDecl {
    /// Must start with [`INDEX_PREFIX`] so it can never collide with a
    /// `SCHEMA` index.
    pub name: &'static str,
    pub table: &'static str,
    pub columns: &'static [&'static str],
    /// Optional partial-index predicate.
    pub where_clause: Option<&'static str>,
}

/// Name prefix of every layer-declared index.
pub const INDEX_PREFIX: &str = "qx_";

impl IndexDecl {
    /// `CREATE INDEX IF NOT EXISTS` DDL for this index.
    pub fn ddl(&self) -> String {
        self.create_sql("IF NOT EXISTS main.")
    }

    /// The `CREATE INDEX` text SQLite persists in `sqlite_master.sql` for
    /// [`Self::ddl`]: SQLite drops the `IF NOT EXISTS` clause and the schema
    /// qualifier and keeps the rest verbatim. Comparing against it detects a
    /// changed declaration (columns, expressions, order, predicate) exactly.
    pub fn stored_sql(&self) -> String {
        self.create_sql("")
    }

    fn create_sql(&self, qualifier: &str) -> String {
        let cols = self.columns.join(", ");
        let mut sql = format!(
            "CREATE INDEX {qualifier}\"{}\" ON \"{}\" ({cols})",
            self.name, self.table
        );
        if let Some(w) = self.where_clause {
            sql.push_str(" WHERE ");
            sql.push_str(w);
        }
        sql
    }
}

/// A filter/sort value. Ordering follows SQLite's BINARY collation across
/// storage classes: NULL < INTEGER < TEXT.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Null,
    Int(i64),
    Text(String),
}

impl Value {
    fn rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Int(_) => 1,
            Self::Text(_) => 2,
        }
    }

    /// Reads a column value back.
    pub fn from_sql(v: ValueRef<'_>, column: &'static str) -> Result<Self, ReadModelError> {
        match v {
            ValueRef::Null => Ok(Self::Null),
            ValueRef::Integer(i) => Ok(Self::Int(i)),
            ValueRef::Text(t) => Ok(Self::Text(String::from_utf8_lossy(t).into_owned())),
            ValueRef::Real(_) | ValueRef::Blob(_) => {
                Err(ReadModelError::UnsupportedColumnValue { column })
            }
        }
    }
}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Text(a), Self::Text(b)) => a.as_bytes().cmp(b.as_bytes()),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

impl ToSql for Value {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Null => ToSqlOutput::Owned(rusqlite::types::Value::Null),
            Self::Int(i) => ToSqlOutput::Borrowed(ValueRef::Integer(*i)),
            Self::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
        })
    }
}
