//! `message_subscriptions` family declarations (ADR 0073, seam (b)).
//!
//! Two resources serve the family's search routes
//! (`searchMessageSubscriptions`, `searchCorrelatedMessageSubscriptions`, and
//! the definition statistics sharing `matched_message_subscriptions`):
//!
//! * [`MESSAGE_SUBSCRIPTIONS`]: the open, instance-scoped subscriptions.
//! * [`CORRELATED_MESSAGE_SUBSCRIPTIONS`]: the correlation history, keyed by
//!   `rowid`. The table's primary key is the composite
//!   `(message_key, subscription_key)`; `rowid` is projection order, the order
//!   "latest correlation of a subscription" is derived in.
//!
//! The gateway pushes a filter's equality / `$in` constraints on these fields
//! into SQL ([`open_subscriptions`], [`correlations`]) and leaves every other
//! predicate to its in-memory matcher, which stays the reference (ADR 0073).
//! Each pushed field is served by an index (pinned by the EXPLAIN tests
//! below). Candidates are read under an explicit row budget: a filter that
//! admits more rows fails closed with [`ReadModelError::RowBudgetExceeded`],
//! never a silent full scan. Wide rows are fetched only for selected keys.

use nanobpmn_engine_core::ProcessInstanceState;
use rusqlite::Connection;

use crate::query::testing::QueryShape;
use crate::query::{
    Allowance, ColumnType, FieldDecl, IndexDecl, Op, Predicate, QuerySpec, QueryStats,
    ReadModelError, ResourceDecl, Value, compile,
};
use crate::store::history::sources;
use crate::store::{
    CORRELATED_MESSAGE_SUBSCRIPTION_COLS, CORRELATION_LEGACY_ROWS_KEY,
    MESSAGE_START_SUBSCRIPTION_COLS, MESSAGE_SUBSCRIPTION_COLS, PROCESS_DEFINITION_SELECT_SQL,
    PROCESS_INSTANCES_SQL, instance_state_code, map_correlated_message_subscription, map_instance,
    map_message_start_subscription, map_message_subscription, map_process_definition,
};
use crate::{
    CorrelatedMessageSubscriptionRow, MessageStartSubscriptionRow, MessageSubscriptionRow,
    ProcessDefinitionRow, ProcessInstanceRow,
};

/// Operators pushed into SQL for the family's fields: the equality set the
/// gateway extracts from a Camunda filter (`$eq` / `$in`).
const EQ_OPS: &[Op] = &[Op::Eq, Op::In];

const fn field(name: &'static str, column: &'static str, ty: ColumnType) -> FieldDecl {
    FieldDecl {
        name,
        column,
        ty,
        ops: EQ_OPS,
        sortable: true,
    }
}

/// Open instance-scoped message subscriptions.
pub const MESSAGE_SUBSCRIPTIONS: ResourceDecl = ResourceDecl {
    name: "messageSubscriptions",
    table: "message_subscriptions",
    key_column: "subscription_key",
    identity: &[],
    fields: &[
        field(
            "messageSubscriptionKey",
            "subscription_key",
            ColumnType::Key,
        ),
        field("processInstanceKey", "instance_key", ColumnType::Key),
        field(
            "elementInstanceKey",
            "element_instance_key",
            ColumnType::Key,
        ),
        field("elementId", "element_id", ColumnType::Text),
        field("messageName", "message_name", ColumnType::Text),
        field("correlationKey", "correlation_key", ColumnType::Text),
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// The correlation history (one row per correlation).
pub const CORRELATED_MESSAGE_SUBSCRIPTIONS: ResourceDecl = ResourceDecl {
    name: "correlatedMessageSubscriptions",
    table: "correlated_message_subscriptions",
    key_column: "rowid",
    identity: &[],
    fields: &[
        field("messageKey", "message_key", ColumnType::Key),
        field("subscriptionKey", "subscription_key", ColumnType::Key),
        field("processInstanceKey", "instance_key", ColumnType::Key),
        field(
            "elementInstanceKey",
            "element_instance_key",
            ColumnType::Key,
        ),
        field("elementId", "element_id", ColumnType::Text),
        field("messageName", "message_name", ColumnType::Text),
        field("correlationKey", "correlation_key", ColumnType::Text),
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[MESSAGE_SUBSCRIPTIONS, CORRELATED_MESSAGE_SUBSCRIPTIONS];

/// Indexes the family's fields need; applied idempotently at store open.
/// `instance_key` on both tables is served by `SCHEMA` indexes, `message_key`
/// by the correlation table's primary key, and the open table's
/// `element_instance_key` by `qx_message_subscriptions_wait_order`
/// (`agent_wait`). The EXPLAIN tests pin every pushed field either way.
pub const INDEXES: &[IndexDecl] = &[
    // `OPEN_ADMITTED_SHAPES` (#3995). The layer orders open rows by unsigned
    // key, `(subscription_key < 0), subscription_key`, so every index ends
    // in that pair: it is the tie order (ascending, also under a `DESC`
    // sort) and a key sort `DESC` walks the ascending pair backwards.
    index("qx_message_subscriptions_key_order", OPEN, &[KEY_SIGN, KEY]),
    index(
        "qx_message_subscriptions_message_name",
        OPEN,
        &["message_name", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_correlation_key",
        OPEN,
        &["correlation_key", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_element_id",
        OPEN,
        &["element_id", KEY_SIGN, KEY],
    ),
    // A `messageName` + `correlationKey` search (#3894) seeks both columns
    // instead of walking every row of one name to match a few keys. The
    // history table's twin is `qx_correlated_message_subscriptions_name_correlation_key`.
    index(
        "qx_message_subscriptions_name_correlation_key",
        OPEN,
        &["message_name", "correlation_key", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_name_correlation_key_desc",
        OPEN,
        &["message_name", "correlation_key DESC", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_element_id_correlation_key",
        OPEN,
        &["element_id", "correlation_key", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_element_id_correlation_key_desc",
        OPEN,
        &["element_id", "correlation_key DESC", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_message_name_desc",
        OPEN,
        &["message_name DESC", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_correlation_key_desc",
        OPEN,
        &["correlation_key DESC", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_element_id_desc",
        OPEN,
        &["element_id DESC", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_instance_order",
        OPEN,
        &["(instance_key < 0)", "instance_key", KEY_SIGN, KEY],
    ),
    index(
        "qx_message_subscriptions_instance_order_desc",
        OPEN,
        &[
            "(instance_key < 0) DESC",
            "instance_key DESC",
            KEY_SIGN,
            KEY,
        ],
    ),
    index(
        "qx_message_subscriptions_element_instance_order",
        OPEN,
        &[
            "(element_instance_key < 0)",
            "element_instance_key",
            KEY_SIGN,
            KEY,
        ],
    ),
    index(
        "qx_message_subscriptions_element_instance_order_desc",
        OPEN,
        &[
            "(element_instance_key < 0) DESC",
            "element_instance_key DESC",
            KEY_SIGN,
            KEY,
        ],
    ),
    index(
        "qx_correlated_message_subscriptions_subscription",
        HIST,
        &["subscription_key"],
    ),
    index(
        "qx_correlated_message_subscriptions_element_instance",
        HIST,
        &["element_instance_key"],
    ),
    index(
        "qx_correlated_message_subscriptions_message_name",
        HIST,
        &["message_name"],
    ),
    // Settled-history reads exclude message-start correlations
    // (`INSTANCE_SCOPED`) before the budget: these partial indexes hold only
    // instance-scoped rows, so a start-heavy history is never walked to
    // reach `LIMIT`, with or without a `messageName` pin.
    partial(
        "qx_correlated_message_subscriptions_scoped",
        HIST,
        &["element_instance_key"],
        INSTANCE_SCOPED,
    ),
    partial(
        "qx_correlated_message_subscriptions_scoped_name",
        HIST,
        &["message_name", "element_instance_key"],
        INSTANCE_SCOPED,
    ),
    // The settled walk in subscription-key order and its per-key
    // latest-correlation seeks (#4142 review) read only instance-scoped rows
    // in key order, so a start-heavy history is never walked or sorted.
    partial(
        "qx_correlated_message_subscriptions_scoped_subscription",
        HIST,
        &["subscription_key"],
        INSTANCE_SCOPED,
    ),
    // A single-value equality filter seeks its own (field, subscription_key)
    // range in key order (#4142 review), so a selective filter never walks
    // unrelated scoped history. One per `SCOPED_KEY_ORDER_INDEXES` entry.
    partial(
        SCOPED_KEY_ORDER_INDEXES[0].1,
        HIST,
        &["instance_key", "subscription_key"],
        INSTANCE_SCOPED,
    ),
    partial(
        SCOPED_KEY_ORDER_INDEXES[1].1,
        HIST,
        &["element_instance_key", "subscription_key"],
        INSTANCE_SCOPED,
    ),
    partial(
        SCOPED_KEY_ORDER_INDEXES[2].1,
        HIST,
        &["element_id", "subscription_key"],
        INSTANCE_SCOPED,
    ),
    partial(
        SCOPED_KEY_ORDER_INDEXES[3].1,
        HIST,
        &["message_name", "subscription_key"],
        INSTANCE_SCOPED,
    ),
    partial(
        SCOPED_KEY_ORDER_INDEXES[4].1,
        HIST,
        &["correlation_key", "subscription_key"],
        INSTANCE_SCOPED,
    ),
    partial(
        SCOPED_KEY_ORDER_INDEXES[5].1,
        HIST,
        &["message_key", "subscription_key"],
        INSTANCE_SCOPED,
    ),
    index(
        "qx_correlated_message_subscriptions_correlation_key",
        HIST,
        &["correlation_key"],
    ),
    index(
        "qx_correlated_message_subscriptions_element_id",
        HIST,
        &["element_id"],
    ),
    // `CORRELATED_ADMITTED_SHAPES` (#3996). Every index ends in the implicit
    // ascending rowid, the tie order, so a DESC sort leads with `DESC` terms
    // and a DESC `searchBefore` walks the same index backwards.
    index(
        "qx_correlated_message_subscriptions_message_key_desc",
        HIST,
        &["(message_key < 0) DESC", "message_key DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_subscription_desc",
        HIST,
        &["(subscription_key < 0) DESC", "subscription_key DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_instance_desc",
        HIST,
        &["(instance_key < 0) DESC", "instance_key DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_element_instance_desc",
        HIST,
        &[
            "(element_instance_key < 0) DESC",
            "element_instance_key DESC",
        ],
    ),
    index(
        "qx_correlated_message_subscriptions_element_id_desc",
        HIST,
        &["element_id DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_message_name_desc",
        HIST,
        &["message_name DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_correlation_key_desc",
        HIST,
        &["correlation_key DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_name_message_key",
        HIST,
        &["message_name", "(message_key < 0)", "message_key"],
    ),
    index(
        "qx_correlated_message_subscriptions_name_message_key_desc",
        HIST,
        &["message_name", "(message_key < 0) DESC", "message_key DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_name_correlation_key",
        HIST,
        &["message_name", "correlation_key"],
    ),
    index(
        "qx_correlated_message_subscriptions_name_correlation_key_desc",
        HIST,
        &["message_name", "correlation_key DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_element_id_message_key",
        HIST,
        &["element_id", "(message_key < 0)", "message_key"],
    ),
    index(
        "qx_correlated_message_subscriptions_element_id_message_key_desc",
        HIST,
        &["element_id", "(message_key < 0) DESC", "message_key DESC"],
    ),
    index(
        "qx_correlated_message_subscriptions_element_id_correlation_key",
        HIST,
        &["element_id", "correlation_key"],
    ),
    index(
        "qx_correlated_message_subscriptions_element_id_correlation_key_desc",
        HIST,
        &["element_id", "correlation_key DESC"],
    ),
];

/// A shape admitted for correlation history (#3996): `filter` `$eq`, sorted
/// by `sort`.
const fn admit(
    filter: Option<&'static str>,
    sort: Option<&'static str>,
    descending: bool,
) -> QueryShape {
    QueryShape {
        filter,
        sort,
        descending,
    }
}

/// The filter × sort shapes correlation history admits (#3996): the default
/// (projection) order, unfiltered and under a `$eq` on the low-cardinality
/// `messageName` / `elementId` (one value can match most of the history);
/// every sort descending, unfiltered; and, under those two filters, the
/// `messageKey` (correlation order) and `correlationKey` sorts in both
/// directions. Each is served by an index in `INDEXES` with no temp sort;
/// the plan guard in `resources/mod.rs` pins it. Other shapes stay in the
/// guard's ratchet.
pub const CORRELATED_ADMITTED_SHAPES: &[QueryShape] = &[
    admit(None, None, false),
    admit(Some("messageName"), None, false),
    admit(Some("elementId"), None, false),
    admit(None, Some("messageKey"), true),
    admit(None, Some("subscriptionKey"), true),
    admit(None, Some("processInstanceKey"), true),
    admit(None, Some("elementInstanceKey"), true),
    admit(None, Some("elementId"), true),
    admit(None, Some("messageName"), true),
    admit(None, Some("correlationKey"), true),
    admit(Some("messageName"), Some("messageKey"), false),
    admit(Some("messageName"), Some("messageKey"), true),
    admit(Some("messageName"), Some("correlationKey"), false),
    admit(Some("messageName"), Some("correlationKey"), true),
    admit(Some("elementId"), Some("messageKey"), false),
    admit(Some("elementId"), Some("messageKey"), true),
    admit(Some("elementId"), Some("correlationKey"), false),
    admit(Some("elementId"), Some("correlationKey"), true),
];

/// The filter × sort shapes the open subscriptions admit (#3995): the
/// default (unsigned key) order and every sort in both directions,
/// unfiltered; and, under a `$eq` on the low-cardinality `messageName` /
/// `elementId` (one message or catch event can own most open
/// subscriptions), the default order and the `messageSubscriptionKey` and
/// `correlationKey` sorts in both directions. Each is served by an index in
/// `INDEXES` with no temp sort; the plan guard in `resources/mod.rs` pins
/// it. Instance-key filters match few rows each, and `correlationKey` is
/// high-cardinality, so their shapes stay in the guard's ratchet.
pub const OPEN_ADMITTED_SHAPES: &[QueryShape] = &[
    admit(None, None, false),
    admit(None, Some("messageSubscriptionKey"), false),
    admit(None, Some("messageSubscriptionKey"), true),
    admit(None, Some("processInstanceKey"), false),
    admit(None, Some("processInstanceKey"), true),
    admit(None, Some("elementInstanceKey"), false),
    admit(None, Some("elementInstanceKey"), true),
    admit(None, Some("elementId"), false),
    admit(None, Some("elementId"), true),
    admit(None, Some("messageName"), false),
    admit(None, Some("messageName"), true),
    admit(None, Some("correlationKey"), false),
    admit(None, Some("correlationKey"), true),
    admit(Some("messageName"), None, false),
    admit(Some("messageName"), Some("messageSubscriptionKey"), false),
    admit(Some("messageName"), Some("messageSubscriptionKey"), true),
    admit(Some("messageName"), Some("correlationKey"), false),
    admit(Some("messageName"), Some("correlationKey"), true),
    admit(Some("elementId"), None, false),
    admit(Some("elementId"), Some("messageSubscriptionKey"), false),
    admit(Some("elementId"), Some("messageSubscriptionKey"), true),
    admit(Some("elementId"), Some("correlationKey"), false),
    admit(Some("elementId"), Some("correlationKey"), true),
];

const OPEN: &str = "message_subscriptions";
/// The open table's unsigned key order, `(subscription_key < 0),
/// subscription_key`: the tie order every `OPEN` sort index ends in.
const KEY_SIGN: &str = "(subscription_key < 0)";
const KEY: &str = "subscription_key";
const HIST: &str = "correlated_message_subscriptions";

const fn index(
    name: &'static str,
    table: &'static str,
    columns: &'static [&'static str],
) -> IndexDecl {
    IndexDecl {
        name,
        table,
        columns,
        where_clause: None,
    }
}

const fn partial(
    name: &'static str,
    table: &'static str,
    columns: &'static [&'static str],
    where_clause: &'static str,
) -> IndexDecl {
    IndexDecl {
        name,
        table,
        columns,
        where_clause: Some(where_clause),
    }
}

/// Bound on `?` parameters per keyed fetch statement.
const FETCH_CHUNK: usize = 500;

/// Most `?` parameters one candidate statement may bind (the filter values
/// plus `LIMIT`): SQLite's portable `SQLITE_MAX_VARIABLE_NUMBER` floor, so
/// the bound holds on every build (native and wasm). A filter whose lists
/// together exceed it is rejected as invalid input before any statement is
/// prepared; no list is ever truncated.
pub const MAX_CANDIDATE_PARAMS: usize = 999;

/// The [`ReadModelError::InvalidValue`] reason for a filter over
/// [`MAX_CANDIDATE_PARAMS`]: callers map exactly this to a 400.
pub const TOO_MANY_VALUES: &str = "filter lists exceed the bound on values per search";

/// The `WHERE` terms of `predicates` for a statement that binds `reserved`
/// parameters of its own (a cursor seek, a key batch, the `LIMIT`). A filter
/// [`candidate_sql`] accepts must never fail such a read just because it binds
/// more than a candidate read does (#4136 review), so when one parameter per
/// value would not fit, each `$in` list is bound as a single JSON array
/// instead. Filters over the bound on their own stay [`TOO_MANY_VALUES`].
fn bounded_clauses(
    resource: &ResourceDecl,
    predicates: &[Predicate],
    reserved: usize,
) -> Result<crate::query::compiler::WhereClauses, ReadModelError> {
    let where_ = crate::query::predicate_clauses(resource, predicates)?;
    let fits = |n: usize, reserved: usize| n.saturating_add(reserved) <= MAX_CANDIDATE_PARAMS;
    if !where_.residual.is_empty() || fits(where_.params.len(), reserved) {
        return Ok(where_);
    }
    let too_many = || ReadModelError::InvalidValue {
        field: predicates
            .iter()
            .max_by_key(|p| p.values.len())
            .map(|p| p.field.clone())
            .unwrap_or_default(),
        reason: TOO_MANY_VALUES,
    };
    if !fits(where_.params.len(), 1) {
        return Err(too_many());
    }
    let (lists, single): (Vec<Predicate>, Vec<Predicate>) = predicates
        .iter()
        .cloned()
        .partition(|p| p.op == Op::In && p.values.len() > 1);
    let mut folded = crate::query::predicate_clauses(resource, &single)?;
    for p in &lists {
        let f = resource
            .field(&p.field)
            .ok_or_else(|| ReadModelError::UnknownField {
                resource: resource.name,
                field: p.field.clone(),
            })?;
        folded.clauses.push(format!(
            "{} IN (SELECT value FROM json_each(?))",
            crate::query::compiler::operand(f.column)
        ));
        folded
            .params
            .push(crate::query::field::json_list(&p.values));
    }
    if !fits(folded.params.len(), reserved) {
        return Err(too_many());
    }
    Ok(folded)
}

/// The `history` correlations of instance-scoped subscriptions only: a
/// message-start correlation carries `element_instance_key = 0`.
const INSTANCE_SCOPED: &str = "element_instance_key <> 0";

/// The phase-1 key-selection statement for `resource` under `predicates`:
/// the compiled `WHERE` (every predicate pushed; a residual is an error,
/// `extra` an optional fixed conjunct) with `LIMIT ?` = `budget + 1` (the
/// last bound parameter) and **no** `ORDER BY`: the limit applies before any
/// ordering, so a multi-value `$in` over a secondary index never sorts every
/// match. A read past the budget is rejected anyway, and one that fits is
/// complete, so [`candidate_keys`] orders the bounded keys in memory
/// (`rowid` for history = projection order; signed key for open rows).
pub(crate) fn candidate_sql(
    resource: &ResourceDecl,
    predicates: Vec<Predicate>,
    budget: usize,
    extra: Option<&str>,
) -> Result<(String, Vec<Value>), ReadModelError> {
    let bound: usize = predicates
        .iter()
        .map(|p| p.values.len())
        .fold(1, usize::saturating_add);
    if bound > MAX_CANDIDATE_PARAMS {
        return Err(ReadModelError::InvalidValue {
            field: predicates
                .iter()
                .max_by_key(|p| p.values.len())
                .map(|p| p.field.clone())
                .unwrap_or_default(),
            reason: TOO_MANY_VALUES,
        });
    }
    let spec = QuerySpec {
        predicates,
        ..QuerySpec::default()
    };
    let q = compile(resource, &spec, None, budget.saturating_add(1))?;
    if let Some(p) = q.residual.first() {
        return Err(ReadModelError::InvalidValue {
            field: p.field.clone(),
            reason: "candidate reads push every predicate into SQL",
        });
    }
    let head = q
        .sql
        .rfind(" ORDER BY ")
        .map_or(q.sql.as_str(), |at| &q.sql[..at]);
    let sql = match extra {
        None => format!("{head} LIMIT ?"),
        Some(c) if head.contains(" WHERE ") => format!("{head} AND {c} LIMIT ?"),
        Some(c) => format!("{head} WHERE {c} LIMIT ?"),
    };
    // `compile` already bound the LIMIT (`budget + 1`) as the last parameter.
    Ok((sql, q.params))
}

/// The keys of every row of `resource` matching `predicates`, under
/// `budget`: up to `budget` matches are returned, more fail with
/// [`ReadModelError::RowBudgetExceeded`] after reading at most
/// `budget + 1` narrow keys (no wide row is read for an oversized search).
fn candidate_keys(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: Vec<Predicate>,
    budget: usize,
    extra: Option<&str>,
) -> Result<Vec<i64>, ReadModelError> {
    let (sql, params) = candidate_sql(resource, predicates, budget, extra)?;
    budgeted_keys(conn, &sql, &params, budget)
}

/// Runs a [`candidate_sql`] read: up to `budget` keys, sorted; one more
/// fails with [`ReadModelError::RowBudgetExceeded`].
fn budgeted_keys(
    conn: &Connection,
    sql: &str,
    params: &[Value],
    budget: usize,
) -> Result<Vec<i64>, ReadModelError> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
    let mut keys = Vec::new();
    while let Some(r) = rows.next()? {
        if keys.len() == budget {
            return Err(ReadModelError::RowBudgetExceeded { budget });
        }
        keys.push(r.get::<_, i64>(0)?);
    }
    keys.sort_unstable();
    Ok(keys)
}

/// Runs `SELECT {cols}, {key} FROM {table} WHERE {key} IN (…)` over `keys`
/// in chunks and returns the mapped rows in `keys` order. `key_at` is the
/// position of the trailing key column.
fn fetch_by_keys<T>(
    conn: &Connection,
    sql_head: &str,
    key: &str,
    key_at: usize,
    keys: &[i64],
    map: fn(&rusqlite::Row) -> rusqlite::Result<T>,
) -> Result<Vec<T>, ReadModelError> {
    let mut by_key = std::collections::HashMap::with_capacity(keys.len());
    for chunk in keys.chunks(FETCH_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn.prepare(&format!("{sql_head} WHERE {key} IN ({marks})"))?;
        let rows = stmt.query_map(rusqlite::params_from_iter(chunk.iter()), |r| {
            Ok((r.get::<_, i64>(key_at)?, map(r)?))
        })?;
        for row in rows {
            let (k, v) = row?;
            by_key.insert(k, v);
        }
    }
    Ok(keys.iter().filter_map(|k| by_key.remove(k)).collect())
}

/// `values` sorted and deduplicated, so a chunked `IN (…)` read never
/// selects one row in two chunks when a duplicate straddles a
/// [`FETCH_CHUNK`] boundary. Every chunked reader whose result is a list
/// (not a key-set map) chunks over this.
fn distinct<T: Ord + Clone>(values: &[T]) -> Vec<T> {
    let mut out = values.to_vec();
    out.sort_unstable();
    out.dedup();
    out
}

/// Number of columns in a `, `-separated column list.
fn col_count(cols: &str) -> usize {
    cols.split(',').count()
}

/// Open subscription rows with their owning instances, all read in ONE
/// snapshot (#4136 review). A migration rewrites a subscription's `element_id`
/// and its instance's process together, so a caller may only authorize and
/// label a row by the instance held here; never re-read it by key.
pub struct OpenSubscriptions {
    pub rows: Vec<MessageSubscriptionRow>,
    /// The instances projected on this shard, by key. A subscription routed
    /// to the message partition has its instance on another shard: absent.
    pub instances: std::collections::HashMap<u64, ProcessInstanceRow>,
}

/// Attaches the owning instances of `rows` from `conn`'s snapshot.
fn with_instances(
    conn: &Connection,
    rows: Vec<MessageSubscriptionRow>,
) -> Result<OpenSubscriptions, ReadModelError> {
    let keys: Vec<u64> = rows.iter().map(|r| r.instance_key).collect();
    let instances = process_instances_by_keys(conn, &keys)?
        .into_iter()
        .map(|i| (i.key, i))
        .collect();
    Ok(OpenSubscriptions { rows, instances })
}

/// The open subscriptions matching `predicates`, in storage (signed
/// subscription-key) order, under `budget` (see [`candidate_keys`]).
pub fn open_subscriptions(
    conn: &Connection,
    predicates: Vec<Predicate>,
    budget: usize,
) -> Result<OpenSubscriptions, ReadModelError> {
    with_instances(conn, open_subscription_rows(conn, predicates, budget)?)
}

/// The rows of [`open_subscriptions`].
fn open_subscription_rows(
    conn: &Connection,
    predicates: Vec<Predicate>,
    budget: usize,
) -> Result<Vec<MessageSubscriptionRow>, ReadModelError> {
    let keys = candidate_keys(conn, &MESSAGE_SUBSCRIPTIONS, predicates, budget, None)?;
    fetch_by_keys(
        conn,
        &format!("SELECT {MESSAGE_SUBSCRIPTION_COLS}, subscription_key FROM {OPEN}"),
        "subscription_key",
        col_count(MESSAGE_SUBSCRIPTION_COLS),
        &keys,
        map_message_subscription,
    )
}

/// The correlations matching `predicates`, in projection (`rowid`) order,
/// under `budget` (see [`candidate_keys`]). With `instance_scoped_only`,
/// message-start correlations (`element_instance_key = 0`) are excluded in
/// SQL, before the budget is charged (settled-subscription searches).
pub fn correlations(
    conn: &Connection,
    predicates: Vec<Predicate>,
    budget: usize,
    instance_scoped_only: bool,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    correlations_visible(conn, predicates, budget, instance_scoped_only, None)
}

/// The SQL condition admitting a correlation row whose attributed process id
/// (#4136) is one of a JSON array bound as its single parameter. The process
/// id is resolved in the same query, exactly as the search attributes it
/// (#2045): the row's own `process_definition_id` once it is recorded (#4692),
/// else the consumption-time definition snapshot's `process_id` when the
/// snapshot and its definition are known, else the owning instance's
/// `process_definition_id` if it still runs the snapshot's definition. Without
/// a snapshot the instance's process proves nothing: it may have migrated since
/// (#4692 review). Such a row, and one without a recorded process whose
/// instance is not projected on this shard, resolves to no process and is
/// hidden: only a caller that may read every process (who passes no
/// visibility) sees it. Bound by
/// [`correlations_visible`] and [`correlations_in_order_visible`], so hidden
/// rows are never read and never count against a candidate or group budget.
///
/// The snapshot stores the definition key as unsigned decimal text while
/// `process_definitions.key` holds its signed (`as i64`) bit pattern, so a key
/// at or above 2^63 is converted losslessly (text - 2^64, split into a high and
/// a low ten-digit half so no intermediate overflows) rather than `CAST`, which
/// saturates to `i64::MAX` and would miss the definition.
pub const CORRELATION_VISIBLE_SQL: &str = "COALESCE(\
     correlated_message_subscriptions.process_definition_id, \
     (SELECT d.process_id FROM message_correlation_definitions s \
      JOIN process_definitions d ON d.key = (CASE \
        WHEN length(s.process_definition_key) = 20 \
          OR (length(s.process_definition_key) = 19 \
              AND s.process_definition_key > '9223372036854775807') \
        THEN (CAST(substr(s.process_definition_key, 1, length(s.process_definition_key) - 10) AS INTEGER) \
              - 1844674406) * 10000000000 \
             + (CAST(substr(s.process_definition_key, -10) AS INTEGER) - 13709551616) \
        ELSE CAST(s.process_definition_key AS INTEGER) END) \
      WHERE s.message_key = correlated_message_subscriptions.message_key \
        AND s.subscription_key = correlated_message_subscriptions.subscription_key \
        AND s.instance_key = correlated_message_subscriptions.instance_key \
        AND EXISTS (SELECT 1 FROM process_instances i \
                    WHERE i.key = correlated_message_subscriptions.instance_key)), \
     (SELECT i.process_definition_id FROM message_correlation_definitions s \
      JOIN process_instances i ON i.key = s.instance_key \
        AND i.process_definition_key = s.process_definition_key \
      WHERE s.message_key = correlated_message_subscriptions.message_key \
        AND s.subscription_key = correlated_message_subscriptions.subscription_key \
        AND s.instance_key = correlated_message_subscriptions.instance_key)) \
     IN (SELECT value FROM json_each(?))";

/// The JSON array parameter of [`CORRELATION_VISIBLE_SQL`].
fn visible_param(process_ids: &[String]) -> Result<Value, ReadModelError> {
    serde_json::to_string(process_ids)
        .map(Value::Text)
        .map_err(|_| ReadModelError::InvalidValue {
            field: "processDefinitionId".to_owned(),
            reason: "visible process ids are not encodable",
        })
}

/// [`correlations`] restricted to the rows whose attributed process id is in
/// `visible` (`None`: every row). The restriction is part of the SQL, so a
/// hidden row is never read and never charged against `budget` (#4136).
pub fn correlations_visible(
    conn: &Connection,
    predicates: Vec<Predicate>,
    budget: usize,
    instance_scoped_only: bool,
    visible: Option<&[String]>,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    let keys = match visible {
        None => candidate_keys(
            conn,
            &CORRELATED_MESSAGE_SUBSCRIPTIONS,
            predicates,
            budget,
            instance_scoped_only.then_some(INSTANCE_SCOPED),
        )?,
        Some(ids) => {
            let extra = if instance_scoped_only {
                format!("{INSTANCE_SCOPED} AND {CORRELATION_VISIBLE_SQL}")
            } else {
                CORRELATION_VISIBLE_SQL.to_owned()
            };
            let (sql, mut params) = candidate_sql(
                &CORRELATED_MESSAGE_SUBSCRIPTIONS,
                predicates,
                budget,
                Some(&extra),
            )?;
            // The visibility clause sits before the trailing `LIMIT ?`.
            let at = params.len().saturating_sub(1);
            params.insert(at, visible_param(ids)?);
            budgeted_keys(conn, &sql, &params, budget)?
        }
    };
    fetch_by_keys(
        conn,
        &format!("SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS}, rowid FROM {HIST}"),
        "rowid",
        col_count(CORRELATED_MESSAGE_SUBSCRIPTION_COLS),
        &keys,
        map_correlated_message_subscription,
    )
}

/// A native column of the correlation history that a correlated search can
/// walk in order (#4126). A search sorted by one of these (or unsorted, which
/// orders by `messageKey`) reads its page with [`correlations_in_order`]
/// instead of materialising every candidate first. The order is exactly the
/// reference `sort_items` order: unsigned for key columns, byte order for
/// text (SQLite `BINARY`), ties broken by `(message_key, subscription_key)`
/// ascending, both unsigned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CorrelationOrder {
    MessageKey,
    SubscriptionKey,
    InstanceKey,
    ElementInstanceKey,
    ElementId,
    MessageName,
    CorrelationKey,
    CorrelationTime,
    PartitionId,
}

impl CorrelationOrder {
    /// The order for the Camunda sort field `field`; `None` for a field that
    /// is not a native column of the history (joined or constant fields).
    pub fn from_field(field: &str) -> Option<Self> {
        Some(match field {
            "messageKey" => Self::MessageKey,
            "subscriptionKey" => Self::SubscriptionKey,
            "processInstanceKey" => Self::InstanceKey,
            "elementInstanceKey" => Self::ElementInstanceKey,
            "elementId" => Self::ElementId,
            "messageName" => Self::MessageName,
            "correlationKey" => Self::CorrelationKey,
            "correlationTime" => Self::CorrelationTime,
            "partitionId" => Self::PartitionId,
            _ => return None,
        })
    }

    /// The column and whether it holds a `u64` engine key as its `i64` bits
    /// (ordered unsigned: the non-negative half first).
    fn column(self) -> (&'static str, bool) {
        match self {
            Self::MessageKey => ("message_key", true),
            Self::SubscriptionKey => ("subscription_key", true),
            Self::InstanceKey => ("instance_key", true),
            Self::ElementInstanceKey => ("element_instance_key", true),
            Self::ElementId => ("element_id", false),
            Self::MessageName => ("message_name", false),
            Self::CorrelationKey => ("correlation_key", false),
            Self::CorrelationTime => ("correlation_time_ms", false),
            Self::PartitionId => ("partition_id", false),
        }
    }

    /// The parameters the cursor seek of a walk in this order binds: one
    /// per comparison of the lexicographic "strictly after" disjunction over
    /// [`order_terms`] (`n` terms bind `n (n + 1) / 2`). A caller adds them
    /// (and the `LIMIT`) to its filter's values before choosing the walk.
    pub fn seek_params(self) -> usize {
        if self.index_served() {
            // The signed-range walk binds one bound (or group) value.
            return 1;
        }
        let width = |o: Self| if o.column().1 { 2usize } else { 1 };
        let n = width(self)
            .saturating_add(width(Self::MessageKey))
            .saturating_add(width(Self::SubscriptionKey));
        n.saturating_mul(n.saturating_add(1)) / 2
    }

    /// Whether an existing history index serves this order (#4126): the
    /// primary key `(message_key, subscription_key)` leads with
    /// `message_key`, and `idx_correlated_message_subscriptions_instance`
    /// indexes `instance_key`. These orders walk by
    /// [`correlations_in_order`]'s signed-range reads (no full scan, no sort
    /// of the history); every other order is index-free and walks only when
    /// a keyed filter bounds the candidates (the caller decides).
    pub fn index_served(self) -> bool {
        matches!(self, Self::MessageKey | Self::InstanceKey)
    }

    /// The stored value of this column in `row`.
    fn value(self, row: &CorrelatedMessageSubscriptionRow) -> Value {
        let key = |k: u64| Value::Int(k as i64);
        match self {
            Self::MessageKey => key(row.message_key),
            Self::SubscriptionKey => key(row.subscription_key),
            Self::InstanceKey => key(row.instance_key),
            Self::ElementInstanceKey => key(row.element_instance_key),
            Self::ElementId => Value::Text(row.element_id.clone()),
            Self::MessageName => Value::Text(row.message_name.clone()),
            Self::CorrelationKey => Value::Text(row.correlation_key.clone()),
            Self::CorrelationTime => Value::Int(row.correlation_time_ms as i64),
            Self::PartitionId => Value::Int(i64::from(row.partition_id)),
        }
    }

    /// The walk position of `row`.
    pub fn row_pos(self, row: &CorrelatedMessageSubscriptionRow) -> CorrelationPos {
        CorrelationPos {
            at: self.value(row),
            message_key: row.message_key,
            subscription_key: row.subscription_key,
        }
    }

    /// The walk position where this column held the stored value `at` in
    /// the row keyed `(message_key, subscription_key)`, whether or not that
    /// row still exists; `None` when the column cannot hold `at`. A column
    /// that is part of the key takes its value from the key.
    pub fn pos(
        self,
        at: Value,
        (message_key, subscription_key): (u64, u64),
    ) -> Option<CorrelationPos> {
        let text = matches!(
            self,
            Self::ElementId | Self::MessageName | Self::CorrelationKey
        );
        let at = match (self, at) {
            (Self::MessageKey, Value::Int(_)) => Value::Int(message_key as i64),
            (Self::SubscriptionKey, Value::Int(_)) => Value::Int(subscription_key as i64),
            (_, at @ Value::Int(_)) if !text => at,
            (_, at @ Value::Text(_)) if text => at,
            _ => return None,
        };
        Some(CorrelationPos {
            at,
            message_key,
            subscription_key,
        })
    }
}

/// A walk position in a [`CorrelationOrder`]: the stored order value (never
/// NULL, of the column's type) and the key breaking ties. Built by
/// [`CorrelationOrder::row_pos`] or [`CorrelationOrder::pos`].
#[derive(Clone, Debug, PartialEq)]
pub struct CorrelationPos {
    at: Value,
    message_key: u64,
    subscription_key: u64,
}

/// One ordering term: an SQL expression, its scan direction and the value
/// the walk's start position holds for it.
struct OrderTerm {
    expr: String,
    ascending: bool,
    at: Option<Value>,
}

/// The ordering terms of `order` (then the `(message_key, subscription_key)`
/// tiebreak) for a walk that is `backwards` or not, positioned at `from`.
fn order_terms(
    order: CorrelationOrder,
    descending: bool,
    backwards: bool,
    from: Option<&CorrelationPos>,
) -> Vec<OrderTerm> {
    let mut terms = Vec::new();
    let mut push = |column: &str, is_key: bool, ascending: bool, at: Option<Value>| {
        if is_key {
            let neg = at.as_ref().map(|v| match v {
                Value::Int(i) => Value::Int(i64::from(*i < 0)),
                other => other.clone(),
            });
            terms.push(OrderTerm {
                expr: format!("({column} < 0)"),
                ascending,
                at: neg,
            });
        }
        terms.push(OrderTerm {
            expr: column.to_owned(),
            ascending,
            at,
        });
    };
    let (column, is_key) = order.column();
    push(
        column,
        is_key,
        descending == backwards,
        from.map(|p| p.at.clone()),
    );
    for (tie, at) in [
        (CorrelationOrder::MessageKey, from.map(|p| p.message_key)),
        (
            CorrelationOrder::SubscriptionKey,
            from.map(|p| p.subscription_key),
        ),
    ] {
        let (column, is_key) = tie.column();
        push(
            column,
            is_key,
            !backwards,
            at.map(|key| Value::Int(key as i64)),
        );
    }
    terms
}

/// The correlations matching `predicates`, in `order` (`descending` or not),
/// starting strictly after the position `from` in walk order, at most `limit`
/// rows (#4126). `backwards` walks the order in reverse (a `searchBefore`
/// page; the caller restores ascending order). An index-served walk reads
/// each group of rows sharing an order key whole, at most `group_budget`
/// rows: a larger group fails with [`ReadModelError::RowBudgetExceeded`]
/// after reading `group_budget + 1` rows, so one tie group can never load
/// past the caller's candidate budget. Every predicate must be
/// pushed into SQL (a residual is an error): the caller's matcher checks the
/// rest over each bounded chunk, so a search never reads every candidate to
/// serve one page. On a split store every store's part is paid from `split`.
#[allow(clippy::too_many_arguments, reason = "a walk and what it may cost")]
pub fn correlations_in_order(
    conn: &Connection,
    predicates: &[Predicate],
    order: CorrelationOrder,
    descending: bool,
    backwards: bool,
    from: Option<&CorrelationPos>,
    window: (usize, usize),
    split: &mut Allowance,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    correlations_in_order_visible(
        conn,
        predicates,
        (order, descending, backwards),
        from,
        window,
        None,
        split,
    )
}

/// [`correlations_in_order`] restricted to the rows whose attributed process
/// id is in `visible` (`None`: every row), in SQL ([`CORRELATION_VISIBLE_SQL`]):
/// hidden rows are never read, so they never fill a chunk or count against
/// `group_budget`, and a visible tie group is bounded exactly as for a caller
/// that sees every row (#4136). On a split store such a read asks for the
/// history as one table ([`Stores::AsOne`]).
pub fn correlations_in_order_visible(
    conn: &Connection,
    predicates: &[Predicate],
    (order, descending, backwards): (CorrelationOrder, bool, bool),
    from: Option<&CorrelationPos>,
    (limit, group_budget): (usize, usize),
    visible: Option<&[String]>,
    split: &mut Allowance,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    // Bound besides the filter: the visibility, the cursor and the `LIMIT`.
    let reserved = order
        .seek_params()
        .saturating_add(1)
        .saturating_add(usize::from(visible.is_some()));
    let mut where_ = bounded_clauses(&CORRELATED_MESSAGE_SUBSCRIPTIONS, predicates, reserved)?;
    if let Some(p) = where_.residual.first() {
        return Err(ReadModelError::InvalidValue {
            field: p.field.clone(),
            reason: "ordered correlation reads push every predicate into SQL",
        });
    }
    if let Some(ids) = visible {
        where_.clauses.push(CORRELATION_VISIBLE_SQL.to_owned());
        where_.params.push(visible_param(ids)?);
    }
    let stores = if visible.is_some() {
        Stores::AsOne
    } else {
        Stores::Each
    };
    if order.index_served() {
        return walk_index_served(
            conn,
            stores,
            predicates,
            where_,
            order,
            (descending, backwards),
            from,
            (limit, group_budget),
            split,
        );
    }
    let terms = order_terms(order, descending, backwards, from);
    let mut clauses = where_.clauses;
    let mut params = where_.params;
    if from.is_some() {
        // Strictly after the start position, lexicographically over the terms.
        let mut arms = Vec::new();
        for (i, t) in terms.iter().enumerate() {
            let mut conj: Vec<String> = Vec::new();
            for prev in terms.iter().take(i) {
                conj.push(format!("{} = ?", prev.expr));
                params.push(prev.at.clone().unwrap_or(Value::Null));
            }
            let op = if t.ascending { ">" } else { "<" };
            conj.push(format!("{} {op} ?", t.expr));
            params.push(t.at.clone().unwrap_or(Value::Null));
            arms.push(format!("({})", conj.join(" AND ")));
        }
        clauses.push(format!("({})", arms.join(" OR ")));
    }
    if params.len().saturating_add(1) > MAX_CANDIDATE_PARAMS {
        return Err(ReadModelError::InvalidValue {
            field: predicates
                .iter()
                .max_by_key(|p| p.values.len())
                .map(|p| p.field.clone())
                .unwrap_or_default(),
            reason: TOO_MANY_VALUES,
        });
    }
    let order_by: Vec<String> = terms
        .iter()
        .map(|t| format!("{} {}", t.expr, if t.ascending { "ASC" } else { "DESC" }))
        .collect();
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    params.push(Value::Int(i64::try_from(limit).unwrap_or(i64::MAX)));
    let (column, is_key) = order.column();
    first_of_all_stores(
        conn,
        stores,
        &CORRELATED_MESSAGE_SUBSCRIPTIONS,
        predicates,
        (column, descending != backwards, limit),
        // No range of this order's column is kept.
        |_| None,
        |a, b| {
            let along = value_cmp(&order.row_pos(a).at, &order.row_pos(b).at, is_key);
            let tie = (a.message_key, a.subscription_key).cmp(&(b.message_key, b.subscription_key));
            let along = if descending == backwards {
                along
            } else {
                along.reverse()
            };
            along.then(if backwards { tie.reverse() } else { tie })
        },
        |conn, table, cost| {
            let sql = format!(
                "SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS} FROM {table}{where_sql} \
                 ORDER BY {} LIMIT ?",
                order_by.join(", ")
            );
            read_rows(
                conn,
                &sql,
                &params,
                map_correlated_message_subscription,
                cost,
            )
        },
        split,
    )
}

/// At most `limit` correlations matching `predicates` after the row at `from`,
/// in the stored order of the primary key `(message_key, subscription_key)`:
/// both signed, so no order a search returns. Unlike
/// [`correlations_in_order_visible`] it reads no group of equal keys whole, so
/// one message may have any number of rows (#4692). `visible` and `split` are
/// as there.
pub fn correlations_by_row(
    conn: &Connection,
    predicates: &[Predicate],
    from: Option<&CorrelationPos>,
    limit: usize,
    visible: Option<&[String]>,
    split: &mut Allowance,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    let reserved = 1usize.saturating_add(usize::from(visible.is_some()));
    let mut where_ = bounded_clauses(&CORRELATED_MESSAGE_SUBSCRIPTIONS, predicates, reserved)?;
    if let Some(p) = where_.residual.first() {
        return Err(ReadModelError::InvalidValue {
            field: p.field.clone(),
            reason: "correlation reads by row push every predicate into SQL",
        });
    }
    let mut stores = Stores::Each;
    if let Some(ids) = visible {
        where_.clauses.push(CORRELATION_VISIBLE_SQL.to_owned());
        where_.params.push(visible_param(ids)?);
        stores = Stores::AsOne;
    }
    if let Some(p) = from {
        // Not bound: a filter list may have taken every parameter but these.
        where_.clauses.push(format!(
            "(message_key, subscription_key) > ({}, {})",
            p.message_key as i64, p.subscription_key as i64
        ));
    }
    let where_sql = if where_.clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", where_.clauses.join(" AND "))
    };
    let mut params = where_.params;
    params.push(Value::Int(i64::try_from(limit).unwrap_or(i64::MAX)));
    let key =
        |r: &CorrelatedMessageSubscriptionRow| (r.message_key as i64, r.subscription_key as i64);
    first_of_all_stores(
        conn,
        stores,
        &CORRELATED_MESSAGE_SUBSCRIPTIONS,
        predicates,
        ("message_key", false, limit),
        |_| None,
        |a, b| key(a).cmp(&key(b)),
        |conn, table, cost| {
            let sql = format!(
                "SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS} FROM {table}{where_sql} \
                 ORDER BY message_key, subscription_key LIMIT ?"
            );
            read_rows(
                conn,
                &sql,
                &params,
                map_correlated_message_subscription,
                cost,
            )
        },
        split,
    )
}

/// The order SQLite gives two values of one column, engine keys unsigned.
fn value_cmp(a: &Value, b: &Value, is_key: bool) -> std::cmp::Ordering {
    let rank = |v: &Value| match v {
        Value::Null => 0,
        Value::Text(_) => 2,
        _ => 1,
    };
    match (a, b) {
        (Value::Int(a), Value::Int(b)) if is_key => (*a as u64).cmp(&(*b as u64)),
        (Value::Int(a), Value::Int(b)) => a.cmp(b),
        (Value::Text(a), Value::Text(b)) => a.cmp(b),
        _ => rank(a).cmp(&rank(b)),
    }
}

/// The rows of one statement, whose work is added to `cost`.
fn read_rows<T>(
    conn: &Connection,
    sql: &str,
    params: &[Value],
    map: impl FnMut(&rusqlite::Row) -> rusqlite::Result<T>,
    cost: &mut QueryStats,
) -> Result<Vec<T>, ReadModelError> {
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), map)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    cost.add_statement(&stmt, rows.len());
    Ok(rows)
}

/// The signed half of the key column an index-served walk reads, in walk
/// order: unsigned ascending is the non-negative range, then the negative
/// one (high-partition keys); descending is the reverse.
fn signed_ranges(ascending: bool) -> [bool; 2] {
    // `true` = the negative range.
    if ascending {
        [false, true]
    } else {
        [true, false]
    }
}

/// The SQL of one index-served range read (#4126): the rows of `column`'s
/// `negative` (or non-negative) half matching `clauses`, strictly past a
/// bound value when `bounded`, in signed `column` order (which is unsigned
/// order within one half), at most `LIMIT ?` rows. Each half is one index
/// range, so the read never scans or sorts the history; rows sharing a
/// `column` value are regrouped and tie-sorted by the caller.
pub(crate) fn index_range_sql(
    table: &str,
    clauses: &[String],
    column: &str,
    negative: bool,
    bounded: bool,
    ascending: bool,
) -> String {
    let mut all: Vec<String> = clauses.to_vec();
    all.push(format!("{column} {} 0", if negative { "<" } else { ">=" }));
    if bounded {
        all.push(format!("{column} {} ?", if ascending { ">" } else { "<" }));
    }
    format!(
        "SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS} FROM {table} WHERE {} ORDER BY {column} {} LIMIT ?",
        all.join(" AND "),
        if ascending { "ASC" } else { "DESC" }
    )
}

/// The SQL of one index-served group read: the rows matching `clauses`
/// whose `column` equals the bound value (an index equality seek), at most
/// `LIMIT ?` rows (the group budget plus one probe row).
pub(crate) fn index_group_sql(table: &str, clauses: &[String], column: &str) -> String {
    let mut all: Vec<String> = clauses.to_vec();
    all.push(format!("{column} = ?"));
    format!(
        "SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS} FROM {table} WHERE {} LIMIT ?",
        all.join(" AND ")
    )
}

/// An index-served walk's place of a row: its order key, message key and
/// subscription key, all unsigned.
type WalkKey = (u64, u64, u64);

/// The walk order of two rows: the order key unsigned (reversed when the
/// walk runs against the sort), then `(message_key, subscription_key)`
/// unsigned (reversed for a backwards walk), as [`order_terms`] orders it.
fn walk_cmp((descending, backwards): (bool, bool), a: WalkKey, b: WalkKey) -> std::cmp::Ordering {
    let primary = a.0.cmp(&b.0);
    let primary = if descending == backwards {
        primary
    } else {
        primary.reverse()
    };
    let tie = (a.1, a.2).cmp(&(b.1, b.2));
    primary.then(if backwards { tie.reverse() } else { tie })
}

/// [`correlations_in_order`] for an [`CorrelationOrder::index_served`]
/// order: reads the key's two signed halves one after the other (each an
/// index range, so the sign term no index holds is never sorted), regroups
/// the rows sharing a key value (an index equality seek completes a group a
/// `LIMIT` split) and tie-sorts each group in memory.
#[allow(clippy::too_many_arguments, reason = "a walk and what it may cost")]
fn walk_index_served(
    conn: &Connection,
    stores: Stores,
    predicates: &[Predicate],
    where_: crate::query::compiler::WhereClauses,
    order: CorrelationOrder,
    dirs: (bool, bool),
    from: Option<&CorrelationPos>,
    (limit, group_budget): (usize, usize),
    split: &mut Allowance,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    let (descending, backwards) = dirs;
    let ascending = descending == backwards;
    let (column, _) = order.column();
    if where_.params.len().saturating_add(2) > MAX_CANDIDATE_PARAMS {
        return Err(ReadModelError::InvalidValue {
            field: predicates
                .iter()
                .max_by_key(|p| p.values.len())
                .map(|p| p.field.clone())
                .unwrap_or_default(),
            reason: TOO_MANY_VALUES,
        });
    }
    let key_of = |r: &CorrelatedMessageSubscriptionRow| -> i64 {
        match order {
            CorrelationOrder::InstanceKey => r.instance_key as i64,
            _ => r.message_key as i64,
        }
    };
    let group = |value: i64,
                 split: &mut Allowance|
     -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
        let mut params = where_.params.clone();
        params.push(Value::Int(value));
        params.push(Value::Int(
            i64::try_from(group_budget.saturating_add(1)).unwrap_or(i64::MAX),
        ));
        let mut rows = Vec::new();
        over_stores(
            conn,
            stores,
            &CORRELATED_MESSAGE_SUBSCRIPTIONS,
            predicates,
            &|ranges| ranges.lacks(HIST, column, value),
            &|conn, table, cost| {
                let sql = index_group_sql(table, &where_.clauses, column);
                read_rows(
                    conn,
                    &sql,
                    &params,
                    map_correlated_message_subscription,
                    cost,
                )
            },
            &mut |more| {
                rows.extend(more);
                rows.len() <= group_budget
            },
            split,
        )?;
        if rows.len() > group_budget {
            // One tie group alone exceeds the candidate budget.
            return Err(ReadModelError::RowBudgetExceeded {
                budget: group_budget,
            });
        }
        Ok(rows)
    };
    let place = |r: &CorrelatedMessageSubscriptionRow| -> WalkKey {
        (key_of(r) as u64, r.message_key, r.subscription_key)
    };
    let cmp = |a: &CorrelatedMessageSubscriptionRow, b: &CorrelatedMessageSubscriptionRow| {
        walk_cmp(dirs, place(a), place(b))
    };
    let mut out: Vec<CorrelatedMessageSubscriptionRow> = Vec::new();
    let mut bound = None;
    if let Some(from) = from {
        let Value::Int(at) = from.at else {
            return Err(ReadModelError::InvalidValue {
                field: column.to_owned(),
                reason: "a walk position holds its column's type",
            });
        };
        let start = (at as u64, from.message_key, from.subscription_key);
        // The rest of the start position's own group, then strictly past it.
        let mut rows = group(at, split)?;
        rows.retain(|r| walk_cmp(dirs, place(r), start) == std::cmp::Ordering::Greater);
        rows.sort_by(cmp);
        out.extend(rows);
        bound = Some(at);
    }
    for negative in signed_ranges(ascending) {
        // A start position in the later half skips the earlier one; past
        // the start position's half, a range is read from its first row.
        let range_bound = match bound {
            Some(b) if (b < 0) == negative => Some(b),
            Some(b) if signed_ranges(ascending)[0] == (b < 0) => None,
            Some(_) => continue,
            None => None,
        };
        let mut range_bound = range_bound;
        while out.len() < limit {
            let n = limit.saturating_sub(out.len()).saturating_add(1);
            let mut params = where_.params.clone();
            if let Some(b) = range_bound {
                params.push(Value::Int(b));
            }
            params.push(Value::Int(i64::try_from(n).unwrap_or(i64::MAX)));
            let bounded = range_bound.is_some();
            let read = |conn: &Connection, table: &str, cost: &mut QueryStats| {
                let sql =
                    index_range_sql(table, &where_.clauses, column, negative, bounded, ascending);
                read_rows(
                    conn,
                    &sql,
                    &params,
                    map_correlated_message_subscription,
                    cost,
                )
            };
            // Within one half, the signed order is the unsigned one.
            let along = |a: &CorrelatedMessageSubscriptionRow,
                         b: &CorrelatedMessageSubscriptionRow| {
                let o = key_of(a).cmp(&key_of(b));
                if ascending { o } else { o.reverse() }
            };
            let mut rows = first_of_all_stores(
                conn,
                stores,
                &CORRELATED_MESSAGE_SUBSCRIPTIONS,
                predicates,
                (column, !ascending, n),
                |r| Some(key_of(r)),
                along,
                read,
                split,
            )?;
            let full = rows.len() == n;
            let Some(last) = rows.last().map(key_of) else {
                break;
            };
            if full {
                // `LIMIT` may have split the last group: read it whole.
                rows.retain(|r| key_of(r) != last);
                rows.extend(group(last, split)?);
            }
            rows.sort_by(cmp);
            out.extend(rows);
            range_bound = Some(last);
            if !full {
                break;
            }
        }
    }
    out.truncate(limit);
    Ok(out)
}

/// A native column a `searchMessageSubscriptions` page can be walked in
/// (#4142): one whose value is constant per subscription, so a walk over
/// the settled history (several correlations per subscription) cuts its
/// chunks between whole subscriptions. `elementId` (a migration re-points
/// it) and `lastUpdatedDate` (the latest correlation's time) change between
/// correlations, and joined attributes are not stored here: those keep the
/// in-memory reference path. Ties break by `subscription_key` ascending,
/// unsigned, as the reference `sort_items` breaks them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriptionOrder {
    SubscriptionKey,
    InstanceKey,
    ElementInstanceKey,
    MessageName,
    CorrelationKey,
}

impl SubscriptionOrder {
    /// The order for the Camunda `searchMessageSubscriptions` sort field
    /// `field`; `None` for a field this walk cannot order.
    pub fn from_field(field: &str) -> Option<Self> {
        Some(match field {
            "messageSubscriptionKey" => Self::SubscriptionKey,
            "processInstanceKey" => Self::InstanceKey,
            "elementInstanceKey" => Self::ElementInstanceKey,
            "messageName" => Self::MessageName,
            "correlationKey" => Self::CorrelationKey,
            _ => return None,
        })
    }

    /// The column (the same name in the open table and the history) and
    /// whether it holds a `u64` engine key as its `i64` bits.
    fn column(self) -> (&'static str, bool) {
        match self {
            Self::SubscriptionKey => ("subscription_key", true),
            Self::InstanceKey => ("instance_key", true),
            Self::ElementInstanceKey => ("element_instance_key", true),
            Self::MessageName => ("message_name", false),
            Self::CorrelationKey => ("correlation_key", false),
        }
    }

    /// Whether every source serves this order from an index: the open
    /// table's `subscription_key` primary key and the history's
    /// `subscription_key` index, each read one signed half at a time. Any
    /// other order sorts its candidates, so the caller walks it only under a
    /// keyed filter that bounds them.
    pub fn index_served(self) -> bool {
        matches!(self, Self::SubscriptionKey)
    }

    /// The parameters a walk's cursor seek binds (see
    /// [`CorrelationOrder::seek_params`]).
    pub fn seek_params(self) -> usize {
        if self.index_served() {
            return 1;
        }
        let width = |key: bool| if key { 2usize } else { 1 };
        let n = width(self.column().1).saturating_add(2);
        n.saturating_mul(n.saturating_add(1)) / 2
    }

    /// The stored value of this column in an open subscription row.
    pub fn open_value(self, row: &MessageSubscriptionRow) -> Value {
        match self {
            Self::SubscriptionKey => Value::Int(row.subscription_key as i64),
            Self::InstanceKey => Value::Int(row.instance_key as i64),
            Self::ElementInstanceKey => Value::Int(row.element_instance_key as i64),
            Self::MessageName => Value::Text(row.message_name.clone()),
            Self::CorrelationKey => Value::Text(row.correlation_key.clone()),
        }
    }

    /// The stored value of this column in a correlation row.
    pub fn correlation_value(self, row: &CorrelatedMessageSubscriptionRow) -> Value {
        match self {
            Self::SubscriptionKey => Value::Int(row.subscription_key as i64),
            Self::InstanceKey => Value::Int(row.instance_key as i64),
            Self::ElementInstanceKey => Value::Int(row.element_instance_key as i64),
            Self::MessageName => Value::Text(row.message_name.clone()),
            Self::CorrelationKey => Value::Text(row.correlation_key.clone()),
        }
    }
}

/// A walk position in a [`SubscriptionOrder`]: the stored order value
/// (never NULL) and the subscription key breaking ties.
#[derive(Clone, Debug, PartialEq)]
pub struct SubscriptionPos {
    pub at: Value,
    pub subscription_key: u64,
}

/// One ordered subscription read (#4142): `order` (`descending` or not),
/// walked in reverse when `backwards` (a `searchBefore` page), strictly
/// after `from` in walk order, at most `limit` rows.
#[derive(Clone, Copy, Debug)]
pub struct SubscriptionWalk<'a> {
    pub order: SubscriptionOrder,
    pub descending: bool,
    pub backwards: bool,
    pub from: Option<&'a SubscriptionPos>,
    pub limit: usize,
}

/// The rows of `resource` (selected as `cols` from `table`) matching
/// `predicates` and `extra`, read in `walk` order. A
/// [`SubscriptionOrder::index_served`] order reads each signed half of
/// `subscription_key` as one index range; any other order sorts the
/// candidates by the lexicographic terms (sign, value, then the
/// subscription-key tiebreak).
fn subscriptions_in_order<T>(
    conn: &Connection,
    (resource, cols, extra): (&ResourceDecl, &str, Option<&str>),
    predicates: &[Predicate],
    walk: SubscriptionWalk<'_>,
    map: fn(&rusqlite::Row) -> rusqlite::Result<T>,
    place: fn(&T, SubscriptionOrder) -> SubscriptionPos,
    split: &mut Allowance,
) -> Result<Vec<T>, ReadModelError> {
    let (column, is_key) = walk.order.column();
    let descending = walk.descending != walk.backwards;
    first_of_all_stores(
        conn,
        Stores::Each,
        resource,
        predicates,
        (column, descending, walk.limit),
        |r| match place(r, walk.order).at {
            Value::Int(v) if is_key => Some(v),
            _ => None,
        },
        |a, b| {
            let (a, b) = (place(a, walk.order), place(b, walk.order));
            let along = match (&a.at, &b.at) {
                (Value::Int(a), Value::Int(b)) => (*a as u64).cmp(&(*b as u64)),
                (Value::Text(a), Value::Text(b)) => a.cmp(b),
                _ => std::cmp::Ordering::Equal,
            };
            let tie = a.subscription_key.cmp(&b.subscription_key);
            let along = if descending { along.reverse() } else { along };
            along.then(if walk.backwards { tie.reverse() } else { tie })
        },
        |conn, table, cost| {
            let from = (resource, table, cols, extra);
            subscriptions_in_one_store(conn, from, predicates, walk, map, cost)
        },
        split,
    )
}

/// The first `limit` rows, in the order `cmp`, of what `read` finds in the
/// table it is given: `resource` itself, or on a split store each store's own
/// (ADR 0075). `column` leads the order, going down if `descending`; `at` is a
/// row's value in it if it is an integer. Every store's rows are paid from
/// `split` before any is dropped.
#[allow(clippy::too_many_arguments, reason = "a walk and what it may cost")]
fn first_of_all_stores<T>(
    conn: &Connection,
    stores: Stores,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    (column, descending, limit): (&str, bool, usize),
    at: impl Fn(&T) -> Option<i64>,
    cmp: impl Fn(&T, &T) -> std::cmp::Ordering,
    read: impl Fn(&Connection, &str, &mut QueryStats) -> Result<Vec<T>, ReadModelError>,
    split: &mut Allowance,
) -> Result<Vec<T>, ReadModelError> {
    if sources::placed(conn, resource).is_none() {
        return split.pay_unsplit(|cost| read(conn, resource.table, cost));
    }
    let merged = std::cell::RefCell::new(Vec::new());
    over_stores(
        conn,
        stores,
        resource,
        predicates,
        &|ranges| {
            let rows = merged.borrow();
            let last = limit.checked_sub(1).and_then(|i| rows.get(i));
            last.and_then(&at)
                .is_some_and(|v| ranges.all_after(resource.table, column, descending, v))
        },
        &read,
        &mut |rows| {
            let mut all = merged.borrow_mut();
            all.extend(rows);
            all.sort_by(&cmp);
            all.truncate(limit);
            true
        },
        split,
    )?;
    Ok(merged.into_inner())
}

/// How a read of a split store (ADR 0075) goes over its files.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stores {
    /// Each on its own: the statement needs only the rows of its table.
    Each,
    /// All as one table, on the hot connection. For a statement that joins
    /// other tables ([`CORRELATION_VISIBLE_SQL`]): a segment has no
    /// definitions, and need not hold the instance of its correlation.
    AsOne,
}

/// Reads rows of the table it is given, adding what that cost.
type ReadStoreRows<'a, T> =
    dyn Fn(&Connection, &str, &mut QueryStats) -> Result<Vec<T>, ReadModelError> + 'a;

/// Gives `each` what `read` finds in the table of `resource`, or on a split
/// store (ADR 0075) in each store's own, paid from `split`, until `each` wants
/// no more. `skip` is asked before a segment is opened.
#[allow(clippy::too_many_arguments, reason = "a walk and what it may cost")]
fn over_stores<T>(
    conn: &Connection,
    stores: Stores,
    resource: &ResourceDecl,
    predicates: &[Predicate],
    skip: &dyn Fn(&sources::Ranges) -> bool,
    read: &ReadStoreRows<'_, T>,
    each: &mut dyn FnMut(Vec<T>) -> bool,
    split: &mut Allowance,
) -> Result<(), ReadModelError> {
    let Some(request) = sources::placed(conn, resource) else {
        each(split.pay_unsplit(|cost| read(conn, resource.table, cost))?);
        return Ok(());
    };
    if stores == Stores::AsOne {
        each(split.pay(|cost| read(conn, resource.table, cost))?);
        return Ok(());
    }
    request.visit(
        conn,
        resource,
        predicates,
        split,
        skip,
        &mut |c, named, split| {
            let rows = split.pay(|cost| read(c, named.table, cost))?;
            Ok(if each(rows) {
                std::ops::ControlFlow::Continue(())
            } else {
                std::ops::ControlFlow::Break(())
            })
        },
    )
}

/// [`subscriptions_in_order`] over `table`, one store's.
fn subscriptions_in_one_store<T>(
    conn: &Connection,
    (resource, table, cols, extra): (&ResourceDecl, &str, &str, Option<&str>),
    predicates: &[Predicate],
    walk: SubscriptionWalk<'_>,
    map: fn(&rusqlite::Row) -> rusqlite::Result<T>,
    cost: &mut QueryStats,
) -> Result<Vec<T>, ReadModelError> {
    let reserved = walk.order.seek_params().saturating_add(1);
    let where_ = bounded_clauses(resource, predicates, reserved)?;
    if let Some(p) = where_.residual.first() {
        return Err(ReadModelError::InvalidValue {
            field: p.field.clone(),
            reason: "ordered subscription reads push every predicate into SQL",
        });
    }
    let mut clauses = where_.clauses;
    clauses.extend(extra.map(str::to_owned));
    let history_index = (resource.table == HIST && sources::is_indexed(conn, table))
        .then(|| settled_key_order_index(resource, predicates));
    let primary_ascending = walk.descending == walk.backwards;
    let mut run = |sql: &str, params: Vec<Value>| read_rows(conn, sql, &params, map, cost);
    let limit_value = |n: usize| Value::Int(i64::try_from(n).unwrap_or(i64::MAX));
    if walk.order.index_served() {
        let bound = walk.from.map(|p| p.subscription_key as i64);
        let first_negative = signed_ranges(primary_ascending)[0];
        let mut out = Vec::new();
        for negative in signed_ranges(primary_ascending) {
            let range_bound = match bound {
                Some(b) if (b < 0) == negative => Some(b),
                Some(b) if first_negative == (b < 0) => None,
                Some(_) => continue,
                None => None,
            };
            let n = walk.limit.saturating_sub(out.len());
            if n == 0 {
                break;
            }
            let mut all = clauses.clone();
            all.extend(signed_half_clauses(resource, negative));
            let mut params = where_.params.clone();
            if let Some(b) = range_bound {
                all.push(format!(
                    "subscription_key {} ?",
                    if primary_ascending { ">" } else { "<" }
                ));
                params.push(Value::Int(b));
            }
            params.push(limit_value(n));
            let sql = subscription_range_sql(table, cols, &all, primary_ascending, history_index);
            out.extend(run(&sql, params)?);
        }
        return Ok(out);
    }
    // (expression, ascending, start value)
    let mut terms: Vec<(String, bool, Option<Value>)> = Vec::new();
    let mut push = |column: &str, is_key: bool, ascending: bool, at: Option<Value>| {
        if is_key {
            let neg = at.as_ref().map(|v| match v {
                Value::Int(i) => Value::Int(i64::from(*i < 0)),
                other => other.clone(),
            });
            terms.push((format!("({column} < 0)"), ascending, neg));
        }
        terms.push((column.to_owned(), ascending, at));
    };
    let (column, is_key) = walk.order.column();
    push(
        column,
        is_key,
        primary_ascending,
        walk.from.map(|p| p.at.clone()),
    );
    push(
        "subscription_key",
        true,
        !walk.backwards,
        walk.from.map(|p| Value::Int(p.subscription_key as i64)),
    );
    let mut params = where_.params;
    if walk.from.is_some() {
        let mut arms = Vec::new();
        for (i, (expr, ascending, at)) in terms.iter().enumerate() {
            let mut conj: Vec<String> = Vec::new();
            for (prev, _, prev_at) in terms.iter().take(i) {
                conj.push(format!("{prev} = ?"));
                params.push(prev_at.clone().unwrap_or(Value::Null));
            }
            conj.push(format!("{expr} {} ?", if *ascending { ">" } else { "<" }));
            params.push(at.clone().unwrap_or(Value::Null));
            arms.push(format!("({})", conj.join(" AND ")));
        }
        clauses.push(format!("({})", arms.join(" OR ")));
    }
    let order_by: Vec<String> = terms
        .iter()
        .map(|(e, asc, _)| format!("{e} {}", if *asc { "ASC" } else { "DESC" }))
        .collect();
    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    params.push(limit_value(walk.limit));
    let sql = format!(
        "SELECT {cols} FROM {table}{where_sql} ORDER BY {} LIMIT ?",
        order_by.join(", ")
    );
    run(&sql, params)
}

/// The settled history's `(column, subscription_key)` scoped indexes: a
/// walk in subscription-key order under a single-value equality on
/// `column` seeks that index's range (#4142 review).
pub(crate) const SCOPED_KEY_ORDER_INDEXES: [(&str, &str); 6] = [
    (
        "instance_key",
        "qx_correlated_message_subscriptions_scoped_instance_sub",
    ),
    (
        "element_instance_key",
        "qx_correlated_message_subscriptions_scoped_element_instance_sub",
    ),
    (
        "element_id",
        "qx_correlated_message_subscriptions_scoped_element_id_sub",
    ),
    (
        "message_name",
        "qx_correlated_message_subscriptions_scoped_name_sub",
    ),
    (
        "correlation_key",
        "qx_correlated_message_subscriptions_scoped_correlation_key_sub",
    ),
    (
        "message_key",
        "qx_correlated_message_subscriptions_scoped_message_key_sub",
    ),
];

/// The index a settled walk in subscription-key order reads under
/// `predicates`: the `(column, subscription_key)` index of the first
/// single-value equality (a selective filter seeks its own range), else the
/// scoped subscription-key index.
pub(crate) fn settled_key_order_index(
    resource: &ResourceDecl,
    predicates: &[Predicate],
) -> &'static str {
    for p in predicates {
        let single_eq = match p.op {
            Op::Eq => p.values.len() == 1,
            Op::In => p.values.len() == 1,
            _ => false,
        };
        if !single_eq {
            continue;
        }
        let Some(f) = resource.field(&p.field) else {
            continue;
        };
        for (column, name) in SCOPED_KEY_ORDER_INDEXES {
            if column == f.column {
                return name;
            }
        }
    }
    "qx_correlated_message_subscriptions_scoped_subscription"
}

/// The clauses confining a walk over `resource`, under whatever name a store
/// has its table, to one signed half of
/// `subscription_key`. The open table's indexes lead (after any filter
/// columns) with the sign expression [`KEY_SIGN`] (#3995), so that half
/// pins it by equality: only then does `ORDER BY subscription_key` follow
/// the index instead of sorting every match (#4234 review). The range keeps
/// the half exact for any other plan.
fn signed_half_clauses(resource: &ResourceDecl, negative: bool) -> Vec<String> {
    let range = format!("{KEY} {} 0", if negative { "<" } else { ">=" });
    if resource.table == OPEN {
        vec![format!("{KEY_SIGN} = {}", i64::from(negative)), range]
    } else {
        vec![range]
    }
}

/// One signed half of an index-served (subscription-key) walk over `table`
/// under `clauses`. The history reads `INDEXED BY` its `history_index` (a
/// [`settled_key_order_index`]), so no filter can steer the planner into
/// sorting the matching rows before `LIMIT`; the open table is keyed by
/// `subscription_key` itself (its rowid).
fn subscription_range_sql(
    table: &str,
    cols: &str,
    clauses: &[String],
    ascending: bool,
    history_index: Option<&str>,
) -> String {
    let indexed = history_index.map_or_else(String::new, |i| format!(" INDEXED BY {i}"));
    format!(
        "SELECT {cols} FROM {table}{indexed} WHERE {} ORDER BY subscription_key {} LIMIT ?",
        clauses.join(" AND "),
        if ascending { "ASC" } else { "DESC" }
    )
}

/// The batched latest-correlation read of `keys` subscription keys under
/// `clauses` (which compare `subscription_key` to `wanted.subscription_key`),
/// keeping the keys `key_clauses` admit: one indexed
/// `ORDER BY rowid DESC LIMIT 1` seek per key (#4142 review), so a
/// long-lived subscription's whole history is never aggregated.
fn latest_settled_sql(
    table: &str,
    indexed: bool,
    keys: usize,
    clauses: &[String],
    key_clauses: &[String],
) -> String {
    let index = if indexed {
        "INDEXED BY qx_correlated_message_subscriptions_scoped_subscription "
    } else {
        ""
    };
    let key_where = if key_clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", key_clauses.join(" AND "))
    };
    format!(
        "WITH wanted(subscription_key) AS (VALUES {}) \
         SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS}, rowid FROM {table} WHERE rowid IN \
         (SELECT (SELECT rowid FROM {table} {index}\
         WHERE {} ORDER BY rowid DESC LIMIT 1) FROM wanted{key_where})",
        vec!["(?)"; keys].join(", "),
        clauses.join(" AND ")
    )
}

/// The open subscriptions matching `predicates` (every one pushed into
/// SQL), in `walk` order (#4142).
pub fn open_subscriptions_in_order(
    conn: &Connection,
    predicates: &[Predicate],
    walk: SubscriptionWalk<'_>,
    split: &mut Allowance,
) -> Result<OpenSubscriptions, ReadModelError> {
    let rows = subscriptions_in_order(
        conn,
        (&MESSAGE_SUBSCRIPTIONS, MESSAGE_SUBSCRIPTION_COLS, None),
        predicates,
        walk,
        map_message_subscription,
        |r, order| SubscriptionPos {
            at: order.open_value(r),
            subscription_key: r.subscription_key,
        },
        split,
    )?;
    with_instances(conn, rows)
}

/// The instance-scoped correlations matching `predicates`, in `walk` order
/// (#4142): the rows of one subscription are adjacent (the order value is
/// constant per subscription and the tiebreak is the subscription key), in
/// no particular order among themselves, and `LIMIT` may split the last
/// subscription's rows. A caller resuming strictly after that row's
/// position skips the rest of its rows, so it reads each subscription once
/// and picks its latest correlation with [`latest_settled_correlation`].
pub fn settled_correlations_in_order(
    conn: &Connection,
    predicates: &[Predicate],
    walk: SubscriptionWalk<'_>,
    split: &mut Allowance,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    subscriptions_in_order(
        conn,
        (
            &CORRELATED_MESSAGE_SUBSCRIPTIONS,
            CORRELATED_MESSAGE_SUBSCRIPTION_COLS,
            Some(INSTANCE_SCOPED),
        ),
        predicates,
        walk,
        map_correlated_message_subscription,
        |r, order| SubscriptionPos {
            at: order.correlation_value(r),
            subscription_key: r.subscription_key,
        },
        split,
    )
}

/// The latest (last projected, highest `rowid`) instance-scoped correlation
/// of `subscription_key` matching `predicates` on this shard, by an index
/// seek: the row the settled-history derivation keeps for the subscription.
/// One key of [`latest_settled_correlations`].
pub fn latest_settled_correlation(
    conn: &Connection,
    predicates: &[Predicate],
    subscription_key: u64,
    split: &mut Allowance,
) -> Result<Option<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    Ok(
        latest_settled_correlations(conn, predicates, &[subscription_key], split)?
            .into_iter()
            .next(),
    )
}

/// The latest (last projected, highest `rowid`) instance-scoped correlation
/// matching `predicates` of each of `subscription_keys` on this shard, in one
/// statement (#4142 review: one query per chunk, not per subscription). A key
/// with no matching correlation yields no row; the rows come in no
/// particular order. Any filter a candidate read accepts fits next to a key
/// batch (see [`bounded_clauses`]); the keys themselves bind one parameter
/// each, so callers bound their key batches.
pub fn latest_settled_correlations(
    conn: &Connection,
    predicates: &[Predicate],
    subscription_keys: &[u64],
    split: &mut Allowance,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    if subscription_keys.is_empty() {
        return Ok(Vec::new());
    }
    // A `subscriptionKey` predicate filters the requested keys themselves
    // (the `wanted` rows, whose column shares its name); every other one
    // filters the rows of the per-key seek. A key list inside the seek would
    // turn its equality into a multi-range and sort it.
    let (on_key, on_row): (Vec<Predicate>, Vec<Predicate>) = predicates
        .iter()
        .cloned()
        .partition(|p| p.field == "subscriptionKey");
    let keys = subscription_keys.len();
    // The key filter folds to one parameter per predicate when it must.
    let row_where = bounded_clauses(
        &CORRELATED_MESSAGE_SUBSCRIPTIONS,
        &on_row,
        keys.saturating_add(on_key.len()),
    )?;
    let key_where = bounded_clauses(
        &CORRELATED_MESSAGE_SUBSCRIPTIONS,
        &on_key,
        keys.saturating_add(row_where.params.len()),
    )?;
    if let Some(p) = key_where.residual.first().or(row_where.residual.first()) {
        return Err(ReadModelError::InvalidValue {
            field: p.field.clone(),
            reason: "ordered subscription reads push every predicate into SQL",
        });
    }
    let mut clauses = row_where.clauses;
    clauses.push(INSTANCE_SCOPED.to_owned());
    clauses.push("subscription_key = wanted.subscription_key".to_owned());
    // Bind in statement order: the keys, the seek's predicates, then the
    // key filter.
    let mut params: Vec<Value> = subscription_keys
        .iter()
        .map(|k| Value::Int(*k as i64))
        .collect();
    params.extend(row_where.params);
    params.extend(key_where.params);
    if params.len() > MAX_CANDIDATE_PARAMS {
        return Err(ReadModelError::InvalidValue {
            field: "subscriptionKey".to_owned(),
            reason: TOO_MANY_VALUES,
        });
    }
    let read = |conn: &Connection, table: &str, cost: &mut QueryStats| {
        let sql = latest_settled_sql(
            table,
            sources::is_indexed(conn, table),
            subscription_keys.len(),
            &clauses,
            &key_where.clauses,
        );
        let map = |r: &rusqlite::Row| {
            let rowid: i64 = r.get("rowid")?;
            Ok((rowid, map_correlated_message_subscription(r)?))
        };
        read_rows(conn, &sql, &params, map, cost)
    };
    let resource = &CORRELATED_MESSAGE_SUBSCRIPTIONS;
    if sources::placed(conn, resource).is_none() {
        let rows = read(conn, HIST, &mut QueryStats::default())?;
        return Ok(rows.into_iter().map(|(_, r)| r).collect());
    }
    // The rowid moves with the row, so it says which is the latest anywhere.
    let mut latest = std::collections::BTreeMap::new();
    over_stores(
        conn,
        Stores::Each,
        resource,
        predicates,
        &|ranges| {
            subscription_keys
                .iter()
                .all(|k| ranges.lacks(HIST, "subscription_key", *k as i64))
        },
        &read,
        &mut |rows| {
            for (rowid, row) in rows {
                match latest.entry(row.subscription_key) {
                    std::collections::btree_map::Entry::Vacant(e) => {
                        e.insert((rowid, row));
                    }
                    std::collections::btree_map::Entry::Occupied(mut e) => {
                        if e.get().0 < rowid {
                            e.insert((rowid, row));
                        }
                    }
                }
            }
            true
        },
        split,
    )?;
    Ok(latest.into_values().map(|(_, r)| r).collect())
}

/// The open subscription `subscription_key` on this shard, by primary key
/// (the row a `searchMessageSubscriptions` cursor may name): at most one row.
pub fn open_subscription_by_key(
    conn: &Connection,
    subscription_key: u64,
) -> Result<OpenSubscriptions, ReadModelError> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {MESSAGE_SUBSCRIPTION_COLS} FROM {OPEN} WHERE subscription_key = ?"
    ))?;
    let rows = stmt
        .query_map([subscription_key as i64], map_message_subscription)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    with_instances(conn, rows)
}

/// The correlation `(message_key, subscription_key)` on this shard, by
/// primary key (the row a correlated-search cursor names).
pub fn correlation_by_key(
    conn: &Connection,
    message_key: u64,
    subscription_key: u64,
) -> Result<Option<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS} FROM {HIST} \
         WHERE message_key = ? AND subscription_key = ?"
    ))?;
    let mut rows = stmt.query_map(
        [message_key as i64, subscription_key as i64],
        map_correlated_message_subscription,
    )?;
    Ok(rows.next().transpose()?)
}

/// The process instances among `keys` projected on this shard, in chunked
/// keyed reads on `conn` (no per-key statement, no writer lock). Absent keys
/// are simply missing from the result.
pub fn process_instances_by_keys(
    conn: &Connection,
    keys: &[u64],
) -> Result<Vec<ProcessInstanceRow>, ReadModelError> {
    let keys: Vec<i64> = distinct(keys).iter().map(|&k| k as i64).collect();
    let mut out = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(FETCH_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn.prepare(&format!("{PROCESS_INSTANCES_SQL} WHERE key IN ({marks})"))?;
        for row in stmt.query_map(rusqlite::params_from_iter(chunk.iter()), map_instance)? {
            out.push(row?);
        }
    }
    Ok(out)
}

/// The consumption-time definition snapshots (#2045) of the correlations
/// `(instance_key, message_key, subscription_key)` in `correlations` held on
/// this shard, by `(message_key, subscription_key)`, read by primary key in
/// chunks. A correlation without a snapshot is absent, and so is one whose
/// snapshot is of another instance: a recovery can use the pair again while
/// this shard still holds the snapshot from before it (#4692 review).
pub fn correlation_definitions(
    conn: &Connection,
    correlations: &[(u64, u64, u64)],
) -> Result<std::collections::HashMap<(u64, u64), String>, ReadModelError> {
    let mut out = std::collections::HashMap::with_capacity(correlations.len());
    for chunk in correlations.chunks(FETCH_CHUNK / 3) {
        let marks =
            vec!["(message_key = ? AND subscription_key = ? AND instance_key = ?)"; chunk.len()]
                .join(" OR ");
        let mut stmt = conn.prepare(&format!(
            "SELECT message_key, subscription_key, process_definition_key \
             FROM message_correlation_definitions WHERE {marks}"
        ))?;
        let params: Vec<i64> = chunk
            .iter()
            .flat_map(|&(i, m, s)| [m as i64, s as i64, i as i64])
            .collect();
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |r| {
            Ok((
                (r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64),
                r.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (k, v) = row?;
            out.insert(k, v);
        }
    }
    Ok(out)
}

/// The definition key of each instance among `keys` that provably ran one
/// definition only, for correlations from before the consumption-time snapshots
/// (#4692). Only an ended instance counts, as a running one can still migrate
/// before it consumes, and only on a store upgraded in place whose history is
/// whole ([`CORRELATION_LEGACY_ROWS_KEY`]).
///
/// The rows must be complete from the start event and name one definition. A
/// migration re-points only active elements, so one that finished under another
/// definition still shows it. Consuming a message finishes an element in the same
/// step, unless a listener or an incident holds that one: a migration back could
/// then hide the detour. So jobs and incidents may be only on the tasks that
/// consume no message themselves.
pub fn unmigrated_definitions(
    conn: &Connection,
    keys: &[u64],
) -> Result<std::collections::HashMap<u64, String>, ReadModelError> {
    let held = |table: &str| {
        format!(
            "NOT EXISTS (SELECT 1 FROM {table} h WHERE h.instance_key = p.key \
             AND COALESCE((SELECT e.element_type FROM element_instances e \
                           WHERE e.element_instance_key = h.element_instance_key), '') \
             NOT IN ('SERVICE_TASK', 'BUSINESS_RULE_TASK', 'SCRIPT_TASK', 'USER_TASK', \
                     'CALL_ACTIVITY'))"
        )
    };
    let keys: Vec<i64> = distinct(keys).iter().map(|&k| k as i64).collect();
    let mut out = std::collections::HashMap::new();
    for chunk in keys.chunks(FETCH_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn.prepare(&format!(
            "SELECT p.key, p.process_definition_key FROM process_instances p \
             WHERE p.key IN ({marks}) AND p.state IN ({}, {}) \
             AND EXISTS (SELECT 1 FROM meta WHERE k = '{CORRELATION_LEGACY_ROWS_KEY}') \
             AND {} AND {} AND {} \
             AND (SELECT e.element_type FROM element_instances e WHERE e.instance_key = p.key \
                  ORDER BY e.element_instance_key LIMIT 1) = 'START_EVENT' \
             AND NOT EXISTS (SELECT 1 FROM element_instances e WHERE e.instance_key = p.key \
                             AND e.process_definition_key <> p.process_definition_key)",
            instance_state_code(ProcessInstanceState::Completed),
            instance_state_code(ProcessInstanceState::Terminated),
            held("incidents"),
            held("jobs"),
            held("jobs_cold"),
        ))?;
        for row in stmt.query_map(rusqlite::params_from_iter(chunk.iter()), |r| {
            Ok((r.get::<_, i64>(0)? as u64, r.get::<_, String>(1)?))
        })? {
            let (key, definition) = row?;
            out.insert(key, definition);
        }
    }
    Ok(out)
}

/// The subset of `keys` that are open subscriptions on this shard, read by
/// primary key in chunks (the keyed open-membership check of a
/// `CORRELATED`-only search, which never reads the open rows themselves).
pub fn open_subscription_keys(
    conn: &Connection,
    keys: &[u64],
) -> Result<std::collections::HashSet<u64>, ReadModelError> {
    let mut out = std::collections::HashSet::new();
    for chunk in keys.chunks(FETCH_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn.prepare(&format!(
            "SELECT subscription_key FROM {OPEN} WHERE subscription_key IN ({marks})"
        ))?;
        let params: Vec<i64> = chunk.iter().map(|&k| k as i64).collect();
        for row in stmt.query_map(rusqlite::params_from_iter(params.iter()), |r| {
            r.get::<_, i64>(0)
        })? {
            out.insert(row? as u64);
        }
    }
    Ok(out)
}

/// The message start event subscriptions (#1499) on this shard, optionally
/// pinned to `message_names` (served by the `message_name` primary key),
/// under `budget`: more matches fail with
/// [`ReadModelError::RowBudgetExceeded`] after reading `budget + 1` rows.
/// `Some(&[])` matches nothing.
pub fn message_start_subscriptions(
    conn: &Connection,
    message_names: Option<&[String]>,
    budget: usize,
) -> Result<Vec<MessageStartSubscriptionRow>, ReadModelError> {
    message_start_subscriptions_visible(conn, message_names, budget, None)
}

/// [`message_start_subscriptions`] restricted to the subscriptions whose
/// `process_id` is in `visible` (`None`: every row). The restriction is part
/// of the SQL, so a hidden subscription is never read and never charged
/// against `budget` (#4136).
pub fn message_start_subscriptions_visible(
    conn: &Connection,
    message_names: Option<&[String]>,
    budget: usize,
    visible: Option<&[String]>,
) -> Result<Vec<MessageStartSubscriptionRow>, ReadModelError> {
    let base = format!("SELECT {MESSAGE_START_SUBSCRIPTION_COLS} FROM message_start_subscriptions");
    let (head, and) = match visible {
        None => (base, " WHERE"),
        Some(_) => (
            format!("{base} WHERE process_id IN (SELECT value FROM json_each(?))"),
            " AND",
        ),
    };
    let vis: Option<rusqlite::types::Value> = visible
        .map(|ids| {
            serde_json::to_string(ids)
                .map(rusqlite::types::Value::Text)
                .map_err(|_| ReadModelError::InvalidValue {
                    field: "processDefinitionId".to_owned(),
                    reason: "visible process ids are not encodable",
                })
        })
        .transpose()?;
    let limit = i64::try_from(budget.saturating_add(1)).unwrap_or(i64::MAX);
    let mut out = Vec::new();
    let mut push = |row: MessageStartSubscriptionRow| {
        if out.len() == budget {
            return Err(ReadModelError::RowBudgetExceeded { budget });
        }
        out.push(row);
        Ok(())
    };
    match message_names {
        None => {
            let mut stmt = conn.prepare_cached(&format!("{head} LIMIT ?"))?;
            let mut params: Vec<rusqlite::types::Value> = vis.iter().cloned().collect();
            params.push(rusqlite::types::Value::Integer(limit));
            for row in stmt.query_map(
                rusqlite::params_from_iter(params.iter()),
                map_message_start_subscription,
            )? {
                push(row?)?;
            }
        }
        Some(names) => {
            for chunk in distinct(names).chunks(FETCH_CHUNK) {
                let marks = vec!["?"; chunk.len()].join(", ");
                let mut stmt =
                    conn.prepare(&format!("{head}{and} message_name IN ({marks}) LIMIT ?"))?;
                let mut params: Vec<rusqlite::types::Value> = vis.iter().cloned().collect();
                params.extend(
                    chunk
                        .iter()
                        .map(|n| rusqlite::types::Value::Text(n.clone())),
                );
                params.push(rusqlite::types::Value::Integer(limit));
                for row in stmt.query_map(
                    rusqlite::params_from_iter(params.iter()),
                    map_message_start_subscription,
                )? {
                    push(row?)?;
                }
            }
        }
    }
    Ok(out)
}

/// The message start subscriptions on this shard that carry a non-empty MCP
/// tool name (#1499) — only those named `tool_name` when given — under
/// `budget`: more matches fail with [`ReadModelError::RowBudgetExceeded`]
/// after reading `budget + 1` rows. Both forms seek the partial
/// `idx_message_start_subscriptions_tool` index, so subscriptions without a
/// tool are never examined.
pub fn tool_start_subscriptions(
    conn: &Connection,
    tool_name: Option<&str>,
    budget: usize,
) -> Result<Vec<MessageStartSubscriptionRow>, ReadModelError> {
    let limit = i64::try_from(budget.saturating_add(1)).unwrap_or(i64::MAX);
    // Two statements, not `?1 IS NULL OR …`: the OR would turn the named
    // read's index seek into a scan of every tool.
    let (mut stmt, params) = match tool_name {
        None => (
            conn.prepare_cached(&format!(
                "SELECT {MESSAGE_START_SUBSCRIPTION_COLS} FROM message_start_subscriptions \
                 WHERE tool_name <> '' LIMIT ?1"
            ))?,
            vec![rusqlite::types::Value::Integer(limit)],
        ),
        Some(name) => (
            conn.prepare_cached(&format!(
                "SELECT {MESSAGE_START_SUBSCRIPTION_COLS} FROM message_start_subscriptions \
                 WHERE tool_name <> '' AND tool_name = ?1 LIMIT ?2"
            ))?,
            vec![
                rusqlite::types::Value::Text(name.to_string()),
                rusqlite::types::Value::Integer(limit),
            ],
        ),
    };
    let mut out = Vec::new();
    for row in stmt.query_map(
        rusqlite::params_from_iter(params.iter()),
        map_message_start_subscription,
    )? {
        if out.len() == budget {
            return Err(ReadModelError::RowBudgetExceeded { budget });
        }
        out.push(row?);
    }
    Ok(out)
}

/// The deployed process definitions among `keys` on this shard (with
/// `is_latest`), read by primary key in chunks. Absent keys are missing.
pub fn process_definitions_by_keys(
    conn: &Connection,
    keys: &[u64],
) -> Result<Vec<ProcessDefinitionRow>, ReadModelError> {
    let keys = distinct(keys);
    let mut out = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(FETCH_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn.prepare(&format!(
            "{PROCESS_DEFINITION_SELECT_SQL} WHERE pd.key IN ({marks})"
        ))?;
        let params: Vec<i64> = chunk.iter().map(|&k| k as i64).collect();
        for row in stmt.query_map(
            rusqlite::params_from_iter(params.iter()),
            map_process_definition,
        )? {
            out.push(row?);
        }
    }
    Ok(out)
}

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] = &[
    ("messageSubscriptions", OPEN_ADMITTED_SHAPES),
    ("correlatedMessageSubscriptions", CORRELATED_ADMITTED_SHAPES),
];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
///
/// #3995 lowered `messageSubscriptions` from 78 to 46 with
/// [`OPEN_ADMITTED_SHAPES`]; the rest are instance-key and `correlationKey`
/// filters (few rows each) and text sorts under a filter.
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[
    (
        "messageSubscriptions",
        42,
        "https://github.com/nanobpm/nano-bpm/issues/3995",
    ),
    (
        "correlatedMessageSubscriptions",
        89,
        "https://github.com/nanobpm/nano-bpm/issues/3996",
    ),
];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[
    crate::query::cost_scaling::CostGap {
        resource: "correlatedMessageSubscriptions",
        shape: "sort messageKey asc",
        reason: "the index cannot order a tie group: a page sorts the whole growing group",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "correlatedMessageSubscriptions",
        shape: "sort subscriptionKey asc",
        reason: "the index cannot order a tie group: a page sorts the whole growing group",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "correlatedMessageSubscriptions",
        shape: "sort processInstanceKey asc",
        reason: "the index cannot order a tie group: a page sorts the whole growing group",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "correlatedMessageSubscriptions",
        shape: "sort elementInstanceKey asc",
        reason: "the index cannot order a tie group: a page sorts the whole growing group",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
///
/// #4182 serves `processInstanceKey` with `messageName`, also with a
/// `correlationKey` (7 to 6); `messageName` with `state` was flat. Accepted
/// as residual cost: any other filter beside an instance, element-instance,
/// message or subscription key (costs that key's few rows), and `elementId`
/// with `messageName` (an element waits for one message name).
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[
    (
        "correlatedMessageSubscriptions",
        18,
        "https://github.com/nanobpm/nano-bpm/issues/4182",
    ),
    (
        "messageSubscriptions",
        6,
        "https://github.com/nanobpm/nano-bpm/issues/4182",
    ),
];

/// This family's entries of the `$eq` × range cost ratchet (#4577); see
/// [`Family::eq_range_cost_ratchet`](super::Family::eq_range_cost_ratchet).
pub const EQ_RANGE_COST_RATCHET: &[(&str, usize, &str)] = &[];

#[cfg(test)]
mod tests;
