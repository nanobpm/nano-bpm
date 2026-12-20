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

use rusqlite::{Connection, OptionalExtension};

use crate::query::{
    ColumnType, FieldDecl, IndexDecl, Op, Predicate, QuerySpec, ReadModelError, ReadOptions,
    ResourceDecl, RowBudget, select_page,
};
use crate::store::{
    CORRELATED_MESSAGE_SUBSCRIPTION_COLS, MESSAGE_SUBSCRIPTION_COLS,
    map_correlated_message_subscription, map_message_subscription,
};
use crate::{CorrelatedMessageSubscriptionRow, MessageSubscriptionRow};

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
};

/// The correlation history (one row per correlation).
pub const CORRELATED_MESSAGE_SUBSCRIPTIONS: ResourceDecl = ResourceDecl {
    name: "correlatedMessageSubscriptions",
    table: "correlated_message_subscriptions",
    key_column: "rowid",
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
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[MESSAGE_SUBSCRIPTIONS, CORRELATED_MESSAGE_SUBSCRIPTIONS];

/// Indexes the family's fields need; applied idempotently at store open.
/// `instance_key` on both tables is served by `SCHEMA` indexes, `message_key`
/// by the correlation table's primary key, and the open table's
/// `element_instance_key` by `qx_message_subscriptions_wait_order`
/// (`agent_wait`). The EXPLAIN tests pin every pushed field either way.
pub const INDEXES: &[IndexDecl] = &[
    index(
        "qx_message_subscriptions_message_name",
        OPEN,
        &["message_name"],
    ),
    index(
        "qx_message_subscriptions_correlation_key",
        OPEN,
        &["correlation_key"],
    ),
    index("qx_message_subscriptions_element_id", OPEN, &["element_id"]),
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
];

const OPEN: &str = "message_subscriptions";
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

/// Bound on `?` parameters per keyed fetch statement.
const FETCH_CHUNK: usize = 500;

/// Every row of `resource` matching `predicates` (all pushed into SQL), in
/// key order, under `budget`: more than `budget - 1` matches fail with
/// [`ReadModelError::RowBudgetExceeded`]. Phase 2 (`fetch`) reads the wide
/// rows of the selected keys only.
fn candidates<T>(
    conn: &Connection,
    resource: &ResourceDecl,
    predicates: Vec<Predicate>,
    budget: usize,
    fetch: impl FnOnce(&Connection, &[i64]) -> Result<Vec<T>, ReadModelError>,
) -> Result<Vec<T>, ReadModelError> {
    let spec = QuerySpec {
        predicates,
        limit: budget.saturating_sub(1),
        ..QuerySpec::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(budget),
        explain: false,
    };
    let (page, _) = select_page(conn, resource, &spec, opts, |_, _, _| Ok(true), fetch)?;
    if page.has_more {
        return Err(ReadModelError::RowBudgetExceeded { budget });
    }
    Ok(page.items)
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

/// Number of columns in a `, `-separated column list.
fn col_count(cols: &str) -> usize {
    cols.split(',').count()
}

/// The open subscriptions matching `predicates`, in subscription-key order,
/// under `budget` (see the module docs).
pub fn open_subscriptions(
    conn: &Connection,
    predicates: Vec<Predicate>,
    budget: usize,
) -> Result<Vec<MessageSubscriptionRow>, ReadModelError> {
    candidates(
        conn,
        &MESSAGE_SUBSCRIPTIONS,
        predicates,
        budget,
        |c, keys| {
            fetch_by_keys(
                c,
                &format!("SELECT {MESSAGE_SUBSCRIPTION_COLS}, subscription_key FROM {OPEN}"),
                "subscription_key",
                col_count(MESSAGE_SUBSCRIPTION_COLS),
                keys,
                map_message_subscription,
            )
        },
    )
}

/// The correlations matching `predicates`, in projection (`rowid`) order,
/// under `budget` (see the module docs).
pub fn correlations(
    conn: &Connection,
    predicates: Vec<Predicate>,
    budget: usize,
) -> Result<Vec<CorrelatedMessageSubscriptionRow>, ReadModelError> {
    candidates(
        conn,
        &CORRELATED_MESSAGE_SUBSCRIPTIONS,
        predicates,
        budget,
        |c, keys| {
            fetch_by_keys(
                c,
                &format!("SELECT {CORRELATED_MESSAGE_SUBSCRIPTION_COLS}, rowid FROM {HIST}"),
                "rowid",
                col_count(CORRELATED_MESSAGE_SUBSCRIPTION_COLS),
                keys,
                map_correlated_message_subscription,
            )
        },
    )
}

/// The consumption-time definition snapshot of one correlation (#2045), by
/// its primary key.
pub fn correlation_definition(
    conn: &Connection,
    message_key: u64,
    subscription_key: u64,
) -> Result<Option<String>, ReadModelError> {
    Ok(conn
        .query_row(
            "SELECT process_definition_key FROM message_correlation_definitions \
             WHERE message_key = ?1 AND subscription_key = ?2",
            [message_key as i64, subscription_key as i64],
            |r| r.get(0),
        )
        .optional()?)
}

#[cfg(test)]
mod tests;
