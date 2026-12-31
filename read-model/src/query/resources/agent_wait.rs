//! `agent_wait` family declarations (ADR 0073, seam (b)).
//!
//! The family's migration task owns this file: it declares the family's
//! searchable resources (fields, operators, sortability) and, next to them,
//! the indexes that serve them.
//!
//! Wait states (#3756) combine four source tables, so they are not one
//! declared resource; their keyset reader is `ReadStore::open_waits_page`
//! (`store/open_waits.rs`). The indexes below serve it: each source's OPEN
//! rows ordered by the page order `(element_instance_key, source key)`, so a
//! page walks O(page) index entries. The partial-index predicates are spelled
//! exactly as the reader's open-row predicates (pinned by a test).

use std::ops::ControlFlow;

use crate::query::testing::QueryShape;
use crate::query::{
    Allowance, ColumnType, FieldDecl, IndexDecl, Op, Predicate, ReadModelError, ResourceDecl,
    predicate_clauses,
};
use crate::store::history::sources;

/// Operators every agent-instance filter field pushes into SQL: the REST
/// equality forms (a bare value, `$eq`, `$in`). Every other operator keeps
/// the request on the in-memory matcher path (`server/src/search/agent_wait.rs`).
const EQ_IN: &[Op] = &[Op::Eq, Op::In];

/// Operators on a NOT NULL agent-instance date (#4476).
const RANGE: &[Op] = &[Op::Eq, Op::In, Op::Gt, Op::Gte, Op::Lt, Op::Lte];

/// Operators on the nullable completion date (#4476).
const NULLABLE_RANGE: &[Op] = &[
    Op::Eq,
    Op::In,
    Op::Gt,
    Op::Gte,
    Op::Lt,
    Op::Lte,
    Op::IsNull,
    Op::IsNotNull,
];

/// Agent instances (#3398). Phase 1 reads only these narrow columns through
/// the `qx_agent_instances_*` indexes; the ~25KB prompt / tool columns are
/// read for the returned page only.
pub const AGENT_INSTANCES: ResourceDecl = ResourceDecl {
    name: "agent_instances",
    table: "agent_instances",
    key_column: "agent_instance_key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "agentInstanceKey",
            column: "agent_instance_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: true,
        },
        FieldDecl {
            name: "agentDefinitionKey",
            column: "agent_definition_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "processInstanceKey",
            column: "process_instance_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "rootProcessInstanceKey",
            column: "root_process_instance_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "processDefinitionKey",
            column: "process_definition_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "status",
            column: "status",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "processDefinitionId",
            column: "process_definition_id",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "tenantId",
            column: "tenant_id",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: false,
        },
        // #4422.
        FieldDecl {
            name: "elementId",
            column: "element_id",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "creationDate",
            column: "creation_date_ms",
            ty: ColumnType::Integer,
            ops: RANGE,
            sortable: true,
        },
        FieldDecl {
            name: "lastUpdatedDate",
            column: "last_updated_date_ms",
            ty: ColumnType::Integer,
            ops: RANGE,
            sortable: true,
        },
        // Filter only (#4476): NULL until the agent completes, and a sort
        // key must be NOT NULL.
        FieldDecl {
            name: "completionDate",
            column: "completion_date_ms",
            ty: ColumnType::Integer,
            ops: NULLABLE_RANGE,
            sortable: false,
        },
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[AGENT_INSTANCES];

/// An agent-instance index on `lead` followed by the unsigned key order the
/// compiler sorts by (`(key < 0), key`), so a filter or sort on `lead` walks
/// the index in page order and stops after `LIMIT n + 1` entries.
macro_rules! agent_index {
    ($name:literal, $($lead:literal),*) => {
        IndexDecl {
            name: $name,
            table: "agent_instances",
            columns: &[$($lead,)* "(agent_instance_key < 0)", "agent_instance_key"],
            where_clause: None,
        }
    };
}

/// An agent-instance date-sort index for a descending sort: the date
/// descending, then the ascending unsigned key the compiler breaks ties by
/// (the `row_order` contract), so a DESC page walks this index forwards and
/// a DESC `searchBefore` walks it backwards, both without a temp sort (#3887).
macro_rules! agent_desc_index {
    ($name:literal, $($lead:literal),*; $date:literal) => {
        IndexDecl {
            name: $name,
            table: "agent_instances",
            columns: &[$($lead,)* concat!($date, " DESC"), "(agent_instance_key < 0)", "agent_instance_key"],
            where_clause: None,
        }
    };
}

/// A partial index of the completed agents only (#4476), in the page order of
/// a sort on `lead` (or of the key alone). The trailing completion date makes
/// it covering: the partial predicate proves the date is set, not that it
/// passes the bound, and the date sits behind the wide prompt columns.
macro_rules! agent_completed_index {
    ($name:literal, $($lead:literal),*) => {
        IndexDecl {
            name: $name,
            table: "agent_instances",
            columns: &[$($lead,)* "(agent_instance_key < 0)", "agent_instance_key", "completion_date_ms"],
            where_clause: Some("completion_date_ms IS NOT NULL"),
        }
    };
}

/// A shape admitted for agent instances (#3887): `filter` `$eq`, sorted by
/// `sort` in both directions.
const fn admit(filter: Option<&'static str>, sort: &'static str, descending: bool) -> QueryShape {
    QueryShape {
        filter,
        sort: Some(sort),
        descending,
    }
}

/// The filter × sort shapes agent instances admit beyond the single-field
/// ones every `INDEXES` entry already serves: both date sorts descending,
/// and each date sort in both directions under a `$eq` on a low-cardinality
/// filter (`status`, `agentDefinitionKey`, `tenantId`), where one filter
/// value can match most rows, and on the process instance, root instance and
/// process definition filters (#3993), where one long-running agent loop or
/// one definition can still own an unbounded share of the rows. Each is
/// served by an index below with no temp sort; the plan guard in
/// `resources/mod.rs` pins it, and no agent-instance shape is ratcheted.
pub const ADMITTED_SHAPES: &[QueryShape] = &[
    admit(None, "creationDate", true),
    admit(None, "lastUpdatedDate", true),
    admit(Some("status"), "creationDate", false),
    admit(Some("status"), "creationDate", true),
    admit(Some("status"), "lastUpdatedDate", false),
    admit(Some("status"), "lastUpdatedDate", true),
    admit(Some("agentDefinitionKey"), "creationDate", false),
    admit(Some("agentDefinitionKey"), "creationDate", true),
    admit(Some("agentDefinitionKey"), "lastUpdatedDate", false),
    admit(Some("agentDefinitionKey"), "lastUpdatedDate", true),
    admit(Some("tenantId"), "creationDate", false),
    admit(Some("tenantId"), "creationDate", true),
    admit(Some("tenantId"), "lastUpdatedDate", false),
    admit(Some("tenantId"), "lastUpdatedDate", true),
    admit(Some("processInstanceKey"), "creationDate", false),
    admit(Some("processInstanceKey"), "creationDate", true),
    admit(Some("processInstanceKey"), "lastUpdatedDate", false),
    admit(Some("processInstanceKey"), "lastUpdatedDate", true),
    admit(Some("rootProcessInstanceKey"), "creationDate", false),
    admit(Some("rootProcessInstanceKey"), "creationDate", true),
    admit(Some("rootProcessInstanceKey"), "lastUpdatedDate", false),
    admit(Some("rootProcessInstanceKey"), "lastUpdatedDate", true),
    admit(Some("processDefinitionKey"), "creationDate", false),
    admit(Some("processDefinitionKey"), "creationDate", true),
    admit(Some("processDefinitionKey"), "lastUpdatedDate", false),
    admit(Some("processDefinitionKey"), "lastUpdatedDate", true),
    admit(Some("processDefinitionId"), "creationDate", false),
    admit(Some("processDefinitionId"), "creationDate", true),
    admit(Some("processDefinitionId"), "lastUpdatedDate", false),
    admit(Some("processDefinitionId"), "lastUpdatedDate", true),
    // #4422.
    admit(Some("elementId"), "creationDate", false),
    admit(Some("elementId"), "creationDate", true),
    admit(Some("elementId"), "lastUpdatedDate", false),
    admit(Some("elementId"), "lastUpdatedDate", true),
];

/// A wait-states source index (#3835): the `lead` columns, then the page
/// order `(element_instance_key, (key < 0), key)` of `ReadStore::open_waits_page`.
macro_rules! wait_index {
    ($name:literal, $table:literal, $key:literal, $where:expr; $($lead:literal),*) => {
        IndexDecl {
            name: $name,
            table: $table,
            columns: &[$($lead,)* "element_instance_key", concat!("(", $key, " < 0)"), $key],
            where_clause: $where,
        }
    };
}

/// Indexes the family's fields need; applied idempotently at store open.
pub const INDEXES: &[IndexDecl] = &[
    agent_index!("qx_agent_instances_key_order",),
    agent_index!("qx_agent_instances_definition", "agent_definition_key"),
    agent_index!(
        "qx_agent_instances_process_instance",
        "process_instance_key"
    ),
    agent_index!("qx_agent_instances_root", "root_process_instance_key"),
    agent_index!(
        "qx_agent_instances_process_definition",
        "process_definition_key"
    ),
    agent_index!("qx_agent_instances_status", "status"),
    agent_index!(
        "qx_agent_instances_process_definition_id",
        "process_definition_id"
    ),
    agent_index!("qx_agent_instances_tenant", "tenant_id"),
    agent_index!("qx_agent_instances_element_id", "element_id"),
    agent_index!("qx_agent_instances_created", "creation_date_ms"),
    agent_index!("qx_agent_instances_updated", "last_updated_date_ms"),
    // `ADMITTED_SHAPES` (#3887).
    agent_desc_index!("qx_agent_instances_created_desc", ; "creation_date_ms"),
    agent_desc_index!("qx_agent_instances_updated_desc", ; "last_updated_date_ms"),
    agent_index!(
        "qx_agent_instances_status_created",
        "status",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_status_created_desc", "status"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_status_updated",
        "status",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_status_updated_desc", "status"; "last_updated_date_ms"),
    agent_index!(
        "qx_agent_instances_definition_created",
        "agent_definition_key",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_definition_created_desc", "agent_definition_key"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_definition_updated",
        "agent_definition_key",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_definition_updated_desc", "agent_definition_key"; "last_updated_date_ms"),
    agent_index!(
        "qx_agent_instances_tenant_created",
        "tenant_id",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_tenant_created_desc", "tenant_id"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_tenant_updated",
        "tenant_id",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_tenant_updated_desc", "tenant_id"; "last_updated_date_ms"),
    // The instance and definition filters × date sorts (#3993).
    agent_index!(
        "qx_agent_instances_process_instance_created",
        "process_instance_key",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_process_instance_created_desc", "process_instance_key"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_process_instance_updated",
        "process_instance_key",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_process_instance_updated_desc", "process_instance_key"; "last_updated_date_ms"),
    agent_index!(
        "qx_agent_instances_root_created",
        "root_process_instance_key",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_root_created_desc", "root_process_instance_key"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_root_updated",
        "root_process_instance_key",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_root_updated_desc", "root_process_instance_key"; "last_updated_date_ms"),
    agent_index!(
        "qx_agent_instances_process_definition_created",
        "process_definition_key",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_process_definition_created_desc", "process_definition_key"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_process_definition_updated",
        "process_definition_key",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_process_definition_updated_desc", "process_definition_key"; "last_updated_date_ms"),
    agent_index!(
        "qx_agent_instances_process_definition_id_created",
        "process_definition_id",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_process_definition_id_created_desc", "process_definition_id"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_process_definition_id_updated",
        "process_definition_id",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_process_definition_id_updated_desc", "process_definition_id"; "last_updated_date_ms"),
    // The element id filter × date sorts (#4422).
    agent_index!(
        "qx_agent_instances_element_id_created",
        "element_id",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_element_id_created_desc", "element_id"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_element_id_updated",
        "element_id",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_element_id_updated_desc", "element_id"; "last_updated_date_ms"),
    // The date filters × the other date sort (#4476). An equality walks them
    // in page order; a range reads only its own entries, and sorts those
    // narrow entries when the page order is not the range's own.
    agent_index!("qx_agent_instances_completed", "completion_date_ms"),
    // The completed agents in key order. A `completionDate` floor (`> 0`, or
    // `$exists: true`) carries no range hint, so it walks the key order;
    // this one skips the running agents. Any value comparison implies the
    // partial predicate, so SQLite proves it unaided.
    agent_completed_index!("qx_agent_instances_completed_key",),
    // The same floor under each admitted date sort: the completed agents in
    // that sort's page order, so running agents are never walked there either.
    agent_completed_index!(
        "qx_agent_instances_completed_key_created",
        "creation_date_ms"
    ),
    agent_completed_index!(
        "qx_agent_instances_completed_key_created_desc",
        "creation_date_ms DESC"
    ),
    agent_completed_index!(
        "qx_agent_instances_completed_key_updated",
        "last_updated_date_ms"
    ),
    agent_completed_index!(
        "qx_agent_instances_completed_key_updated_desc",
        "last_updated_date_ms DESC"
    ),
    agent_index!(
        "qx_agent_instances_created_updated",
        "creation_date_ms",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_created_updated_desc", "creation_date_ms"; "last_updated_date_ms"),
    agent_index!(
        "qx_agent_instances_updated_created",
        "last_updated_date_ms",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_updated_created_desc", "last_updated_date_ms"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_completed_created",
        "completion_date_ms",
        "creation_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_completed_created_desc", "completion_date_ms"; "creation_date_ms"),
    agent_index!(
        "qx_agent_instances_completed_updated",
        "completion_date_ms",
        "last_updated_date_ms"
    ),
    agent_desc_index!("qx_agent_instances_completed_updated_desc", "completion_date_ms"; "last_updated_date_ms"),
    // The wait-states keyset reader (#3756, #3835): each source's OPEN
    // rows in the full page order `(element_instance_key, (key < 0), key)`
    // (the unsigned key order, so no part of the order is a temp sort),
    // unscoped and `instance_key`-prefixed for instance-scoped pages, and
    // `wait_type`-prefixed for the timer / signal / conditional waits so a
    // one-type search seeks its own rows instead of skipping the others.
    wait_index!("qx_jobs_open_wait_order", "jobs", "key", Some("state IN (0, 1)"); ),
    wait_index!("qx_jobs_open_instance_wait_order", "jobs", "key", Some("state IN (0, 1)"); "instance_key"),
    wait_index!("qx_user_tasks_open_wait_order", "user_tasks", "key", Some("state = 0"); ),
    wait_index!("qx_user_tasks_open_instance_wait_order", "user_tasks", "key", Some("state = 0"); "instance_key"),
    wait_index!("qx_message_subscriptions_wait_order", "message_subscriptions", "subscription_key", None; ),
    wait_index!("qx_message_subscriptions_instance_wait_order", "message_subscriptions", "subscription_key", None; "instance_key"),
    wait_index!("qx_event_waits_wait_order", "event_waits", "wait_key", None; "wait_type"),
    wait_index!("qx_event_waits_instance_wait_order", "event_waits", "wait_key", None; "instance_key", "wait_type"),
];

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] =
    &[("agent_instances", ADMITTED_SHAPES)];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
///
/// A `> 0` floor on a date (#4476) walks the key order up to `LIMIT`, which
/// is the cheapest plan because every dated row matches. It grows only over
/// rows dated `0`, and the engine dates every agent from its clock. Agents
/// with no `completionDate` (NULL) are outside the partial index it walks.
/// `a_date_floor_does_not_scale_with_history` pins the real case.
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[
    crate::query::cost_scaling::CostGap {
        resource: "agent_instances",
        shape: "filter creationDate Gt",
        reason: "a `> 0` floor walks the key order past rows dated 0, which the engine never writes",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4476",
    },
    crate::query::cost_scaling::CostGap {
        resource: "agent_instances",
        shape: "filter lastUpdatedDate Gt",
        reason: "a `> 0` floor walks the key order past rows dated 0, which the engine never writes",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4476",
    },
    crate::query::cost_scaling::CostGap {
        resource: "agent_instances",
        shape: "filter completionDate Gt",
        reason: "a `> 0` floor walks the key order past rows dated 0, which the engine never writes",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4476",
    },
];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
///
/// Accepted as residual cost (#4182): no client was found to send a pair,
/// and there is one row per agent, not per event.
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "agent_instances",
    // Every pair of the eight `$eq` filters (#4422 added `elementId`), and
    // each of them beside `completionDate` (#4476). The other two dates are
    // served beside every filter by its date-sort index.
    36,
    "https://github.com/nanobpm/nano-bpm/issues/4182",
)];

/// This family's entries of the `$eq` × range cost ratchet (#4577); see
/// [`Family::eq_range_cost_ratchet`](super::Family::eq_range_cost_ratchet).
///
/// Every filter × `creationDate` / `lastUpdatedDate` range is served by that
/// filter's date-sort index. The ones left are the four `completionDate`
/// ranges beside each of the ten other `$eq` filters (#4476): such a search
/// costs the rows matching its more selective side, one row per agent, and
/// ten more indexes would tax every agent update.
pub const EQ_RANGE_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "agent_instances",
    40,
    "https://github.com/nanobpm/nano-bpm/issues/4657",
)];

/// The `elementInstanceKeys` association (#4422): one row per
/// `(element_instance_key, agent_instance_key)` pair of every agent
/// instance's `element_instance_keys_json` array, so an `elementInstanceKeys`
/// search seeks the agents associated with a key instead of decoding the
/// array of every row. The owning `element_instance_key` column alone is not
/// enough: an agent re-entered through another element instance is
/// associated with that one too.
///
/// It is derived data, kept outside `SCHEMA` like the declared indexes and
/// applied at every open by [`apply_element_keys`]. The projector writes it
/// next to each agent-instance upsert ([`replace_element_keys`]); a `DELETE`
/// trigger clears it with the row, so history deletion and every other row
/// delete keep it exact.
///
/// A release that predates the association (after a rollback) writes
/// `agent_instances` without it. The triggers live in the database file, so
/// that release runs them too: each write of an array records its agent in
/// [`ELEMENT_KEYS_DIRTY_TABLE`], and the next open re-derives those agents.
///
/// The `qx_` prefix marks both tables as derived, so history digests leave
/// them out ([`crate::digest::is_bookkeeping_table`]).
pub const ELEMENT_KEYS_TABLE: &str = "qx_agent_instance_element_keys";

/// The agents whose array was written but whose associations were not yet
/// re-derived. [`replace_element_keys`] clears the mark in the writing
/// transaction, so rows remain only after a write by an older release.
pub const ELEMENT_KEYS_DIRTY_TABLE: &str = "qx_agent_instance_element_keys_dirty";

/// The triggers on `agent_instances` that keep the association exact:
/// `(name, everything after the name)`.
///
/// The mark is written with `WHERE NOT EXISTS`, not `OR IGNORE`: SQLite
/// replaces a trigger statement's conflict clause with the firing upsert's
/// (`ABORT`), so marking an already marked agent would fail the write.
fn element_keys_triggers() -> [(&'static str, String); 3] {
    let mark = format!(
        "INSERT INTO {ELEMENT_KEYS_DIRTY_TABLE} (agent_instance_key) \
         SELECT NEW.agent_instance_key WHERE NOT EXISTS (\
             SELECT 1 FROM {ELEMENT_KEYS_DIRTY_TABLE} \
             WHERE agent_instance_key = NEW.agent_instance_key);"
    );
    [
        (
            "qx_agent_instance_element_keys_del",
            format!(
                "AFTER DELETE ON main.agent_instances BEGIN \
                 DELETE FROM {ELEMENT_KEYS_TABLE} \
                     WHERE agent_instance_key = OLD.agent_instance_key; \
                 DELETE FROM {ELEMENT_KEYS_DIRTY_TABLE} \
                     WHERE agent_instance_key = OLD.agent_instance_key; END"
            ),
        ),
        (
            "qx_agent_instance_element_keys_ins",
            format!("AFTER INSERT ON main.agent_instances BEGIN {mark} END"),
        ),
        (
            "qx_agent_instance_element_keys_upd",
            format!(
                "AFTER UPDATE OF element_instance_keys_json ON main.agent_instances \
                 WHEN NEW.element_instance_keys_json IS NOT OLD.element_instance_keys_json \
                 BEGIN {mark} END"
            ),
        ),
    ]
}

/// Creates the association's tables and triggers and (re)builds its rows from
/// `agent_instances` whenever any of them was missing (first open after the
/// upgrade, or a rebuild that dropped `agent_instances` and with it the
/// triggers). Otherwise re-derives only the agents an older release wrote
/// ([`ELEMENT_KEYS_DIRTY_TABLE`]). Idempotent; the steady state is a few
/// `sqlite_master` lookups and one read of an empty table.
pub fn apply_element_keys(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    let exists = |kind: &str, name: &str| -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT COUNT(*) FROM main.sqlite_master WHERE type = ?1 AND name = ?2",
            [kind, name],
            |r| r.get::<_, i64>(0),
        )
        .map(|n| n > 0)
    };
    if !exists("table", "agent_instances")? {
        return Ok(());
    }
    let triggers = element_keys_triggers();
    let mut intact =
        exists("table", ELEMENT_KEYS_TABLE)? && exists("table", ELEMENT_KEYS_DIRTY_TABLE)?;
    for (name, _) in &triggers {
        intact = intact && exists("trigger", name)?;
    }
    if intact {
        let clean: bool = conn.query_row(
            &format!("SELECT NOT EXISTS (SELECT 1 FROM main.{ELEMENT_KEYS_DIRTY_TABLE})"),
            [],
            |r| r.get(0),
        )?;
        if clean {
            return Ok(());
        }
    }
    conn.execute_batch("SAVEPOINT qx_element_keys")?;
    let applied = (|| -> rusqlite::Result<()> {
        if !intact {
            conn.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS main.{ELEMENT_KEYS_TABLE} (
                     element_instance_key INTEGER NOT NULL,
                     agent_instance_key   INTEGER NOT NULL,
                     PRIMARY KEY (element_instance_key, agent_instance_key)
                 ) WITHOUT ROWID;
                 CREATE INDEX IF NOT EXISTS main.{ELEMENT_KEYS_TABLE}_agent
                     ON {ELEMENT_KEYS_TABLE}(agent_instance_key);
                 CREATE TABLE IF NOT EXISTS main.{ELEMENT_KEYS_DIRTY_TABLE} (
                     agent_instance_key INTEGER PRIMARY KEY
                 );
                 DELETE FROM main.{ELEMENT_KEYS_TABLE};
                 INSERT OR IGNORE INTO main.{ELEMENT_KEYS_DIRTY_TABLE}
                     SELECT agent_instance_key FROM main.agent_instances;"
            ))?;
            for (name, body) in &triggers {
                conn.execute_batch(&format!(
                    "DROP TRIGGER IF EXISTS main.{name}; CREATE TRIGGER main.{name} {body};"
                ))?;
            }
        }
        rederive_marked_agents(conn)
    })();
    match applied {
        Ok(()) => conn.execute_batch("RELEASE qx_element_keys"),
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK TO qx_element_keys; RELEASE qx_element_keys");
            Err(e)
        }
    }
}

/// Re-derives the associations of every marked agent from its stored array
/// and clears the marks.
fn rederive_marked_agents(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    let rows: Vec<(i64, String)> = {
        let mut stmt = conn.prepare(&format!(
            "SELECT a.agent_instance_key, a.element_instance_keys_json \
             FROM main.{ELEMENT_KEYS_DIRTY_TABLE} d CROSS JOIN main.agent_instances a \
             ON a.agent_instance_key = d.agent_instance_key"
        ))?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?
    };
    for (agent, json) in rows {
        replace_element_keys(conn, agent, &parse_element_keys(&json))?;
    }
    // A mark without a row has nothing to re-derive.
    conn.execute_batch(&format!("DELETE FROM main.{ELEMENT_KEYS_DIRTY_TABLE}"))
}

/// The keys of a stored `element_instance_keys_json` array, through the row
/// projection's own decoder (so the in-memory matcher sees the same keys),
/// as the `i64` every key column stores.
fn parse_element_keys(json: &str) -> Vec<i64> {
    crate::store::decode_element_instance_keys(json)
        .into_iter()
        .map(|k| k as i64)
        .collect()
}

fn insert_element_keys(
    conn: &rusqlite::Connection,
    agent: i64,
    keys: &[i64],
) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare_cached(&format!(
        "INSERT OR IGNORE INTO main.{ELEMENT_KEYS_TABLE} \
         (element_instance_key, agent_instance_key) VALUES (?1, ?2)"
    ))?;
    for k in keys {
        stmt.execute([*k, agent])?;
    }
    Ok(())
}

/// Replaces agent `agent`'s associations with `keys` and clears the mark the
/// row write left (the projector, next to its `agent_instances` upsert, in
/// the same transaction).
pub fn replace_element_keys(
    conn: &rusqlite::Connection,
    agent: i64,
    keys: &[i64],
) -> rusqlite::Result<()> {
    conn.prepare_cached(&format!(
        "DELETE FROM main.{ELEMENT_KEYS_TABLE} WHERE agent_instance_key = ?1"
    ))?
    .execute([agent])?;
    insert_element_keys(conn, agent, keys)?;
    conn.prepare_cached(&format!(
        "DELETE FROM main.{ELEMENT_KEYS_DIRTY_TABLE} WHERE agent_instance_key = ?1"
    ))?
    .execute([agent])?;
    Ok(())
}

/// The agent instances associated with ANY of `element_keys`, ascending and
/// deduplicated, and the rows read. `None` once more than `max` distinct
/// agents match (the caller keeps its unindexed path): the read of the
/// association stops there, so it costs O(matches), never O(table).
///
/// The association covers the hot rows only. The agents that moved to the
/// history of a split store (ADR 0075) are found by their stored key lists,
/// among those that match `predicates`, paid from `split`; `None` as well when
/// that runs out.
pub fn agents_for_element_keys(
    conn: &rusqlite::Connection,
    element_keys: &[i64],
    max: usize,
    predicates: &[Predicate],
    split: &mut Allowance,
) -> Result<(Option<Vec<i64>>, u64), ReadModelError> {
    let mut out = std::collections::BTreeSet::new();
    let mut read = 0u64;
    {
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT agent_instance_key FROM main.{ELEMENT_KEYS_TABLE} WHERE element_instance_key = ?1"
        ))?;
        for k in element_keys {
            let mut rows = stmt.query([*k])?;
            while let Some(r) = rows.next()? {
                read = read.saturating_add(1);
                out.insert(r.get::<_, i64>(0)?);
                if out.len() > max {
                    return Ok((None, read));
                }
            }
        }
    }
    if let Some(request) = sources::placed(conn, &AGENT_INSTANCES) {
        let wanted: std::collections::BTreeSet<i64> = element_keys.iter().copied().collect();
        // What SQL cannot check is left to the search: more is read, no less.
        let filter = predicate_clauses(&AGENT_INSTANCES, predicates)?;
        let filter_sql = if filter.clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", filter.clauses.join(" AND "))
        };
        let mut hot = true;
        let scanned = request.visit(
            conn,
            &AGENT_INSTANCES,
            predicates,
            split,
            &|_| false,
            &mut |c, named, split| {
                if std::mem::take(&mut hot) {
                    return Ok(ControlFlow::Continue(()));
                }
                split.pay(|cost| {
                    let mut stmt = c.prepare_cached(&format!(
                        "SELECT agent_instance_key, element_instance_keys_json FROM {}{filter_sql}",
                        named.table
                    ))?;
                    let mut n = 0usize;
                    let mut rows = stmt.query(rusqlite::params_from_iter(filter.params.iter()))?;
                    while let Some(r) = rows.next()? {
                        n = n.saturating_add(1);
                        let keys = crate::store::decode_element_instance_keys(
                            r.get_ref(1)?.as_str().unwrap_or_default(),
                        );
                        if keys.iter().any(|k| wanted.contains(&(*k as i64))) {
                            out.insert(r.get::<_, i64>(0)?);
                        }
                    }
                    drop(rows);
                    cost.add_statement(&stmt, n);
                    read = read.saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
                    Ok(())
                })?;
                Ok(if out.len() > max {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                })
            },
        );
        match scanned {
            Err(ReadModelError::RowBudgetExceeded { .. }) => return Ok((None, read)),
            r => r?,
        }
    }
    let keys = (out.len() <= max).then(|| out.into_iter().collect());
    Ok((keys, read))
}

#[cfg(test)]
mod tests {
    //! Agent-instance declarations against the real `agent_instances` schema:
    //! the layer agrees with the in-memory reference for every declared
    //! operator, sort and direction, and every declared filter and sort is
    //! served by its `qx_` index, never by a table scan.

    use rusqlite::Connection;

    use super::{AGENT_INSTANCES, INDEXES};
    use crate::ReadStore;
    use crate::query::testing::{
        differential_walk, explain_spec, plan_is_page_bounded, plan_scans, spec_matches,
    };
    use crate::query::{Op, Predicate, QuerySpec, Sort, Value, compile};

    #[derive(Clone, Debug)]
    struct Row {
        key: i64,
        def: i64,
        pi: i64,
        root: i64,
        pd: i64,
        status: &'static str,
        pd_id: &'static str,
        tenant: &'static str,
        element: &'static str,
        created: i64,
        updated: i64,
        completed: Option<i64>,
    }

    fn rows() -> Vec<Row> {
        const STATUSES: &[&str] = &["IDLE", "THINKING", "COMPLETED", "FAILED"];
        (0..40i64)
            .map(|i| Row {
                // A high-partition (negative as i64) key orders last unsigned.
                key: if i == 7 { -5 } else { 1000 + i * 3 },
                def: i % 3,
                pi: 10 + i % 5,
                root: 10 + i % 2,
                pd: 20 + i % 4,
                status: STATUSES[(i % 4) as usize],
                pd_id: ["a", "b"][(i % 2) as usize],
                tenant: ["t1", "t2", "t3"][(i % 3) as usize],
                element: ["agent", "triage", "review", "plan", "act"][(i % 5) as usize],
                created: (i * 7) % 11,
                updated: (i * 5) % 13,
                // Every third agent is still running.
                completed: (i % 3 != 0).then_some((i * 3) % 17),
            })
            .collect()
    }

    fn value_of(r: &Row, field: &str) -> Value {
        match field {
            "agentInstanceKey" => Value::Int(r.key),
            "agentDefinitionKey" => Value::Int(r.def),
            "processInstanceKey" => Value::Int(r.pi),
            "rootProcessInstanceKey" => Value::Int(r.root),
            "processDefinitionKey" => Value::Int(r.pd),
            "status" => Value::Text(r.status.into()),
            "processDefinitionId" => Value::Text(r.pd_id.into()),
            "tenantId" => Value::Text(r.tenant.into()),
            "elementId" => Value::Text(r.element.into()),
            "creationDate" => Value::Int(r.created),
            "lastUpdatedDate" => Value::Int(r.updated),
            "completionDate" => r.completed.map_or(Value::Null, Value::Int),
            other => panic!("undeclared field {other}"),
        }
    }

    fn store_with(rows: &[Row]) -> ReadStore {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                for r in rows {
                    c.execute(
                        "INSERT INTO agent_instances (agent_instance_key, agent_definition_key, \
                         element_instance_key, element_id, process_instance_key, \
                         root_process_instance_key, process_definition_key, \
                         process_definition_id, tenant_id, status, agent_type, system_prompt, \
                         creation_date_ms, last_updated_date_ms, completion_date_ms) \
                         VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?, ?, 'llm', ?, ?, ?, ?)",
                        rusqlite::params![
                            r.key,
                            r.def,
                            r.element,
                            r.pi,
                            r.root,
                            r.pd,
                            r.pd_id,
                            r.tenant,
                            r.status,
                            "x".repeat(25_000),
                            r.created,
                            r.updated,
                            r.completed
                        ],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        store
    }

    /// Two sample predicates per filter field and operator: one hit, one miss.
    fn predicates() -> Vec<Predicate> {
        let int = |v: i64| Value::Int(v);
        let txt = |v: &str| Value::Text(v.into());
        let mut out = Vec::new();
        let samples: &[(&str, Vec<Value>)] = &[
            ("agentInstanceKey", vec![int(1003), int(-5), int(42)]),
            ("agentDefinitionKey", vec![int(1), int(2), int(9)]),
            ("processInstanceKey", vec![int(12), int(14), int(99)]),
            ("rootProcessInstanceKey", vec![int(10), int(11), int(99)]),
            ("processDefinitionKey", vec![int(21), int(23), int(99)]),
            ("status", vec![txt("IDLE"), txt("FAILED"), txt("NOPE")]),
            ("processDefinitionId", vec![txt("a"), txt("b"), txt("z")]),
            ("tenantId", vec![txt("t1"), txt("t3"), txt("zz")]),
            ("elementId", vec![txt("triage"), txt("act"), txt("none")]),
            // A mid value, a bound below every row and one above (#4476).
            ("creationDate", vec![int(5), int(-1), int(99)]),
            ("lastUpdatedDate", vec![int(6), int(-1), int(99)]),
            ("completionDate", vec![int(7), int(-1), int(99)]),
        ];
        for (field, vals) in samples {
            for op in AGENT_INSTANCES.field(field).unwrap().ops {
                match op {
                    Op::Eq | Op::Gt | Op::Gte | Op::Lt | Op::Lte => {
                        for v in vals {
                            out.push(Predicate::new(*field, *op, vec![v.clone()]));
                        }
                    }
                    Op::IsNull | Op::IsNotNull => {
                        out.push(Predicate::new(*field, *op, vec![]));
                    }
                    Op::In => {
                        out.push(Predicate::new(*field, Op::In, vals.clone()));
                        out.push(Predicate::new(*field, Op::In, vec![]));
                    }
                    other => panic!("untested operator {other:?} on {field}"),
                }
            }
        }
        out
    }

    fn sorts() -> Vec<Option<Sort>> {
        let mut out = vec![None];
        for f in AGENT_INSTANCES.fields.iter().filter(|f| f.sortable) {
            for descending in [false, true] {
                out.push(Some(Sort {
                    field: f.name.into(),
                    descending,
                }));
            }
        }
        out
    }

    fn walk(store: &ReadStore, rows: &[Row], spec: &QuerySpec) {
        let preds = spec.predicates.clone();
        let res = store
            .with_read_conn(|c| {
                Ok(differential_walk(
                    c,
                    &AGENT_INSTANCES,
                    spec,
                    rows,
                    |r| r.key,
                    value_of,
                    |r| spec_matches(&AGENT_INSTANCES, r, &preds, value_of),
                    |_: &Connection, _, _| Ok(true),
                ))
            })
            .unwrap();
        assert!(res.is_ok(), "{spec:?}: {res:?}");
    }

    #[test]
    fn layer_matches_the_reference_for_every_operator_sort_and_direction() {
        let rows = rows();
        let store = store_with(&rows);
        for limit in [1, 4, 100] {
            for sort in sorts() {
                walk(
                    &store,
                    &rows,
                    &QuerySpec {
                        sort: sort.clone().into_iter().collect(),
                        limit,
                        ..QuerySpec::default()
                    },
                );
                for p in predicates() {
                    walk(
                        &store,
                        &rows,
                        &QuerySpec {
                            predicates: vec![p],
                            sort: sort.clone().into_iter().collect(),
                            limit,
                            ..QuerySpec::default()
                        },
                    );
                }
            }
        }
        // A conjunction of several pushed filters.
        walk(
            &store,
            &rows,
            &QuerySpec {
                predicates: vec![
                    Predicate::new("status", Op::In, vec![Value::Text("IDLE".into())]),
                    Predicate::new("tenantId", Op::Eq, vec![Value::Text("t1".into())]),
                ],
                limit: 2,
                ..QuerySpec::default()
            },
        );
    }

    /// Every declared filter (each operator) and sort reads through an index;
    /// none full-scans `agent_instances` (whose rows carry the prompt blobs).
    #[test]
    fn every_declared_filter_and_sort_is_index_served() {
        let store = store_with(&rows());
        let mut specs: Vec<QuerySpec> = predicates()
            .into_iter()
            .filter(|p| !(p.op == Op::In && p.values.is_empty()))
            .map(|p| QuerySpec {
                predicates: vec![p],
                limit: 10,
                ..QuerySpec::default()
            })
            .collect();
        specs.extend(sorts().into_iter().map(|sort| QuerySpec {
            sort: sort.into_iter().collect(),
            limit: 10,
            ..QuerySpec::default()
        }));
        for spec in specs {
            let plan = store
                .with_read_conn(|c| explain_spec(c, &AGENT_INSTANCES, &spec))
                .unwrap();
            // A filter must seek (#3982: a full index walk is a scan); an
            // unfiltered sort walks its ordering index up to `LIMIT`.
            // So does a floor that admits every (dated) row (#4476): seeking
            // it would read, then sort, the whole table.
            if spec.predicates.iter().all(is_floor) {
                assert!(plan_is_page_bounded(&plan), "{spec:?}: {plan:?}");
            } else {
                assert!(
                    !plan_scans(&plan, "agent_instances"),
                    "{spec:?} scans agent_instances: {plan:?}"
                );
            }
            assert!(
                plan.iter().any(|l| l.contains("agent_instances USING ")),
                "{spec:?} reads no declared index: {plan:?}"
            );
        }
    }

    /// A lower bound at or below zero, which every dated row passes.
    fn is_floor(p: &Predicate) -> bool {
        p.field.ends_with("Date")
            && (p.op == Op::IsNotNull
                || matches!(p.op, Op::Gt | Op::Gte)
                    && matches!(p.values.as_slice(), [Value::Int(v)] if *v <= 0))
    }

    /// #4476: a floor every dated row passes reads one page, not the
    /// history, under every admitted sort and direction; a `completionDate`
    /// floor also skips the running agents unread.
    #[test]
    fn a_date_floor_does_not_scale_with_history() {
        let steps = |history: i64, field: &str, running_first: bool| -> Vec<i32> {
            let store = ReadStore::open(None).unwrap();
            store
                .with_read_conn(|c| {
                    let running = if running_first { history } else { 0 };
                    for i in 0..(history + 100) {
                        c.execute(
                            "INSERT INTO agent_instances (agent_instance_key, \
                             agent_definition_key, element_instance_key, element_id, \
                             process_instance_key, root_process_instance_key, \
                             process_definition_key, process_definition_id, tenant_id, status, \
                             agent_type, system_prompt, creation_date_ms, last_updated_date_ms, \
                             completion_date_ms) \
                             VALUES (?1, 1, 1, 'e', 1, 1, 1, 'p', 't', 'IDLE', 'llm', '', ?2, ?2, ?3)",
                            rusqlite::params![i + 1, 1_000 + i, (i >= running).then_some(1_000 + i)],
                        )?;
                    }
                    let mut out = Vec::new();
                    for (op, values) in [
                        (Op::Gt, vec![Value::Int(0)]),
                        (Op::Gte, vec![Value::Int(0)]),
                        (Op::Gt, vec![Value::Int(-1)]),
                        (Op::IsNotNull, vec![]),
                    ] {
                        if !AGENT_INSTANCES.field(field).unwrap().ops.contains(&op) {
                            continue;
                        }
                        for sort in sorts() {
                            let spec = QuerySpec {
                                predicates: vec![Predicate::new(field, op, values.clone())],
                                sort: sort.into_iter().collect(),
                                limit: 50,
                                ..QuerySpec::default()
                            };
                            let q = compile(&AGENT_INSTANCES, &spec, None, spec.limit + 1).unwrap();
                            let mut stmt = c.prepare(&q.sql)?;
                            let mut rows =
                                stmt.query(rusqlite::params_from_iter(q.params.iter()))?;
                            while rows.next()?.is_some() {}
                            drop(rows);
                            out.push(stmt.get_status(rusqlite::StatementStatus::VmStep));
                        }
                    }
                    Ok(out)
                })
                .unwrap()
        };
        for (field, running_first) in [
            ("creationDate", false),
            ("lastUpdatedDate", false),
            ("completionDate", false),
            ("completionDate", true),
        ] {
            assert_eq!(
                steps(200, field, running_first),
                steps(3_000, field, running_first),
                "{field} floor (running agents first: {running_first})"
            );
        }
    }

    /// #4476: phase 1 of every date filter, under every admitted sort and
    /// direction, reads index entries only. A plan that is page-bounded but
    /// not covering fetches the wide table row of each entry it tests.
    ///
    /// The exception is a floor on a NOT NULL date. Every row passes it, so
    /// the rows it fetches are the page's own, which phase 2 reads anyway;
    /// covering it would put `lastUpdatedDate` in more indexes that every
    /// agent update maintains.
    #[test]
    fn date_filters_read_no_table_rows_in_phase_one() {
        let store = store_with(&rows());
        let mut uncovered = Vec::new();
        for p in predicates()
            .iter()
            .filter(|p| p.field.ends_with("Date") && (p.field == "completionDate" || !is_floor(p)))
        {
            for sort in sorts() {
                let spec = QuerySpec {
                    predicates: vec![p.clone()],
                    sort: sort.into_iter().collect(),
                    limit: 50,
                    ..QuerySpec::default()
                };
                let plan = store
                    .with_read_conn(|c| explain_spec(c, &AGENT_INSTANCES, &spec))
                    .unwrap();
                if plan
                    .iter()
                    .any(|l| l.contains("agent_instances") && !l.contains("COVERING INDEX"))
                {
                    uncovered.push(format!("{p:?} {:?}: {plan:?}", spec.sort));
                }
            }
        }
        assert!(uncovered.is_empty(), "{}", uncovered.join("\n"));
    }

    /// An existing store opened by a build without the #3887 agent-instance
    /// indexes gains them on reopen (indexes apply at every open; no schema
    /// version bump).
    #[test]
    fn reopening_an_older_store_adds_the_admitted_shape_indexes() {
        let new: Vec<&str> = INDEXES
            .iter()
            .map(|i| i.name)
            .filter(|n| {
                n.starts_with("qx_agent_instances_")
                    && (n.ends_with("_desc") || n.ends_with("_created") || n.ends_with("_updated"))
                    && !matches!(
                        *n,
                        "qx_agent_instances_created" | "qx_agent_instances_updated"
                    )
            })
            .collect();
        assert_eq!(new.len(), 46, "{new:?}");
        let (store, dir) = super::super::tests::reopen_without_indexes("3887", &new);
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A store built before #3835 (wait-order indexes without the
    /// `(key < 0)` component, no instance- or type-prefixed ones) gains the
    /// declared shapes on reopen: missing indexes are created, and a
    /// same-named index of the old shape is rebuilt (indexes apply at every
    /// open; no schema version bump).
    #[test]
    fn reopening_a_pre_3835_store_rebuilds_the_wait_order_indexes() {
        let new = [
            "qx_jobs_open_instance_wait_order",
            "qx_user_tasks_open_instance_wait_order",
            "qx_message_subscriptions_instance_wait_order",
            "qx_event_waits_instance_wait_order",
        ];
        let (store, dir) = super::super::tests::reopen_without_indexes("3835", &new);
        drop(store);
        let path = dir.join("rm.sqlite");
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(
                "DROP INDEX qx_event_waits_wait_order; \
                 CREATE INDEX qx_event_waits_wait_order ON event_waits(element_instance_key, wait_key); \
                 DROP INDEX qx_jobs_open_wait_order; \
                 CREATE INDEX qx_jobs_open_wait_order ON jobs(element_instance_key, key) WHERE state IN (0, 1);",
            )
            .unwrap();
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for decl in INDEXES.iter().filter(|i| i.name.contains("wait_order")) {
                    let sql: String = c.query_row(
                        "SELECT sql FROM sqlite_master WHERE type='index' AND name=?1",
                        [decl.name],
                        |r| r.get(0),
                    )?;
                    assert_eq!(sql, decl.stored_sql(), "{}", decl.name);
                }
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
