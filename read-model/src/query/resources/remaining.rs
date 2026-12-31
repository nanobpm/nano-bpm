//! `remaining` family declarations (ADR 0073, seam (b)).
//!
//! The family's migration task owns this file: it declares the family's
//! searchable resources (fields, operators, sortability) and, next to them,
//! the indexes that serve them.
//!
//! Migrated so far: `searchIncidents` ([`INCIDENTS`]) and `searchUserTasks`
//! ([`USER_TASKS`]) and `searchVariables` ([`VARIABLES`]), and the
//! audit-log searches `searchAuditLogs` / `searchUserTaskAuditLogs`
//! ([`AUDIT_LOGS`]), and `searchResources` ([`RESOURCE_META`]).

use crate::query::{ColumnType, FieldDecl, IndexDecl, Op, ResourceDecl};

/// Stored `incidents.state` code of an active incident (the projection's
/// `incident_state_code`; pinned by `incident_state_codes_match_the_projection`).
pub const INCIDENT_STATE_ACTIVE: i64 = 0;
/// Stored `incidents.state` code of a resolved incident.
pub const INCIDENT_STATE_RESOLVED: i64 = 1;

const KEY_OPS: &[Op] = &[Op::Eq, Op::In];
const RANGE_OPS: &[Op] = &[Op::Eq, Op::Gt, Op::Gte, Op::Lt, Op::Lte];

/// `POST /v2/incidents/search`.
///
/// Every sortable column is `NOT NULL`, and each sort orders exactly as the
/// in-memory projection (`nanobpmn_search::incident::incident_sort_val`):
/// keys numerically (unsigned), `creationTime` by its epoch milliseconds.
pub const INCIDENTS: ResourceDecl = ResourceDecl {
    name: "incidents",
    table: "incidents",
    key_column: "key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "incidentKey",
            column: "key",
            ty: ColumnType::Key,
            ops: KEY_OPS,
            sortable: true,
        },
        FieldDecl {
            name: "processInstanceKey",
            column: "instance_key",
            ty: ColumnType::Key,
            ops: KEY_OPS,
            sortable: true,
        },
        FieldDecl {
            name: "elementInstanceKey",
            column: "element_instance_key",
            ty: ColumnType::Key,
            ops: KEY_OPS,
            sortable: true,
        },
        FieldDecl {
            name: "state",
            column: "state",
            ty: ColumnType::Integer,
            ops: &[Op::Eq, Op::In],
            sortable: false,
        },
        FieldDecl {
            name: "creationTime",
            column: "created_at_ms",
            ty: ColumnType::Integer,
            ops: RANGE_OPS,
            sortable: true,
        },
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// Stored `user_tasks.state` codes (the projection's `user_task_state_code`;
/// pinned by `user_task_state_codes_match_the_projection`).
pub const USER_TASK_STATE_CREATED: i64 = 0;
pub const USER_TASK_STATE_COMPLETED: i64 = 1;
pub const USER_TASK_STATE_CANCELED: i64 = 2;

/// `POST /v2/user-tasks/search`.
///
/// Sorts the layer serves: key order (the default) and `creationDate`, each
/// ordering exactly as the in-memory projection
/// (`nanobpmn_search::user_task::user_task_sort_val`): keys unsigned,
/// `creationDate` by its (saturated, never negative) epoch milliseconds.
/// `creationDate` is a sort key only, never a pushed filter (#4230).
/// `assignee` is nullable; the handler pushes only a non-empty equality, which
/// a `NULL` never satisfies in SQL or in the matcher.
pub const USER_TASKS: ResourceDecl = ResourceDecl {
    name: "user_tasks",
    table: "user_tasks",
    key_column: "key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "userTaskKey",
            column: "key",
            ty: ColumnType::Key,
            ops: KEY_OPS,
            sortable: false,
        },
        FieldDecl {
            name: "processInstanceKey",
            column: "instance_key",
            ty: ColumnType::Key,
            ops: KEY_OPS,
            sortable: false,
        },
        FieldDecl {
            name: "elementInstanceKey",
            column: "element_instance_key",
            ty: ColumnType::Key,
            ops: KEY_OPS,
            sortable: false,
        },
        FieldDecl {
            name: "state",
            column: "state",
            ty: ColumnType::Integer,
            ops: &[Op::Eq, Op::In],
            sortable: false,
        },
        FieldDecl {
            name: "assignee",
            column: "assignee",
            ty: ColumnType::Text,
            ops: &[Op::Eq],
            sortable: false,
        },
        // Sort only (#4230): the handler pushes no `creationDate` filter,
        // and under key order no plan reads only a range of it whatever
        // the history (a presence floor walks the key-order index past
        // every row outside the range). A range filter stays with the
        // in-memory matcher until a plan is flat in history.
        FieldDecl {
            name: "creationDate",
            column: "created_at_ms",
            ty: ColumnType::Integer,
            ops: &[],
            sortable: true,
        },
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// `POST /v2/variables/search`.
///
/// Every declared column is `NOT NULL`. `name` and `value` are compared and
/// ordered byte-for-byte (SQLite's `BINARY` collation), exactly as the
/// matcher's `$eq` and the in-memory sort (`variable_sort_val`, Rust `String`
/// order). Keys are ordered unsigned; ties break by the ascending unsigned
/// variable key, as the in-memory `sort_items` tie-break (#4364).
///
/// The key fields and `name` push `$eq`, `$neq`, `$in` and `$notIn`; `$like`
/// is always a residual (the compiler never pushes it). `$neq`/`$notIn`
/// match nearly every row, so they walk the requested order under the
/// search's row budget (the declared cost gaps).
///
/// `value` (#4342) equality and `$in` are pushed as SQL with a redundant
/// prefix term (#4363, [`VARIABLE_VALUE_PREFIX`]) that the expression index
/// `qx_variables_value_prefix` serves; values can be large, so only their
/// first 64 characters are indexed. A `value` sort orders with a
/// temporary sort under the caller's row budget. Every other `value` operator
/// is a residual the gateway decides.
///
/// `processDefinitionId` is not an API filter: the gateway pushes a
/// caller's read scope (#2704) through it as an indexed `$in`, so a scoped
/// search needs no residual (#4364).
pub const VARIABLES: ResourceDecl = ResourceDecl {
    name: "variables",
    table: "variables",
    key_column: "key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "variableKey",
            column: "key",
            ty: ColumnType::Key,
            ops: VARIABLE_OPS,
            sortable: true,
        },
        FieldDecl {
            name: "processInstanceKey",
            column: "instance_key",
            ty: ColumnType::Key,
            ops: VARIABLE_OPS,
            sortable: true,
        },
        FieldDecl {
            name: "scopeKey",
            column: "scope_key",
            ty: ColumnType::Key,
            ops: VARIABLE_OPS,
            sortable: true,
        },
        FieldDecl {
            name: "name",
            column: "name",
            ty: ColumnType::Text,
            ops: VARIABLE_OPS,
            sortable: true,
        },
        FieldDecl {
            name: "value",
            column: "value",
            ty: ColumnType::Text,
            ops: &[Op::Eq, Op::In],
            sortable: true,
        },
        FieldDecl {
            name: "processDefinitionId",
            column: "process_definition_id",
            ty: ColumnType::Text,
            ops: KEY_OPS,
            sortable: false,
        },
    ],
    prefix_guards: &[VARIABLE_VALUE_PREFIX],
    seeds: &[],
    guards: &[],
};

/// The `value` prefix the `qx_variables_value_prefix` index keys on (#4363).
pub const VARIABLE_VALUE_PREFIX: crate::query::PrefixGuard = crate::query::PrefixGuard {
    field: "value",
    len: 64,
    // A key equality picks a handful of rows through its own index; the
    // prefix term would steer SQLite (no statistics) to the prefix index
    // instead. `name` is deliberately absent: without statistics neither the
    // name index nor the prefix index is always the better seek, so a
    // `name` + `value` search keeps the prefix term. `processDefinitionId`
    // is the gateway's read scope (#2704): a scoped search must seek its
    // definition index, not walk every row sharing the value.
    unless_eq: &[
        "variableKey",
        "processInstanceKey",
        "scopeKey",
        "processDefinitionId",
    ],
};

/// The operators `searchVariables` pushes on its key fields and `name`.
const VARIABLE_OPS: &[Op] = &[Op::Eq, Op::Neq, Op::In, Op::NotIn];

/// `POST /v2/audit-logs/search` and
/// `POST /v2/user-tasks/{userTaskKey}/audit-logs/search` (#4138).
///
/// The `audit_logs` key is **shard-local** (a journal position, or a key from
/// `AUDIT_FAIL_KEY_BASE` up): the gateway composes it with the shard's
/// partition on read. A single store's keys are its global keys; a sharded
/// read model must translate keys, `auditLogKey` predicates and cursors per
/// shard ([`has_shard_local_keys`]).
///
/// Sorts the layer serves: key order (the default) and `timestamp`, each
/// ordering exactly as the in-memory projection
/// (`nanobpmn_search::audit_log::audit_log_sort_val`): keys unsigned,
/// `timestamp` by its epoch milliseconds, ties by the ascending key.
/// `processInstanceKey` and `userTaskKey` are nullable; only an equality is
/// pushed, which a `NULL` never satisfies in SQL or in the matcher.
pub const AUDIT_LOGS: ResourceDecl = ResourceDecl {
    name: "audit_logs",
    table: "audit_logs",
    key_column: "key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "auditLogKey",
            column: "key",
            ty: ColumnType::Key,
            ops: &[Op::Eq],
            sortable: false,
        },
        FieldDecl {
            name: "processInstanceKey",
            column: "process_instance_key",
            ty: ColumnType::Key,
            ops: &[Op::Eq],
            sortable: false,
        },
        FieldDecl {
            name: "userTaskKey",
            column: "user_task_key",
            ty: ColumnType::Key,
            ops: &[Op::Eq],
            sortable: false,
        },
        // The category an `AUDIT_LOG` grant names (#4136): a restricted search
        // is this equality, or an `$in` of the granted categories.
        FieldDecl {
            name: "category",
            column: "category",
            ty: ColumnType::Text,
            ops: &[Op::Eq, Op::In],
            sortable: false,
        },
        FieldDecl {
            name: "timestamp",
            column: "timestamp_ms",
            ty: ColumnType::Integer,
            ops: &[],
            sortable: true,
        },
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// `POST /v2/resources/search` (#4139): the generic (non-BPMN/DMN/form)
/// deployed resources, one row per deployed version, keyed by
/// `resource_key`. Replicated to every shard like the definitions: a key is
/// one row, and the shard merge keeps its first occurrence.
///
/// Sorts the layer serves: key order (the default) and `resourceId`,
/// `resourceName`, `version` and `tenantId` (all `NOT NULL`), each ordering
/// exactly as the in-memory projection (`resource_sort_val` in the server):
/// strings by their bytes, `version` numerically, ties by the ascending
/// unsigned key. `versionTag` is nullable; only an equality is pushed, which
/// a `NULL` never satisfies in SQL or in the matcher.
pub const RESOURCE_META: ResourceDecl = ResourceDecl {
    name: "resources",
    table: "resources",
    key_column: "resource_key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "resourceKey",
            column: "resource_key",
            ty: ColumnType::Key,
            ops: &[Op::Eq],
            sortable: false,
        },
        FieldDecl {
            name: "resourceId",
            column: "resource_id",
            ty: ColumnType::Text,
            ops: &[Op::Eq],
            sortable: true,
        },
        FieldDecl {
            name: "resourceName",
            column: "resource_name",
            ty: ColumnType::Text,
            ops: &[Op::Eq],
            sortable: true,
        },
        FieldDecl {
            name: "version",
            column: "version",
            ty: ColumnType::Integer,
            ops: &[Op::Eq],
            sortable: true,
        },
        FieldDecl {
            name: "versionTag",
            column: "version_tag",
            ty: ColumnType::Text,
            ops: &[Op::Eq],
            sortable: false,
        },
        FieldDecl {
            name: "tenantId",
            column: "tenant_id",
            ty: ColumnType::Text,
            ops: &[Op::Eq],
            sortable: true,
        },
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// Whether `resource`'s keys are shard-local, so a store holding several
/// shards must compose each shard's keys with its partition (and translate
/// key predicates and cursors back) instead of merging raw keys, which would
/// collide across shards and order by local key.
pub fn has_shard_local_keys(resource: &ResourceDecl) -> bool {
    resource.name == AUDIT_LOGS.name
}

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] =
    &[INCIDENTS, USER_TASKS, VARIABLES, AUDIT_LOGS, RESOURCE_META];

/// Indexes the family's fields need; applied idempotently at store open.
/// `processInstanceKey` equality is served by the schema's
/// `idx_incidents_instance`.
///
/// The compiler orders in unsigned key order (`(key < 0), key`, with the same
/// sign term on key-valued sorts), so every ordering index leads with those
/// expressions: SQLite then reads `ORDER BY … LIMIT` straight off the index
/// and stops at the limit instead of sorting the whole history.
pub const INDEXES: &[IndexDecl] = &[
    IndexDecl {
        name: "qx_incidents_key_order",
        table: "incidents",
        columns: &["(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_state_key",
        table: "incidents",
        columns: &["state", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance",
        table: "incidents",
        columns: &["element_instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_order",
        table: "incidents",
        columns: &["(instance_key < 0)", "instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_order",
        table: "incidents",
        columns: &[
            "(element_instance_key < 0)",
            "element_instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_created_key",
        table: "incidents",
        columns: &["created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    // `processInstanceKey` and `state` together: equality on both, then key
    // order, so the capped count and the default page never walk the
    // instance's other-state history.
    IndexDecl {
        name: "qx_incidents_instance_state_key",
        table: "incidents",
        columns: &["instance_key", "state", "(key < 0)", "key"],
        where_clause: None,
    },
    // `elementInstanceKey` and `state` together, for the same reason.
    IndexDecl {
        name: "qx_incidents_element_instance_state_key",
        table: "incidents",
        columns: &["element_instance_key", "state", "(key < 0)", "key"],
        where_clause: None,
    },
    // A `state` filter combined with each supported sort: the state prefix
    // keeps `ORDER BY … LIMIT` an index read instead of a sort of every
    // incident in that state.
    IndexDecl {
        name: "qx_incidents_state_created_key",
        table: "incidents",
        columns: &["state", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_state_created_key_desc",
        table: "incidents",
        columns: &["state", "created_at_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_state_instance_order",
        table: "incidents",
        columns: &[
            "state",
            "(instance_key < 0)",
            "instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_state_instance_order_desc",
        table: "incidents",
        columns: &[
            "state",
            "(instance_key < 0) DESC",
            "instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_state_element_instance_order",
        table: "incidents",
        columns: &[
            "state",
            "(element_instance_key < 0)",
            "element_instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_state_element_instance_order_desc",
        table: "incidents",
        columns: &[
            "state",
            "(element_instance_key < 0) DESC",
            "element_instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // Descending sorts still break ties by ascending key, so they need the
    // mixed-direction twins (a backward scan would reverse the tie-break).
    IndexDecl {
        name: "qx_incidents_instance_order_desc",
        table: "incidents",
        columns: &[
            "(instance_key < 0) DESC",
            "instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_order_desc",
        table: "incidents",
        columns: &[
            "(element_instance_key < 0) DESC",
            "element_instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_created_key_desc",
        table: "incidents",
        columns: &["created_at_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // Equality on one instance/element key, then key order or creation
    // time: the default page, the capped count and the creation-time sorts
    // read straight off the index instead of sorting that scope's history.
    IndexDecl {
        name: "qx_incidents_instance_key",
        table: "incidents",
        columns: &["instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_created_key",
        table: "incidents",
        columns: &["instance_key", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_created_key_desc",
        table: "incidents",
        columns: &["instance_key", "created_at_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_created_key",
        table: "incidents",
        columns: &["element_instance_key", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_created_key_desc",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "created_at_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // Scope + state + creation time: an ACTIVE search on one instance or
    // element instance sorted by creation time reads its page straight off
    // the index, never the scope's resolved history or a temporary sort.
    IndexDecl {
        name: "qx_incidents_instance_state_created_key",
        table: "incidents",
        columns: &["instance_key", "state", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_state_created_key_desc",
        table: "incidents",
        columns: &[
            "instance_key",
            "state",
            "created_at_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_state_created_key",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "state",
            "created_at_ms",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_state_created_key_desc",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "state",
            "created_at_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // `searchUserTasks` (#3878): key order and `creationDate` (both
    // directions; DESC keeps the ascending key tie-break), unscoped and
    // under each equality filter, so every page reads in index order.
    IndexDecl {
        name: "qx_user_tasks_key_order",
        table: "user_tasks",
        columns: &["(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_created_key",
        table: "user_tasks",
        columns: &["created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_created_key_desc",
        table: "user_tasks",
        columns: &["created_at_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_instance_key",
        table: "user_tasks",
        columns: &["instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_instance_created_key",
        table: "user_tasks",
        columns: &["instance_key", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_instance_created_key_desc",
        table: "user_tasks",
        columns: &["instance_key", "created_at_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_element_instance_key",
        table: "user_tasks",
        columns: &["element_instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_element_instance_created_key",
        table: "user_tasks",
        columns: &["element_instance_key", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_element_instance_created_key_desc",
        table: "user_tasks",
        columns: &[
            "element_instance_key",
            "created_at_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_state_key",
        table: "user_tasks",
        columns: &["state", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_state_created_key",
        table: "user_tasks",
        columns: &["state", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_state_created_key_desc",
        table: "user_tasks",
        columns: &["state", "created_at_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_assignee_key",
        table: "user_tasks",
        columns: &["assignee", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_assignee_created_key",
        table: "user_tasks",
        columns: &["assignee", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_assignee_created_key_desc",
        table: "user_tasks",
        columns: &["assignee", "created_at_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // The open tasks of one instance, and one assignee's open inbox:
    // equality on both columns, so neither walks the other states' history.
    IndexDecl {
        name: "qx_user_tasks_instance_state_key",
        table: "user_tasks",
        columns: &["instance_key", "state", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_instance_state_created_key",
        table: "user_tasks",
        columns: &["instance_key", "state", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_instance_state_created_key_desc",
        table: "user_tasks",
        columns: &[
            "instance_key",
            "state",
            "created_at_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_assignee_state_key",
        table: "user_tasks",
        columns: &["assignee", "state", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_assignee_state_created_key",
        table: "user_tasks",
        columns: &["assignee", "state", "created_at_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_user_tasks_assignee_state_created_key_desc",
        table: "user_tasks",
        columns: &[
            "assignee",
            "state",
            "created_at_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // `searchVariables` (#4137): key order, unscoped and under each
    // equality filter, so the capped count and every page read in index
    // order instead of sorting an instance's (or a scope's) whole history.
    // `name` is served by the schema's `idx_variables_name`, which carries
    // the same key order (a second `(name, …)` index would lose the
    // planner's tie to the schema one).
    IndexDecl {
        name: "qx_variables_key_order",
        table: "variables",
        columns: &["(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_variables_instance_key",
        table: "variables",
        columns: &["instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_variables_scope_key",
        table: "variables",
        columns: &["scope_key", "(key < 0)", "key"],
        where_clause: None,
    },
    // An instance's variables in one scope, or under one name: equality on
    // both columns, so neither walks the instance's other variables.
    IndexDecl {
        name: "qx_variables_instance_scope_key",
        table: "variables",
        columns: &["instance_key", "scope_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_variables_instance_name_key",
        table: "variables",
        columns: &["instance_key", "name", "(key < 0)", "key"],
        where_clause: None,
    },
    // `value` equality / `$in` on variables (#4363): keyed on the prefix
    // only (`VARIABLE_VALUE_PREFIX`), since values can be large.
    IndexDecl {
        name: "qx_variables_value_prefix",
        table: "variables",
        columns: &["substr(value, 1, 64)", "(key < 0)", "key"],
        where_clause: None,
    },
    // `searchVariables` sorts (#4364): each sortable indexed column in both
    // directions, ties by the ascending unsigned key, so a sorted page reads
    // in index order. `name` ascending shares `idx_variables_name`.
    IndexDecl {
        name: "qx_variables_instance_order",
        table: "variables",
        columns: &["(instance_key < 0)", "instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_variables_instance_order_desc",
        table: "variables",
        columns: &[
            "(instance_key < 0) DESC",
            "instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_variables_scope_order",
        table: "variables",
        columns: &["(scope_key < 0)", "scope_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_variables_scope_order_desc",
        table: "variables",
        columns: &["(scope_key < 0) DESC", "scope_key DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_variables_name_desc_key",
        table: "variables",
        columns: &["name DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // A caller's read scope (#4364): the visible process ids as an `$in`.
    IndexDecl {
        name: "qx_variables_definition_id_key",
        table: "variables",
        columns: &["process_definition_id", "(key < 0)", "key"],
        where_clause: None,
    },
    // `searchResources` (#4139): unsigned key order, unscoped and under each
    // pushed equality, and each sortable column in both directions (ties by
    // the ascending unsigned key), so the capped count and every page read in
    // index order. An ascending sort by a column shares its equality index.
    // `resourceId` with a `version` sort (every version of one resource) has
    // its own pair, in both directions.
    IndexDecl {
        name: "qx_resources_key_order",
        table: "resources",
        columns: &["(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_resource_id_key",
        table: "resources",
        columns: &["resource_id", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_resource_name_key",
        table: "resources",
        columns: &["resource_name", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_version_key",
        table: "resources",
        columns: &["version", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_tenant_id_key",
        table: "resources",
        columns: &["tenant_id", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_version_tag_key",
        table: "resources",
        columns: &["version_tag", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_resource_id_desc_key",
        table: "resources",
        columns: &["resource_id DESC", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_resource_name_desc_key",
        table: "resources",
        columns: &["resource_name DESC", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_version_desc_key",
        table: "resources",
        columns: &["version DESC", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_tenant_id_desc_key",
        table: "resources",
        columns: &["tenant_id DESC", "(resource_key < 0)", "resource_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_id_version_key",
        table: "resources",
        columns: &[
            "resource_id",
            "version",
            "(resource_key < 0)",
            "resource_key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_resources_id_version_desc_key",
        table: "resources",
        columns: &[
            "resource_id",
            "version DESC",
            "(resource_key < 0)",
            "resource_key",
        ],
        where_clause: None,
    },
    // The audit-log searches (#4138): unsigned key order and `timestamp`
    // (both directions, ties by the ascending unsigned key), unscoped and
    // under each pushed equality, so the capped count and every page read in
    // index order instead of sorting the whole log (or a whole instance's /
    // user task's entries). The schema's `idx_audit_logs_time` is
    // `(timestamp_ms, key)`, which cannot feed the unsigned tie order.
    IndexDecl {
        name: "qx_audit_logs_key_order",
        table: "audit_logs",
        columns: &["(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_time_key",
        table: "audit_logs",
        columns: &["timestamp_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_time_key_desc",
        table: "audit_logs",
        columns: &["timestamp_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_instance_key",
        table: "audit_logs",
        columns: &["process_instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_instance_time_key",
        table: "audit_logs",
        columns: &["process_instance_key", "timestamp_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_instance_time_key_desc",
        table: "audit_logs",
        columns: &[
            "process_instance_key",
            "timestamp_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_user_task_key",
        table: "audit_logs",
        columns: &["user_task_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_user_task_time_key",
        table: "audit_logs",
        columns: &["user_task_key", "timestamp_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_user_task_time_key_desc",
        table: "audit_logs",
        columns: &["user_task_key", "timestamp_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // An instance's entries of one user task: equality on both columns, so
    // the pair never walks either side's other entries.
    IndexDecl {
        name: "qx_audit_logs_instance_user_task_key",
        table: "audit_logs",
        columns: &["process_instance_key", "user_task_key", "(key < 0)", "key"],
        where_clause: None,
    },
    // The pair sorted by timestamp, in both directions: neither single-scope
    // timestamp index constrains the other scope, so a page would walk it.
    IndexDecl {
        name: "qx_audit_logs_instance_user_task_time_key",
        table: "audit_logs",
        columns: &[
            "process_instance_key",
            "user_task_key",
            "timestamp_ms",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_instance_user_task_time_key_desc",
        table: "audit_logs",
        columns: &[
            "process_instance_key",
            "user_task_key",
            "timestamp_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // The entries of one category (#4136): the scope of a restricted caller.
    IndexDecl {
        name: "qx_audit_logs_category_key",
        table: "audit_logs",
        columns: &["category", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_category_time_key",
        table: "audit_logs",
        columns: &["category", "timestamp_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_category_time_key_desc",
        table: "audit_logs",
        columns: &["category", "timestamp_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // A key scope restricted to one category (#4136), so neither the scope's
    // other categories nor the category's other scopes are read.
    IndexDecl {
        name: "qx_audit_logs_instance_category_key",
        table: "audit_logs",
        columns: &["process_instance_key", "category", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_audit_logs_user_task_category_key",
        table: "audit_logs",
        columns: &["user_task_key", "category", "(key < 0)", "key"],
        where_clause: None,
    },
    // A scope key sorted by a key column (#3884). The compiler orders key
    // sorts as `(col < 0), col, (key < 0), key`; SQLite cannot see that the
    // `(col < 0)` term is constant under `col = ?`, so a sort by the scope's
    // own key needs it as an index column after the equality, and a sort by
    // the other scope key needs that key's unsigned order after it.
    IndexDecl {
        name: "qx_incidents_instance_self_order",
        table: "incidents",
        columns: &["instance_key", "(instance_key < 0)", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_self_order_desc",
        table: "incidents",
        columns: &[
            "instance_key",
            "(instance_key < 0) DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_element_instance_order",
        table: "incidents",
        columns: &[
            "instance_key",
            "(element_instance_key < 0)",
            "element_instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_element_instance_order_desc",
        table: "incidents",
        columns: &[
            "instance_key",
            "(element_instance_key < 0) DESC",
            "element_instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_self_order",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "(element_instance_key < 0)",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_self_order_desc",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "(element_instance_key < 0) DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_instance_order",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "(instance_key < 0)",
            "instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_instance_order_desc",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "(instance_key < 0) DESC",
            "instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // The same scope sorts under a `state` filter: equality on scope and
    // state, so an ACTIVE page never walks the scope's resolved history.
    IndexDecl {
        name: "qx_incidents_instance_state_self_order",
        table: "incidents",
        columns: &[
            "instance_key",
            "state",
            "(instance_key < 0)",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_state_self_order_desc",
        table: "incidents",
        columns: &[
            "instance_key",
            "state",
            "(instance_key < 0) DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_state_element_instance_order",
        table: "incidents",
        columns: &[
            "instance_key",
            "state",
            "(element_instance_key < 0)",
            "element_instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_instance_state_element_instance_order_desc",
        table: "incidents",
        columns: &[
            "instance_key",
            "state",
            "(element_instance_key < 0) DESC",
            "element_instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_state_self_order",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "state",
            "(element_instance_key < 0)",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_state_self_order_desc",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "state",
            "(element_instance_key < 0) DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_state_instance_order",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "state",
            "(instance_key < 0)",
            "instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_incidents_element_instance_state_instance_order_desc",
        table: "incidents",
        columns: &[
            "element_instance_key",
            "state",
            "(instance_key < 0) DESC",
            "instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
];

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] = &[
    ("incidents", INCIDENTS_ADMITTED_SHAPES),
    ("resources", RESOURCE_META_ADMITTED_SHAPES),
];

/// The filter × sort shapes `searchResources` admits (#4139): every sort
/// unfiltered (both directions), each sortable column's equality under its
/// own sort, every equality in key order, and `resourceId` sorted by
/// `version` (every version of one resource). The remaining shapes are
/// ratcheted (https://github.com/nanobpm/nano-bpm/issues/4290).
const RESOURCE_META_ADMITTED_SHAPES: &[crate::query::testing::QueryShape] = &[
    shape(None, None, false),
    shape(None, Some("resourceId"), false),
    shape(None, Some("resourceId"), true),
    shape(None, Some("resourceName"), false),
    shape(None, Some("resourceName"), true),
    shape(None, Some("version"), false),
    shape(None, Some("version"), true),
    shape(None, Some("tenantId"), false),
    shape(None, Some("tenantId"), true),
    shape(Some("resourceKey"), None, false),
    shape(Some("resourceId"), None, false),
    shape(Some("resourceName"), None, false),
    shape(Some("version"), None, false),
    shape(Some("versionTag"), None, false),
    shape(Some("tenantId"), None, false),
    shape(Some("resourceId"), Some("resourceId"), false),
    shape(Some("resourceName"), Some("resourceName"), true),
    shape(Some("version"), Some("version"), false),
    shape(Some("tenantId"), Some("tenantId"), true),
    shape(Some("resourceId"), Some("version"), false),
    shape(Some("resourceId"), Some("version"), true),
];

/// An admitted incident shape (#4002): `filter` `$eq`, sorted by `sort`
/// (`None`: the default key order).
const fn shape(
    filter: Option<&'static str>,
    sort: Option<&'static str>,
    descending: bool,
) -> crate::query::testing::QueryShape {
    crate::query::testing::QueryShape {
        filter,
        sort,
        descending,
    }
}

/// The filter × sort shapes incidents admit (#4002, design of #3887): every
/// sort unfiltered (both directions), and every sort under a `$eq` on the
/// low-cardinality `state` (two values, so one can match most incidents).
/// Each is served by an index in [`INDEXES`] with no temp sort, ties by the
/// ascending unsigned key. The key filters (`incidentKey`,
/// `processInstanceKey`, `elementInstanceKey`) are bounded by their own
/// indexes too; the remaining ratchet entries are `creationTime` `$eq` ×
/// the instance/element-instance key sorts — a millisecond equality narrows
/// the match set itself, so those shapes are not worth an index each.
pub const INCIDENTS_ADMITTED_SHAPES: &[crate::query::testing::QueryShape] = &[
    shape(None, None, false),
    shape(None, Some("incidentKey"), false),
    shape(None, Some("incidentKey"), true),
    shape(None, Some("processInstanceKey"), false),
    shape(None, Some("processInstanceKey"), true),
    shape(None, Some("elementInstanceKey"), false),
    shape(None, Some("elementInstanceKey"), true),
    shape(None, Some("creationTime"), false),
    shape(None, Some("creationTime"), true),
    shape(Some("state"), None, false),
    shape(Some("state"), Some("incidentKey"), false),
    shape(Some("state"), Some("incidentKey"), true),
    shape(Some("state"), Some("processInstanceKey"), false),
    shape(Some("state"), Some("processInstanceKey"), true),
    shape(Some("state"), Some("elementInstanceKey"), false),
    shape(Some("state"), Some("elementInstanceKey"), true),
    shape(Some("state"), Some("creationTime"), false),
    shape(Some("state"), Some("creationTime"), true),
];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[
    (
        "incidents",
        4,
        "https://github.com/nanobpm/nano-bpm/issues/4002",
    ),
    (
        "resources",
        30,
        "https://github.com/nanobpm/nano-bpm/issues/4290",
    ),
    // A `value` sort orders with a temporary sort under the search's row
    // budget, and a `value` `$eq`/`$in` seeks only the indexed prefix and tests
    // rows sharing it in full (#4363). `$neq`/`$notIn` on the key fields and
    // `name` (#4364) match nearly every row: each walks the requested order
    // under the same budget.
    (
        "variables",
        40,
        "https://github.com/nanobpm/nano-bpm/issues/4363",
    ),
];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter value Eq",
        reason: "only a `value` prefix is indexed: rows sharing the prefix are tested in full before the LIMIT, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4363",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter value In",
        reason: "only a `value` prefix is indexed: rows sharing the prefix are tested in full before the LIMIT, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4363",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter variableKey Neq",
        reason: "`$neq` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter variableKey NotIn",
        reason: "`$notIn` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter processInstanceKey Neq",
        reason: "`$neq` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter processInstanceKey NotIn",
        reason: "`$notIn` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter scopeKey Neq",
        reason: "`$neq` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter scopeKey NotIn",
        reason: "`$notIn` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter name Neq",
        reason: "`$neq` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "filter name NotIn",
        reason: "`$notIn` excludes a handful of values and matches nearly every row: it is tested walking the requested order, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4364",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "sort value asc",
        reason: "only a `value` prefix is indexed: the sort orders every matching row with a temporary sort, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4363",
    },
    crate::query::cost_scaling::CostGap {
        resource: "variables",
        shape: "sort value desc",
        reason: "only a `value` prefix is indexed: the sort orders every matching row with a temporary sort, under the search's row budget",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4363",
    },
];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
///
/// Accepted as residual cost (#4182): the `incidents` and `user_tasks` pairs
/// each hold an instance or element-instance key, so they cost that
/// instance's rows. `processInstanceKey` with `state` is flat on both.
/// `resources` and `variables` are tracked by their own issues.
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[
    (
        "incidents",
        1,
        "https://github.com/nanobpm/nano-bpm/issues/4182",
    ),
    (
        "user_tasks",
        4,
        "https://github.com/nanobpm/nano-bpm/issues/4182",
    ),
    (
        "resources",
        9,
        "https://github.com/nanobpm/nano-bpm/issues/4290",
    ),
    // The value prefix index (#4363) serves one predicate, not both, so a
    // pair with `value` still grows.
    (
        "variables",
        7,
        "https://github.com/nanobpm/nano-bpm/issues/4363",
    ),
];

/// This family's entries of the `$eq` × range cost ratchet (#4577); see
/// [`Family::eq_range_cost_ratchet`](super::Family::eq_range_cost_ratchet).
pub const EQ_RANGE_COST_RATCHET: &[(&str, usize, &str)] = &[];

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::{Event, IncidentKind};

    use super::*;
    use crate::ReadStore;
    use crate::query::testing::{
        explain_spec, plan_is_page_bounded, plan_scans, plan_seeks_eq, plan_uses_index,
    };
    use crate::query::{Cursor, PageDirection, Predicate, QuerySpec, Sort, Value};

    fn raised(key: u64, instance: u64, eik: u64, at: u64) -> Event {
        Event::IncidentRaised {
            incident_key: key,
            instance_key: instance,
            element_instance_key: eik,
            element_id: "t".into(),
            kind: IncidentKind::JobNoRetries,
            redrive: None,
            reason: "boom".into(),
            job_key: None,
            created_at: at,
        }
    }

    fn store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        seed(&s);
        s.export(&[&Event::IncidentResolved {
            incident_key: 7,
            instance_key: 101,
            job_key: None,
            resolved_at: 99,
            operation_reference: None,
        }])
        .unwrap();
        s
    }

    #[test]
    fn incident_state_codes_match_the_projection() {
        let s = store();
        let states: Vec<(i64, i64)> = s
            .with_read_conn(|c| {
                let mut st = c.prepare("SELECT key, state FROM incidents WHERE key IN (6, 7)")?;
                let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok(rows.collect::<Result<_, _>>()?)
            })
            .unwrap();
        assert!(states.contains(&(6, INCIDENT_STATE_ACTIVE)));
        assert!(states.contains(&(7, INCIDENT_STATE_RESOLVED)));
    }

    /// The compiled order is unsigned (`(key < 0), key`, and the same sign
    /// terms on key-valued sorts), so an index on the bare columns cannot
    /// feed `ORDER BY … LIMIT`: SQLite would scan and sort the whole history.
    /// The default page, the capped count, the state filter and every
    /// supported sort (both directions) must read in index order, with no
    /// temporary sort.
    #[test]
    fn default_count_and_sorted_pages_need_no_temp_sort() {
        let s = store();
        let active = || Predicate::new("state", Op::Eq, vec![Value::Int(INCIDENT_STATE_ACTIVE)]);
        let mut cases: Vec<(&str, Vec<Predicate>, Option<Sort>)> = vec![
            ("default page", vec![], None),
            ("active page/count", vec![active()], None),
        ];
        for field in [
            "incidentKey",
            "processInstanceKey",
            "elementInstanceKey",
            "creationTime",
        ] {
            for descending in [false, true] {
                for predicates in [vec![], vec![active()]] {
                    cases.push((
                        field,
                        predicates,
                        Some(Sort {
                            field: field.into(),
                            descending,
                        }),
                    ));
                }
            }
        }
        let instance = || Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]);
        cases.push((
            "instance+active page/count",
            vec![instance(), active()],
            None,
        ));
        let element = || Predicate::new("elementInstanceKey", Op::Eq, vec![Value::Int(1003)]);
        for scope in [instance(), element()] {
            cases.push(("scoped page/count", vec![scope.clone()], None));
            for descending in [false, true] {
                cases.push((
                    "scoped creationTime",
                    vec![scope.clone()],
                    Some(Sort {
                        field: "creationTime".into(),
                        descending,
                    }),
                ));
            }
        }
        for (name, predicates, sort) in cases {
            let spec = QuerySpec {
                predicates,
                sort: sort.clone().into_iter().collect(),
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &INCIDENTS, &spec))
                .unwrap();
            assert!(
                !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "{name} {sort:?}: {plan:?}"
            );
            // An unfiltered page walks an ordering index up to `LIMIT`; a
            // filtered one must seek (#3982: a full index walk is a scan).
            if spec.predicates.is_empty() {
                assert!(plan_is_page_bounded(&plan), "{name} {sort:?}: {plan:?}");
            } else {
                assert!(!plan_scans(&plan, "incidents"), "{name} {sort:?}: {plan:?}");
            }
        }
    }

    /// Every scope filter (none, `processInstanceKey`, `elementInstanceKey`,
    /// both) crossed with every `state` filter (none, active) and every sort
    /// the layer accepts (none, or each sortable field in both directions)
    /// reads in index order, on the first page and on a `searchAfter` /
    /// `searchBefore` page whose cursor ties on the sort value: no full scan,
    /// no temporary sort, and an equality seek on every supplied filter
    /// column, so a sparse match never walks an ordering index (#3884).
    #[test]
    fn every_filter_and_sort_combination_reads_in_index_order() {
        assert_every_combination_reads_in_index_order(&store());
    }

    /// Seeds `s` with the same incident history as [`store`].
    fn seed(s: &ReadStore) {
        for k in 1..=40u64 {
            s.export(&[&raised(k, 100 + k % 3, 1000 + k, 10 * k)])
                .unwrap();
        }
    }

    /// Every declared `qx_incidents_*` index exists on `s`.
    fn assert_indexes_present(s: &ReadStore, when: &str) {
        // Every declared query-layer index, checked against its own table, so
        // an index on another table (e.g. `user_tasks`) is not reported missing.
        let present: Vec<(String, String)> = s
            .with_read_conn(|c| {
                let mut st =
                    c.prepare("SELECT name, tbl_name FROM sqlite_master WHERE type = 'index'")?;
                let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok(rows.collect::<Result<_, _>>()?)
            })
            .unwrap();
        for decl in INDEXES {
            assert!(
                present
                    .iter()
                    .any(|(n, t)| n == decl.name && t == decl.table),
                "{when}: index {} on {} missing; present: {present:?}",
                decl.name,
                decl.table
            );
        }
    }

    /// The query-layer indexes are recreated by a read-model reset (replay
    /// rebuild) and by a below-floor reseed, so every filter and sort
    /// combination stays index-backed afterwards (#3933).
    #[test]
    fn indexes_survive_reset_and_reseed() {
        let s = store();
        assert_indexes_present(&s, "open");
        s.reset().unwrap();
        assert_indexes_present(&s, "reset");
        seed(&s);
        assert_every_combination_reads_in_index_order(&s);
        s.reset_for_reseed().unwrap();
        assert_indexes_present(&s, "reseed");
        seed(&s);
        assert_every_combination_reads_in_index_order(&s);
    }

    fn assert_every_combination_reads_in_index_order(s: &ReadStore) {
        let instance = || Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]);
        let element = || Predicate::new("elementInstanceKey", Op::Eq, vec![Value::Int(1003)]);
        let scopes: Vec<Vec<Predicate>> = vec![
            vec![],
            vec![instance()],
            vec![element()],
            vec![instance(), element()],
        ];
        let states: Vec<Option<Predicate>> = vec![
            None,
            Some(Predicate::new(
                "state",
                Op::Eq,
                vec![Value::Int(INCIDENT_STATE_ACTIVE)],
            )),
        ];
        let mut sorts: Vec<Option<Sort>> = vec![None];
        for field in INCIDENTS.fields.iter().filter(|f| f.sortable) {
            for descending in [false, true] {
                sorts.push(Some(Sort {
                    field: field.name.into(),
                    descending,
                }));
            }
        }
        let mut failures = Vec::new();
        for scope in &scopes {
            for state in &states {
                for sort in &sorts {
                    let predicates: Vec<Predicate> =
                        scope.iter().chain(state.iter()).cloned().collect();
                    // Each predicate must be an equality seek. With both scope
                    // keys, a seek on either one bounds the lookup by that
                    // scope (the same bound a single-scope request has).
                    let mut required: Vec<Vec<&str>> = Vec::new();
                    if !scope.is_empty() {
                        required.push(
                            scope
                                .iter()
                                .map(|p| INCIDENTS.field(&p.field).unwrap().column)
                                .collect(),
                        );
                    }
                    if state.is_some() {
                        required.push(vec!["state"]);
                    }
                    // A cursor tying on the sort value (or on the key when
                    // unsorted), with a positive and a negative sort value.
                    let mut cursors: Vec<Option<(Cursor, PageDirection)>> = vec![None];
                    for v in [7i64, -7] {
                        for dir in [PageDirection::After, PageDirection::Before] {
                            cursors.push(Some((
                                Cursor {
                                    sort_values: vec![Value::Int(v)],
                                    key: 5,
                                },
                                dir,
                            )));
                        }
                    }
                    for cursor in &cursors {
                        let spec = QuerySpec {
                            predicates: predicates.clone(),
                            sort: sort.clone().into_iter().collect(),
                            cursor: cursor.as_ref().map(|(c, _)| c.clone()),
                            direction: cursor.as_ref().map(|(_, d)| *d).unwrap_or_default(),
                            limit: 10,
                        };
                        let plan = s
                            .with_read_conn(|c| explain_spec(c, &INCIDENTS, &spec))
                            .unwrap();
                        let unseeked: Vec<&Vec<&str>> = required
                            .iter()
                            .filter(|any_of| !plan_seeks_each_arm(&plan, any_of))
                            .collect();
                        // A first page must also read in index order; a
                        // cursor page merges its arms (each bounded by the
                        // page) in an outer sort.
                        let temp_sort =
                            cursor.is_none() && plan.iter().any(|l| l.contains("TEMP B-TREE"));
                        // An unfiltered first page walks its sort index in
                        // order and stops at the LIMIT: that walk is the
                        // plan, so only a filtered page must not scan.
                        let scans = if predicates.is_empty() && cursor.is_none() {
                            !plan_is_page_bounded(&plan)
                        } else {
                            plan_scans(&plan, "incidents")
                        };
                        if temp_sort || scans || !unseeked.is_empty() {
                            failures.push(format!(
                                "scope={:?} state={} sort={sort:?} cursor={cursor:?} unseeked={unseeked:?}: {plan:?}",
                                scope.iter().map(|p| &p.field).collect::<Vec<_>>(),
                                state.is_some()
                            ));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// Whether every `SEARCH incidents` / `SCAN incidents` line of `plan`
    /// (one per cursor arm; an indexed scan never seeks, so it fails) seeks `column = ?` for one of `any_of`: a cursor arm that drops the
    /// seek walks the scope's history even when another arm seeks. A
    /// primary-key point lookup (`rowid=?`, a key-sort tie arm) reads at
    /// most one row and needs no filter seek.
    fn plan_seeks_each_arm(plan: &[String], any_of: &[&str]) -> bool {
        let arms: Vec<&String> = plan
            .iter()
            .filter(|l| {
                let l = l.trim_start();
                l.starts_with("SEARCH incidents") || l.starts_with("SCAN incidents")
            })
            .collect();
        !arms.is_empty()
            && arms.iter().all(|l| {
                let line = std::slice::from_ref(*l);
                plan_seeks_eq(line, "rowid", false)
                    || any_of.iter().any(|col| plan_seeks_eq(line, col, false))
            })
    }

    /// A cursor page's arms each seek on scope and state and read in index
    /// order up to the page limit: page work must not grow with the size of
    /// a tie group (an arm that sorted its whole matching range before its
    /// `LIMIT` would), for `searchAfter` and `searchBefore` (#3884 review).
    #[test]
    fn scoped_cursor_pages_do_not_sort_a_whole_arm() {
        let steps_for = |n: u64| {
            let s = ReadStore::open(None).unwrap();
            let events: Vec<Event> = (1..=n).map(|k| raised(k, 101, 5000, k)).collect();
            for chunk in events.chunks(1000) {
                let refs: Vec<&Event> = chunk.iter().collect();
                s.export(&refs).unwrap();
            }
            let mut total = 0;
            for (field, value) in [("processInstanceKey", 101i64), ("elementInstanceKey", 5000)] {
                for (key, direction) in [
                    (10i64, PageDirection::After),
                    (n as i64 - 10, PageDirection::Before),
                ] {
                    let spec = QuerySpec {
                        predicates: vec![
                            Predicate::new(field, Op::Eq, vec![Value::Int(value)]),
                            Predicate::new(
                                "state",
                                Op::Eq,
                                vec![Value::Int(INCIDENT_STATE_ACTIVE)],
                            ),
                        ],
                        sort: vec![Sort {
                            field: field.into(),
                            descending: false,
                        }],
                        cursor: Some(Cursor {
                            sort_values: vec![Value::Int(value)],
                            key,
                        }),
                        direction,
                        limit: 10,
                    };
                    let q = crate::query::compiler::compile(&INCIDENTS, &spec, None, 11).unwrap();
                    total += s
                        .with_read_conn(|c| {
                            let mut stmt = c.prepare(&q.sql)?;
                            let rows = stmt
                                .query_map(rusqlite::params_from_iter(q.params.iter()), |_| Ok(()))?
                                .count();
                            assert_eq!(rows, 11, "{}", q.sql);
                            Ok(stmt.get_status(rusqlite::StatementStatus::VmStep))
                        })
                        .unwrap();
                }
            }
            total
        };
        let (small, large) = (steps_for(2_000), steps_for(20_000));
        assert!(
            large <= small.saturating_mul(2).max(2_000),
            "cursor page took {large} VM steps at 20k ties vs {small} at 2k"
        );
    }

    /// Runs one compiled page of `spec`, returning `(sort value, key)` rows
    /// in scan order and the VM steps it took.
    fn run_page(s: &ReadStore, spec: &QuerySpec) -> (Vec<(Value, i64)>, i64) {
        let q = crate::query::compiler::compile(&INCIDENTS, spec, None, spec.limit).unwrap();
        s.with_read_conn(|c| {
            let mut stmt = c.prepare(&q.sql)?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(q.params.iter()), |r| {
                    let key: i64 = r.get(0)?;
                    let v: i64 = r.get(1)?;
                    Ok((Value::Int(v), key))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let steps = stmt.get_status(rusqlite::StatementStatus::VmStep);
            Ok((rows, i64::from(steps)))
        })
        .unwrap()
    }

    /// Incidents tied on high-bit (`> i64::MAX`, stored negative)
    /// `elementInstanceKey`s, mixed with low ones, page out each row exactly
    /// once and in the canonical order, walking `searchAfter` from the start
    /// and `searchBefore` from the end, in both sort directions: a sign error
    /// in a cursor's tie or beyond arm drops or repeats rows (#3884 review).
    #[test]
    fn high_bit_tied_cursor_pages_return_each_row_once() {
        let s = ReadStore::open(None).unwrap();
        let high = 1u64 << 63;
        let eiks = [3u64, 9, high + 2, high + 5, u64::MAX];
        let mut expected: Vec<(Value, i64)> = Vec::new();
        let mut k = 0u64;
        for eik in eiks {
            for _ in 0..7 {
                k += 1;
                // Keys from both unsigned halves, too.
                let key = if k.is_multiple_of(2) { high + k } else { k };
                s.export(&[&raised(key, 101, eik, k)]).unwrap();
                expected.push((Value::Int(eik as i64), key as i64));
            }
        }
        // Noise in another instance, which the scope filter must exclude.
        s.export(&[&raised(999, 102, high + 2, 1)]).unwrap();
        for descending in [false, true] {
            let base = QuerySpec {
                predicates: vec![Predicate::new(
                    "processInstanceKey",
                    Op::Eq,
                    vec![Value::Int(101)],
                )],
                sort: vec![Sort {
                    field: "elementInstanceKey".into(),
                    descending,
                }],
                limit: 3,
                ..QuerySpec::default()
            };
            let mut want = expected.clone();
            want.sort_by(|a, b| {
                crate::query::compiler::row_order(
                    &INCIDENTS,
                    &base,
                    (std::slice::from_ref(&a.0), a.1),
                    (std::slice::from_ref(&b.0), b.1),
                )
            });
            for direction in [PageDirection::After, PageDirection::Before] {
                let mut seen: Vec<(Value, i64)> = Vec::new();
                let mut cursor: Option<Cursor> = None;
                for _ in 0..100 {
                    let spec = QuerySpec {
                        cursor: cursor.clone(),
                        direction,
                        ..base.clone()
                    };
                    let (rows, _) = run_page(&s, &spec);
                    let Some(last) = rows.last() else { break };
                    cursor = Some(Cursor {
                        sort_values: vec![last.0.clone()],
                        key: last.1,
                    });
                    seen.extend(rows);
                }
                if direction == PageDirection::Before {
                    seen.reverse();
                }
                assert_eq!(seen, want, "descending={descending} {direction:?}");
            }
        }
    }

    /// A cross-key sort (scope on one key, sort on the other) with a cursor
    /// midway through the range, on a value with ties on both sides of the
    /// cursor and distinct values around it, reads only a page's worth: the
    /// beyond arm must not read its whole range before the limit, nor the tie
    /// arm walk the skipped keys (#3884 review).
    #[test]
    fn cross_key_sorts_with_mid_range_cursors_read_a_page() {
        let steps_for = |n: u64| {
            let s = ReadStore::open(None).unwrap();
            // Instance 101: elementInstanceKey in tie groups of 4.
            // elementInstanceKey 1_000_000: processInstanceKey in tie groups of 4.
            let events: Vec<Event> = (1..=n)
                .flat_map(|k| {
                    [
                        raised(k, 101, 5000 + k / 4, k),
                        raised(n + k, 200 + k / 4, 1_000_000, k),
                    ]
                })
                .collect();
            for chunk in events.chunks(1000) {
                let refs: Vec<&Event> = chunk.iter().collect();
                s.export(&refs).unwrap();
            }
            let mid = n / 2 + 1; // `mid / 4` group holds mid - 1 and mid + 1 too
            let cases = [
                (
                    "processInstanceKey",
                    101i64,
                    "elementInstanceKey",
                    5000 + mid / 4,
                    mid,
                ),
                (
                    "elementInstanceKey",
                    1_000_000,
                    "processInstanceKey",
                    200 + mid / 4,
                    n + mid,
                ),
            ];
            let mut total = 0;
            for (filter, value, sort, sort_value, key) in cases {
                for descending in [false, true] {
                    for direction in [PageDirection::After, PageDirection::Before] {
                        let spec = QuerySpec {
                            predicates: vec![Predicate::new(
                                filter,
                                Op::Eq,
                                vec![Value::Int(value)],
                            )],
                            sort: vec![Sort {
                                field: sort.into(),
                                descending,
                            }],
                            cursor: Some(Cursor {
                                sort_values: vec![Value::Int(sort_value as i64)],
                                key: key as i64,
                            }),
                            direction,
                            limit: 11,
                        };
                        let (rows, steps) = run_page(&s, &spec);
                        assert_eq!(rows.len(), 11, "{filter} {sort} {descending} {direction:?}");
                        total += steps;
                    }
                }
            }
            total
        };
        let (small, large) = (steps_for(2_000), steps_for(20_000));
        assert!(
            large <= small.saturating_mul(2).max(2_000),
            "mid-range cross-key page took {large} VM steps at 20k rows vs {small} at 2k"
        );
    }

    /// A store written by a build without the #3884 scope-sort indexes gains
    /// them on reopen (indexes apply at every open; no schema version bump),
    /// and the reopened store serves a scoped key sort from them.
    #[test]
    fn reopening_an_older_store_adds_the_scope_sort_indexes() {
        let dir = std::env::temp_dir().join(format!("qx-upgrade-3884-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        let new: Vec<&str> = INDEXES
            .iter()
            .map(|i| i.name)
            .filter(|n| {
                n.contains("_self_order")
                    || n.contains("instance_element_instance_order")
                    || n.contains("instance_state_element_instance_order")
                    || n.contains("element_instance_instance_order")
                    || n.contains("element_instance_state_instance_order")
            })
            .collect();
        assert_eq!(new.len(), 16, "{new:?}");
        drop(ReadStore::open(Some(&path)).unwrap());
        {
            let c = rusqlite::Connection::open(&path).unwrap();
            for n in &new {
                c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                    .unwrap();
            }
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for n in &new {
                    let k: i64 = c.query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                        [n],
                        |r| r.get(0),
                    )?;
                    assert_eq!(k, 1, "{n} missing after reopen");
                }
                let spec = QuerySpec {
                    predicates: vec![Predicate::new(
                        "processInstanceKey",
                        Op::Eq,
                        vec![Value::Int(101)],
                    )],
                    sort: vec![Sort {
                        field: "elementInstanceKey".into(),
                        descending: false,
                    }],
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = explain_spec(c, &INCIDENTS, &spec)?;
                assert!(
                    plan_uses_index(&plan, "qx_incidents_instance_element_instance_order"),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Every declared filter (and sort) is served by an index, never a scan.
    #[test]
    fn every_incident_filter_uses_an_index() {
        let s = store();
        let cases: &[(Predicate, Option<&str>, &str)] = &[
            (
                Predicate::new("incidentKey", Op::Eq, vec![Value::Int(3)]),
                None,
                "",
            ),
            (
                Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]),
                None,
                "qx_incidents_instance_key",
            ),
            (
                Predicate::new("elementInstanceKey", Op::Eq, vec![Value::Int(1003)]),
                None,
                "qx_incidents_element_instance",
            ),
            (
                Predicate::new("state", Op::Eq, vec![Value::Int(INCIDENT_STATE_ACTIVE)]),
                None,
                "qx_incidents_state_key",
            ),
            (
                Predicate::new("creationTime", Op::Gte, vec![Value::Int(100)]),
                Some("creationTime"),
                "qx_incidents_created_key",
            ),
        ];
        for (p, sort, index) in cases {
            let spec = QuerySpec {
                predicates: vec![p.clone()],
                sort: sort
                    .map(|f| Sort {
                        field: f.into(),
                        descending: false,
                    })
                    .into_iter()
                    .collect(),
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &INCIDENTS, &spec))
                .unwrap();
            assert!(!plan_scans(&plan, "incidents"), "{}: {plan:?}", p.field);
            if !index.is_empty() {
                assert!(plan_uses_index(&plan, index), "{}: {plan:?}", p.field);
            }
        }
    }

    /// A scope key combined with `state` must constrain the index lookup on
    /// both columns, so the capped count never walks the scope's
    /// other-state history.
    #[test]
    fn scope_and_state_filters_both_constrain_the_index_lookup() {
        let s = store();
        let active = Predicate::new("state", Op::Eq, vec![Value::Int(INCIDENT_STATE_ACTIVE)]);
        let cases = [
            (
                Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]),
                "qx_incidents_instance_state_key",
                "instance_key=? AND state=?",
            ),
            (
                Predicate::new("elementInstanceKey", Op::Eq, vec![Value::Int(1007)]),
                "qx_incidents_element_instance_state_key",
                "element_instance_key=? AND state=?",
            ),
        ];
        for (scope, index, constraint) in cases {
            let spec = QuerySpec {
                predicates: vec![scope.clone(), active.clone()],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &INCIDENTS, &spec))
                .unwrap();
            assert!(plan_uses_index(&plan, index), "{}: {plan:?}", scope.field);
            assert!(
                plan.iter()
                    .any(|l| l.contains(index) && l.contains(constraint)),
                "{}: {plan:?}",
                scope.field
            );
            // The creation-time sorts must keep both predicates in the
            // lookup and read in index order: neither the scope's resolved
            // history nor a temporary sort is uncounted work.
            for descending in [false, true] {
                let spec = QuerySpec {
                    predicates: vec![scope.clone(), active.clone()],
                    sort: vec![Sort {
                        field: "creationTime".into(),
                        descending,
                    }],
                    limit: 1,
                    ..QuerySpec::default()
                };
                let plan = s
                    .with_read_conn(|c| explain_spec(c, &INCIDENTS, &spec))
                    .unwrap();
                assert!(
                    plan.iter().any(|l| l.contains(constraint)),
                    "{} creationTime desc={descending}: {plan:?}",
                    scope.field
                );
                assert!(
                    !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                    "{} creationTime desc={descending}: {plan:?}",
                    scope.field
                );
            }
        }
    }

    /// A `created_at` past `i64::MAX` must saturate on write: a wrapped
    /// negative value orders below 0 in SQL while the mapper clamps it to 0,
    /// so creation-time cursors would repeat rows forever.
    #[test]
    fn oversized_creation_time_saturates_so_sql_order_matches_the_mapper() {
        let s = ReadStore::open(None).unwrap();
        s.export(&[&raised(1, 100, 1000, 0)]).unwrap();
        s.export(&[&raised(2, 100, 1001, u64::MAX)]).unwrap();
        let rows: Vec<(i64, i64)> = s
            .with_read_conn(|c| {
                let mut st = c.prepare(
                    "SELECT key, created_at_ms FROM incidents ORDER BY created_at_ms DESC",
                )?;
                let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok(rows.collect::<Result<_, _>>()?)
            })
            .unwrap();
        assert_eq!(rows, vec![(2, i64::MAX), (1, 0)]);
    }

    fn task_created(key: u64, instance: u64, assignee: Option<&str>, at: u64) -> Event {
        Event::UserTaskCreated {
            user_task_key: key,
            instance_key: instance,
            element_instance_key: 2000 + key,
            element_id: "task".into(),
            created_at: at,
            assignee: assignee.map(str::to_owned),
            candidate_groups: vec![],
            candidate_users: vec![],
            due_date: None,
            follow_up_date: None,
            priority: 50,
            form_key: None,
            external_form_reference: None,
        }
    }

    fn task_store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=40u64 {
            let who = ["ann", "bob"][(k % 2) as usize];
            s.export(&[&task_created(k, 100 + k % 3, Some(who), 10 * k)])
                .unwrap();
        }
        s.export(&[&Event::UserTaskCompleted {
            user_task_key: 7,
            instance_key: 101,
            completed_at: 500,
        }])
        .unwrap();
        s.export(&[&Event::UserTaskCanceled {
            user_task_key: 8,
            instance_key: 102,
            canceled_at: 500,
        }])
        .unwrap();
        s
    }

    #[test]
    fn user_task_state_codes_match_the_projection() {
        let s = task_store();
        let states: Vec<(i64, i64)> = s
            .with_read_conn(|c| {
                let mut st =
                    c.prepare("SELECT key, state FROM user_tasks WHERE key IN (6, 7, 8)")?;
                let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok(rows.collect::<Result<_, _>>()?)
            })
            .unwrap();
        assert!(states.contains(&(6, USER_TASK_STATE_CREATED)));
        assert!(states.contains(&(7, USER_TASK_STATE_COMPLETED)));
        assert!(states.contains(&(8, USER_TASK_STATE_CANCELED)));
    }

    /// Every filter the handler pushes (alone, and the instance/assignee +
    /// state pairs), under key order and `creationDate` both ways, reads in
    /// index order: no temp sort, no table scan.
    #[test]
    fn user_task_pages_need_no_temp_sort_or_scan() {
        let s = task_store();
        let created = || Predicate::new("state", Op::Eq, vec![Value::Int(USER_TASK_STATE_CREATED)]);
        let filters: Vec<Vec<Predicate>> = vec![
            vec![],
            vec![Predicate::new("userTaskKey", Op::Eq, vec![Value::Int(3)])],
            vec![Predicate::new(
                "processInstanceKey",
                Op::Eq,
                vec![Value::Int(101)],
            )],
            vec![Predicate::new(
                "elementInstanceKey",
                Op::Eq,
                vec![Value::Int(2003)],
            )],
            vec![created()],
            vec![Predicate::new(
                "assignee",
                Op::Eq,
                vec![Value::Text("ann".into())],
            )],
            vec![
                Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]),
                created(),
            ],
            vec![
                Predicate::new("assignee", Op::Eq, vec![Value::Text("ann".into())]),
                created(),
            ],
        ];
        let sorts = [
            None,
            Some(Sort {
                field: "creationDate".into(),
                descending: false,
            }),
            Some(Sort {
                field: "creationDate".into(),
                descending: true,
            }),
        ];
        for predicates in &filters {
            for sort in &sorts {
                let spec = QuerySpec {
                    predicates: predicates.clone(),
                    sort: sort.clone().into_iter().collect(),
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = s
                    .with_read_conn(|c| explain_spec(c, &USER_TASKS, &spec))
                    .unwrap();
                let name: Vec<&str> = predicates.iter().map(|p| p.field.as_str()).collect();
                assert!(
                    !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                    "{name:?} {sort:?}: {plan:?}"
                );
                // The unfiltered page walks an ordering index and stops at
                // the limit; every filtered page must seek.
                assert!(
                    if predicates.is_empty() {
                        plan_is_page_bounded(&plan)
                    } else {
                        !plan_scans(&plan, "user_tasks")
                    },
                    "{name:?} {sort:?}: {plan:?}"
                );
            }
        }
    }

    /// The instance/assignee + state pairs constrain the index lookup on both
    /// columns, so a capped count never walks the other states' history.
    #[test]
    fn user_task_scope_and_state_both_constrain_the_lookup() {
        let s = task_store();
        let created = Predicate::new("state", Op::Eq, vec![Value::Int(USER_TASK_STATE_CREATED)]);
        for (scope, index, constraint) in [
            (
                Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]),
                "qx_user_tasks_instance_state_key",
                "instance_key=? AND state=?",
            ),
            (
                Predicate::new("assignee", Op::Eq, vec![Value::Text("ann".into())]),
                "qx_user_tasks_assignee_state_key",
                "assignee=? AND state=?",
            ),
        ] {
            let spec = QuerySpec {
                predicates: vec![scope.clone(), created.clone()],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &USER_TASKS, &spec))
                .unwrap();
            assert!(plan_uses_index(&plan, index), "{}: {plan:?}", scope.field);
            assert!(
                plan.iter()
                    .any(|l| l.contains(index) && l.contains(constraint)),
                "{}: {plan:?}",
                scope.field
            );
        }
    }

    /// Instance + state ordered by `creationDate` (either direction) walks
    /// one composite index on all three, so a page never scans the instance's
    /// other-state history nor sorts its matches.
    #[test]
    fn user_task_instance_state_creation_order_uses_the_composite_index() {
        let s = task_store();
        for (descending, index) in [
            (false, "qx_user_tasks_instance_state_created_key"),
            (true, "qx_user_tasks_instance_state_created_key_desc"),
        ] {
            let spec = QuerySpec {
                predicates: vec![
                    Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]),
                    Predicate::new("state", Op::Eq, vec![Value::Int(USER_TASK_STATE_CREATED)]),
                ],
                sort: vec![Sort {
                    field: "creationDate".into(),
                    descending,
                }],
                limit: 1,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &USER_TASKS, &spec))
                .unwrap();
            assert!(
                plan.iter()
                    .any(|l| l.contains(index) && l.contains("instance_key=? AND state=?")),
                "{descending}: {plan:?}"
            );
            assert!(!plan.iter().any(|l| l.contains("TEMP B-TREE")), "{plan:?}");
        }
    }

    /// A `created_at` past `i64::MAX` saturates on write, so SQL order and the
    /// clamping mapper agree on `creationDate` cursors.
    #[test]
    fn oversized_user_task_creation_time_saturates() {
        let s = ReadStore::open(None).unwrap();
        s.export(&[&task_created(1, 100, None, 0)]).unwrap();
        s.export(&[&task_created(2, 100, None, u64::MAX)]).unwrap();
        let rows: Vec<(i64, i64)> = s
            .with_read_conn(|c| {
                let mut st = c.prepare(
                    "SELECT key, created_at_ms FROM user_tasks ORDER BY created_at_ms DESC",
                )?;
                let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
                Ok(rows.collect::<Result<_, _>>()?)
            })
            .unwrap();
        assert_eq!(rows, vec![(2, i64::MAX), (1, 0)]);
    }

    /// Upgrade: a store written by a build without the #3878 user-task indexes
    /// gains every one on reopen (indexes apply at every open; no schema
    /// version bump), and the reopened store serves an assignee inbox page
    /// from them.
    #[test]
    fn reopening_an_older_store_adds_the_user_task_indexes() {
        use crate::query::rusqlite::Connection;
        let dir = std::env::temp_dir().join(format!("qx-upgrade-3878-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        let new: Vec<&str> = INDEXES
            .iter()
            .filter(|i| i.table == "user_tasks")
            .map(|i| i.name)
            .collect();
        assert_eq!(new.len(), 21, "{new:?}");
        drop(ReadStore::open(Some(&path)).unwrap());
        {
            let c = Connection::open(&path).unwrap();
            for n in &new {
                c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                    .unwrap();
            }
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for n in &new {
                    let k: i64 = c.query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                        [n],
                        |r| r.get(0),
                    )?;
                    assert_eq!(k, 1, "{n} missing after reopen");
                }
                let spec = QuerySpec {
                    predicates: vec![
                        Predicate::new("assignee", Op::Eq, vec![Value::Text("ann".into())]),
                        Predicate::new("state", Op::Eq, vec![Value::Int(USER_TASK_STATE_CREATED)]),
                    ],
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = explain_spec(c, &USER_TASKS, &spec)?;
                assert!(
                    plan_uses_index(&plan, "qx_user_tasks_assignee_state_key"),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn vars_store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        for i in 0..30u64 {
            let instance = 100 + i % 3;
            let vars: std::collections::BTreeMap<String, nanobpmn_engine_core::Value> = [
                (
                    format!("v{}", i % 5),
                    nanobpmn_engine_core::Value::Int(i as i64),
                ),
                (
                    "x".to_string(),
                    nanobpmn_engine_core::Value::Str("y".into()),
                ),
            ]
            .into_iter()
            .collect();
            s.export(&[&Event::ScopedVariablesUpdated {
                instance_key: instance,
                scope_key: 1000 + i % 6,
                variables: vars,
            }])
            .unwrap();
        }
        s
    }

    fn variable_filters() -> Vec<Vec<Predicate>> {
        let key = |f: &str, v: i64| Predicate::new(f, Op::Eq, vec![Value::Int(v)]);
        let name = || Predicate::new("name", Op::Eq, vec![Value::Text("x".into())]);
        let value = || Predicate::new("value", Op::Eq, vec![Value::Text("\"y\"".into())]);
        vec![
            vec![],
            vec![key("variableKey", 3)],
            vec![key("processInstanceKey", 101)],
            vec![key("scopeKey", 1002)],
            vec![name()],
            vec![key("processInstanceKey", 101), key("scopeKey", 1001)],
            vec![key("processInstanceKey", 101), name()],
            vec![key("scopeKey", 1001), name()],
            vec![value()],
            vec![key("processInstanceKey", 101), value()],
            vec![name(), value()],
        ]
    }

    /// Every pushed `searchVariables` filter reads its count and its pages
    /// in index order: no temporary sort, and only the unfiltered page walks
    /// a whole (ordering) index, which `LIMIT` stops.
    #[test]
    fn variable_pages_need_no_temp_sort_or_scan() {
        let s = vars_store();
        for predicates in variable_filters() {
            for cursor in [
                None,
                Some(Cursor {
                    sort_values: vec![Value::Int(1)],
                    key: 1,
                }),
            ] {
                let spec = QuerySpec {
                    predicates: predicates.clone(),
                    cursor: cursor.clone(),
                    direction: PageDirection::After,
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = s
                    .with_read_conn(|c| explain_spec(c, &VARIABLES, &spec))
                    .unwrap();
                let name: Vec<&str> = predicates.iter().map(|p| p.field.as_str()).collect();
                if cursor.is_none() {
                    assert!(plan_is_page_bounded(&plan), "{name:?}: {plan:?}");
                    assert!(
                        predicates.is_empty() || !plan_scans(&plan, "variables"),
                        "{name:?}: {plan:?}"
                    );
                } else {
                    // A cursor page is a union of keyset arms, each a seek
                    // capped by `LIMIT`; the outer sort merges at most
                    // `limit` rows per arm, never a whole arm.
                    assert!(!plan_scans(&plan, "variables"), "{name:?}: {plan:?}");
                }
            }
        }
    }

    /// The instance + scope and instance + name pairs seek both columns, so
    /// a scoped search never walks the instance's other variables.
    #[test]
    fn variable_instance_pairs_constrain_both_columns() {
        let s = vars_store();
        for (other, index) in [
            (
                Predicate::new("scopeKey", Op::Eq, vec![Value::Int(1001)]),
                "qx_variables_instance_scope_key",
            ),
            (
                Predicate::new("name", Op::Eq, vec![Value::Text("x".into())]),
                "qx_variables_instance_name_key",
            ),
        ] {
            let spec = QuerySpec {
                predicates: vec![
                    Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]),
                    other,
                ],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &VARIABLES, &spec))
                .unwrap();
            // The UNIQUE(scope_key, name) autoindex serves a scope + name
            // pair equally well; either way both columns are sought.
            assert!(
                plan_uses_index(&plan, index) || plan.iter().any(|l| l.contains("autoindex")),
                "{index}: {plan:?}"
            );
        }
    }

    /// The prefix guard's expression is exactly the index's leading column,
    /// so the compiled term can never drift from the index it targets.
    #[test]
    fn value_prefix_guard_matches_its_index() {
        let index = INDEXES
            .iter()
            .find(|i| i.name == "qx_variables_value_prefix")
            .unwrap();
        let column = VARIABLES.field(VARIABLE_VALUE_PREFIX.field).unwrap().column;
        assert_eq!(index.columns[0], VARIABLE_VALUE_PREFIX.expr(column));
        assert_eq!(index.table, VARIABLES.table);
    }

    /// `value` `$eq` / `$in` seek the prefix index (#4363) and return
    /// exactly the full-value matches, including values longer than the
    /// prefix that differ only after it.
    #[test]
    fn value_equality_seeks_the_prefix_index_and_matches_full_values() {
        let s = ReadStore::open(None).unwrap();
        let common = "p".repeat(80);
        let values = [
            format!("{common}a"),
            format!("{common}b"),
            "short".to_string(),
            format!("{common}a"),
        ];
        for (i, v) in values.iter().enumerate() {
            let vars: std::collections::BTreeMap<String, nanobpmn_engine_core::Value> =
                [("v".to_string(), nanobpmn_engine_core::Value::Str(v.clone()))]
                    .into_iter()
                    .collect();
            s.export(&[&Event::ScopedVariablesUpdated {
                instance_key: 100 + i as u64,
                scope_key: 1000 + i as u64,
                variables: vars,
            }])
            .unwrap();
        }
        let json = |v: &str| Value::Text(format!("\"{v}\""));
        let run = |p: Predicate| -> Vec<i64> {
            let spec = QuerySpec {
                predicates: vec![p],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &VARIABLES, &spec))
                .unwrap();
            assert!(
                plan_uses_index(&plan, "qx_variables_value_prefix"),
                "{plan:?}"
            );
            let q = crate::query::compiler::compile(&VARIABLES, &spec, None, spec.limit).unwrap();
            assert!(q.residual.is_empty());
            s.with_read_conn(|c| {
                let mut stmt = c.prepare(&q.sql)?;
                let rows = stmt
                    .query_map(rusqlite::params_from_iter(q.params.iter()), |r| {
                        r.get::<_, i64>(0)
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .unwrap()
        };
        let a = format!("{common}a");
        let b = format!("{common}b");
        let eq = run(Predicate::new("value", Op::Eq, vec![json(&a)]));
        assert_eq!(eq.len(), 2, "{eq:?}");
        let one = run(Predicate::new("value", Op::Eq, vec![json(&b)]));
        assert_eq!(one.len(), 1, "{one:?}");
        let any = run(Predicate::new(
            "value",
            Op::In,
            vec![json(&b), json("short")],
        ));
        assert_eq!(any.len(), 2, "{any:?}");
        let none = run(Predicate::new("value", Op::Eq, vec![json(&common)]));
        assert!(none.is_empty(), "{none:?}");
    }

    /// The prefix term binds a value list once more as a single parameter,
    /// never once per value, so a large `value` `$in` stays under SQLite's
    /// variable limit on the first page and on cursor pages (#4400 review).
    #[test]
    fn large_value_in_lists_stay_within_the_variable_limit() {
        let s = ReadStore::open(None).unwrap();
        let values: Vec<Value> = (0..17_000)
            .map(|i| Value::Text(format!("\"v{i}\"")))
            .collect();
        for cursor in [
            None,
            Some(crate::query::Cursor {
                sort_values: vec![],
                key: 5,
            }),
        ] {
            let spec = QuerySpec {
                predicates: vec![Predicate::new("value", Op::In, values.clone())],
                cursor,
                limit: 10,
                ..QuerySpec::default()
            };
            let q = crate::query::compiler::compile(&VARIABLES, &spec, None, 11).unwrap();
            assert!(q.params.len() < values.len() + 8, "{}", q.params.len());
            s.with_read_conn(|c| {
                let mut stmt = c.prepare(&q.sql)?;
                let n = stmt
                    .query_map(rusqlite::params_from_iter(q.params.iter()), |_| Ok(()))?
                    .count();
                assert_eq!(n, 0);
                Ok(())
            })
            .unwrap();
            if spec.cursor.is_none() {
                let plan = s
                    .with_read_conn(|c| explain_spec(c, &VARIABLES, &spec))
                    .unwrap();
                assert!(
                    plan_uses_index(&plan, "qx_variables_value_prefix"),
                    "{plan:?}"
                );
            }
        }
    }

    /// Every field that suppresses the prefix term is a declared field that
    /// pushes `$eq`, so the exclusion can never name a field that drifted.
    #[test]
    fn value_prefix_exclusions_are_declared_equality_fields() {
        for name in VARIABLE_VALUE_PREFIX.unless_eq {
            let f = VARIABLES.field(name).unwrap();
            assert!(f.ops.contains(&Op::Eq), "{name}");
        }
    }

    /// A key equality with `value` seeks its key index, not the value prefix
    /// index, so its work does not grow with unrelated instances sharing the
    /// value (#4363 review). `name` + `value` + key likewise, and a read
    /// scope (`processDefinitionId` `$in`) + `value`.
    #[test]
    fn key_and_value_search_seeks_the_key_index_not_the_prefix() {
        let shapes: [(&str, Vec<Predicate>); 4] = [
            (
                "processInstanceKey + value",
                vec![
                    Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(7)]),
                    Predicate::new("value", Op::Eq, vec![Value::Text("true".into())]),
                ],
            ),
            (
                "processInstanceKey + name + value",
                vec![
                    Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(7)]),
                    Predicate::new("name", Op::Eq, vec![Value::Text("v0".into())]),
                    Predicate::new("value", Op::Eq, vec![Value::Text("true".into())]),
                ],
            ),
            (
                "scopeKey + value",
                vec![
                    Predicate::new("scopeKey", Op::Eq, vec![Value::Int(7)]),
                    Predicate::new("value", Op::Eq, vec![Value::Text("true".into())]),
                ],
            ),
            (
                "read scope (processDefinitionId $in) + value",
                vec![
                    Predicate::new(
                        "processDefinitionId",
                        Op::In,
                        vec![Value::Text("p7".into()), Value::Text("p8".into())],
                    ),
                    Predicate::new("value", Op::Eq, vec![Value::Text("true".into())]),
                ],
            ),
        ];
        let steps_for = |instances: u64| -> Vec<i64> {
            let s = ReadStore::open(None).unwrap();
            for i in 1..=instances {
                let vars: std::collections::BTreeMap<String, nanobpmn_engine_core::Value> = (0..5)
                    .map(|n| (format!("v{n}"), nanobpmn_engine_core::Value::Bool(true)))
                    .collect();
                s.export(&[&Event::ScopedVariablesUpdated {
                    instance_key: i,
                    scope_key: i,
                    variables: vars,
                }])
                .unwrap();
            }
            // Each instance its own definition, so a read scope is selective.
            s.with_read_conn(|c| {
                c.execute(
                    "UPDATE variables SET process_definition_id = 'p' || instance_key",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
            shapes
                .iter()
                .map(|(label, preds)| {
                    let spec = QuerySpec {
                        predicates: preds.clone(),
                        limit: 10,
                        ..QuerySpec::default()
                    };
                    let plan = s
                        .with_read_conn(|c| explain_spec(c, &VARIABLES, &spec))
                        .unwrap();
                    assert!(
                        !plan_uses_index(&plan, "qx_variables_value_prefix"),
                        "{label}: {plan:?}"
                    );
                    let q = crate::query::compiler::compile(&VARIABLES, &spec, None, spec.limit)
                        .unwrap();
                    s.with_read_conn(|c| {
                        let mut stmt = c.prepare(&q.sql)?;
                        let n = stmt
                            .query_map(rusqlite::params_from_iter(q.params.iter()), |_| Ok(()))?
                            .count();
                        assert!(n >= 1, "{label}: no rows");
                        Ok(i64::from(
                            stmt.get_status(rusqlite::StatementStatus::VmStep),
                        ))
                    })
                    .unwrap()
                })
                .collect()
        };
        let (small, large) = (steps_for(200), steps_for(4_000));
        for (i, (label, _)) in shapes.iter().enumerate() {
            assert!(
                large[i] <= small[i].saturating_mul(2).max(500),
                "{label}: {} VM steps at 4k instances vs {} at 200",
                large[i],
                small[i]
            );
        }
    }

    /// An existing store (opened before #4137) gains the variable indexes on
    /// its next open: they are applied at every open, so no schema bump.
    #[test]
    fn reopening_an_older_store_adds_the_variable_indexes() {
        use crate::query::rusqlite::Connection;
        let dir = std::env::temp_dir().join(format!("qx-upgrade-4137-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        let new: Vec<&str> = INDEXES
            .iter()
            .filter(|i| i.table == "variables")
            .map(|i| i.name)
            .collect();
        assert_eq!(new.len(), 12, "{new:?}");
        drop(ReadStore::open(Some(&path)).unwrap());
        {
            let c = Connection::open(&path).unwrap();
            for n in &new {
                c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                    .unwrap();
            }
            // A v50 store carries the `(name)`-only schema index.
            c.execute_batch(
                "DROP INDEX idx_variables_name;
                 CREATE INDEX idx_variables_name ON variables(name);
                 UPDATE meta SET v = 50 WHERE k = 'schema_version';",
            )
            .unwrap();
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for n in &new {
                    let k: i64 = c.query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                        [n],
                        |r| r.get(0),
                    )?;
                    assert_eq!(k, 1, "{n} missing after reopen");
                }
                let name_sql: String = c.query_row(
                    "SELECT sql FROM sqlite_master WHERE name = 'idx_variables_name'",
                    [],
                    |r| r.get(0),
                )?;
                assert!(name_sql.contains("(key < 0)"), "{name_sql}");
                let by_name = QuerySpec {
                    predicates: vec![Predicate::new(
                        "name",
                        Op::Eq,
                        vec![Value::Text("x".into())],
                    )],
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = explain_spec(c, &VARIABLES, &by_name)?;
                assert!(plan_is_page_bounded(&plan), "{plan:?}");
                let spec = QuerySpec {
                    predicates: vec![Predicate::new("scopeKey", Op::Eq, vec![Value::Int(1001)])],
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = explain_spec(c, &VARIABLES, &spec)?;
                assert!(plan_uses_index(&plan, "qx_variables_scope_key"), "{plan:?}");
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A store with `n` audit entries over 3 instances and 4 user tasks.
    fn audit_store(n: i64) -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        s.with_read_conn(|c| {
            for k in 1..=n {
                c.execute(
                    "INSERT INTO audit_logs (key, operation_type, entity_type, category, \
                     result, actor_type, tenant_id, timestamp_ms, process_instance_key, \
                     user_task_key) VALUES (?1, 'COMPLETE', 'USER_TASK', 'USER_TASKS', \
                     'SUCCESS', 'USER', '<default>', ?2, ?3, ?4)",
                    crate::query::rusqlite::params![k, 1_000 + k % 7, 100 + k % 3, 200 + k % 4],
                )?;
            }
            Ok(())
        })
        .unwrap();
        s
    }

    fn category() -> Predicate {
        Predicate::new("category", Op::Eq, vec![Value::Text("USER_TASKS".into())])
    }

    /// A restricted caller's category (#4136) never displaces the far more
    /// selective key scope: the page still seeks an index led by the scope.
    #[test]
    fn audit_log_category_keeps_the_key_scope_index() {
        let s = audit_store(60);
        for (field, value, index) in [
            ("processInstanceKey", 101, "qx_audit_logs_instance_"),
            ("userTaskKey", 201, "qx_audit_logs_user_task_"),
        ] {
            for sort in [None, Some(false), Some(true)] {
                let spec = QuerySpec {
                    predicates: vec![
                        category(),
                        Predicate::new(field, Op::Eq, vec![Value::Int(value)]),
                    ],
                    sort: sort
                        .map(|descending| Sort {
                            field: "timestamp".into(),
                            descending,
                        })
                        .into_iter()
                        .collect(),
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = s
                    .with_read_conn(|c| explain_spec(c, &AUDIT_LOGS, &spec))
                    .unwrap();
                let text = format!("{plan:?}");
                assert!(text.contains(index), "{field} {sort:?}: {text}");
                assert!(
                    !text.contains("qx_audit_logs_category_"),
                    "{field} {sort:?}: {text}"
                );
            }
        }
    }

    fn audit_filters() -> Vec<Vec<Predicate>> {
        let key = |f: &str, v: i64| Predicate::new(f, Op::Eq, vec![Value::Int(v)]);
        vec![
            vec![],
            vec![key("auditLogKey", 3)],
            vec![key("processInstanceKey", 101)],
            vec![key("userTaskKey", 201)],
            vec![key("processInstanceKey", 101), key("userTaskKey", 201)],
            vec![category()],
            vec![category(), key("processInstanceKey", 101)],
            vec![category(), key("userTaskKey", 201)],
        ]
    }

    /// Every pushed audit-log filter under every served sort reads its count
    /// and its pages in index order: no temporary sort, and no table scan
    /// (only the unfiltered page walks a whole ordering index, which `LIMIT`
    /// stops).
    #[test]
    fn audit_log_pages_need_no_temp_sort_or_scan() {
        let s = audit_store(60);
        let sorts = [
            None,
            Some(Sort {
                field: "timestamp".into(),
                descending: false,
            }),
            Some(Sort {
                field: "timestamp".into(),
                descending: true,
            }),
        ];
        for predicates in audit_filters() {
            for sort in &sorts {
                for cursor in [
                    None,
                    Some(Cursor {
                        sort_values: vec![Value::Int(1_003)],
                        key: 10,
                    }),
                ] {
                    let spec = QuerySpec {
                        predicates: predicates.clone(),
                        sort: sort.clone().into_iter().collect(),
                        cursor: cursor.clone(),
                        direction: PageDirection::After,
                        limit: 10,
                    };
                    let plan = s
                        .with_read_conn(|c| explain_spec(c, &AUDIT_LOGS, &spec))
                        .unwrap();
                    let name: Vec<&str> = predicates.iter().map(|p| p.field.as_str()).collect();
                    if cursor.is_none() {
                        assert!(plan_is_page_bounded(&plan), "{name:?} {sort:?}: {plan:?}");
                    }
                    // A cursor page is a union of keyset arms, each capped by
                    // `LIMIT`; every filtered read must seek.
                    assert!(
                        predicates.is_empty() || !plan_scans(&plan, "audit_logs"),
                        "{name:?} {sort:?}: {plan:?}"
                    );
                }
            }
        }
    }

    /// The combined instance + user-task filter sorted by timestamp seeks a
    /// pair-prefixed timestamp index in both directions, so a page never
    /// walks one scope's entries that miss the other scope (#4282 review).
    #[test]
    fn audit_log_pair_filter_timestamp_sort_uses_pair_index() {
        let s = audit_store(60);
        let key = |f: &str, v: i64| Predicate::new(f, Op::Eq, vec![Value::Int(v)]);
        for (descending, index) in [
            (false, "qx_audit_logs_instance_user_task_time_key"),
            (true, "qx_audit_logs_instance_user_task_time_key_desc"),
        ] {
            let spec = QuerySpec {
                predicates: vec![key("processInstanceKey", 101), key("userTaskKey", 201)],
                sort: vec![Sort {
                    field: "timestamp".into(),
                    descending,
                }],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &AUDIT_LOGS, &spec))
                .unwrap();
            assert!(plan_uses_index(&plan, index), "{descending}: {plan:?}");
            assert!(plan_is_page_bounded(&plan), "{descending}: {plan:?}");
        }
    }

    /// An existing store (opened before #4138) gains the audit-log indexes
    /// on its next open: they are applied at every open, so no schema bump.
    #[test]
    fn reopening_an_older_store_adds_the_audit_log_indexes() {
        use crate::query::rusqlite::Connection;
        let dir = std::env::temp_dir().join(format!("qx-upgrade-4138-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        let new: Vec<&str> = INDEXES
            .iter()
            .filter(|i| i.table == "audit_logs")
            .map(|i| i.name)
            .collect();
        assert_eq!(new.len(), 17, "{new:?}");
        drop(ReadStore::open(Some(&path)).unwrap());
        {
            let c = Connection::open(&path).unwrap();
            for n in &new {
                c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                    .unwrap();
            }
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for n in &new {
                    let k: i64 = c.query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                        [n],
                        |r| r.get(0),
                    )?;
                    assert_eq!(k, 1, "{n} missing after reopen");
                }
                let spec = QuerySpec {
                    predicates: vec![Predicate::new("userTaskKey", Op::Eq, vec![Value::Int(201)])],
                    sort: vec![Sort {
                        field: "timestamp".into(),
                        descending: true,
                    }],
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = explain_spec(c, &AUDIT_LOGS, &spec)?;
                assert!(
                    plan_uses_index(&plan, "qx_audit_logs_user_task_time_key_desc"),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A store with `n` resource versions over 4 ids, 3 names, 2 tenants and
    /// some without a version tag.
    fn resource_store(n: i64) -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        s.with_read_conn(|c| {
            for k in 1..=n {
                c.execute(
                    "INSERT INTO resources (resource_key, resource_id, resource_name, version, \
                     version_tag, content, tenant_id, deployment_key) \
                     VALUES (?1, ?2, ?3, ?4, ?5, '', ?6, ?7)",
                    crate::query::rusqlite::params![
                        k,
                        format!("id-{}", k % 4),
                        format!("name-{}", k % 3),
                        1 + k / 4,
                        (k % 5 != 0).then(|| format!("v{}", k % 2)),
                        if k % 2 == 0 { "<default>" } else { "t1" },
                        k / 3,
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();
        s
    }

    fn resource_filters() -> Vec<Vec<Predicate>> {
        let text = |f: &str, v: &str| Predicate::new(f, Op::Eq, vec![Value::Text(v.into())]);
        vec![
            vec![],
            vec![Predicate::new("resourceKey", Op::Eq, vec![Value::Int(3)])],
            vec![text("resourceId", "id-1")],
            vec![text("resourceName", "name-2")],
            vec![Predicate::new("version", Op::Eq, vec![Value::Int(2)])],
            vec![text("versionTag", "v1")],
            vec![text("tenantId", "t1")],
        ]
    }

    /// Every pushed resource filter reads by an index (no table scan), and
    /// every first page in a served sort, unfiltered or under its own
    /// column's equality, reads in index order (no temporary sort).
    #[test]
    fn resource_pages_need_no_temp_sort_or_scan() {
        let s = resource_store(60);
        let mut sorts = vec![None];
        for f in ["resourceId", "resourceName", "version", "tenantId"] {
            for descending in [false, true] {
                sorts.push(Some(Sort {
                    field: f.into(),
                    descending,
                }));
            }
        }
        for predicates in resource_filters() {
            for sort in &sorts {
                for cursor in [
                    None,
                    Some(Cursor {
                        sort_values: vec![Value::Int(1)],
                        key: 10,
                    }),
                ] {
                    let cursor = cursor.map(|mut c| {
                        if let Some(Sort { field, .. }) = sort
                            && field != "version"
                        {
                            c.sort_values = vec![Value::Text("id-1".into())];
                        }
                        c
                    });
                    let spec = QuerySpec {
                        predicates: predicates.clone(),
                        sort: sort.clone().into_iter().collect(),
                        cursor: cursor.clone(),
                        direction: PageDirection::After,
                        limit: 10,
                    };
                    let plan = s
                        .with_read_conn(|c| explain_spec(c, &RESOURCE_META, &spec))
                        .unwrap();
                    let name: Vec<&str> = predicates.iter().map(|p| p.field.as_str()).collect();
                    let sorted_by_own = match (sort, predicates.first()) {
                        (None, _) | (_, None) => true,
                        (Some(s), Some(p)) => s.field == p.field,
                    };
                    if cursor.is_none() && sorted_by_own {
                        assert!(plan_is_page_bounded(&plan), "{name:?} {sort:?}: {plan:?}");
                    }
                    assert!(
                        predicates.is_empty() || !plan_scans(&plan, "resources"),
                        "{name:?} {sort:?}: {plan:?}"
                    );
                }
            }
        }
    }

    /// Every version of one resource, newest first: the id + version pair
    /// index, page-bounded in both directions.
    #[test]
    fn resource_id_version_sort_uses_pair_index() {
        let s = resource_store(60);
        for (descending, index) in [
            (false, "qx_resources_id_version_key"),
            (true, "qx_resources_id_version_desc_key"),
        ] {
            let spec = QuerySpec {
                predicates: vec![Predicate::new(
                    "resourceId",
                    Op::Eq,
                    vec![Value::Text("id-1".into())],
                )],
                sort: vec![Sort {
                    field: "version".into(),
                    descending,
                }],
                limit: 10,
                ..QuerySpec::default()
            };
            let plan = s
                .with_read_conn(|c| explain_spec(c, &RESOURCE_META, &spec))
                .unwrap();
            assert!(plan_uses_index(&plan, index), "{descending}: {plan:?}");
            assert!(plan_is_page_bounded(&plan), "{descending}: {plan:?}");
        }
    }

    /// An existing store (opened before #4139) gains the resource indexes on
    /// its next open: they are applied at every open, so no schema bump.
    #[test]
    fn reopening_an_older_store_adds_the_resource_indexes() {
        use crate::query::rusqlite::Connection;
        let dir = std::env::temp_dir().join(format!("qx-upgrade-4139-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("rm.sqlite");
        let new: Vec<&str> = INDEXES
            .iter()
            .filter(|i| i.table == "resources")
            .map(|i| i.name)
            .collect();
        assert_eq!(new.len(), 12, "{new:?}");
        drop(ReadStore::open(Some(&path)).unwrap());
        {
            let c = Connection::open(&path).unwrap();
            for n in &new {
                c.execute_batch(&format!("DROP INDEX main.\"{n}\""))
                    .unwrap();
            }
        }
        let store = ReadStore::open(Some(&path)).unwrap();
        store
            .with_read_conn(|c| {
                for n in &new {
                    let k: i64 = c.query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name=?1",
                        [n],
                        |r| r.get(0),
                    )?;
                    assert_eq!(k, 1, "{n} missing after reopen");
                }
                let spec = QuerySpec {
                    sort: vec![Sort {
                        field: "resourceName".into(),
                        descending: true,
                    }],
                    limit: 10,
                    ..QuerySpec::default()
                };
                let plan = explain_spec(c, &RESOURCE_META, &spec)?;
                assert!(
                    plan_uses_index(&plan, "qx_resources_resource_name_desc_key"),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn only_audit_logs_have_shard_local_keys() {
        for r in RESOURCES {
            assert_eq!(
                has_shard_local_keys(r),
                r.name == "audit_logs",
                "{}",
                r.name
            );
        }
    }
}
