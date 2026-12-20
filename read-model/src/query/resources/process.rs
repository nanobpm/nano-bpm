//! `process` family declarations (ADR 0073, seam (b)).
//!
//! Two searchable resources, each next to the indexes that serve it:
//!
//! * [`PROCESS_INSTANCES`] backs `POST /v2/process-instances/search`. Its
//!   filterable fields are equality/membership columns; `state` is the raw
//!   state code, so the gateway maps the wire state to codes (`TERMINATED` is
//!   `{2, 3}`: a draining instance projects as terminated). Sortable fields
//!   are NOT NULL columns, so the layer's order is the in-memory order.
//! * [`PROCESS_DEFINITIONS`] backs `POST /v2/process-definitions/search`.
//!   `isLatestVersion` is derived in SQL by one seek per row on
//!   `(process_id, version)`; every shard holds every definition, so the
//!   per-shard value is the global one.

use crate::query::{ColumnType, FieldDecl, IndexDecl, Op, ResourceDecl};

/// Equality and membership: the operators the process searches push down.
const EQ_IN: &[Op] = &[Op::Eq, Op::In];

const fn field(
    name: &'static str,
    column: &'static str,
    ty: ColumnType,
    ops: &'static [Op],
    sortable: bool,
) -> FieldDecl {
    FieldDecl {
        name,
        column,
        ty,
        ops,
        sortable,
    }
}

/// The process-instance search resource.
pub const PROCESS_INSTANCES: ResourceDecl = ResourceDecl {
    name: "process_instances",
    table: "process_instances",
    key_column: "key",
    fields: &[
        field("processInstanceKey", "key", ColumnType::Key, EQ_IN, true),
        field(
            "processDefinitionId",
            "process_definition_id",
            ColumnType::Text,
            EQ_IN,
            true,
        ),
        field(
            "processDefinitionKey",
            "process_definition_key",
            ColumnType::Text,
            EQ_IN,
            false,
        ),
        field("state", "state", ColumnType::Integer, EQ_IN, false),
        // Suspension is out-of-band of `state` (a suspended instance keeps
        // state 0): REST `ACTIVE` is `state = 0 AND suspended = 0`,
        // `SUSPENDED` is `state = 0 AND suspended = 1`.
        field(
            "suspended",
            "(suspended_date_ms IS NOT NULL)",
            ColumnType::Integer,
            &[Op::Eq],
            false,
        ),
        field(
            "hasIncident",
            "has_incident",
            ColumnType::Integer,
            EQ_IN,
            true,
        ),
        field("startDate", "start_date_ms", ColumnType::Integer, &[], true),
        field(
            "processDefinitionVersion",
            "version",
            ColumnType::Integer,
            EQ_IN,
            true,
        ),
    ],
};

/// The process-definition search resource.
pub const PROCESS_DEFINITIONS: ResourceDecl = ResourceDecl {
    name: "process_definitions",
    table: "process_definitions",
    key_column: "key",
    fields: &[
        field("processDefinitionKey", "key", ColumnType::Key, EQ_IN, true),
        field(
            "processDefinitionId",
            "process_id",
            ColumnType::Text,
            EQ_IN,
            true,
        ),
        field("version", "version", ColumnType::Integer, EQ_IN, true),
        field(
            "isLatestVersion",
            "version = (SELECT MAX(l.version) FROM process_definitions l \
             WHERE l.process_id = process_definitions.process_id)",
            ColumnType::Integer,
            &[Op::Eq],
            false,
        ),
        field(
            "suspended",
            "suspended",
            ColumnType::Integer,
            &[Op::Eq],
            false,
        ),
    ],
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[PROCESS_INSTANCES, PROCESS_DEFINITIONS];

/// Indexes the family's fields need; applied idempotently at store open.
/// `processDefinitionKey` and `state` are served by the schema's
/// `idx_process_instances_definition` / `idx_process_instances_state`.
pub const INDEXES: &[IndexDecl] = &[
    IndexDecl {
        name: "qx_process_instances_definition_id",
        table: "process_instances",
        columns: &["process_definition_id"],
        where_clause: None,
    },
    // `processDefinitionId = ?` ordered by `startDate`: the index drives the
    // scan in start order, so LIMIT stops it early (only key ties sort).
    IndexDecl {
        name: "qx_process_instances_definition_id_start_date",
        table: "process_instances",
        columns: &["process_definition_id", "start_date_ms"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident",
        table: "process_instances",
        columns: &["has_incident"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_suspended",
        table: "process_instances",
        columns: &["(suspended_date_ms IS NOT NULL)"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_start_date",
        table: "process_instances",
        columns: &["start_date_ms"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_version",
        table: "process_instances",
        columns: &["version"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_id_version",
        table: "process_definitions",
        columns: &["process_id", "version"],
        where_clause: None,
    },
];
