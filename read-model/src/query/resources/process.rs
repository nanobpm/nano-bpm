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
//!   `isLatestVersion` reads the projected `is_latest` column (#4236),
//!   maintained on every definition write; every shard holds every
//!   definition, so the per-shard value is the global one.

use crate::query::testing::QueryShape;
use crate::query::{ColumnType, ExprSeed, FieldDecl, FieldSeed, IndexDecl, Op, ResourceDecl};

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
    identity: &[],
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
    seeds: &[FieldSeed {
        field: "suspended",
        seed: ExprSeed::NotNull {
            column: "suspended_date_ms",
        },
    }],
    guards: &[],
};

/// The process-definition search resource.
pub const PROCESS_DEFINITIONS: ResourceDecl = ResourceDecl {
    name: "process_definitions",
    table: "process_definitions",
    key_column: "key",
    identity: &[],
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
            "is_latest",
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
    seeds: &[],
    guards: &[],
};

/// A shape admitted for process definitions (#4000): `filter` `$eq`, sorted
/// by `sort`.
const fn admit(filter: Option<&'static str>, sort: &'static str, descending: bool) -> QueryShape {
    QueryShape {
        filter,
        sort: Some(sort),
        descending,
    }
}

/// The filter × sort shapes process definitions admit (#4000): every
/// unfiltered DESC sort, and each sort in both directions under a `$eq` on
/// a low-cardinality filter (`suspended`, `version`), where one value can
/// match most definitions. Each is served by an index in [`INDEXES`] with no
/// temp sort; the plan guard in `resources/mod.rs` pins it.
pub const PROCESS_DEFINITIONS_ADMITTED_SHAPES: &[QueryShape] = &[
    admit(None, "processDefinitionKey", true),
    admit(None, "processDefinitionId", true),
    admit(None, "version", true),
    admit(Some("suspended"), "processDefinitionKey", false),
    admit(Some("suspended"), "processDefinitionKey", true),
    admit(Some("suspended"), "processDefinitionId", false),
    admit(Some("suspended"), "processDefinitionId", true),
    admit(Some("suspended"), "version", false),
    admit(Some("suspended"), "version", true),
    admit(Some("version"), "processDefinitionKey", false),
    admit(Some("version"), "processDefinitionKey", true),
    admit(Some("version"), "processDefinitionId", false),
    admit(Some("version"), "processDefinitionId", true),
];

/// A shape admitted for process instances (#3999): `filter` `$eq`, sorted
/// by `sort` (`None`: the default key order).
const fn shape(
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

/// The filter × sort shapes process instances admit (#3999). Every
/// unfiltered sort is already page-bounded by the single-column sort
/// indexes; these add each common sort (`processDefinitionId`, `startDate`,
/// `processDefinitionVersion`) in both directions under a `$eq` on a
/// low-cardinality filter (`state`, `hasIncident`, `suspended`), where one
/// value can match most instances, plus the default and key orders under
/// `suspended`. Each is served by an index in [`INDEXES`] with no temp sort.
/// The rest — high-cardinality filters (`processDefinitionId`/`Key`,
/// `processDefinitionVersion`), which narrow the match set themselves, and
/// sorting by the boolean `hasIncident` under a filter — stay in the guard's
/// ratchet.
pub const PROCESS_INSTANCES_ADMITTED_SHAPES: &[QueryShape] = &[
    shape(Some("suspended"), None, false),
    shape(Some("suspended"), Some("processInstanceKey"), false),
    shape(Some("suspended"), Some("processInstanceKey"), true),
    shape(Some("state"), Some("processDefinitionId"), false),
    shape(Some("state"), Some("processDefinitionId"), true),
    shape(Some("state"), Some("startDate"), false),
    shape(Some("state"), Some("startDate"), true),
    shape(Some("state"), Some("processDefinitionVersion"), false),
    shape(Some("state"), Some("processDefinitionVersion"), true),
    shape(Some("hasIncident"), Some("processDefinitionId"), false),
    shape(Some("hasIncident"), Some("processDefinitionId"), true),
    shape(Some("hasIncident"), Some("startDate"), false),
    shape(Some("hasIncident"), Some("startDate"), true),
    shape(Some("hasIncident"), Some("processDefinitionVersion"), false),
    shape(Some("hasIncident"), Some("processDefinitionVersion"), true),
    shape(Some("suspended"), Some("processDefinitionId"), false),
    shape(Some("suspended"), Some("processDefinitionId"), true),
    shape(Some("suspended"), Some("startDate"), false),
    shape(Some("suspended"), Some("startDate"), true),
    shape(Some("suspended"), Some("processDefinitionVersion"), false),
    shape(Some("suspended"), Some("processDefinitionVersion"), true),
];

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[PROCESS_INSTANCES, PROCESS_DEFINITIONS];

/// Indexes the family's fields need; applied idempotently at store open.
/// Each pushed-down equality filter has an index leading with its column
/// and ending in the `(key < 0), key` default order, so a filtered default
/// page also reads `LIMIT` rows instead of sorting every match (the schema's
/// single-column `idx_process_instances_definition` /
/// `idx_process_instances_state` cannot order the page).
///
/// Every sort the layer can compile is served end to end by an index, so a
/// page reads `LIMIT` rows instead of sorting a whole equal-value group: the
/// layer orders by `<sort> <dir>, (key < 0) <key_dir>, key <key_dir>` (engine
/// keys are `u64` stored as `i64`). A sorted scan whose key tie-break runs
/// *with* the sort direction (ascending forward, descending backward) reads
/// the `(col, (key < 0), key)` index; one whose tie-break runs *against* it
/// (descending forward, ascending backward) reads the `(col DESC, …)` twin.
/// The unsorted default order reads `qx_*_unsigned_key`. Pinned by
/// `every_sort_and_page_direction_reads_an_index_without_sorting` in
/// `tests/query_process.rs`.
pub const INDEXES: &[IndexDecl] = &[
    IndexDecl {
        name: "qx_process_instances_unsigned_key",
        table: "process_instances",
        columns: &["(key < 0)", "key"],
        where_clause: None,
    },
    // Also serves the `processDefinitionId` filter (leading column).
    IndexDecl {
        name: "qx_process_instances_definition_id",
        table: "process_instances",
        columns: &["process_definition_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_definition_id_desc",
        table: "process_instances",
        columns: &["process_definition_id DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // `processDefinitionId = ?` ordered by `startDate`: the index drives the
    // scan in start order, so LIMIT stops it early.
    IndexDecl {
        name: "qx_process_instances_definition_id_start_date",
        table: "process_instances",
        columns: &["process_definition_id", "start_date_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_definition_id_start_date_desc",
        table: "process_instances",
        columns: &[
            "process_definition_id",
            "start_date_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // Also serves the `hasIncident` filter (leading column).
    IndexDecl {
        name: "qx_process_instances_has_incident",
        table: "process_instances",
        columns: &["has_incident", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident_desc",
        table: "process_instances",
        columns: &["has_incident DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // REST `ACTIVE` / `SUSPENDED`: `state = 0 AND suspended = ?`.
    IndexDecl {
        name: "qx_process_instances_suspended_state_unsigned_key",
        table: "process_instances",
        columns: &[
            "(suspended_date_ms IS NOT NULL)",
            "state",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_state_unsigned_key",
        table: "process_instances",
        columns: &["state", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_definition_key_unsigned_key",
        table: "process_instances",
        columns: &["process_definition_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_start_date",
        table: "process_instances",
        columns: &["start_date_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_start_date_desc",
        table: "process_instances",
        columns: &["start_date_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // Also serves the `processDefinitionVersion` filter (leading column).
    IndexDecl {
        name: "qx_process_instances_version",
        table: "process_instances",
        columns: &["version", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_version_desc",
        table: "process_instances",
        columns: &["version DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // `PROCESS_INSTANCES_ADMITTED_SHAPES` (#3999): a low-cardinality `$eq`
    // filter (`state`, `hasIncident`, `suspended`) followed by the sort
    // column, ascending and descending, with ties by the ascending unsigned
    // key. `suspended` also gets the bare key order.
    IndexDecl {
        name: "qx_process_instances_suspended_unsigned_key",
        table: "process_instances",
        columns: &["(suspended_date_ms IS NOT NULL)", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_state_definition_id",
        table: "process_instances",
        columns: &["state", "process_definition_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_state_definition_id_desc",
        table: "process_instances",
        columns: &["state", "process_definition_id DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_state_start_date",
        table: "process_instances",
        columns: &["state", "start_date_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_state_start_date_desc",
        table: "process_instances",
        columns: &["state", "start_date_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_state_version",
        table: "process_instances",
        columns: &["state", "version", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_state_version_desc",
        table: "process_instances",
        columns: &["state", "version DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident_definition_id",
        table: "process_instances",
        columns: &["has_incident", "process_definition_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident_definition_id_desc",
        table: "process_instances",
        columns: &[
            "has_incident",
            "process_definition_id DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident_start_date",
        table: "process_instances",
        columns: &["has_incident", "start_date_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident_start_date_desc",
        table: "process_instances",
        columns: &["has_incident", "start_date_ms DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident_version",
        table: "process_instances",
        columns: &["has_incident", "version", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_has_incident_version_desc",
        table: "process_instances",
        columns: &["has_incident", "version DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_suspended_definition_id",
        table: "process_instances",
        columns: &[
            "(suspended_date_ms IS NOT NULL)",
            "process_definition_id",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_suspended_definition_id_desc",
        table: "process_instances",
        columns: &[
            "(suspended_date_ms IS NOT NULL)",
            "process_definition_id DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_suspended_start_date",
        table: "process_instances",
        columns: &[
            "(suspended_date_ms IS NOT NULL)",
            "start_date_ms",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_suspended_start_date_desc",
        table: "process_instances",
        columns: &[
            "(suspended_date_ms IS NOT NULL)",
            "start_date_ms DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_suspended_version",
        table: "process_instances",
        columns: &[
            "(suspended_date_ms IS NOT NULL)",
            "version",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_instances_suspended_version_desc",
        table: "process_instances",
        columns: &[
            "(suspended_date_ms IS NOT NULL)",
            "version DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_unsigned_key",
        table: "process_definitions",
        columns: &["(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_suspended_unsigned_key",
        table: "process_definitions",
        columns: &["suspended", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_process_id",
        table: "process_definitions",
        columns: &["process_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_process_id_desc",
        table: "process_definitions",
        columns: &["process_id DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    // #4236: the projected `is_latest` flag, alone and leading each pair it
    // is filtered with, so `isLatestVersion` reads only matching rows.
    IndexDecl {
        name: "qx_process_definitions_is_latest",
        table: "process_definitions",
        columns: &["is_latest", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_is_latest_process_id",
        table: "process_definitions",
        columns: &["is_latest", "process_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_is_latest_version",
        table: "process_definitions",
        columns: &["is_latest", "version", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_is_latest_suspended",
        table: "process_definitions",
        columns: &["is_latest", "suspended", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_version",
        table: "process_definitions",
        columns: &["version", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_version_desc",
        table: "process_definitions",
        columns: &["version DESC", "(key < 0)", "key"],
        where_clause: None,
    }, // `ADMITTED_SHAPES` (#4000): a low-cardinality `$eq` filter
    // (`suspended`, `version`) followed by the sort column, ascending and
    // descending, with ties by the ascending unsigned key.
    IndexDecl {
        name: "qx_process_definitions_suspended_process_id",
        table: "process_definitions",
        columns: &["suspended", "process_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_suspended_process_id_desc",
        table: "process_definitions",
        columns: &["suspended", "process_id DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_suspended_version",
        table: "process_definitions",
        columns: &["suspended", "version", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_suspended_version_desc",
        table: "process_definitions",
        columns: &["suspended", "version DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_version_process_id",
        table: "process_definitions",
        columns: &["version", "process_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_process_definitions_version_process_id_desc",
        table: "process_definitions",
        columns: &["version", "process_id DESC", "(key < 0)", "key"],
        where_clause: None,
    },
];

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] = &[
    ("process_instances", PROCESS_INSTANCES_ADMITTED_SHAPES),
    ("process_definitions", PROCESS_DEFINITIONS_ADMITTED_SHAPES),
];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[
    (
        "process_instances",
        22,
        "https://github.com/nanobpm/nano-bpm/issues/3999",
    ),
    (
        "process_definitions",
        2,
        "https://github.com/nanobpm/nano-bpm/issues/4000",
    ),
];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "process_instances",
    8,
    "https://github.com/nanobpm/nano-bpm/issues/4182",
)];
