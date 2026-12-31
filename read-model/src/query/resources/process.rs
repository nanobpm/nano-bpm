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
use crate::query::{
    ColumnType, ExprSeed, FieldDecl, FieldSeed, IndexDecl, LiteralGuard, MixedArms, Op,
    ResourceDecl,
};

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

/// The live instances: stored state 0, which REST splits into `ACTIVE` and
/// `SUSPENDED`. A filter on it reads [`LIVE_WHERE`]'s partial index (#4182).
pub const LIVE_GUARD: LiteralGuard = LiteralGuard {
    seeks_both_sides: false,
    field: "state",
    values: &[0],
    mixed: MixedArms::Whole,
    sole: false,
};

/// REST `COMPLETED`: the filter reads [`COMPLETED_WHERE`]'s index.
pub const COMPLETED_GUARD: LiteralGuard = LiteralGuard {
    seeks_both_sides: false,
    field: "state",
    values: &[1],
    mixed: MixedArms::Whole,
    sole: false,
};

/// REST `TERMINATED` (terminated and terminating): [`TERMINATED_WHERE`].
pub const TERMINATED_GUARD: LiteralGuard = LiteralGuard {
    seeks_both_sides: false,
    field: "state",
    values: &[2, 3],
    mixed: MixedArms::Whole,
    sole: false,
};

/// Exactly `LIVE_GUARD.sql("state")` (pinned by a test).
pub const LIVE_WHERE: &str = "state IN (0)";

/// Exactly `COMPLETED_GUARD.sql("state")` (pinned by a test).
pub const COMPLETED_WHERE: &str = "state IN (1)";

/// Exactly `TERMINATED_GUARD.sql("state")` (pinned by a test).
pub const TERMINATED_WHERE: &str = "state IN (2, 3)";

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
    prefix_guards: &[],
    seeds: &[FieldSeed {
        field: "suspended",
        seed: ExprSeed::NotNull {
            column: "suspended_date_ms",
        },
    }],
    guards: &[LIVE_GUARD, COMPLETED_GUARD, TERMINATED_GUARD],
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
    prefix_guards: &[],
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
/// single-column `idx_process_instances_state` cannot order the page).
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
    // `processDefinitionKey` with a REST state (#4182), as disjoint partial
    // indexes, so a row costs one entry. `ACTIVE` / `SUSPENDED` is
    // `state = 0 AND suspended = ?`; `TERMINATED` is two codes, so its index
    // leaves `state` after the key to keep the page in key order.
    IndexDecl {
        name: "qx_process_instances_definition_key_live",
        table: "process_instances",
        columns: &[
            "process_definition_key",
            "state",
            "(suspended_date_ms IS NOT NULL)",
            "(key < 0)",
            "key",
        ],
        where_clause: Some(LIVE_WHERE),
    },
    IndexDecl {
        name: "qx_process_instances_definition_key_completed",
        table: "process_instances",
        columns: &["process_definition_key", "state", "(key < 0)", "key"],
        where_clause: Some(COMPLETED_WHERE),
    },
    IndexDecl {
        name: "qx_process_instances_definition_key_terminated",
        table: "process_instances",
        columns: &["process_definition_key", "(key < 0)", "key", "state"],
        where_clause: Some(TERMINATED_WHERE),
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
///
/// #4182 serves `processDefinitionKey` with every REST `state`. The pair
/// still counts here, because a bare `state = 0` (active or suspended) grows:
/// no REST filter compiles to it without `suspended`, which the server test
/// `definition_and_state_searches_do_not_scale_with_other_states` measures.
/// `processDefinitionId` with `state` was flat. Accepted as residual cost:
/// `processDefinitionKey` with `suspended` or `hasIncident` and either flag
/// with `state` or the other (the live or incident-carrying rows), and a
/// definition's id, key and version with each other (one implies the rest).
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "process_instances",
    8,
    "https://github.com/nanobpm/nano-bpm/issues/4182",
)];

/// This family's entries of the `$eq` × range cost ratchet (#4577); see
/// [`Family::eq_range_cost_ratchet`](super::Family::eq_range_cost_ratchet).
pub const EQ_RANGE_COST_RATCHET: &[(&str, usize, &str)] = &[];

/// Bound on `?` parameters per keyed process-id fetch statement.
const PROCESS_ID_CHUNK: usize = 500;

/// Every deployed version of the process ids in `process_ids` on this shard
/// (with `is_latest`), read through `idx_process_definitions_id_version` in
/// bounded chunks. Unknown ids contribute nothing; duplicates are read once.
pub fn process_definitions_by_process_ids(
    conn: &rusqlite::Connection,
    process_ids: &[String],
) -> Result<Vec<crate::ProcessDefinitionRow>, crate::query::ReadModelError> {
    let mut ids = process_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    let mut out = Vec::new();
    for chunk in ids.chunks(PROCESS_ID_CHUNK) {
        let marks = vec!["?"; chunk.len()].join(", ");
        let mut stmt = conn.prepare(&format!(
            "{} WHERE pd.process_id IN ({marks})",
            crate::store::PROCESS_DEFINITION_SELECT_SQL
        ))?;
        for row in stmt.query_map(
            rusqlite::params_from_iter(chunk.iter()),
            crate::store::map_process_definition,
        )? {
            out.push(row?);
        }
    }
    Ok(out)
}

/// At most `cap` deployed definitions on this shard (with `is_latest`), in
/// key order, read as one bounded `LIMIT` statement over the primary key. The
/// unrestricted definition search fallback asks for `cap + 1` rows to learn
/// whether the table fits its window without materialising it (#4325).
pub fn process_definitions_window(
    conn: &rusqlite::Connection,
    cap: usize,
) -> Result<Vec<crate::ProcessDefinitionRow>, crate::query::ReadModelError> {
    let limit = i64::try_from(cap).unwrap_or(i64::MAX);
    let mut stmt = conn.prepare(&format!(
        "{} ORDER BY pd.key LIMIT ?1",
        crate::store::PROCESS_DEFINITION_SELECT_SQL
    ))?;
    let mut out = Vec::new();
    for row in stmt.query_map([limit], crate::store::map_process_definition)? {
        out.push(row?);
    }
    Ok(out)
}

/// One process id's deployed versions, summarised: the latest version's key,
/// version and name, and how many versions are deployed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessDefinitionGroupRow {
    pub process_id: String,
    pub latest_key: u64,
    pub latest_version: i32,
    pub latest_name: Option<String>,
    pub version_count: u64,
}

/// One summary row per deployed process id on this shard, ordered by
/// `process_id` (binary collation). The grouping, count and latest-version
/// lookup run in SQL over `idx_process_definitions_id_version`, so no
/// definition row is materialised.
pub fn process_definition_groups(
    conn: &rusqlite::Connection,
) -> Result<Vec<ProcessDefinitionGroupRow>, crate::query::ReadModelError> {
    let mut stmt = conn.prepare(
        "SELECT g.process_id, pd.key, pd.version, pd.name, g.n \
         FROM (SELECT process_id, COUNT(*) AS n, MAX(version) AS v \
               FROM process_definitions GROUP BY process_id) g \
         JOIN process_definitions pd \
           ON pd.process_id = g.process_id AND pd.version = g.v \
         ORDER BY g.process_id",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(ProcessDefinitionGroupRow {
            process_id: r.get(0)?,
            latest_key: r.get::<_, i64>(1)? as u64,
            latest_version: r.get(2)?,
            latest_name: r.get(3)?,
            version_count: u64::try_from(r.get::<_, i64>(4)?).unwrap_or(0),
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

/// Every `(process_id, key)` pair, key columns only (no XML or model), for
/// counting distinct versions across definition shards whose version sets are
/// not nested (a deletion on one shard while another lags, #4326 review).
pub fn process_definition_id_keys(
    conn: &rusqlite::Connection,
) -> Result<Vec<(String, u64)>, crate::query::ReadModelError> {
    let mut stmt = conn.prepare("SELECT process_id, key FROM process_definitions")?;
    let rows = stmt.query_map([], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64))
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

#[cfg(test)]
mod definition_reads_tests {
    use super::*;
    use crate::ReadStore;

    /// `p0` v1..v3, `p1` v1..v2, `Ä` v1, named per version.
    fn seed(c: &rusqlite::Connection) -> Result<(), crate::query::ReadModelError> {
        let rows: &[(i64, &str, i64)] = &[
            (10, "p0", 1),
            (11, "p1", 1),
            (12, "p0", 2),
            (13, "Ä", 1),
            (14, "p1", 2),
            (15, "p0", 3),
        ];
        for (key, id, version) in rows {
            c.execute(
                "INSERT INTO process_definitions (key, process_id, version, name) \
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![key, id, version, format!("{id} v{version}")],
            )?;
        }
        Ok(())
    }

    #[test]
    fn window_reads_at_most_cap_rows_in_key_order_with_is_latest() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c)?;
                let all = process_definitions_window(c, 100)?;
                let keys: Vec<u64> = all.iter().map(|r| r.key).collect();
                assert_eq!(keys, vec![10, 11, 12, 13, 14, 15]);
                let latest: Vec<u64> = all.iter().filter(|r| r.is_latest).map(|r| r.key).collect();
                assert_eq!(latest, vec![13, 14, 15]);
                let capped = process_definitions_window(c, 4)?;
                assert_eq!(
                    capped.iter().map(|r| r.key).collect::<Vec<_>>(),
                    vec![10, 11, 12, 13]
                );
                assert!(process_definitions_window(c, 0)?.is_empty());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn by_process_ids_returns_every_version_of_only_the_requested_ids() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c)?;
                let ids = vec!["p0".to_string(), "missing".to_string(), "p0".to_string()];
                let mut got = process_definitions_by_process_ids(c, &ids)?;
                got.sort_by_key(|d| d.key);
                let keys: Vec<(u64, bool)> = got.iter().map(|d| (d.key, d.is_latest)).collect();
                assert_eq!(keys, [(10, false), (12, false), (15, true)]);
                assert!(process_definitions_by_process_ids(c, &[])?.is_empty());
                // PROCESS_ID_CHUNK + 1 distinct ids that sort as `p0`, the
                // fillers, then `p1`: `p0` lands in the first chunk and `p1`
                // alone in the second, so both chunks must contribute.
                let mut many = vec!["p0".to_string()];
                many.extend((0..PROCESS_ID_CHUNK - 1).map(|i| format!("p0-filler-{i:03}")));
                many.push("p1".to_string());
                assert_eq!(many.len(), PROCESS_ID_CHUNK + 1);
                let mut sorted = many.clone();
                sorted.sort_unstable();
                assert_eq!(sorted, many);
                let mut got = process_definitions_by_process_ids(c, &many)?;
                got.sort_by_key(|d| d.key);
                let keys: Vec<u64> = got.iter().map(|d| d.key).collect();
                assert_eq!(keys, [10, 11, 12, 14, 15]);
                let plan = crate::query::read::explain(
                    c,
                    "SELECT key FROM process_definitions WHERE process_id IN (?)",
                    &[crate::query::Value::Text("p0".into())],
                )?;
                assert!(
                    !crate::query::testing::plan_scans(&plan, "process_definitions"),
                    "process-id read must be keyed: {plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn groups_summarise_each_process_id_like_the_full_listing() {
        let store = ReadStore::open(None).unwrap();
        store
            .with_read_conn(|c| {
                seed(c)?;
                Ok(())
            })
            .unwrap();
        let all = store.process_definitions();
        // Reference: the fold the console listing did over every row.
        let mut want: std::collections::BTreeMap<String, ProcessDefinitionGroupRow> =
            std::collections::BTreeMap::new();
        for r in &all {
            let g = want
                .entry(r.process_id.clone())
                .or_insert_with(|| ProcessDefinitionGroupRow {
                    process_id: r.process_id.clone(),
                    latest_key: r.key,
                    latest_version: r.version,
                    latest_name: r.name.clone(),
                    version_count: 0,
                });
            g.version_count += 1;
            if r.version > g.latest_version {
                g.latest_version = r.version;
                g.latest_key = r.key;
                g.latest_name = r.name.clone();
            }
        }
        let got = store.with_read_conn(process_definition_groups).unwrap();
        assert_eq!(got, want.into_values().collect::<Vec<_>>());
    }

    /// The partial indexes carry their guard's literal term (else SQLite never
    /// uses them), and the guards partition the stored states.
    #[test]
    fn state_guards_partition_the_states() {
        use nanobpmn_engine_core::ProcessInstanceState as S;
        let column = PROCESS_INSTANCES.field("state").unwrap().column;
        assert_eq!(LIVE_WHERE, LIVE_GUARD.sql(column));
        assert_eq!(COMPLETED_WHERE, COMPLETED_GUARD.sql(column));
        assert_eq!(TERMINATED_WHERE, TERMINATED_GUARD.sql(column));
        for state in [
            S::Active,
            S::Suspended,
            S::Completed,
            S::Terminated,
            S::Terminating,
        ] {
            let code = crate::store::instance_state_code(state);
            let guards = PROCESS_INSTANCES.guards.iter();
            let holding = guards.filter(|g| g.values.contains(&code)).count();
            assert_eq!(holding, 1, "{state:?}");
        }
    }
}
