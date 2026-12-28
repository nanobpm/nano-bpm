//! `decisions` family declarations (ADR 0073, seam (b)).
//!
//! Declares the searchable decision resources (fields, operators,
//! sortability) and, next to them, the indexes that serve every declared
//! filter, so a filter is an index seek and never a table scan.
//!
//! Each resource has a unique integer key for the layer's keyset
//! tie-breaker: `decision_key`, `drg_key` and, for decision instances (whose
//! natural identity is the TEXT `eval_instance_key`), the store-minted
//! `decision_instance_key` (#3871).

use crate::query::testing::QueryShape;
use crate::query::{ColumnType, FieldDecl, IndexDecl, Op, ResourceDecl};

/// Equality-family operators of a key column.
const EQ_OPS: &[Op] = &[Op::Eq, Op::Neq, Op::In, Op::NotIn];
/// Equality plus range operators (ordered integer columns).
const ORD_OPS: &[Op] = &[
    Op::Eq,
    Op::Neq,
    Op::In,
    Op::NotIn,
    Op::Gt,
    Op::Gte,
    Op::Lt,
    Op::Lte,
];
/// Text columns additionally accept wildcard `$like`, which the layer
/// evaluates as a residual over index-narrowed candidates.
const TEXT_OPS: &[Op] = &[Op::Eq, Op::Neq, Op::In, Op::NotIn, Op::Like];

const fn field(
    name: &'static str,
    column: &'static str,
    ty: ColumnType,
    ops: &'static [Op],
) -> FieldDecl {
    FieldDecl {
        name,
        column,
        ty,
        ops,
        sortable: true,
    }
}

/// `POST /decision-definitions/search`: one row per decision id (the latest
/// version), keyed by `decision_key`.
pub const DECISION_DEFINITIONS: ResourceDecl = ResourceDecl {
    name: "decision_definitions",
    table: "decision_definitions",
    key_column: "decision_key",
    identity: &[],
    fields: &[
        field(
            "decisionDefinitionKey",
            "decision_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        field(
            "decisionDefinitionId",
            "decision_id",
            ColumnType::Text,
            TEXT_OPS,
        ),
        field("name", "name", ColumnType::Text, TEXT_OPS),
        field("version", "version", ColumnType::Integer, ORD_OPS),
        field(
            "decisionRequirementsKey",
            "decision_requirements_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        field(
            "decisionRequirementsId",
            "decision_requirements_id",
            ColumnType::Text,
            TEXT_OPS,
        ),
        field(
            "decisionRequirementsName",
            "decision_requirements_name",
            ColumnType::Text,
            TEXT_OPS,
        ),
        field(
            "decisionRequirementsVersion",
            "decision_requirements_version",
            ColumnType::Integer,
            ORD_OPS,
        ),
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// `POST /decision-requirements/search`: one row per DRG id (the latest
/// version), keyed by `drg_key`.
pub const DECISION_REQUIREMENTS: ResourceDecl = ResourceDecl {
    name: "decision_requirements",
    table: "decision_requirements",
    key_column: "drg_key",
    identity: &[],
    fields: &[
        field(
            "decisionRequirementsKey",
            "drg_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        field(
            "decisionRequirementsId",
            "drg_id",
            ColumnType::Text,
            TEXT_OPS,
        ),
        field(
            "decisionRequirementsName",
            "name",
            ColumnType::Text,
            TEXT_OPS,
        ),
        field("version", "version", ColumnType::Integer, ORD_OPS),
        field("resourceName", "resource_name", ColumnType::Text, TEXT_OPS),
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// A decision-instance field: filterable, never a layer sort key. The
/// handler serves only the default (key) order through the layer; a
/// requested sort takes the in-memory path (#3871).
const fn di_field(
    name: &'static str,
    column: &'static str,
    ty: ColumnType,
    ops: &'static [Op],
) -> FieldDecl {
    FieldDecl {
        name,
        column,
        ty,
        ops,
        sortable: false,
    }
}

/// `POST /decision-instances/search`: one row per evaluated decision, keyed
/// by the store-minted `decision_instance_key` (#3871). The default order is
/// that key: projection order, `(decision_evaluation_key, idx)` within an
/// evaluation.
pub const DECISION_INSTANCES: ResourceDecl = ResourceDecl {
    name: "decision_instances",
    table: "decision_instances",
    key_column: "decision_instance_key",
    identity: &[],
    fields: &[
        di_field(
            "decisionInstanceKey",
            "decision_instance_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        di_field(
            "decisionEvaluationInstanceKey",
            "eval_instance_key",
            ColumnType::Text,
            EQ_OPS,
        ),
        di_field(
            "decisionEvaluationKey",
            "decision_evaluation_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        di_field("state", "state", ColumnType::Text, TEXT_OPS),
        di_field(
            "evaluationFailure",
            "evaluation_failure",
            ColumnType::Text,
            TEXT_OPS,
        ),
        di_field(
            "evaluationDate",
            "evaluation_date_ms",
            ColumnType::Integer,
            ORD_OPS,
        ),
        di_field(
            "decisionDefinitionId",
            "decision_id",
            ColumnType::Text,
            TEXT_OPS,
        ),
        di_field(
            "decisionDefinitionName",
            "decision_name",
            ColumnType::Text,
            TEXT_OPS,
        ),
        di_field(
            "decisionDefinitionVersion",
            "version",
            ColumnType::Integer,
            ORD_OPS,
        ),
        di_field(
            "decisionDefinitionType",
            "decision_type",
            ColumnType::Text,
            TEXT_OPS,
        ),
        di_field("tenantId", "tenant_id", ColumnType::Text, TEXT_OPS),
        di_field(
            "decisionDefinitionKey",
            "decision_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        di_field(
            "rootDecisionDefinitionKey",
            "root_decision_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        di_field(
            "decisionRequirementsKey",
            "decision_requirements_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        // Stored as the decimal string (empty when not colocated).
        di_field(
            "processDefinitionKey",
            "process_definition_key",
            ColumnType::Text,
            EQ_OPS,
        ),
        di_field(
            "processInstanceKey",
            "instance_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        di_field(
            "elementInstanceKey",
            "element_instance_key",
            ColumnType::Key,
            EQ_OPS,
        ),
        di_field("businessId", "business_id", ColumnType::Text, TEXT_OPS),
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[
    DECISION_DEFINITIONS,
    DECISION_REQUIREMENTS,
    DECISION_INSTANCES,
];

/// A shape admitted for decision definitions (#3997) and requirements (#3998): `filter` `$eq`, sorted
/// by `sort` in one direction.
const fn admit(filter: Option<&'static str>, sort: &'static str, descending: bool) -> QueryShape {
    QueryShape {
        filter,
        sort: Some(sort),
        descending,
    }
}

/// The filter × sort shapes decision definitions admit (#3997): every
/// sortable field in both directions with no filter, and `name` /
/// `decisionDefinitionId` in both directions under a `$eq` on a
/// low-cardinality filter (`version`, `decisionRequirementsVersion`), where
/// one value can match most rows. Each is served by an index in [`INDEXES`]
/// with no temp sort; the plan guard in `resources/mod.rs` pins it. Shapes
/// on high-cardinality filters (a key, id or name) match few rows and stay
/// in the guard's ratchet.
pub const DEFINITION_ADMITTED_SHAPES: &[QueryShape] = &[
    admit(None, "decisionDefinitionKey", false),
    admit(None, "decisionDefinitionKey", true),
    admit(None, "decisionDefinitionId", false),
    admit(None, "decisionDefinitionId", true),
    admit(None, "name", false),
    admit(None, "name", true),
    admit(None, "version", false),
    admit(None, "version", true),
    admit(None, "decisionRequirementsKey", false),
    admit(None, "decisionRequirementsKey", true),
    admit(None, "decisionRequirementsId", false),
    admit(None, "decisionRequirementsId", true),
    admit(None, "decisionRequirementsName", false),
    admit(None, "decisionRequirementsName", true),
    admit(None, "decisionRequirementsVersion", false),
    admit(None, "decisionRequirementsVersion", true),
    admit(Some("version"), "name", false),
    admit(Some("version"), "name", true),
    admit(Some("version"), "decisionDefinitionId", false),
    admit(Some("version"), "decisionDefinitionId", true),
    admit(Some("decisionRequirementsVersion"), "name", false),
    admit(Some("decisionRequirementsVersion"), "name", true),
    admit(
        Some("decisionRequirementsVersion"),
        "decisionDefinitionId",
        false,
    ),
    admit(
        Some("decisionRequirementsVersion"),
        "decisionDefinitionId",
        true,
    ),
];

const fn idx(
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

const DD: &str = "decision_definitions";
const DI: &str = "decision_instances";

/// A decision-instance index on `lead` followed by the unsigned key order
/// the compiler breaks ties by, so a filtered default page is one index
/// range walk with no temporary sort (#3871).
macro_rules! di_index {
    ($name:literal $(, $lead:literal)*) => {
        idx(
            $name,
            DI,
            &[$($lead,)* "(decision_instance_key < 0)", "decision_instance_key"],
        )
    };
}
const DR: &str = "decision_requirements";

/// The filter × sort shapes decision requirements admit beyond the ones the
/// single-column indexes already serve (#3998): the unfiltered id sort in
/// both directions and the unfiltered DESC sorts, plus each sort in both
/// directions under a `$eq` on a low-cardinality filter (`version`,
/// `resourceName`), where one value can match most rows. Each is served by
/// an index in `INDEXES` with no temp sort; the plan guard in
/// `resources/mod.rs` pins it. Key filters match at most one row, name
/// filters few, and a sort by the key itself repeats the key-order
/// tie-breaker (which no index can serve without a temp sort): those
/// shapes stay in the guard's ratchet.
pub const REQUIREMENTS_ADMITTED_SHAPES: &[QueryShape] = &[
    admit(None, "decisionRequirementsId", false),
    admit(None, "decisionRequirementsId", true),
    admit(None, "decisionRequirementsName", true),
    admit(None, "version", true),
    admit(None, "resourceName", true),
    admit(Some("version"), "decisionRequirementsId", false),
    admit(Some("version"), "decisionRequirementsId", true),
    admit(Some("version"), "decisionRequirementsName", false),
    admit(Some("version"), "decisionRequirementsName", true),
    admit(Some("version"), "resourceName", false),
    admit(Some("version"), "resourceName", true),
    admit(Some("resourceName"), "decisionRequirementsId", false),
    admit(Some("resourceName"), "decisionRequirementsId", true),
    admit(Some("resourceName"), "decisionRequirementsName", false),
    admit(Some("resourceName"), "decisionRequirementsName", true),
    admit(Some("resourceName"), "version", false),
    admit(Some("resourceName"), "version", true),
];

/// A decision-requirements index on the `lead` columns followed by the
/// ascending unsigned key the compiler breaks ties by (the `row_order`
/// contract). A `DESC` lead lets a DESC page walk the index forwards and a
/// DESC `searchBefore` walk it backwards, both without a temp sort (#3998).
macro_rules! drg_index {
    ($name:literal, $($lead:literal),+) => {
        idx($name, DR, &[$($lead,)+ "(drg_key < 0)", "drg_key"])
    };
}

/// Indexes the family's fields need; applied idempotently at store open.
/// Each ends in the compiler's unsigned key order `((key < 0), key)`, so a
/// filtered or unfiltered default page is one index range walk with no
/// temporary sort; the plain key indexes serve point reads. The id columns are the tables' TEXT primary keys, already
/// served by SQLite's unique autoindex.
///
/// The `decision_definitions` sort indexes serve [`DEFINITION_ADMITTED_SHAPES`] (#3997):
/// a DESC sort column is followed by the ascending unsigned key the compiler
/// breaks ties by (the `row_order` contract), so a page walks the index
/// forwards and a `searchBefore` walks it backwards, both without a temp sort.
/// A sort on the key itself repeats the key order because the compiler's
/// `ORDER BY` names it twice (sort, then tie-breaker).
pub const INDEXES: &[IndexDecl] = &[
    idx("qx_decision_definitions_key", DD, &["decision_key"]),
    idx(
        "qx_decision_definitions_key_order",
        DD,
        &["(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_name",
        DD,
        &["name", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_version",
        DD,
        &["version", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_drg_key",
        DD,
        &[
            "decision_requirements_key",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_id",
        DD,
        &[
            "decision_requirements_id",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_name",
        DD,
        &[
            "decision_requirements_name",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_version",
        DD,
        &[
            "decision_requirements_version",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_id_sort",
        DD,
        &["decision_id", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_id_desc",
        DD,
        &["decision_id DESC", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_key_sort",
        DD,
        &[
            "(decision_key < 0)",
            "decision_key",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_key_desc",
        DD,
        &[
            "(decision_key < 0) DESC",
            "decision_key DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_key_sort",
        DD,
        &[
            "(decision_requirements_key < 0)",
            "decision_requirements_key",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_key_desc",
        DD,
        &[
            "(decision_requirements_key < 0) DESC",
            "decision_requirements_key DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_name_desc",
        DD,
        &["name DESC", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_version_desc",
        DD,
        &["version DESC", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_drg_id_desc",
        DD,
        &[
            "decision_requirements_id DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_name_desc",
        DD,
        &[
            "decision_requirements_name DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_version_desc",
        DD,
        &[
            "decision_requirements_version DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_version_name",
        DD,
        &["version", "name", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_version_name_desc",
        DD,
        &["version", "name DESC", "(decision_key < 0)", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_version_id",
        DD,
        &[
            "version",
            "decision_id",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_version_id_desc",
        DD,
        &[
            "version",
            "decision_id DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_version_name",
        DD,
        &[
            "decision_requirements_version",
            "name",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_version_name_desc",
        DD,
        &[
            "decision_requirements_version",
            "name DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_version_id",
        DD,
        &[
            "decision_requirements_version",
            "decision_id",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx(
        "qx_decision_definitions_drg_version_id_desc",
        DD,
        &[
            "decision_requirements_version",
            "decision_id DESC",
            "(decision_key < 0)",
            "decision_key",
        ],
    ),
    idx("qx_decision_requirements_key", DR, &["drg_key"]),
    idx(
        "qx_decision_requirements_key_order",
        DR,
        &["(drg_key < 0)", "drg_key"],
    ),
    idx(
        "qx_decision_requirements_name",
        DR,
        &["name", "(drg_key < 0)", "drg_key"],
    ),
    idx(
        "qx_decision_requirements_version",
        DR,
        &["version", "(drg_key < 0)", "drg_key"],
    ),
    idx(
        "qx_decision_requirements_resource",
        DR,
        &["resource_name", "(drg_key < 0)", "drg_key"],
    ),
    // `REQUIREMENTS_ADMITTED_SHAPES` (#3998).
    drg_index!("qx_decision_requirements_id", "drg_id"),
    drg_index!("qx_decision_requirements_id_desc", "drg_id DESC"),
    drg_index!("qx_decision_requirements_name_desc", "name DESC"),
    drg_index!("qx_decision_requirements_version_desc", "version DESC"),
    drg_index!(
        "qx_decision_requirements_resource_desc",
        "resource_name DESC"
    ),
    drg_index!("qx_decision_requirements_version_id", "version", "drg_id"),
    drg_index!(
        "qx_decision_requirements_version_id_desc",
        "version",
        "drg_id DESC"
    ),
    drg_index!("qx_decision_requirements_version_name", "version", "name"),
    drg_index!(
        "qx_decision_requirements_version_name_desc",
        "version",
        "name DESC"
    ),
    drg_index!(
        "qx_decision_requirements_version_resource",
        "version",
        "resource_name"
    ),
    drg_index!(
        "qx_decision_requirements_version_resource_desc",
        "version",
        "resource_name DESC"
    ),
    drg_index!(
        "qx_decision_requirements_resource_id",
        "resource_name",
        "drg_id"
    ),
    drg_index!(
        "qx_decision_requirements_resource_id_desc",
        "resource_name",
        "drg_id DESC"
    ),
    drg_index!(
        "qx_decision_requirements_resource_name",
        "resource_name",
        "name"
    ),
    drg_index!(
        "qx_decision_requirements_resource_name_desc",
        "resource_name",
        "name DESC"
    ),
    drg_index!(
        "qx_decision_requirements_resource_version",
        "resource_name",
        "version"
    ),
    drg_index!(
        "qx_decision_requirements_resource_version_desc",
        "resource_name",
        "version DESC"
    ),
    // `decision_instances` (#3871): the point read and minting `MAX` of the
    // key, the unfiltered key order, and one per filter column. Not
    // `UNIQUE`: the terminal archive shares these indexes and its
    // `INSERT OR REPLACE` capture would delete a colliding archived row; the
    // live table's keys are unique by construction (minted past the max).
    // Leading with the bare key serves `MAX` and a key `$eq`; the trailing
    // sign term lets that `$eq` page skip the tie-breaker sort.
    idx(
        "qx_decision_instances_key",
        DI,
        &["decision_instance_key", "(decision_instance_key < 0)"],
    ),
    di_index!("qx_decision_instances_key_order"),
    di_index!("qx_decision_instances_eval_instance", "eval_instance_key"),
    di_index!(
        "qx_decision_instances_evaluation",
        "decision_evaluation_key"
    ),
    di_index!("qx_decision_instances_state", "state"),
    di_index!("qx_decision_instances_failure", "evaluation_failure"),
    di_index!("qx_decision_instances_date", "evaluation_date_ms"),
    di_index!("qx_decision_instances_decision_id", "decision_id"),
    di_index!("qx_decision_instances_decision_name", "decision_name"),
    di_index!("qx_decision_instances_version", "version"),
    di_index!("qx_decision_instances_type", "decision_type"),
    di_index!("qx_decision_instances_tenant", "tenant_id"),
    di_index!("qx_decision_instances_decision_key", "decision_key"),
    di_index!("qx_decision_instances_root", "root_decision_key"),
    di_index!("qx_decision_instances_drg_key", "decision_requirements_key"),
    di_index!("qx_decision_instances_definition", "process_definition_key"),
    di_index!("qx_decision_instances_instance", "instance_key"),
    di_index!("qx_decision_instances_element", "element_instance_key"),
    di_index!("qx_decision_instances_business_id", "business_id"),
    // A `$eq` plus an `evaluationDate` range (#4657): "this instance's /
    // this decision's / this state's evaluations since T" seeks its
    // matches instead of walking every evaluation of the `$eq` value.
    di_index!(
        "qx_decision_instances_instance_date",
        "instance_key",
        "evaluation_date_ms"
    ),
    di_index!(
        "qx_decision_instances_decision_key_date",
        "decision_key",
        "evaluation_date_ms"
    ),
    di_index!(
        "qx_decision_instances_decision_id_date",
        "decision_id",
        "evaluation_date_ms"
    ),
    di_index!(
        "qx_decision_instances_state_date",
        "state",
        "evaluation_date_ms"
    ),
];

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] = &[
    ("decision_definitions", DEFINITION_ADMITTED_SHAPES),
    ("decision_requirements", REQUIREMENTS_ADMITTED_SHAPES),
];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[
    (
        "decision_definitions",
        95,
        "https://github.com/nanobpm/nano-bpm/issues/3997",
    ),
    (
        "decision_requirements",
        25,
        "https://github.com/nanobpm/nano-bpm/issues/3998",
    ),
];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionDefinitionKey Neq",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionDefinitionKey NotIn",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionDefinitionId Neq",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionDefinitionId NotIn",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter name Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter name NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter version Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter version NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsId Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsId NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsName Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsName NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsVersion Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsVersion NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsKey Neq",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsKey NotIn",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsId Neq",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsId NotIn",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsName Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsName NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter version Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter version NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter resourceName Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter resourceName NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionDefinitionId Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter name Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsId Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_definitions",
        shape: "filter decisionRequirementsName Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsId Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter decisionRequirementsName Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_requirements",
        shape: "filter resourceName Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionInstanceKey Neq",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionInstanceKey NotIn",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionEvaluationInstanceKey Neq",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionEvaluationInstanceKey NotIn",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionEvaluationKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionEvaluationKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter state Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter state NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter state Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter evaluationFailure Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter evaluationFailure NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter evaluationFailure Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter evaluationDate Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter evaluationDate NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter evaluationDate Gt",
        reason: "an open range in the key order walks the history below the first match",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionId Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionId NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionId Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionName Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionName NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionName Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionVersion Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionVersion NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionVersion Gt",
        reason: "an open range in the key order walks the history below the first match",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionType Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionType NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionType Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter tenantId Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter tenantId NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter tenantId Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionDefinitionKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter rootDecisionDefinitionKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter rootDecisionDefinitionKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionRequirementsKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter decisionRequirementsKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter processDefinitionKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter processDefinitionKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter processInstanceKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter processInstanceKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter elementInstanceKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter elementInstanceKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter businessId Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter businessId NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "decision_instances",
        shape: "filter businessId Like",
        reason: "a residual predicate is decided in memory: paging traverses non-matching history",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
///
/// Accepted as residual cost (#4182): no client was found to send a pair.
/// Definitions and requirements are deployment-sized tables; a decision
/// instance search costs the rows of its more selective filter.
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[
    (
        "decision_definitions",
        19,
        "https://github.com/nanobpm/nano-bpm/issues/4182",
    ),
    (
        "decision_requirements",
        3,
        "https://github.com/nanobpm/nano-bpm/issues/4182",
    ),
    (
        "decision_instances",
        132,
        "https://github.com/nanobpm/nano-bpm/issues/4182",
    ),
];

/// This family's entries of the `$eq` × range cost ratchet (#4577); see
/// [`Family::eq_range_cost_ratchet`](super::Family::eq_range_cost_ratchet).
///
/// #4657 serves `processInstanceKey`, `decisionDefinitionKey`,
/// `decisionDefinitionId` and `state` with an `evaluationDate` range and
/// accepts the rest: a `decisionDefinitionVersion` range is a definition
/// question, the remaining `$eq` fields with a date are not requests
/// clients make, and definitions and requirements are deployment-sized
/// tables (their `version` x `decisionRequirementsVersion` pairs do not
/// grow with runtime history).
pub const EQ_RANGE_COST_RATCHET: &[(&str, usize, &str)] = &[
    (
        "decision_definitions",
        40,
        "https://github.com/nanobpm/nano-bpm/issues/4657",
    ),
    (
        "decision_requirements",
        4,
        "https://github.com/nanobpm/nano-bpm/issues/4657",
    ),
    (
        "decision_instances",
        104,
        "https://github.com/nanobpm/nano-bpm/issues/4657",
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReadStore;
    use crate::query::testing::{differential_walk, spec_matches};
    use crate::query::testing::{explain_spec, plan_scans, plan_uses_index};
    use crate::query::{Predicate, QuerySpec, Sort, Value};

    fn sample(ty: ColumnType) -> Value {
        match ty {
            ColumnType::Text => Value::Text("x".into()),
            _ => Value::Int(1),
        }
    }

    /// Every declared filter of every resource is served by one of the
    /// family's indexes, never a full scan of the table.
    #[test]
    fn every_declared_filter_seeks_its_index() {
        let store = ReadStore::open(None).unwrap();
        for res in RESOURCES {
            for f in res.fields {
                let spec = QuerySpec {
                    predicates: vec![Predicate::new(f.name, Op::Eq, vec![sample(f.ty)])],
                    limit: 20,
                    ..QuerySpec::default()
                };
                let plan = store
                    .with_read_conn(|c| explain_spec(c, res, &spec))
                    .unwrap();
                // A unique column (the key, the id primary key) selects at
                // most one row, so its sort is trivial.
                let unique = f.column == res.key_column
                    || matches!(
                        (res.name, f.column),
                        ("decision_definitions", "decision_id")
                            | ("decision_requirements", "drg_id")
                            | ("decision_instances", "eval_instance_key")
                    );
                assert!(
                    unique || !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                    "{} {}: default page must not sort: {plan:?}",
                    res.name,
                    f.name
                );
                assert!(
                    !plan_scans(&plan, res.table),
                    "{} {}: {plan:?}",
                    res.name,
                    f.name
                );
                let autoindex = format!("sqlite_autoindex_{}_1", res.table);
                assert!(
                    plan_uses_index(&plan, &autoindex)
                        || INDEXES
                            .iter()
                            .filter(|i| i.table == res.table)
                            .any(|i| plan_uses_index(&plan, i.name)),
                    "{} {}: {plan:?}",
                    res.name,
                    f.name
                );
            }
        }
    }

    /// An unfiltered default page walks the unsigned key-order index: no
    /// temporary sort of every candidate before the LIMIT.
    #[test]
    fn unfiltered_default_page_needs_no_sort() {
        let store = ReadStore::open(None).unwrap();
        for res in RESOURCES {
            let spec = QuerySpec {
                limit: 20,
                ..QuerySpec::default()
            };
            let plan = store
                .with_read_conn(|c| explain_spec(c, res, &spec))
                .unwrap();
            assert!(
                !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "{}: {plan:?}",
                res.name
            );
        }
    }

    /// A seeded row of either resource: `(key, field values by name)`.
    struct Row {
        key: i64,
        vals: Vec<(&'static str, Value)>,
    }

    fn value_of(row: &Row, field: &str) -> Value {
        row.vals
            .iter()
            .find(|(n, _)| *n == field)
            .map(|(_, v)| v.clone())
            .unwrap_or(Value::Null)
    }

    /// Seeds both tables with rows whose values repeat (so equality,
    /// ranges and `$in` select several rows and sort ties exercise the key
    /// tie-break) and returns them in insertion order.
    fn seed(store: &ReadStore) -> (Vec<Row>, Vec<Row>, Vec<Row>) {
        let conn = store.conn.lock().unwrap();
        let mut defs = Vec::new();
        let mut drgs = Vec::new();
        for i in 0..23i64 {
            // Keys deliberately not in id order.
            let key = 1_000 + (i * 7) % 23;
            let drg_key = 500 + i % 4;
            let name = format!("name-{}", i % 5);
            let drg_id = format!("drg-{}", i % 4);
            let drg_name = format!("drg name {}", i % 3);
            conn.execute(
                "INSERT INTO decision_definitions (decision_id, decision_key, name, version, \
                 decision_requirements_key, decision_requirements_id, \
                 decision_requirements_name, decision_requirements_version) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    format!("dec-{i:02}"),
                    key,
                    name,
                    i % 3 + 1,
                    drg_key,
                    drg_id,
                    drg_name,
                    i % 2 + 1
                ],
            )
            .unwrap();
            defs.push(Row {
                key,
                vals: vec![
                    ("decisionDefinitionKey", Value::Int(key)),
                    ("decisionDefinitionId", Value::Text(format!("dec-{i:02}"))),
                    ("name", Value::Text(name)),
                    ("version", Value::Int(i % 3 + 1)),
                    ("decisionRequirementsKey", Value::Int(drg_key)),
                    ("decisionRequirementsId", Value::Text(drg_id)),
                    ("decisionRequirementsName", Value::Text(drg_name)),
                    ("decisionRequirementsVersion", Value::Int(i % 2 + 1)),
                ],
            });
        }
        for i in 0..17i64 {
            let key = 2_000 + (i * 5) % 17;
            let name = format!("drg name {}", i % 3);
            let resource = format!("r{}.dmn", i % 4);
            conn.execute(
                "INSERT INTO decision_requirements (drg_id, drg_key, name, version, resource_name) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![format!("drg-{i:02}"), key, name, i % 3 + 1, resource],
            )
            .unwrap();
            drgs.push(Row {
                key,
                vals: vec![
                    ("decisionRequirementsKey", Value::Int(key)),
                    ("decisionRequirementsId", Value::Text(format!("drg-{i:02}"))),
                    ("decisionRequirementsName", Value::Text(name)),
                    ("version", Value::Int(i % 3 + 1)),
                    ("resourceName", Value::Text(resource)),
                ],
            });
        }
        let mut dis = Vec::new();
        for i in 0..29i64 {
            // Keys deliberately not in evaluation order.
            let key = 3_000 + (i * 11) % 29;
            let evaluation = 9_000 + i / 3;
            let idx = i % 3 + 1;
            let eval_instance = format!("{evaluation}-{idx}");
            let state = if i % 4 == 0 { "FAILED" } else { "EVALUATED" };
            let failure = (i % 4 == 0).then(|| format!("boom {}", i % 3));
            let business = (i % 2 == 0).then(|| format!("biz-{}", i % 5));
            let decision_id = format!("dec-{}", i % 5);
            let decision_name = format!("name {}", i % 4);
            let decision_type = if i % 3 == 0 {
                "LITERAL_EXPRESSION"
            } else {
                "DECISION_TABLE"
            };
            let pdk = if i % 5 == 0 {
                String::new()
            } else {
                format!("{}", 700 + i % 3)
            };
            conn.execute(
                "INSERT INTO decision_instances (eval_instance_key, decision_evaluation_key, idx, \
                 decision_id, decision_key, decision_name, decision_type, version, \
                 decision_requirements_id, decision_requirements_key, root_decision_key, \
                 instance_key, element_instance_key, process_definition_key, state, \
                 evaluation_failure, evaluation_date_ms, result_json, inputs_json, rules_json, \
                 tenant_id, business_id, decision_instance_key) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'drg', ?9, ?10, ?11, ?12, ?13, ?14, \
                 ?15, ?16, 'null', '[]', '[]', ?17, ?18, ?19)",
                rusqlite::params![
                    eval_instance,
                    evaluation,
                    idx,
                    decision_id,
                    100 + i % 5,
                    decision_name,
                    decision_type,
                    i % 3 + 1,
                    50 + i % 2,
                    100 + i % 4,
                    400 + i % 6,
                    800 + i % 7,
                    pdk,
                    state,
                    failure,
                    1_000 + i % 6,
                    if i % 7 == 0 { "tenant-b" } else { "<default>" },
                    business,
                    key
                ],
            )
            .unwrap();
            let opt_text = |v: &Option<String>| v.clone().map_or(Value::Null, Value::Text);
            dis.push(Row {
                key,
                vals: vec![
                    ("decisionInstanceKey", Value::Int(key)),
                    ("decisionEvaluationInstanceKey", Value::Text(eval_instance)),
                    ("decisionEvaluationKey", Value::Int(evaluation)),
                    ("state", Value::Text(state.into())),
                    ("evaluationFailure", opt_text(&failure)),
                    ("evaluationDate", Value::Int(1_000 + i % 6)),
                    ("decisionDefinitionId", Value::Text(decision_id)),
                    ("decisionDefinitionName", Value::Text(decision_name)),
                    ("decisionDefinitionVersion", Value::Int(i % 3 + 1)),
                    ("decisionDefinitionType", Value::Text(decision_type.into())),
                    (
                        "tenantId",
                        Value::Text(if i % 7 == 0 { "tenant-b" } else { "<default>" }.into()),
                    ),
                    ("decisionDefinitionKey", Value::Int(100 + i % 5)),
                    ("rootDecisionDefinitionKey", Value::Int(100 + i % 4)),
                    ("decisionRequirementsKey", Value::Int(50 + i % 2)),
                    ("processDefinitionKey", Value::Text(pdk)),
                    ("processInstanceKey", Value::Int(400 + i % 6)),
                    ("elementInstanceKey", Value::Int(800 + i % 7)),
                    ("businessId", opt_text(&business)),
                ],
            });
        }
        (defs, drgs, dis)
    }

    /// Operand(s) for `op` on `field`, taken from the seeded rows so every
    /// operator selects a non-trivial subset.
    fn operands(rows: &[Row], field: &str, op: Op) -> Vec<Value> {
        // The first two non-null values from the second row on (a nullable
        // column is NULL on some rows).
        let mut present = rows[1..]
            .iter()
            .map(|r| value_of(r, field))
            .filter(|v| !matches!(v, Value::Null));
        let a = present.next().unwrap_or(Value::Null);
        let b = present.next().unwrap_or(Value::Null);
        match op {
            Op::In | Op::NotIn => vec![a, b],
            Op::Like => match a {
                Value::Text(t) => vec![Value::Text(format!("{}*", &t[..t.len() - 1]))],
                other => vec![other],
            },
            _ => vec![a],
        }
    }

    /// Differential (ADR 0073): for every declared field, every declared
    /// operator, and the default order plus an ascending and a descending
    /// sort on each field, every page walked forwards and backwards through
    /// the layer equals the in-memory reference (results, order, has_more).
    #[test]
    fn layer_matches_in_memory_reference_for_every_operator_sort_and_page() {
        let store = ReadStore::open(None).unwrap();
        let (defs, drgs, dis) = seed(&store);
        for (res, rows) in [
            (&DECISION_DEFINITIONS, &defs),
            (&DECISION_REQUIREMENTS, &drgs),
            (&DECISION_INSTANCES, &dis),
        ] {
            let mut sorts: Vec<Option<Sort>> = vec![None];
            for f in res.fields.iter().filter(|f| f.sortable) {
                for descending in [false, true] {
                    sorts.push(Some(Sort {
                        field: f.name.to_string(),
                        descending,
                    }));
                }
            }
            let mut filters: Vec<Vec<Predicate>> = vec![Vec::new()];
            for f in res.fields {
                for op in f.ops {
                    filters.push(vec![Predicate::new(
                        f.name,
                        *op,
                        operands(rows, f.name, *op),
                    )]);
                }
            }
            for preds in &filters {
                for sort in &sorts {
                    for limit in [1, 4, 50] {
                        let spec = QuerySpec {
                            predicates: preds.clone(),
                            sort: sort.clone().into_iter().collect(),
                            limit,
                            ..QuerySpec::default()
                        };
                        let outcome = store
                            .with_read_conn(|c| {
                                Ok(differential_walk(
                                    c,
                                    res,
                                    &spec,
                                    rows,
                                    |r| r.key,
                                    value_of,
                                    |r| spec_matches(res, r, preds, value_of),
                                    // `$like` is residual (ADR 0073): the
                                    // matcher decides it for the candidate.
                                    |_, key, residual| {
                                        Ok(rows.iter().any(|r| {
                                            r.key == key && spec_matches(res, r, residual, value_of)
                                        }))
                                    },
                                ))
                            })
                            .unwrap();
                        if let Err(e) = outcome {
                            panic!("{} {preds:?} {sort:?} limit {limit}: {e}", res.name);
                        }
                    }
                }
            }
        }
    }
}
