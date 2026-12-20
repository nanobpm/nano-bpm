//! `decisions` family declarations (ADR 0073, seam (b)).
//!
//! Declares the searchable decision resources (fields, operators,
//! sortability) and, next to them, the indexes that serve every declared
//! filter, so a filter is an index seek and never a table scan.
//!
//! `decision_definitions` and `decision_requirements` have a unique integer
//! key (`decision_key`, `drg_key`) and are declared here. `decision_instances`
//! is not yet: its rows are unique only by the composite
//! `(decision_evaluation_key, idx)` (the TEXT `eval_instance_key`), while the
//! layer's keyset tie-breaker is a single unique INTEGER column.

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
/// Text columns additionally push wildcard `$like` down.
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
};

/// `POST /decision-requirements/search`: one row per DRG id (the latest
/// version), keyed by `drg_key`.
pub const DECISION_REQUIREMENTS: ResourceDecl = ResourceDecl {
    name: "decision_requirements",
    table: "decision_requirements",
    key_column: "drg_key",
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
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[DECISION_DEFINITIONS, DECISION_REQUIREMENTS];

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
const DR: &str = "decision_requirements";

/// Indexes the family's fields need; applied idempotently at store open.
/// Each ends in the resource key, so a filtered key-ordered page is one index
/// range walk. The id columns are the tables' TEXT primary keys, already
/// served by SQLite's unique autoindex.
pub const INDEXES: &[IndexDecl] = &[
    idx("qx_decision_definitions_key", DD, &["decision_key"]),
    idx(
        "qx_decision_definitions_name",
        DD,
        &["name", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_version",
        DD,
        &["version", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_drg_key",
        DD,
        &["decision_requirements_key", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_drg_id",
        DD,
        &["decision_requirements_id", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_drg_name",
        DD,
        &["decision_requirements_name", "decision_key"],
    ),
    idx(
        "qx_decision_definitions_drg_version",
        DD,
        &["decision_requirements_version", "decision_key"],
    ),
    idx("qx_decision_requirements_key", DR, &["drg_key"]),
    idx("qx_decision_requirements_name", DR, &["name", "drg_key"]),
    idx(
        "qx_decision_requirements_version",
        DR,
        &["version", "drg_key"],
    ),
    idx(
        "qx_decision_requirements_resource",
        DR,
        &["resource_name", "drg_key"],
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReadStore;
    use crate::query::testing::{explain_spec, plan_scans, plan_uses_index};
    use crate::query::{Predicate, QuerySpec, Value};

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
}
