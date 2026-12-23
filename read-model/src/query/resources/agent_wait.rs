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

use crate::query::testing::QueryShape;
use crate::query::{ColumnType, FieldDecl, IndexDecl, Op, ResourceDecl};

/// Operators every agent-instance filter field pushes into SQL: the REST
/// equality forms (a bare value, `$eq`, `$in`). Every other operator keeps
/// the request on the in-memory matcher path (`server/src/search/agent_wait.rs`).
const EQ_IN: &[Op] = &[Op::Eq, Op::In];

/// Agent instances (#3398). Phase 1 reads only these narrow columns through
/// the `qx_agent_instances_*` indexes; the ~25KB prompt / tool columns are
/// read for the returned page only.
pub const AGENT_INSTANCES: ResourceDecl = ResourceDecl {
    name: "agent_instances",
    table: "agent_instances",
    key_column: "agent_instance_key",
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
        FieldDecl {
            name: "creationDate",
            column: "creation_date_ms",
            ty: ColumnType::Integer,
            ops: &[],
            sortable: true,
        },
        FieldDecl {
            name: "lastUpdatedDate",
            column: "last_updated_date_ms",
            ty: ColumnType::Integer,
            ops: &[],
            sortable: true,
        },
    ],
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
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "agent_instances",
    21,
    "https://github.com/nanobpm/nano-bpm/issues/4182",
)];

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
    use crate::query::{Op, Predicate, QuerySpec, Sort, Value};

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
        created: i64,
        updated: i64,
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
                created: (i * 7) % 11,
                updated: (i * 5) % 13,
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
            "creationDate" => Value::Int(r.created),
            "lastUpdatedDate" => Value::Int(r.updated),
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
                         creation_date_ms, last_updated_date_ms) \
                         VALUES (?, ?, 1, 'agent', ?, ?, ?, ?, ?, ?, 'llm', ?, ?, ?)",
                        rusqlite::params![
                            r.key,
                            r.def,
                            r.pi,
                            r.root,
                            r.pd,
                            r.pd_id,
                            r.tenant,
                            r.status,
                            "x".repeat(25_000),
                            r.created,
                            r.updated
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
        ];
        for (field, vals) in samples {
            for op in AGENT_INSTANCES.field(field).unwrap().ops {
                match op {
                    Op::Eq => {
                        for v in vals {
                            out.push(Predicate::new(*field, Op::Eq, vec![v.clone()]));
                        }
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
        let sort_field = spec.sort.as_ref().map(|s| s.field.clone());
        let preds = spec.predicates.clone();
        let res = store
            .with_read_conn(|c| {
                Ok(differential_walk(
                    c,
                    &AGENT_INSTANCES,
                    spec,
                    rows,
                    |r| r.key,
                    |r| {
                        sort_field
                            .as_deref()
                            .map_or(Value::Int(r.key), |f| value_of(r, f))
                    },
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
                        sort: sort.clone(),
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
                            sort: sort.clone(),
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
            sort,
            limit: 10,
            ..QuerySpec::default()
        }));
        for spec in specs {
            let plan = store
                .with_read_conn(|c| explain_spec(c, &AGENT_INSTANCES, &spec))
                .unwrap();
            // A filter must seek (#3982: a full index walk is a scan); an
            // unfiltered sort walks its ordering index up to `LIMIT`.
            if spec.predicates.is_empty() {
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
        assert_eq!(new.len(), 30, "{new:?}");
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
