//! `remaining` family declarations (ADR 0073, seam (b)).
//!
//! The family's migration task owns this file: it declares the family's
//! searchable resources (fields, operators, sortability) and, next to them,
//! the indexes that serve them.
//!
//! Migrated so far: `searchIncidents` ([`INCIDENTS`]).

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
    guards: &[],
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[INCIDENTS];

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
];

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] = &[];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[(
    "incidents",
    12,
    "https://github.com/nanobpm/nano-bpm/issues/4002",
)];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "incidents",
    1,
    "https://github.com/nanobpm/nano-bpm/issues/4182",
)];

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::{Event, IncidentKind};

    use super::*;
    use crate::ReadStore;
    use crate::query::testing::{explain_spec, plan_is_page_bounded, plan_scans, plan_uses_index};
    use crate::query::{Predicate, QuerySpec, Sort, Value};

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
        for k in 1..=40u64 {
            s.export(&[&raised(k, 100 + k % 3, 1000 + k, 10 * k)])
                .unwrap();
        }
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
                sort: sort.clone(),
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
                sort: sort.map(|f| Sort {
                    field: f.into(),
                    descending: false,
                }),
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
                    sort: Some(Sort {
                        field: "creationTime".into(),
                        descending,
                    }),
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
}
