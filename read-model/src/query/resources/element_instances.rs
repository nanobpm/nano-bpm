//! `element_instances` family declarations (ADR 0073, seam (b)).
//!
//! The element-instance table is the largest in the read model (~1.5M rows
//! at nwf scale). This module declares its searchable fields, the indexes
//! that serve them, and the family's SQL reads:
//!
//! * [`ELEMENT_INSTANCES`]: the `searchElementInstances` resource. Phase 1
//!   selects only `(key, sort)` through an index; [`fetch`] then reads the
//!   wide columns for the returned page only (narrow-then-fetch).
//! * [`count`]: the exact `totalItems` of a fully pushed-down filter, an
//!   index-only `COUNT(*)` with no row materialised.
//! * [`instance_statistics`]: per-element counters of one process instance,
//!   aggregated in SQL (`GROUP BY element_id` over a covering index), so the
//!   statistics route never loads element-instance rows.

use std::ops::ControlFlow;

use rusqlite::{Connection, OptionalExtension, params_from_iter};

use crate::query::compiler::{drive, within_variable_limit};
use crate::query::negation::{self, Floors, Purpose, SPARSE_ROWS};
use crate::query::read::where_sql;
use crate::query::step_budget::settle;
use crate::query::testing::QueryShape;
use crate::query::{
    Allowance, ColumnType, FieldDecl, IndexDecl, Op, QuerySpec, QueryStats, ReadModelError,
    ResourceDecl, Value, candidate_keys, count_matching, count_matching_capped_within,
    predicate_clauses,
};
use crate::store::history::sources;
use crate::store::{ELEMENT_INSTANCE_COLS, map_element_instance};
use crate::{ElementInstanceRow, ElementInstanceState};

/// Equality-style operators served by an index on the column.
const EQ_IN: &[Op] = &[Op::Eq, Op::In];
/// Equality and range operators on an indexed column.
const RANGE: &[Op] = &[Op::Eq, Op::In, Op::Gt, Op::Gte, Op::Lt, Op::Lte];

/// The pseudo-field a caller filters on to run its full in-memory matcher as
/// a residual predicate (no SQL operator, so it is always residual).
pub const MATCHER_FIELD: &str = "matcher";

/// `searchElementInstances`.
pub const ELEMENT_INSTANCES: ResourceDecl = ResourceDecl {
    name: "element_instances",
    table: "element_instances",
    key_column: "element_instance_key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "elementInstanceKey",
            column: "element_instance_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: true,
        },
        FieldDecl {
            name: "processInstanceKey",
            column: "instance_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: true,
        },
        FieldDecl {
            name: "processDefinitionKey",
            column: "process_definition_key",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "processDefinitionId",
            column: "process_definition_id",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: true,
        },
        FieldDecl {
            name: "elementId",
            column: "element_id",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: true,
        },
        FieldDecl {
            name: "type",
            column: "element_type",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: true,
        },
        FieldDecl {
            name: "state",
            column: "state",
            ty: ColumnType::Integer,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "hasIncident",
            column: "has_incident",
            ty: ColumnType::Integer,
            ops: &[Op::Eq],
            sortable: false,
        },
        FieldDecl {
            name: "incidentKey",
            column: "incident_key",
            ty: ColumnType::Key,
            ops: EQ_IN,
            sortable: false,
        },
        FieldDecl {
            name: "tenantId",
            column: "tenant_id",
            ty: ColumnType::Text,
            ops: EQ_IN,
            sortable: true,
        },
        FieldDecl {
            name: "startDate",
            column: "start_date_ms",
            ty: ColumnType::Integer,
            ops: RANGE,
            sortable: true,
        },
        FieldDecl {
            name: MATCHER_FIELD,
            column: "1",
            ty: ColumnType::Integer,
            ops: &[],
            sortable: false,
        },
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[],
};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[ELEMENT_INSTANCES];

pub const IDX_DEFINITION_KEY: &str = "qx_ei_definition_key";
pub const IDX_DEFINITION_ID: &str = "qx_ei_definition_id";
pub const IDX_ELEMENT_ID: &str = "qx_ei_element_id";
pub const IDX_TYPE: &str = "qx_ei_type";
pub const IDX_STATE: &str = "qx_ei_state";
pub const IDX_INCIDENT: &str = "qx_ei_has_incident";
pub const IDX_INCIDENT_KEY: &str = "qx_ei_incident_key";
pub const IDX_TENANT: &str = "qx_ei_tenant";
pub const IDX_START: &str = "qx_ei_start";
/// Covering index of [`instance_statistics`]: the `GROUP BY` reads it alone.
/// The key sits before the counted columns (#4182), so `processInstanceKey` +
/// `elementId` reads its page in key order.
pub const IDX_INSTANCE_STATS: &str = "qx_ei_instance_stats";
/// Covering index of [`definition_statistics`]'s element side: each running
/// instance's rows of one definition, read without a table lookup.
pub const IDX_DEFINITION_STATS: &str = "qx_ei_definition_stats";

const fn by(name: &'static str, columns: &'static [&'static str]) -> IndexDecl {
    IndexDecl {
        name,
        table: "element_instances",
        columns,
        where_clause: None,
    }
}

/// The default (unsorted) order and the `elementInstanceKey` sort in both
/// directions: the unsigned key, `(key < 0), key` (#4001).
pub const IDX_UNSIGNED_KEY: &str = "qx_ei_unsigned_key";

/// Indexes the family's fields need; applied idempotently at store open
/// (a same-named index with an older shape is rebuilt).
///
/// The layer orders a page by `<sort> <dir>, (key < 0) ASC, key ASC`
/// (engine keys are `u64` stored as `i64`; ties by ascending unsigned key),
/// and a `searchBefore` page walks the same order backwards. So each index
/// ends in `(element_instance_key < 0), element_instance_key`: an ascending
/// sort reads `(col, …)`, a descending one its `(col DESC, …)` twin, and an
/// `$eq` filter leading the index walks its matches in page order, so a
/// page reads `LIMIT` rows instead of sorting every match. The admitted
/// shapes these serve are [`ADMITTED_SHAPES`] (#4001).
pub const INDEXES: &[IndexDecl] = &[
    by(
        IDX_UNSIGNED_KEY,
        &["(element_instance_key < 0)", "element_instance_key"],
    ),
    by(
        IDX_DEFINITION_KEY,
        &[
            "process_definition_key",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        IDX_DEFINITION_ID,
        &[
            "process_definition_id",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_definition_id_desc",
        &[
            "process_definition_id DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        IDX_ELEMENT_ID,
        &[
            "element_id",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_element_id_desc",
        &[
            "element_id DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        IDX_TYPE,
        &[
            "element_type",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_type_desc",
        &[
            "element_type DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        IDX_STATE,
        &[
            "state",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        IDX_INCIDENT,
        &[
            "has_incident",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    IndexDecl {
        name: IDX_INCIDENT_KEY,
        table: "element_instances",
        columns: &["incident_key"],
        where_clause: Some("incident_key IS NOT NULL"),
    },
    by(
        IDX_TENANT,
        &[
            "tenant_id",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_tenant_desc",
        &[
            "tenant_id DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        IDX_START,
        &[
            "start_date_ms",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_start_desc",
        &[
            "start_date_ms DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    // The `processInstanceKey` sort orders by the unsigned instance key.
    by(
        "qx_ei_instance_key_unsigned",
        &[
            "(instance_key < 0)",
            "instance_key",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_instance_key_unsigned_desc",
        &[
            "(instance_key < 0) DESC",
            "instance_key DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    // A `$eq` plus a `startDate` range (#4657): "this instance's / this
    // definition's / this element's instances started since T" seeks its
    // matches instead of walking every row of the `$eq` value.
    by(
        "qx_ei_instance_start",
        &[
            "instance_key",
            "start_date_ms",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_definition_key_start",
        &[
            "process_definition_key",
            "start_date_ms",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_element_id_start",
        &[
            "element_id",
            "start_date_ms",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    // A low-cardinality `$eq` filter (`state`, `hasIncident`, `type`)
    // ordered by `startDate`, ascending and descending.
    by(
        "qx_ei_state_start",
        &[
            "state",
            "start_date_ms",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_state_start_desc",
        &[
            "state",
            "start_date_ms DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_has_incident_start",
        &[
            "has_incident",
            "start_date_ms",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_has_incident_start_desc",
        &[
            "has_incident",
            "start_date_ms DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_type_start",
        &[
            "element_type",
            "start_date_ms",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        "qx_ei_type_start_desc",
        &[
            "element_type",
            "start_date_ms DESC",
            "(element_instance_key < 0)",
            "element_instance_key",
        ],
    ),
    by(
        IDX_INSTANCE_STATS,
        &[
            "instance_key",
            "element_id",
            "(element_instance_key < 0)",
            "element_instance_key",
            "state",
            "has_incident",
        ],
    ),
    by(
        IDX_DEFINITION_STATS,
        &[
            "instance_key",
            "process_definition_key",
            "element_id",
            "state",
            "has_incident",
        ],
    ),
];

/// The stored code of an element-instance state (the `state` column).
pub fn state_code(s: ElementInstanceState) -> i64 {
    match s {
        ElementInstanceState::Active => 0,
        ElementInstanceState::Completed => 1,
        ElementInstanceState::Terminated => 2,
    }
}

/// The value of declared field `field` of `row`, exactly as the column
/// stores it: the reference the differential tests compare SQL against.
pub fn field_value(row: &ElementInstanceRow, field: &str) -> Value {
    match field {
        "elementInstanceKey" => Value::Int(row.element_instance_key as i64),
        "processInstanceKey" => Value::Int(row.instance_key as i64),
        "processDefinitionKey" => Value::Text(row.process_definition_key.clone()),
        "processDefinitionId" => Value::Text(row.process_definition_id.clone()),
        "elementId" => Value::Text(row.element_id.clone()),
        "type" => Value::Text(row.element_type.clone()),
        "state" => Value::Int(state_code(row.state)),
        "hasIncident" => Value::Int(i64::from(row.has_incident)),
        "incidentKey" => row
            .incident_key
            .map_or(Value::Null, |k| Value::Int(k as i64)),
        "tenantId" => Value::Text(row.tenant_id.clone()),
        "startDate" => Value::Int(row.start_date_ms as i64),
        _ => Value::Int(1),
    }
}

/// Phase 2 of a search: the wide rows of `keys` (one page), in `keys` order.
/// Keys no longer present are skipped.
pub fn fetch(conn: &Connection, keys: &[i64]) -> Result<Vec<ElementInstanceRow>, ReadModelError> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {ELEMENT_INSTANCE_COLS} FROM element_instances WHERE element_instance_key = ?1"
    ))?;
    let mut out = Vec::with_capacity(keys.len());
    for &k in keys {
        if let Some(row) = stmt.query_row([k], map_element_instance).optional()? {
            out.push(row);
        }
    }
    Ok(out)
}

/// One element instance by key (a primary-key point read).
pub fn load(conn: &Connection, key: i64) -> Result<Option<ElementInstanceRow>, ReadModelError> {
    Ok(fetch(conn, &[key])?.into_iter().next())
}

/// The number of rows `spec`'s predicates select (cursor, sort and limit
/// ignored). Fails on a predicate SQL cannot decide, which would make the count
/// too high.
pub fn count(conn: &Connection, spec: &QuerySpec) -> Result<u64, ReadModelError> {
    count_matching(conn, &ELEMENT_INSTANCES, &spec.predicates)
}

/// Candidates a search may examine per shard to compute `totalItems`; the
/// single source for the handler and its benchmark probe.
pub const COUNT_SCAN_CAP: usize = 10_000;

/// [`count`] bounded to `cap` matches and to the VM steps that many rows pay
/// for, so neither a broad filter nor one no index can seek walks the table.
/// Returns `(min(n, cap), complete, cost)`; `complete == false` means the
/// total is a lower bound (`hasMoreTotalItems`). The shards of one request
/// share `split`.
pub fn count_capped(
    conn: &Connection,
    spec: &QuerySpec,
    cap: usize,
    split: &mut Allowance,
) -> Result<(u64, bool, QueryStats), ReadModelError> {
    let cap = u64::try_from(cap).unwrap_or(u64::MAX);
    let (n, capped, stats) =
        count_matching_capped_within(conn, &ELEMENT_INSTANCES, &spec.predicates, cap, split)?;
    Ok((n, !capped, stats))
}

/// How many element instances `matches` accepts of those `spec`'s pushed-down
/// predicates select, for a filter SQL cannot fully express: as
/// [`count_capped`], where `cap` bounds the candidates examined. In a split
/// store every candidate and all SQLite work is paid from `split`, which the
/// shards of one request share.
pub fn count_matched_capped(
    conn: &Connection,
    spec: &QuerySpec,
    cap: usize,
    split: &mut Allowance,
    matches: &mut dyn FnMut(&ElementInstanceRow) -> bool,
) -> Result<(u64, bool, QueryStats), ReadModelError> {
    let mut stats = QueryStats::default();
    let mut matched = 0_u64;
    let Some(request) = sources::placed(conn, &ELEMENT_INSTANCES) else {
        let spec = QuerySpec {
            limit: cap.saturating_add(1),
            ..spec.clone()
        };
        let (mut keys, cost) = candidate_keys(conn, &ELEMENT_INSTANCES, &spec)?;
        stats.add(&cost);
        let complete = keys.len() <= cap;
        keys.truncate(cap);
        for row in fetch(conn, &keys)? {
            matched = matched.saturating_add(u64::from(matches(&row)));
        }
        return Ok((matched, complete, stats));
    };
    let mut complete = true;
    let steps = split.steps();
    let visited = request.visit(
        conn,
        &ELEMENT_INSTANCES,
        &spec.predicates,
        split,
        &|_| false,
        &mut |c, named, left| {
            let room = left.rows().min(cap);
            // On the planning steps first, not those the count runs in.
            let (driver, planned) = left.choose(
                c,
                &mut negation::candidates(named, &spec.predicates, Purpose::Count),
                Floors::UpTo(SPARSE_ROWS),
            )?;
            stats.add(&planned);
            let more = left.pay(|cost| {
                // What SQL cannot decide, `matches` does.
                let mut w = predicate_clauses(named, &spec.predicates)?;
                let from = drive(named, driver.as_ref(), &mut w.clauses, &mut w.params);
                // One candidate more shows that the count is not complete.
                let sql = format!(
                    "SELECT {ELEMENT_INSTANCE_COLS} FROM {from}{} LIMIT {}",
                    where_sql(&w.clauses),
                    i64::try_from(room).unwrap_or(i64::MAX).saturating_add(1),
                );
                let (sql, params) = within_variable_limit(sql, w.params);
                let mut stmt = c.prepare(&sql)?;
                let (mut seen, mut more) = (0_usize, false);
                let mut rows = stmt.query(params_from_iter(params.iter()))?;
                while let Some(r) = rows.next()? {
                    if seen == room {
                        more = true;
                        break;
                    }
                    seen = seen.saturating_add(1);
                    matched = matched.saturating_add(u64::from(matches(&map_element_instance(r)?)));
                }
                drop(rows);
                cost.add_statement(&stmt, seen);
                stats.add(cost);
                settle(&stmt)?;
                Ok(more)
            })?;
            complete = !more;
            Ok(if more {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        },
    );
    match visited {
        // What was counted so far is a lower bound.
        Err(ReadModelError::RowBudgetExceeded { .. }) => complete = false,
        r => r?,
    }
    // Also what opening the files took.
    let executed = steps.saturating_sub(split.steps());
    stats.vm_steps = stats
        .vm_steps
        .max(executed.saturating_add(stats.planning_steps));
    Ok((matched, complete, stats))
}

/// Per-element counters of one process instance's element instances.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ElementCounts {
    pub element_id: String,
    /// Active without an incident.
    pub active: i64,
    /// Terminated.
    pub canceled: i64,
    /// Active with an incident.
    pub incidents: i64,
    pub completed: i64,
}

/// The SQL of [`instance_statistics`]: a `GROUP BY` over the covering
/// [`IDX_INSTANCE_STATS`] index, ordered by element id (BINARY).
pub const INSTANCE_STATISTICS_SQL: &str = "SELECT element_id, \
     SUM(state = 0 AND has_incident = 0), \
     SUM(state = 2), \
     SUM(state = 0 AND has_incident <> 0), \
     SUM(state = 1) \
     FROM element_instances WHERE instance_key = ?1 \
     GROUP BY element_id ORDER BY element_id";

/// Element statistics of process instance `instance_key`, aggregated in
/// SQL: no element-instance row is materialised.
pub fn instance_statistics(
    conn: &Connection,
    instance_key: i64,
) -> Result<Vec<ElementCounts>, ReadModelError> {
    let mut stmt = conn.prepare_cached(INSTANCE_STATISTICS_SQL)?;
    let rows = stmt.query_map([instance_key], |r| {
        Ok(ElementCounts {
            element_id: r.get(0)?,
            active: r.get(1)?,
            canceled: r.get(2)?,
            incidents: r.get(3)?,
            completed: r.get(4)?,
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

/// The SQL of [`definition_statistics`] (#3863): the definition's running
/// process instances (`state` neither completed `1` nor terminated `2`, so a
/// terminating or suspended instance still counts) through the
/// `process_instances(process_definition_key)` index, then each instance's
/// element rows of the same definition through the covering
/// [`IDX_DEFINITION_STATS`] index, grouped by element id (BINARY). Rows a
/// migrated instance keeps under its source definition are not counted, and
/// neither are the rows of an instance migrated away from the definition.
/// The `CROSS JOIN` pins the instance side as the outer loop: a definition's
/// running instances are few, its element history is not.
pub const DEFINITION_STATISTICS_SQL: &str = "SELECT e.element_id, \
     SUM(e.state = 0 AND e.has_incident = 0), \
     SUM(e.state = 2), \
     SUM(e.state = 0 AND e.has_incident <> 0), \
     SUM(e.state = 1) \
     FROM process_instances p CROSS JOIN element_instances e \
     ON e.instance_key = p.key AND e.process_definition_key = p.process_definition_key \
     WHERE p.process_definition_key = ?1 AND p.state NOT IN (1, 2) \
     GROUP BY e.element_id ORDER BY e.element_id";

/// Element statistics of process definition `process_definition_key` over
/// its running instances, aggregated in SQL: no element-instance row is
/// materialised.
pub fn definition_statistics(
    conn: &Connection,
    process_definition_key: &str,
) -> Result<Vec<ElementCounts>, ReadModelError> {
    let mut stmt = conn.prepare_cached(DEFINITION_STATISTICS_SQL)?;
    let rows = stmt.query_map([process_definition_key], |r| {
        Ok(ElementCounts {
            element_id: r.get(0)?,
            active: r.get(1)?,
            canceled: r.get(2)?,
            incidents: r.get(3)?,
            completed: r.get(4)?,
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] =
    &[("element_instances", ADMITTED_SHAPES)];

/// A shape admitted for element instances (#4001): `filter` `$eq`, sorted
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

/// The filter × sort shapes element instances admit (#4001): the default
/// order and every sort in both directions unfiltered, and the default,
/// `elementInstanceKey` and `startDate` orders under a `$eq` on a
/// low-cardinality filter (`state`, `hasIncident`, `type`, `tenantId`),
/// where one value can match most of the table. Each is served by an index
/// in [`INDEXES`] with no temp sort; the plan guard in `resources/tests.rs`
/// pins it. The rest — high-cardinality filters (instance, definition,
/// element, incident keys and ids), which narrow the match set themselves,
/// and the remaining sorts under a filter — stay in the guard's ratchet.
pub const ADMITTED_SHAPES: &[QueryShape] = &[
    shape(None, None, false),
    shape(None, Some("elementInstanceKey"), false),
    shape(None, Some("elementInstanceKey"), true),
    shape(None, Some("processInstanceKey"), false),
    shape(None, Some("processInstanceKey"), true),
    shape(None, Some("processDefinitionId"), false),
    shape(None, Some("processDefinitionId"), true),
    shape(None, Some("elementId"), false),
    shape(None, Some("elementId"), true),
    shape(None, Some("type"), false),
    shape(None, Some("type"), true),
    shape(None, Some("tenantId"), false),
    shape(None, Some("tenantId"), true),
    shape(None, Some("startDate"), false),
    shape(None, Some("startDate"), true),
    shape(Some("state"), None, false),
    shape(Some("state"), Some("elementInstanceKey"), false),
    shape(Some("state"), Some("elementInstanceKey"), true),
    shape(Some("state"), Some("startDate"), false),
    shape(Some("state"), Some("startDate"), true),
    shape(Some("hasIncident"), None, false),
    shape(Some("hasIncident"), Some("elementInstanceKey"), false),
    shape(Some("hasIncident"), Some("elementInstanceKey"), true),
    shape(Some("hasIncident"), Some("startDate"), false),
    shape(Some("hasIncident"), Some("startDate"), true),
    shape(Some("type"), None, false),
    shape(Some("type"), Some("elementInstanceKey"), false),
    shape(Some("type"), Some("elementInstanceKey"), true),
    shape(Some("type"), Some("startDate"), false),
    shape(Some("type"), Some("startDate"), true),
    shape(Some("tenantId"), None, false),
    shape(Some("tenantId"), Some("elementInstanceKey"), false),
    shape(Some("tenantId"), Some("elementInstanceKey"), true),
];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[(
    "element_instances",
    106,
    "https://github.com/nanobpm/nano-bpm/issues/4001",
)];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
///
/// #4182 serves `processInstanceKey` with `elementId` or `state` (39 to 37).
/// Accepted as residual cost: any other filter beside `processInstanceKey`
/// (costs that instance's elements) or `incidentKey` (a handful of rows), and
/// the coarse filters (`processDefinitionKey`, `processDefinitionId`,
/// `elementId`, `type`, `state`, `hasIncident`, `tenantId`) with each other:
/// clients narrow by instance first, and this is the most written table.
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "element_instances",
    37,
    "https://github.com/nanobpm/nano-bpm/issues/4182",
)];

/// This family's entries of the `$eq` × range cost ratchet (#4577); see
/// [`Family::eq_range_cost_ratchet`](super::Family::eq_range_cost_ratchet).
///
/// #4657 serves `processInstanceKey`, `processDefinitionKey` and
/// `elementId` with a `startDate` range and accepts the rest:
/// `incidentKey` matches a handful of rows, and `processDefinitionId` /
/// `tenantId` are coarse filters whose clients narrow by key first.
pub const EQ_RANGE_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "element_instances",
    12,
    "https://github.com/nanobpm/nano-bpm/issues/4657",
)];

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "tests")]
mod tests {
    use super::*;
    use crate::ReadStore;
    use crate::query::read::count_sql;
    use crate::query::testing::{
        differential_walk, explain_spec, plan_scans, plan_uses_index, spec_matches,
    };
    use crate::query::{Predicate, Sort, compile, explain};

    fn row(i: i64) -> ElementInstanceRow {
        // Spread keys over both halves of the unsigned range (the high
        // partition stores as negative i64) and give every column repeats.
        let key = if i % 5 == 0 { -1000 - i } else { 10 + i * 3 };
        let state = match i % 4 {
            0 | 1 => ElementInstanceState::Active,
            2 => ElementInstanceState::Completed,
            _ => ElementInstanceState::Terminated,
        };
        let has_incident = i % 7 == 0 && state == ElementInstanceState::Active;
        ElementInstanceRow {
            element_instance_key: key as u64,
            instance_key: if i % 9 == 0 {
                (-5_i64) as u64
            } else {
                100 + (i % 4) as u64
            },
            process_definition_id: format!("proc{}", i % 3),
            process_definition_key: format!("{}", 7 + i % 2),
            element_id: format!("el{}", i % 6),
            element_name: (i % 2 == 0).then(|| format!("Name {i}")),
            element_type: ["SERVICE_TASK", "START_EVENT", "END_EVENT"][(i % 3) as usize].into(),
            state,
            start_date_ms: (1_000 + (i % 11) * 10) as u64,
            end_date_ms: (state != ElementInstanceState::Active).then_some(5_000),
            scope_key: 0,
            incident_key: has_incident.then_some((900 + i) as u64),
            has_incident,
            tenant_id: if i % 8 == 0 {
                "t1".into()
            } else {
                "<default>".into()
            },
        }
    }

    fn rows() -> Vec<ElementInstanceRow> {
        (0..48).map(row).collect()
    }

    fn insert(c: &Connection, rows: &[ElementInstanceRow]) {
        for r in rows {
            c.execute(
                "INSERT INTO element_instances (element_instance_key, instance_key, \
                 process_definition_id, process_definition_key, element_id, element_name, \
                 element_type, state, start_date_ms, end_date_ms, scope_key, incident_key, \
                 has_incident, tenant_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                rusqlite::params![
                    r.element_instance_key as i64,
                    r.instance_key as i64,
                    r.process_definition_id,
                    r.process_definition_key,
                    r.element_id,
                    r.element_name,
                    r.element_type,
                    state_code(r.state),
                    r.start_date_ms as i64,
                    r.end_date_ms.map(|v| v as i64),
                    r.scope_key as i64,
                    r.incident_key.map(|v| v as i64),
                    i64::from(r.has_incident),
                    r.tenant_id,
                ],
            )
            .unwrap();
        }
    }

    fn with_rows<T>(f: impl FnOnce(&Connection, &[ElementInstanceRow]) -> T) -> T {
        let store = ReadStore::open(None).unwrap();
        let rows = rows();
        store
            .with_read_conn(|c| {
                insert(c, &rows);
                Ok(f(c, &rows))
            })
            .unwrap()
    }

    fn fields() -> impl Iterator<Item = &'static FieldDecl> {
        ELEMENT_INSTANCES
            .fields
            .iter()
            .filter(|f| f.name != MATCHER_FIELD)
    }

    /// Sample operand sets of `field`: values present in the rows (both
    /// halves of the key range) and one absent.
    fn samples(field: &FieldDecl, rows: &[ElementInstanceRow]) -> Vec<Value> {
        let mut vals: Vec<Value> = rows
            .iter()
            .map(|r| field_value(r, field.name))
            .filter(|v| *v != Value::Null)
            .collect();
        vals.sort();
        vals.dedup();
        let mut out: Vec<Value> = [0, vals.len() / 2, vals.len().saturating_sub(1)]
            .iter()
            .filter_map(|&i| vals.get(i).cloned())
            .collect();
        out.push(match field.ty {
            ColumnType::Text => Value::Text("absent".into()),
            _ => Value::Int(424_242),
        });
        out
    }

    fn walk(c: &Connection, rows: &[ElementInstanceRow], spec: &QuerySpec) {
        let preds = spec.predicates.clone();
        differential_walk(
            c,
            &ELEMENT_INSTANCES,
            spec,
            rows,
            |r| r.element_instance_key as i64,
            field_value,
            |r| spec_matches(&ELEMENT_INSTANCES, r, &preds, field_value),
            |c, key, residual| {
                let row = load(c, key)?.unwrap();
                Ok(spec_matches(
                    &ELEMENT_INSTANCES,
                    &row,
                    residual,
                    field_value,
                ))
            },
        )
        .unwrap_or_else(|e| panic!("{spec:?}: {e}"));
    }

    fn sorts() -> Vec<Option<Sort>> {
        let mut out = vec![None];
        for f in fields().filter(|f| f.sortable) {
            for descending in [false, true] {
                out.push(Some(Sort {
                    field: f.name.into(),
                    descending,
                }));
            }
        }
        out
    }

    /// Every declared filter field x operator, through every page in both
    /// directions, agrees with the in-memory reference.
    #[test]
    fn every_filter_operator_matches_the_reference() {
        with_rows(|c, rows| {
            for f in fields() {
                let samples = samples(f, rows);
                for &op in f.ops {
                    let operands: Vec<Vec<Value>> = match op {
                        Op::In => vec![samples.clone(), vec![], samples[..1].to_vec()],
                        _ => samples.iter().map(|v| vec![v.clone()]).collect(),
                    };
                    for values in operands {
                        for limit in [1, 4, 100] {
                            walk(
                                c,
                                rows,
                                &QuerySpec {
                                    predicates: vec![Predicate::new(f.name, op, values.clone())],
                                    limit,
                                    ..QuerySpec::default()
                                },
                            );
                        }
                    }
                }
            }
        });
    }

    /// Every sortable field, both directions, with and without a filter.
    #[test]
    fn every_sort_pages_like_the_reference() {
        with_rows(|c, rows| {
            for sort in sorts() {
                for preds in [
                    vec![],
                    vec![Predicate::new("state", Op::Eq, vec![Value::Int(0)])],
                ] {
                    for limit in [1, 5, 100] {
                        walk(
                            c,
                            rows,
                            &QuerySpec {
                                predicates: preds.clone(),
                                sort: sort.clone().into_iter().collect(),
                                limit,
                                ..QuerySpec::default()
                            },
                        );
                    }
                }
            }
        });
    }

    /// The matcher pseudo-field is always residual: the handler's full
    /// in-memory matcher decides, chunk by chunk, and pages still agree.
    #[test]
    fn matcher_residual_pages_like_the_reference() {
        with_rows(|c, rows| {
            let q = compile(
                &ELEMENT_INSTANCES,
                &QuerySpec {
                    predicates: vec![Predicate::new(MATCHER_FIELD, Op::Eq, vec![Value::Int(1)])],
                    ..QuerySpec::default()
                },
                None,
                10,
            )
            .unwrap();
            assert_eq!(q.residual.len(), 1, "matcher must never reach SQL");
            for limit in [1, 3, 100] {
                let spec = QuerySpec {
                    predicates: vec![
                        Predicate::new("processInstanceKey", Op::Eq, vec![Value::Int(101)]),
                        Predicate::new(MATCHER_FIELD, Op::Eq, vec![Value::Int(1)]),
                    ],
                    limit,
                    ..QuerySpec::default()
                };
                differential_walk(
                    c,
                    &ELEMENT_INSTANCES,
                    &spec,
                    rows,
                    |r| r.element_instance_key as i64,
                    field_value,
                    |r| r.instance_key == 101 && r.element_id != "el1",
                    |c, key, _| Ok(load(c, key)?.unwrap().element_id != "el1"),
                )
                .unwrap();
            }
        });
    }

    /// One EXPLAIN QUERY PLAN per declared filter field and operator: the
    /// filter is served by its index and never by a scan of the table.
    #[test]
    fn every_declared_filter_uses_its_index() {
        let index_of = |field: &str| match field {
            "elementInstanceKey" | "processInstanceKey" => None,
            "processDefinitionKey" => Some(IDX_DEFINITION_KEY),
            "processDefinitionId" => Some(IDX_DEFINITION_ID),
            "elementId" => Some(IDX_ELEMENT_ID),
            "type" => Some(IDX_TYPE),
            "state" => Some(IDX_STATE),
            "hasIncident" => Some(IDX_INCIDENT),
            "incidentKey" => Some(IDX_INCIDENT_KEY),
            "tenantId" => Some(IDX_TENANT),
            "startDate" => Some(IDX_START),
            other => panic!("undeclared index for {other}"),
        };
        with_rows(|c, rows| {
            for f in fields() {
                let v = samples(f, rows).remove(0);
                for &op in f.ops {
                    let values = match op {
                        Op::In => vec![v.clone(), v.clone()],
                        _ => vec![v.clone()],
                    };
                    let spec = QuerySpec {
                        predicates: vec![Predicate::new(f.name, op, values)],
                        limit: 50,
                        ..QuerySpec::default()
                    };
                    let plan = explain_spec(c, &ELEMENT_INSTANCES, &spec).unwrap();
                    assert!(
                        !plan_scans(&plan, "element_instances"),
                        "{} {op:?} scans: {plan:?}",
                        f.name
                    );
                    match index_of(f.name) {
                        // A `DESC` twin or a `(filter, sort)` composite of the
                        // same leading column (#4001) serves the filter too.
                        Some(idx) => assert!(
                            plan_uses_index(&plan, idx)
                                || plan.iter().any(|l| l.contains(&format!("INDEX {idx}_"))),
                            "{} {op:?} must use {idx}: {plan:?}",
                            f.name
                        ),
                        None if f.name == "processInstanceKey" => assert!(
                            // Any `instance_key`-leading index (#4182).
                            plan.iter().any(|l| l.contains("(instance_key=?")),
                            "processInstanceKey {op:?}: {plan:?}"
                        ),
                        // The key is the rowid: a primary-key search.
                        None => assert!(
                            plan.iter().any(|l| l.contains("INTEGER PRIMARY KEY")),
                            "{} {op:?}: {plan:?}",
                            f.name
                        ),
                    }
                }
            }
        });
    }

    /// `count` is the exact number of matches of a pushed-down filter and
    /// reads only an index.
    #[test]
    fn count_matches_the_reference_and_reads_an_index() {
        with_rows(|c, rows| {
            for f in fields() {
                for v in samples(f, rows) {
                    let preds = vec![Predicate::new(f.name, Op::Eq, vec![v])];
                    let spec = QuerySpec {
                        predicates: preds.clone(),
                        limit: 1,
                        ..QuerySpec::default()
                    };
                    let want = rows
                        .iter()
                        .filter(|r| spec_matches(&ELEMENT_INSTANCES, *r, &preds, field_value))
                        .count() as u64;
                    assert_eq!(count(c, &spec).unwrap(), want, "{preds:?}");
                    let (sql, params, _) = count_sql(c, &ELEMENT_INSTANCES, &preds).unwrap();
                    let plan = explain(c, &sql, &params).unwrap();
                    assert!(!plan_scans(&plan, "element_instances"), "{plan:?}");
                }
            }
            assert_eq!(count(c, &QuerySpec::default()).unwrap(), rows.len() as u64);
        });
    }

    /// A filter whose repeated values reach SQLite's variable limit, some equal
    /// to a `LIMIT` a statement could bind, is counted exactly (#5173).
    #[test]
    fn count_takes_repeated_values_at_the_variable_limit() {
        with_rows(|c, rows| {
            for v in [0, 1] {
                let preds =
                    |copies| vec![Predicate::new("state", Op::In, vec![Value::Int(v); copies])];
                let want = rows
                    .iter()
                    .filter(|r| spec_matches(&ELEMENT_INSTANCES, *r, &preds(1), field_value))
                    .count() as u64;
                assert!(want > 0, "state {v}");
                for copies in [32_765, 32_766, 40_000] {
                    let spec = QuerySpec {
                        predicates: preds(copies),
                        ..QuerySpec::default()
                    };
                    assert_eq!(count(c, &spec).unwrap(), want, "{copies} of {v}");
                }
            }
        });
    }

    fn capped(c: &Connection, spec: &QuerySpec, cap: usize) -> (u64, bool) {
        let (n, complete, _) = count_capped(c, spec, cap, &mut Allowance::for_rows(cap)).unwrap();
        (n, complete)
    }

    /// `count_capped` agrees with `count` below the cap and reports a lower
    /// bound (never more than `cap`) at or above it.
    #[test]
    fn count_capped_bounds_the_total() {
        with_rows(|c, rows| {
            let n = rows.len() as u64;
            assert!(n >= 2, "fixture too small");
            let spec = QuerySpec::default();
            assert_eq!(capped(c, &spec, rows.len()), (n, true));
            assert_eq!(capped(c, &spec, rows.len() + 5), (n, true));
            assert_eq!(capped(c, &spec, 1), (1, false));
            assert_eq!(capped(c, &spec, 0), (0, false));
            for f in fields() {
                for v in samples(f, rows) {
                    let spec = QuerySpec {
                        predicates: vec![Predicate::new(f.name, Op::Eq, vec![v])],
                        ..QuerySpec::default()
                    };
                    let exact = count(c, &spec).unwrap();
                    assert_eq!(capped(c, &spec, 10_000), (exact, true));
                }
            }
        });
    }

    /// Statistics aggregate in SQL over the covering index and agree with
    /// the in-memory slot mapping (Active+incident -> incidents,
    /// Terminated -> canceled).
    #[test]
    fn instance_statistics_group_by_matches_the_reference() {
        with_rows(|c, rows| {
            let plan = explain(c, INSTANCE_STATISTICS_SQL, &[Value::Int(101)]).unwrap();
            assert!(plan_uses_index(&plan, IDX_INSTANCE_STATS), "{plan:?}");
            assert!(!plan_scans(&plan, "element_instances"), "{plan:?}");
            assert!(
                !plan.iter().any(|l| l.contains("TEMP B-TREE")),
                "GROUP BY must walk the index in order: {plan:?}"
            );
            for instance in [100_u64, 101, 102, 103, (-5_i64) as u64, 77] {
                let mut want: std::collections::BTreeMap<String, ElementCounts> =
                    std::collections::BTreeMap::new();
                for r in rows.iter().filter(|r| r.instance_key == instance) {
                    let e = want.entry(r.element_id.clone()).or_insert(ElementCounts {
                        element_id: r.element_id.clone(),
                        ..ElementCounts::default()
                    });
                    match (r.state, r.has_incident) {
                        (ElementInstanceState::Active, false) => e.active += 1,
                        (ElementInstanceState::Active, true) => e.incidents += 1,
                        (ElementInstanceState::Terminated, _) => e.canceled += 1,
                        (ElementInstanceState::Completed, _) => e.completed += 1,
                    }
                }
                let got = instance_statistics(c, instance as i64).unwrap();
                assert_eq!(got, want.into_values().collect::<Vec<_>>(), "{instance}");
            }
        });
    }

    /// #3863: the definition `GROUP BY` counts exactly the reference — the
    /// rows of the definition's running instances under that same
    /// definition — and reads only indexes, with no element-table scan.
    #[test]
    fn definition_statistics_group_by_matches_the_reference() {
        // (key, definition key, state code): running, running under the
        // other definition, completed, terminating (still running), and an
        // instance migrated away from `7` (its rows under `7` are history).
        let instances: [(i64, &str, i64); 5] = [
            (100, "7", 0),
            (101, "8", 0),
            (102, "7", 1),
            (103, "7", 3),
            (-5, "9", 0),
        ];
        with_rows(|c, rows| {
            for (key, def, state) in instances {
                c.execute(
                    "INSERT INTO process_instances (key, process_id, process_definition_id, \
                     process_definition_key, version, state, start_date_ms, has_incident, \
                     tags) VALUES (?1, 'p', 'p', ?2, 1, ?3, 0, 0, '[]')",
                    rusqlite::params![key, def, state],
                )
                .unwrap();
            }
            let plan = explain(c, DEFINITION_STATISTICS_SQL, &[Value::Text("7".into())]).unwrap();
            assert!(plan_uses_index(&plan, IDX_DEFINITION_STATS), "{plan:?}");
            assert!(!plan_scans(&plan, "element_instances"), "{plan:?}");
            assert!(!plan_scans(&plan, "process_instances"), "{plan:?}");
            for def in ["7", "8", "9", "absent"] {
                let running: Vec<u64> = instances
                    .iter()
                    .filter(|(_, d, s)| *d == def && *s != 1 && *s != 2)
                    .map(|(k, _, _)| *k as u64)
                    .collect();
                let mut want: std::collections::BTreeMap<String, ElementCounts> =
                    std::collections::BTreeMap::new();
                for r in rows.iter().filter(|r| {
                    running.contains(&r.instance_key) && r.process_definition_key == def
                }) {
                    let e = want.entry(r.element_id.clone()).or_insert(ElementCounts {
                        element_id: r.element_id.clone(),
                        ..ElementCounts::default()
                    });
                    match (r.state, r.has_incident) {
                        (ElementInstanceState::Active, false) => e.active += 1,
                        (ElementInstanceState::Active, true) => e.incidents += 1,
                        (ElementInstanceState::Terminated, _) => e.canceled += 1,
                        (ElementInstanceState::Completed, _) => e.completed += 1,
                    }
                }
                let got = definition_statistics(c, def).unwrap();
                assert_eq!(got, want.into_values().collect::<Vec<_>>(), "{def}");
            }
            // The reference is not vacuous: definition 7 has running rows.
            assert!(!definition_statistics(c, "7").unwrap().is_empty());
        });
    }

    /// #3863: a store written before [`IDX_DEFINITION_STATS`] gains it on
    /// open, and the definition statistics plan uses it there.
    #[test]
    fn definition_statistics_index_is_added_to_an_older_store() {
        let (store, dir) =
            super::super::tests::reopen_without_indexes("3863", &[IDX_DEFINITION_STATS]);
        store
            .with_read_conn(|c| {
                let plan = explain(c, DEFINITION_STATISTICS_SQL, &[Value::Text("7".into())])?;
                assert!(plan_uses_index(&plan, IDX_DEFINITION_STATS), "{plan:?}");
                Ok(())
            })
            .unwrap();
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Inserts `completed` finished rows with 60 active ones spread evenly
    /// among them, all otherwise alike.
    fn seed_history(c: &Connection, completed: i64) {
        const ACTIVE: i64 = 60;
        let alike = |key: i64, state| ElementInstanceRow {
            element_instance_key: key as u64,
            state,
            ..row(1)
        };
        let gap = completed / ACTIVE;
        let mut rows: Vec<ElementInstanceRow> = (0..completed)
            .map(|i| alike(i * 2 + 1, ElementInstanceState::Completed))
            .collect();
        rows.extend((0..ACTIVE).map(|i| alike(i * gap * 2 + 2, ElementInstanceState::Active)));
        insert(c, &rows);
    }

    /// The `state = ACTIVE` search, alone and with each broad filter the
    /// handler pushes beside it.
    fn active_specs() -> Vec<QuerySpec> {
        let active = || Predicate::new("state", Op::Eq, vec![Value::Int(0)]);
        let mut out = vec![vec![active()]];
        for f in [
            "processDefinitionKey",
            "processDefinitionId",
            "type",
            "tenantId",
        ] {
            out.push(vec![
                Predicate::new(f, Op::Eq, vec![field_value(&row(1), f)]),
                active(),
            ]);
        }
        out.into_iter()
            .map(|predicates| QuerySpec {
                predicates,
                limit: 1,
                ..QuerySpec::default()
            })
            .collect()
    }

    /// #4485: the active-state page and its count both seek a state index.
    #[test]
    fn active_state_search_and_count_seek_a_state_index() {
        with_rows(|c, _| {
            for spec in active_specs() {
                let page = explain_spec(c, &ELEMENT_INSTANCES, &spec).unwrap();
                let (filter, params) =
                    crate::query::read::exact_where(&ELEMENT_INSTANCES, &spec.predicates).unwrap();
                let sql = format!("SELECT 1 FROM element_instances{filter} LIMIT 100");
                let count = explain(c, &sql, &params).unwrap();
                for plan in [page, count] {
                    assert!(
                        plan.iter()
                            .any(|l| l.contains(&format!("INDEX {IDX_STATE}"))
                                && l.contains("(state=?)")),
                        "{:?}: {plan:?}",
                        spec.predicates
                    );
                }
            }
        });
    }

    /// #4485: neither the page nor the count grows with completed history.
    #[test]
    fn active_state_search_reads_only_active_rows() {
        for spec in active_specs() {
            let cost = |completed| {
                let store = ReadStore::open(None).unwrap();
                store
                    .with_read_conn(|c| {
                        seed_history(c, completed);
                        let opts = crate::query::ReadOptions {
                            budget: crate::query::RowBudget(1_000),
                            explain: false,
                            split: None,
                        };
                        let (page, stats) = crate::query::select_page(
                            c,
                            &ELEMENT_INSTANCES,
                            &spec,
                            opts,
                            |_, _, _| Ok(true),
                            fetch,
                        )?;
                        assert_eq!(page.items.len(), 1);
                        assert!(stats.rows_scanned <= 2, "{stats:?}");
                        let (n, complete, counted) = count_capped(
                            c,
                            &spec,
                            COUNT_SCAN_CAP,
                            &mut Allowance::for_rows(COUNT_SCAN_CAP),
                        )?;
                        assert_eq!((n, complete, counted.rows_scanned), (60, true, 60));
                        assert!(stats.vm_steps > 0 && counted.vm_steps > 0);
                        Ok(stats.vm_steps + counted.vm_steps)
                    })
                    .unwrap()
            };
            let (small, large) = (cost(600), cost(6_000));
            assert!(
                large <= small + small / 10,
                "{:?}: {small} steps at 600 completed, {large} at 6000",
                spec.predicates
            );
        }
    }
}
