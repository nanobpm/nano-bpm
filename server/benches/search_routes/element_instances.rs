//! `element_instances` family routes (handlers in `server/src/search/element_instances.rs`); see `mod.rs`.
//!
//! Probes run the read(s) the handler issues: the ADR 0073 query layer for the
//! migrated routes. Definition statistics still collect instance facts
//! through `instance_collection.rs` (owned by the loader-removal task).

use nanobpmn_read_model::query::{
    self as rq, QuerySpec, ReadOptions, RowBudget, resources::element_instances as ei_q,
};
use nanobpmn_read_model::{ReadStore, RowPushdown};

use super::{
    PAGE, ProbeOutcome, SEARCH_BUDGET_MS, SearchRoute, fixture_keys, outcome, unbenchmarked,
};

/// The handler's unfiltered first page: the capped `totalItems` count, a
/// keyset key walk, then one primary-key read per returned row.
fn search_page(s: &ReadStore) -> ProbeOutcome {
    let Ok((counted, _)) = s.with_read_conn(|conn| {
        ei_q::count_capped(conn, &QuerySpec::default(), ei_q::COUNT_SCAN_CAP)
    }) else {
        return ProbeOutcome::default();
    };
    let spec = QuerySpec {
        limit: PAGE as usize,
        ..QuerySpec::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(50_000),
        explain: false,
    };
    let mut residual = |_: &rq::rusqlite::Connection, _: i64, _: &[rq::Predicate]| Ok(true);
    let Ok((page, stats)) = s.select_keys(&ei_q::ELEMENT_INSTANCES, &spec, opts, &mut residual)
    else {
        return ProbeOutcome::default();
    };
    let rows = s
        .with_read_conn(|conn| ei_q::fetch(conn, &page.items))
        .map_or(0, |r| r.len());
    outcome(stats.rows_scanned as usize + counted as usize + rows, rows)
}

/// The handler's `GROUP BY` over one instance's covering index.
fn instance_statistics(s: &ReadStore) -> ProbeOutcome {
    let key = fixture_keys::PROCESS_INSTANCE as i64;
    let groups = s
        .with_read_conn(|conn| ei_q::instance_statistics(conn, key))
        .map_or(0, |g| g.len());
    outcome(groups, groups)
}

/// The handler's root point read, the root instance's rows and its incidents.
fn element_instance_incidents(s: &ReadStore) -> ProbeOutcome {
    let pi = fixture_keys::PROCESS_INSTANCE;
    let elements = s.element_instances_of_instance(pi).len();
    let incidents = s
        .incidents_matching(&RowPushdown {
            instance_keys: Some(vec![pi]),
            ..RowPushdown::default()
        })
        .len();
    outcome(elements + incidents, elements)
}

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "getProcessDefinitionStatistics",
        method: "POST",
        path: "/process-definitions/{processDefinitionKey}/statistics/element-instances",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: true,
        // Deferred to https://github.com/nanobpm/nano-bpm/issues/3863.
        // The handler collects facts through `statistics_instance_facts`
        // (definition scope + active-owner filter) on `ServerImpl`, which a
        // `ReadStore` fixture cannot reach.
        probe: unbenchmarked,
    },
    SearchRoute {
        operation_id: "getProcessInstanceStatistics",
        method: "GET",
        path: "/process-instances/{processInstanceKey}/statistics/element-instances",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: instance_statistics,
    },
    SearchRoute {
        operation_id: "searchElementInstanceIncidents",
        method: "POST",
        path: "/element-instances/{elementInstanceKey}/incidents/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: element_instance_incidents,
    },
    SearchRoute {
        operation_id: "searchElementInstances",
        method: "POST",
        path: "/element-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: search_page,
    },
];
