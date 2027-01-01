//! `decisions` family routes (handlers in `server/src/search/decisions.rs`); see `mod.rs`.
//!
//! Definitions and requirements run the query-layer keyset read their
//! handlers issue (phase 1 of one default page, then the page's rows by key).
//! Decision instances pages by its store-minted `decision_instance_key`
//! (#3871): the probe runs the same default page and the rows by key.

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::resources::decisions::{
    DECISION_DEFINITIONS, DECISION_INSTANCES, DECISION_REQUIREMENTS,
};
use nanobpmn_read_model::query::{QuerySpec, ReadOptions, ResourceDecl, RowBudget};

use super::{PAGE, ProbeOutcome, SEARCH_BUDGET_MS, SearchRoute};

/// The handler's layer read: the first default-order page of `resource`.
/// Returns the keys and the probe outcome.
fn layer_page(s: &ReadStore, resource: &ResourceDecl) -> (Vec<u64>, u64) {
    let spec = QuerySpec {
        limit: PAGE as usize,
        ..QuerySpec::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(100_000),
        explain: false,
        split: None,
    };
    match s.select_keys(resource, &spec, opts, &mut |_, _, _| Ok(true)) {
        // Engine keys are `u64` stored as `i64` (the bit pattern).
        Ok((page, stats)) => (
            page.items.iter().map(|k| *k as u64).collect(),
            stats.rows_scanned,
        ),
        // The fixture populates these tables: a failed query is a benchmark
        // failure, never a silently unbenchmarked (zero-row) route.
        Err(e) => panic!("{} layer read failed: {e:?}", resource.name),
    }
}

fn definitions(s: &ReadStore) -> ProbeOutcome {
    let (keys, scanned) = layer_page(s, &DECISION_DEFINITIONS);
    let rows = keys
        .iter()
        .filter_map(|k| s.decision_definition_by_key(*k))
        .count();
    ProbeOutcome {
        rows_scanned: scanned,
        rows_returned: rows as u64,
    }
}

fn instances(s: &ReadStore) -> ProbeOutcome {
    let (keys, scanned) = layer_page(s, &DECISION_INSTANCES);
    let rows = keys
        .iter()
        .filter_map(|k| s.decision_instance_by_instance_key(*k as i64))
        .count();
    ProbeOutcome {
        rows_scanned: scanned,
        rows_returned: rows as u64,
    }
}

fn requirements(s: &ReadStore) -> ProbeOutcome {
    let (keys, scanned) = layer_page(s, &DECISION_REQUIREMENTS);
    let rows = keys
        .iter()
        .filter_map(|k| s.decision_requirements_by_key(*k))
        .count();
    ProbeOutcome {
        rows_scanned: scanned,
        rows_returned: rows as u64,
    }
}

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchDecisionDefinitions",
        method: "POST",
        path: "/decision-definitions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: definitions,
    },
    SearchRoute {
        operation_id: "searchDecisionInstances",
        method: "POST",
        path: "/decision-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: instances,
    },
    SearchRoute {
        operation_id: "searchDecisionRequirements",
        method: "POST",
        path: "/decision-requirements/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: requirements,
    },
];
