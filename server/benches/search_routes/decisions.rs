//! `decisions` family routes (handlers in `server/src/search/decisions.rs`); see `mod.rs`.
//!
//! Definitions and requirements run the query-layer keyset read their
//! handlers issue (phase 1 of one default page, then the page's rows by key).
//! Decision instances is not migrated yet (no unique integer key column):
//! its probe runs the unbounded loader the handler reads today.

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::resources::decisions::{
    DECISION_DEFINITIONS, DECISION_REQUIREMENTS,
};
use nanobpmn_read_model::query::{QuerySpec, ReadOptions, ResourceDecl, RowBudget};

use super::{PAGE, ProbeOutcome, SEARCH_BUDGET_MS, SearchRoute, full_load};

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
    };
    match s.select_keys(resource, &spec, opts, &mut |_, _, _| Ok(true)) {
        Ok((page, stats)) => (
            page.items
                .iter()
                .filter_map(|k| u64::try_from(*k).ok())
                .collect(),
            stats.rows_scanned,
        ),
        Err(_) => (Vec::new(), 0),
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
        expected_over_budget: true,
        probe: |s| full_load(s.decision_instances().len()),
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
