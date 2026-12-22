//! `process` family routes (handlers in `server/src/search/process.rs`); see `mod.rs`.
//!
//! Both routes run on the query layer (ADR 0073): each probe issues the
//! handler's compiled keyset read of one page of keys, then fetches only that
//! page's rows (narrow-then-fetch).

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::resources::process::{PROCESS_DEFINITIONS, PROCESS_INSTANCES};
use nanobpmn_read_model::query::{
    Op, PageDirection, Predicate, QuerySpec, ReadOptions, RowBudget, Sort, Value,
};

use super::{PAGE, ProbeOutcome, SEARCH_BUDGET_MS, SearchRoute, fixture, outcome};

/// One page through the layer: the rows phase 1 scanned plus the page fetch.
fn layer_page(
    s: &ReadStore,
    resource: &nanobpmn_read_model::query::ResourceDecl,
    spec: QuerySpec,
    fetch: fn(&ReadStore, u64) -> bool,
) -> ProbeOutcome {
    let opts = ReadOptions {
        budget: RowBudget(spec.limit.saturating_add(1)),
        explain: false,
    };
    // A query-layer error must fail the bench, never read as an empty
    // (unbenchmarked) fixture.
    let (page, stats) = s
        .select_keys(resource, &spec, opts, &mut |_, _, _| Ok(true))
        .unwrap_or_else(|e| panic!("{} query-layer probe failed: {e:?}", resource.table));
    let fetched = page
        .items
        .iter()
        .filter(|k| fetch(s, u64::from_ne_bytes(k.to_ne_bytes())))
        .count();
    outcome(stats.rows_scanned as usize + fetched, fetched)
}

fn spec(predicates: Vec<Predicate>, sort: Option<Sort>) -> QuerySpec {
    QuerySpec {
        predicates,
        sort,
        cursor: None,
        direction: PageDirection::After,
        limit: PAGE as usize,
    }
}

/// `processDefinitionId = <the last fixture definition>`, newest first.
fn instances_probe(s: &ReadStore) -> ProbeOutcome {
    layer_page(
        s,
        &PROCESS_INSTANCES,
        spec(
            vec![Predicate::new(
                "processDefinitionId",
                Op::Eq,
                vec![Value::Text(format!("process-{}", fixture::DEFINITIONS - 1))],
            )],
            Some(Sort {
                field: "startDate".to_string(),
                descending: true,
            }),
        ),
        |s, k| s.process_instance(k).is_some(),
    )
}

/// Every definition, by id then key.
fn definitions_probe(s: &ReadStore) -> ProbeOutcome {
    layer_page(
        s,
        &PROCESS_DEFINITIONS,
        spec(
            Vec::new(),
            Some(Sort {
                field: "processDefinitionId".to_string(),
                descending: false,
            }),
        ),
        |s, k| s.process_definition_by_key(k).is_some(),
    )
}

pub const ROUTES: &[SearchRoute] = &[
    SearchRoute {
        operation_id: "searchProcessDefinitions",
        method: "POST",
        path: "/process-definitions/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: definitions_probe,
    },
    SearchRoute {
        operation_id: "searchProcessInstances",
        method: "POST",
        path: "/process-instances/search",
        budget_ms: SEARCH_BUDGET_MS,
        expected_over_budget: false,
        probe: instances_probe,
    },
];
