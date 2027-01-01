//! `process` family routes (handlers in `server/src/search/process.rs`); see `mod.rs`.
//!
//! Both routes run on the query layer (ADR 0073): each probe issues the
//! handler's compiled keyset read of one page of keys, then fetches only that
//! page's rows (narrow-then-fetch).

use nanobpmn_read_model::ReadStore;
use nanobpmn_read_model::query::resources::process::{PROCESS_DEFINITIONS, PROCESS_INSTANCES};
use nanobpmn_read_model::query::{
    Cursor, Op, PageDirection, Predicate, QuerySpec, ReadOptions, RowBudget, Sort, Value,
};

use super::{PAGE, ProbeOutcome, SEARCH_BUDGET_MS, SearchRoute, fixture, outcome};

/// One page through the layer, then a deep cursored page (#3922): the
/// `searchBefore` page ending at the very last row (a one-row tail), so the
/// cursor sits behind the whole history and the page is populated even when
/// the fixture is smaller than a page. A keyset read that scanned the
/// history before its cursor would show here, not on the first page.
fn layer_page(
    s: &ReadStore,
    resource: &nanobpmn_read_model::query::ResourceDecl,
    spec: QuerySpec,
    fetch: fn(&ReadStore, u64) -> bool,
) -> ProbeOutcome {
    let first = one_page(s, resource, spec.clone(), fetch);
    let tail = QuerySpec {
        direction: PageDirection::Before,
        limit: 1,
        ..spec.clone()
    };
    let Some(cursor) = tail_cursor(s, resource, &tail) else {
        return first;
    };
    let deep = one_page(
        s,
        resource,
        QuerySpec {
            cursor: Some(cursor),
            direction: PageDirection::Before,
            ..spec
        },
        fetch,
    );
    ProbeOutcome {
        rows_scanned: first.rows_scanned + deep.rows_scanned,
        rows_returned: first.rows_returned.max(deep.rows_returned),
    }
}

/// The one-row tail page's cursor (for the deep probe).
fn tail_cursor(
    s: &ReadStore,
    resource: &nanobpmn_read_model::query::ResourceDecl,
    spec: &QuerySpec,
) -> Option<Cursor> {
    let opts = ReadOptions {
        budget: RowBudget(spec.limit.saturating_add(1)),
        explain: false,
        split: None,
    };
    let (page, _) = s
        .select_keys(resource, spec, opts, &mut |_, _, _| Ok(true))
        .unwrap_or_else(|e| panic!("{} query-layer probe failed: {e:?}", resource.table));
    page.first
}

/// One page through the layer: the rows phase 1 scanned plus the page fetch.
fn one_page(
    s: &ReadStore,
    resource: &nanobpmn_read_model::query::ResourceDecl,
    spec: QuerySpec,
    fetch: fn(&ReadStore, u64) -> bool,
) -> ProbeOutcome {
    let opts = ReadOptions {
        budget: RowBudget(spec.limit.saturating_add(1)),
        explain: false,
        split: None,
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
        sort: sort.into_iter().collect(),
        cursor: None,
        direction: PageDirection::After,
        limit: PAGE as usize,
    }
}

/// `processDefinitionId = <the last fixture definition>`, newest first; then
/// a selective filter whose order no composite index serves (#3886):
/// `state = 0` (the fixture's ~2% open instances) newest first, first page
/// and deep cursor. Both costs sum into the route's probe, so a filtered
/// deep keyset read that degrades to walking the history shows here.
fn instances_probe(s: &ReadStore) -> ProbeOutcome {
    let by_definition = definition_page(s);
    let selective = layer_page(
        s,
        &PROCESS_INSTANCES,
        spec(
            vec![Predicate::new("state", Op::Eq, vec![Value::Int(0)])],
            Some(Sort {
                field: "startDate".to_string(),
                descending: true,
            }),
        ),
        |s, k| s.process_instance(k).is_some(),
    );
    ProbeOutcome {
        rows_scanned: by_definition.rows_scanned + selective.rows_scanned,
        rows_returned: by_definition.rows_returned.max(selective.rows_returned),
    }
}

fn definition_page(s: &ReadStore) -> ProbeOutcome {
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
