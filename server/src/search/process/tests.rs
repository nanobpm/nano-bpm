//! Differential tests (ADR 0073, epic #3641): the process-family searches on
//! the query layer return exactly the in-memory reference's items, order and
//! cursor pages for every declared filter operator and sort.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "test module")]

use nanobpmn_engine_core::Event;

use super::*;

fn xml(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="d" targetNamespace="t">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="s"/>
  </bpmn:process>
</bpmn:definitions>"#
    )
}

/// Instances 1..=40 over definitions a/b/c, mixed states and start dates.
async fn seeded() -> ServerImpl {
    let server = ServerImpl::default();
    // `ServerImpl::default` seeds the `demo` definition through a detached
    // commit whose projection lands asynchronously; wait for it so the
    // fixture is fixed before any comparison reads it.
    let mut waited = 0;
    while !server
        .store
        .process_definitions()
        .iter()
        .any(|d| d.process_id == "demo")
    {
        assert!(waited < 5000, "demo definition never projected");
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        waited += 1;
    }
    let shard = &server.store.shards()[0].1;
    let mut events: Vec<Event> = Vec::new();
    let defs = [
        ("a", 1, 101u64),
        ("a", 2, 102),
        ("b", 1, 103),
        ("c", 1, 104),
        ("c", 2, 105),
        ("c", 3, 106),
    ];
    for (i, (id, version, key)) in defs.iter().enumerate() {
        events.push(Event::ProcessDeployed {
            deployment_key: 900 + i as u64,
            process_definition_key: *key,
            version: *version,
            process: parse_bpmn(&xml(id)).unwrap().remove(0),
        });
    }
    for k in 1u64..=40 {
        let (id, version, def) = defs[(k as usize * 7) % defs.len()];
        events.push(Event::ProcessInstanceCreated {
            instance_key: k,
            process_id: id.to_string(),
            variables: std::collections::BTreeMap::new(),
            // Duplicated start dates exercise the key tiebreak.
            created_at: 1_700_000_000_000 + (k % 9) * 1000,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: def,
            version,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        });
        match k % 5 {
            0 => events.push(Event::ProcessInstanceCompleted { instance_key: k }),
            1 => events.push(Event::ProcessInstanceTerminated {
                instance_key: k,
                terminated_at: 0,
            }),
            2 => events.push(Event::ProcessInstanceSuspended {
                instance_key: k,
                at: 1_700_000_900_000,
            }),
            3 if k % 3 == 0 => events.push(Event::ProcessInstanceTerminating { instance_key: k }),
            _ => {}
        }
    }
    let refs: Vec<&Event> = events.iter().collect();
    shard.export(&refs).unwrap();
    server
}

fn cursor_page(
    after: Option<String>,
    before: Option<String>,
    limit: u16,
) -> models::SearchQueryPageRequest {
    match before {
        Some(b) => models::SearchQueryPageRequest::CursorBackwardPagination(
            models::CursorBackwardPagination {
                before: Some(b),
                limit: Some(limit),
            },
        ),
        None => models::SearchQueryPageRequest::CursorForwardPagination(
            models::CursorForwardPagination {
                after,
                limit: Some(limit),
            },
        ),
    }
}

fn cursor_str(c: &types::Nullable<String>) -> Option<String> {
    match c {
        types::Nullable::Present(s) => Some(s.clone()),
        types::Nullable::Null => None,
    }
}

async fn instances(
    server: &ServerImpl,
    q: models::ProcessInstanceSearchQuery,
) -> models::ProcessInstanceSearchQueryResult {
    match server.search_process_instances_impl(&Some(q)).await {
        Ok(apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult(r)) => r,
        other => panic!("expected 200, got {other:?}"),
    }
}

/// Walks every page forward, then backward from the last page, and checks
/// both walks reproduce the reference order.
async fn check_instances(
    server: &ServerImpl,
    filter: Option<models::ProcessInstanceFilter>,
    sort: Option<Vec<models::ProcessInstanceSearchQuerySortRequest>>,
) {
    let all = models::ProcessInstanceSearchQuery {
        filter: filter.clone(),
        sort: sort.clone(),
        page: Some(cursor_page(None, None, 1000)),
    };
    let expected: Vec<String> = nanobpmn_search::process_instance::search_process_instances(
        &server.read_source(),
        Some(&all),
    )
    .unwrap()
    .items
    .into_iter()
    .map(|i| i.process_instance_key.0)
    .collect();
    let label = format!("{filter:?} {sort:?}");

    let mut got = Vec::new();
    let mut after = None;
    let mut pages = Vec::new();
    loop {
        let r = instances(
            server,
            models::ProcessInstanceSearchQuery {
                filter: filter.clone(),
                sort: sort.clone(),
                page: Some(cursor_page(after.clone(), None, 3)),
            },
        )
        .await;
        if r.items.is_empty() {
            break;
        }
        if after.is_none() && r.items.len() < 3 {
            assert_eq!(r.page.total_items, expected.len() as i64, "{label}");
            assert!(!r.page.has_more_total_items, "{label}");
        }
        assert!(r.page.total_items >= r.items.len() as i64, "{label}");
        got.extend(r.items.iter().map(|i| i.process_instance_key.0.clone()));
        after = cursor_str(&r.page.end_cursor);
        pages.push(r);
    }
    assert_eq!(got, expected, "forward walk: {label}");

    let mut back = Vec::new();
    if let Some(last) = pages.last() {
        let mut before = cursor_str(&last.page.start_cursor);
        back.extend(
            last.items
                .iter()
                .rev()
                .map(|i| i.process_instance_key.0.clone()),
        );
        while let Some(b) = before.clone() {
            let r = instances(
                server,
                models::ProcessInstanceSearchQuery {
                    filter: filter.clone(),
                    sort: sort.clone(),
                    page: Some(cursor_page(None, Some(b), 3)),
                },
            )
            .await;
            if r.items.is_empty() {
                break;
            }
            back.extend(
                r.items
                    .iter()
                    .rev()
                    .map(|i| i.process_instance_key.0.clone()),
            );
            before = cursor_str(&r.page.start_cursor);
        }
    }
    back.reverse();
    assert_eq!(back, expected, "backward walk: {label}");
}

fn sorts() -> Vec<Option<Vec<models::ProcessInstanceSearchQuerySortRequest>>> {
    let mut out = vec![None];
    for field in [
        "processInstanceKey",
        "processDefinitionId",
        "startDate",
        "hasIncident",
        "processDefinitionVersion",
    ] {
        for order in [models::SortOrderEnum::Asc, models::SortOrderEnum::Desc] {
            out.push(Some(vec![
                serde_json::from_value(serde_json::json!({
                    "field": field,
                    "order": order,
                }))
                .unwrap(),
            ]));
        }
    }
    out
}

fn instance_filters() -> Vec<models::ProcessInstanceFilter> {
    let f = |v: serde_json::Value| -> models::ProcessInstanceFilter {
        serde_json::from_value(v).unwrap()
    };
    vec![
        f(serde_json::json!({})),
        f(serde_json::json!({"processInstanceKey": "7"})),
        f(serde_json::json!({"processInstanceKey": {"$eq": "8"}})),
        f(serde_json::json!({"processInstanceKey": {"$in": ["3", "9", "27", "999"]}})),
        f(serde_json::json!({"processDefinitionId": "a"})),
        f(serde_json::json!({"processDefinitionId": {"$in": ["b", "c"]}})),
        f(serde_json::json!({"processDefinitionKey": "104"})),
        f(serde_json::json!({"processDefinitionKey": {"$in": ["101", "106"]}})),
        f(serde_json::json!({"processDefinitionVersion": 2})),
        f(serde_json::json!({"processDefinitionVersion": {"$in": [1, 3]}})),
        f(serde_json::json!({"state": "ACTIVE"})),
        f(serde_json::json!({"state": "SUSPENDED"})),
        f(serde_json::json!({"state": "COMPLETED"})),
        f(serde_json::json!({"state": "TERMINATED"})),
        f(serde_json::json!({"state": {"$in": ["COMPLETED", "TERMINATED"]}})),
        f(serde_json::json!({"state": {"$in": ["ACTIVE", "COMPLETED"]}})),
        f(serde_json::json!({"hasIncident": false})),
        f(serde_json::json!({"hasIncident": true})),
        f(serde_json::json!({"processDefinitionId": "c", "state": "ACTIVE"})),
        // Not declared: answered by the reference fallback.
        f(serde_json::json!({"processDefinitionId": {"$like": "*a*"}})),
    ]
}

#[tokio::test]
async fn instance_search_on_layer_matches_reference() {
    let server = seeded().await;
    for filter in instance_filters() {
        for sort in sorts() {
            check_instances(&server, Some(filter.clone()), sort).await;
        }
    }
    check_instances(&server, None, None).await;
}

#[tokio::test]
async fn instance_cursor_outside_the_filter_is_rejected() {
    let server = seeded().await;
    let filter: models::ProcessInstanceFilter =
        serde_json::from_value(serde_json::json!({"processDefinitionId": "a"})).unwrap();
    let outside = server
        .store
        .process_instances()
        .into_iter()
        .find(|r| r.process_definition_id != "a")
        .unwrap();
    let r = server
        .search_process_instances_impl(&Some(models::ProcessInstanceSearchQuery {
            filter: Some(filter),
            sort: None,
            page: Some(cursor_page(
                Some(query::encode_cursor(outside.key)),
                None,
                3,
            )),
        }))
        .await;
    assert!(
        matches!(
            r,
            Ok(apis::process_instance::SearchProcessInstancesResponse::Status400_TheProvidedDataIsNotValid(_))
        ),
        "{r:?}"
    );
}

async fn definitions(
    server: &ServerImpl,
    q: models::ProcessDefinitionSearchQuery,
) -> models::ProcessDefinitionSearchQueryResult {
    match server.search_process_definitions_impl(&Some(q)).await {
        Ok(apis::process_definition::SearchProcessDefinitionsResponse::Status200_TheProcessDefinitionSearchResult(r)) => r,
        other => panic!("expected 200, got {other:?}"),
    }
}

#[tokio::test]
async fn definition_search_on_layer_matches_reference() {
    let server = seeded().await;
    let filters: Vec<serde_json::Value> = vec![
        serde_json::json!({}),
        serde_json::json!({"processDefinitionId": "c"}),
        serde_json::json!({"processDefinitionId": {"$in": ["a", "b"]}}),
        serde_json::json!({"processDefinitionKey": "105"}),
        serde_json::json!({"version": 1}),
        serde_json::json!({"state": "ACTIVE"}),
        serde_json::json!({"state": "SUSPENDED"}),
        serde_json::json!({"isLatestVersion": true}),
    ];
    let sort_fields = ["processDefinitionKey", "processDefinitionId", "version"];
    for fv in filters {
        let filter: models::ProcessDefinitionFilter = serde_json::from_value(fv).unwrap();
        let mut sort_options: Vec<Option<Vec<models::ProcessDefinitionSearchQuerySortRequest>>> =
            vec![None];
        for field in sort_fields {
            for order in ["ASC", "DESC"] {
                sort_options.push(Some(vec![
                    serde_json::from_value(serde_json::json!({"field": field, "order": order}))
                        .unwrap(),
                ]));
            }
        }
        for sort in sort_options {
            let keys = query::sort_keys(
                sort.as_ref(),
                |r: &models::ProcessDefinitionSearchQuerySortRequest| (r.field.clone(), r.order),
            );
            let rows = server.store.process_definitions();
            let mut matched: Vec<&readstore::ProcessDefinitionRow> = rows
                .iter()
                .filter(|d| definition_matches(&filter, d))
                .collect();
            query::sort_items(&mut matched, &keys, definition_sort_val, |d| d.key);
            let expected: Vec<String> = matched.iter().map(|d| d.key.to_string()).collect();

            let mut got = Vec::new();
            let mut after = None;
            loop {
                let r = definitions(
                    &server,
                    models::ProcessDefinitionSearchQuery {
                        filter: Some(filter.clone()),
                        sort: sort.clone(),
                        page: Some(cursor_page(after.clone(), None, 2)),
                    },
                )
                .await;
                if r.items.is_empty() {
                    break;
                }
                got.extend(r.items.iter().map(|d| d.process_definition_key.0.clone()));
                after = cursor_str(&r.page.end_cursor);
            }
            assert_eq!(got, expected, "{filter:?} {sort:?}");
        }
    }
}

/// The declared searches are answered by the keyset read (whose total past a
/// partial page is a flagged lower bound), not the full-load reference.
#[tokio::test]
async fn declared_searches_run_on_the_layer() {
    let server = seeded().await;
    let filter: models::ProcessInstanceFilter =
        serde_json::from_value(serde_json::json!({"state": "COMPLETED"})).unwrap();
    let r = instances(
        &server,
        models::ProcessInstanceSearchQuery {
            filter: Some(filter),
            sort: None,
            page: Some(cursor_page(None, None, 3)),
        },
    )
    .await;
    assert_eq!(r.items.len(), 3);
    assert!(r.page.has_more_total_items);
    assert_eq!(r.page.total_items, 4);

    let r = definitions(
        &server,
        models::ProcessDefinitionSearchQuery {
            filter: None,
            sort: None,
            page: Some(cursor_page(None, None, 2)),
        },
    )
    .await;
    assert!(r.page.has_more_total_items);
}

fn null_before(limit: u16) -> models::SearchQueryPageRequest {
    models::SearchQueryPageRequest::CursorBackwardPagination(models::CursorBackwardPagination {
        before: None,
        limit: Some(limit),
    })
}

/// `before: null` is the first page (as `query::paginate` serves it), not the
/// last, on both migrated routes.
#[tokio::test]
async fn null_backward_cursor_returns_the_first_page() {
    let server = seeded().await;
    let filter: models::ProcessInstanceFilter =
        serde_json::from_value(serde_json::json!({"state": "COMPLETED"})).unwrap();
    let q = |page| models::ProcessInstanceSearchQuery {
        filter: Some(filter.clone()),
        sort: None,
        page: Some(page),
    };
    let expected: Vec<String> = nanobpmn_search::process_instance::search_process_instances(
        &server.read_source(),
        Some(&q(null_before(2))),
    )
    .unwrap()
    .items
    .into_iter()
    .map(|i| i.process_instance_key.0)
    .collect();
    let first: Vec<String> = instances(&server, q(cursor_page(None, None, 2)))
        .await
        .items
        .into_iter()
        .map(|i| i.process_instance_key.0)
        .collect();
    let got: Vec<String> = instances(&server, q(null_before(2)))
        .await
        .items
        .into_iter()
        .map(|i| i.process_instance_key.0)
        .collect();
    assert_eq!(got, expected);
    assert_eq!(got, first);

    let dq = |page| models::ProcessDefinitionSearchQuery {
        filter: None,
        sort: None,
        page: Some(page),
    };
    let first: Vec<String> = definitions(&server, dq(cursor_page(None, None, 2)))
        .await
        .items
        .into_iter()
        .map(|d| d.process_definition_key.0)
        .collect();
    let got: Vec<String> = definitions(&server, dq(null_before(2)))
        .await
        .items
        .into_iter()
        .map(|d| d.process_definition_key.0)
        .collect();
    assert_eq!(got, first);
}

/// The first page of an unfiltered cursor walk (`after: null`) is answered by
/// the page-bounded keyset read (a flagged lower-bound total), not the
/// full-load reference.
#[tokio::test]
async fn unfiltered_cursor_walk_start_runs_on_the_layer() {
    let server = seeded().await;
    let r = instances(
        &server,
        models::ProcessInstanceSearchQuery {
            filter: None,
            sort: None,
            page: Some(cursor_page(None, None, 2)),
        },
    )
    .await;
    assert_eq!(r.items.len(), 2);
    assert!(r.page.has_more_total_items);
    assert_eq!(r.page.total_items, 3);
}

/// A row selected by phase 1 that changes between selection and fetch (e.g.
/// an ACTIVE instance completes) no longer matches: the page is abandoned to
/// the reference instead of returning an item outside its filter.
#[test]
fn fetch_selected_refuses_a_row_that_stopped_matching() {
    // key -> state as seen at fetch time; key 2 completed after selection.
    let fetched = |k: u64| Some((k, if k == 2 { "COMPLETED" } else { "ACTIVE" }));
    let active = |r: &(u64, &str)| r.1 == "ACTIVE";
    assert_eq!(
        fetch_selected(&[1, 2, 3], &ints(&[1, 2, 3]), fetched, active, |r| Some(
            Value::Int(r.0 as i64)
        )),
        None
    );
}

/// A row deleted between selection and fetch must not silently shorten the
/// page: the page is abandoned to the reference.
#[test]
fn fetch_selected_refuses_a_row_deleted_after_selection() {
    let fetched = |k: u64| (k != 2).then_some(k);
    assert_eq!(
        fetch_selected(
            &[1, 2, 3],
            &ints(&[1, 2, 3]),
            fetched,
            |_| true,
            |r| Some(Value::Int(*r as i64))
        ),
        None
    );
}

/// Unchanged rows come back in selection order.
#[test]
fn fetch_selected_keeps_selection_order_when_nothing_changed() {
    assert_eq!(
        fetch_selected(
            &[3, 1, 2],
            &ints(&[3, 1, 2]),
            Some,
            |_: &u64| true,
            |r| Some(Value::Int(*r as i64))
        ),
        Some(vec![3, 1, 2])
    );
}

fn ints(v: &[i64]) -> Vec<Value> {
    v.iter().map(|i| Value::Int(*i)).collect()
}

/// `hasIncident ASC`, unfiltered: rows 1..3 were selected with
/// `hasIncident = false`, then row 1 raised an incident before the fetch.
/// The row still matches the (empty) filter, but accepting it would return
/// `[true, false, false]` out of order and move the end cursor, so the page
/// is abandoned to the reference.
#[test]
fn fetch_selected_refuses_a_row_whose_sort_value_changed() {
    let fetched = |k: u64| Some((k, k == 1));
    let has_incident = |r: &(u64, bool)| Some(Value::Int(i64::from(r.1)));
    assert_eq!(
        fetch_selected(
            &[1, 2, 3],
            &ints(&[0, 0, 0]),
            fetched,
            |_| true,
            has_incident
        ),
        None
    );
}

/// A selection whose sort values do not line up with its keys is refused.
#[test]
fn fetch_selected_refuses_a_misaligned_selection() {
    assert_eq!(
        fetch_selected(
            &[1, 2],
            &ints(&[1]),
            Some,
            |_: &u64| true,
            |r| Some(Value::Int(*r as i64))
        ),
        None
    );
}

fn offset_query(filter: serde_json::Value) -> Option<models::ProcessDefinitionSearchQuery> {
    Some(models::ProcessDefinitionSearchQuery {
        filter: Some(serde_json::from_value(filter).unwrap()),
        sort: None,
        page: Some(serde_json::from_value(serde_json::json!({"from": 0, "limit": 100})).unwrap()),
    })
}

/// #4325: an unrestricted request the layer cannot express (here
/// `isLatestVersion` with offset paging) is served from a bounded window of
/// definitions, with the same items as the reference over every definition.
#[tokio::test]
async fn unrestricted_fallback_within_the_window_matches_reference() {
    let server = seeded().await;
    let total = server.store.process_definitions().len();
    for fv in [
        serde_json::json!({"isLatestVersion": true}),
        serde_json::json!({"isLatestVersion": false}),
        serde_json::json!({"name": "c"}),
        serde_json::json!({}),
    ] {
        let filter: models::ProcessDefinitionFilter = serde_json::from_value(fv.clone()).unwrap();
        let mut expected: Vec<u64> = server
            .store
            .process_definitions()
            .iter()
            .filter(|d| definition_matches(&filter, d))
            .map(|d| d.key)
            .collect();
        expected.sort_unstable();
        // Exactly at the window: served.
        match server
            .search_process_definitions_windowed(&offset_query(fv.clone()), total)
            .await
        {
            Ok(apis::process_definition::SearchProcessDefinitionsResponse::Status200_TheProcessDefinitionSearchResult(r)) => {
                let got: Vec<u64> = r
                    .items
                    .iter()
                    .map(|d| d.process_definition_key.0.parse().unwrap())
                    .collect();
                assert_eq!(got, expected, "{fv}");
            }
            other => panic!("expected 200 for {fv}, got {other:?}"),
        }
    }
}

/// #4325: past the window the fallback refuses with a 400 naming the
/// narrowing to use, instead of loading every definition.
#[tokio::test]
async fn unrestricted_fallback_past_the_window_is_rejected() {
    let server = seeded().await;
    let total = server.store.process_definitions().len();
    match server
        .search_process_definitions_windowed(
            &offset_query(serde_json::json!({"isLatestVersion": true})),
            total - 1,
        )
        .await
    {
        Ok(apis::process_definition::SearchProcessDefinitionsResponse::Status400_TheProvidedDataIsNotValid(p)) => {
            let detail = format!("{p:?}");
            assert!(detail.contains("process definitions are deployed"), "{detail}");
        }
        other => panic!("expected 400, got {other:?}"),
    }
}

#[test]
fn only_a_key_narrowed_instance_filter_skips_scan_admission() {
    let q = |filter: serde_json::Value| -> models::ProcessInstanceSearchQuery {
        serde_json::from_value(serde_json::json!({ "filter": filter })).unwrap()
    };
    assert!(!process_instance_fallback_is_selective(None));
    assert!(process_instance_fallback_is_selective(Some(&q(
        serde_json::json!({"processInstanceKey": "7"})
    ))));
    assert!(!process_instance_fallback_is_selective(Some(&q(
        serde_json::json!({"state": "ACTIVE"})
    ))));
    // A secondary-table facet may read the whole variables table.
    assert!(!process_instance_fallback_is_selective(Some(&q(
        serde_json::json!({
            "processInstanceKey": "7",
            "variables": [{"name": "x", "value": "1"}]
        })
    ))));
}

/// Every page the unfiltered key-ordered fast path serves skips scan
/// admission, not just the first: a nonzero offset is an indexed page too
/// (#4392). A filtered or field-sorted page still queues.
#[test]
fn an_unfiltered_offset_page_skips_scan_admission() {
    let q = |v: serde_json::Value| -> models::ProcessInstanceSearchQuery {
        serde_json::from_value(v).unwrap()
    };
    assert!(unrestricted_instance_fallback_is_selective(None));
    assert!(unrestricted_instance_fallback_is_selective(Some(&q(
        serde_json::json!({"page": {"from": 20, "limit": 20}})
    ))));
    assert!(unrestricted_instance_fallback_is_selective(Some(&q(
        serde_json::json!({
            "page": {"from": 20, "limit": 20},
            "sort": [{"field": "processInstanceKey", "order": "DESC"}]
        })
    ))));
    assert!(!unrestricted_instance_fallback_is_selective(Some(&q(
        serde_json::json!({"page": {"from": 20, "limit": 20}, "filter": {"state": "ACTIVE"}})
    ))));
    assert!(!unrestricted_instance_fallback_is_selective(Some(&q(
        serde_json::json!({
            "page": {"from": 20, "limit": 20},
            "sort": [{"field": "startDate"}]
        })
    ))));
}

/// A deep offset walks every skipped row on an indexed reader, so it queues
/// for scan admission like any other scan (#4392 review).
#[test]
fn a_deep_unfiltered_offset_page_queues_for_scan_admission() {
    let max = nanobpmn_search::process_instance::MAX_UNADMITTED_PAGE_ROWS;
    let q = |from: usize| -> models::ProcessInstanceSearchQuery {
        serde_json::from_value(serde_json::json!({"page": {"from": from, "limit": 20}})).unwrap()
    };
    assert!(unrestricted_instance_fallback_is_selective(Some(&q(
        max - 20
    ))));
    assert!(!unrestricted_instance_fallback_is_selective(Some(&q(
        max - 19
    ))));
    assert!(!unrestricted_instance_fallback_is_selective(Some(&q(
        1_000_000
    ))));
}

/// A count-only page (`limit: 0`) fetches no rows and walks no offset, so even
/// a deep `from` skips scan admission (#4392 review).
#[test]
fn a_count_only_unfiltered_page_skips_scan_admission_at_any_offset() {
    let q = |from: usize| -> models::ProcessInstanceSearchQuery {
        serde_json::from_value(serde_json::json!({"page": {"from": from, "limit": 0}})).unwrap()
    };
    assert!(unrestricted_instance_fallback_is_selective(Some(&q(0))));
    assert!(unrestricted_instance_fallback_is_selective(Some(&q(
        1_000_000
    ))));
}

/// #4235: an incident created or resolved on a page's boundary row between
/// page reads must not move the REST walk. The REST cursor pins the boundary
/// row's sort value as read, so under a `hasIncident` sort every other
/// instance is still returned exactly once (the toggled one at most twice),
/// walking forward from an `endCursor` and backward from a `startCursor`.
#[tokio::test]
async fn boundary_row_toggled_between_pages_never_skips_or_repeats_other_rows() {
    for descending in [false, true] {
        for backward in [false, true] {
            let server = seeded().await;
            let all: Vec<u64> = server
                .store
                .process_instances()
                .iter()
                .map(|r| r.key)
                .collect();
            let sort: Vec<models::ProcessInstanceSearchQuerySortRequest> = vec![
                serde_json::from_value(serde_json::json!({
                    "field": "hasIncident",
                    "order": if descending { "DESC" } else { "ASC" },
                }))
                .unwrap(),
            ];
            let query = |after: Option<String>, before: Option<String>| {
                models::ProcessInstanceSearchQuery {
                    filter: None,
                    sort: Some(sort.clone()),
                    page: Some(cursor_page(after, before, 5)),
                }
            };
            let keys = |r: &models::ProcessInstanceSearchQueryResult| -> Vec<u64> {
                r.items
                    .iter()
                    .map(|i| i.process_instance_key.0.parse().unwrap())
                    .collect()
            };
            // Backward: start from the last page (the reverse walk of the
            // forward one), then page towards the front.
            let mut first = instances(&server, query(None, None)).await;
            if backward {
                loop {
                    let next =
                        instances(&server, query(cursor_str(&first.page.end_cursor), None)).await;
                    if next.items.is_empty() {
                        break;
                    }
                    first = next;
                }
            }
            let mut walked = keys(&first);
            let boundary = if backward {
                *walked.first().unwrap()
            } else {
                *walked.last().unwrap()
            };
            // Toggle the boundary row's sort value before the next page.
            server.store.shards()[0]
                .1
                .with_read_conn(|c| {
                    c.execute(
                        "UPDATE process_instances SET has_incident = 1 - has_incident \
                         WHERE key = ?1",
                        [boundary as i64],
                    )?;
                    Ok(())
                })
                .unwrap();
            let mut page = first;
            for _ in 0..100 {
                let r = if backward {
                    instances(&server, query(None, cursor_str(&page.page.start_cursor))).await
                } else {
                    instances(&server, query(cursor_str(&page.page.end_cursor), None)).await
                };
                if r.items.is_empty() {
                    break;
                }
                walked.extend(keys(&r));
                page = r;
            }
            let ctx = format!("descending={descending} backward={backward} toggled {boundary}");
            for k in &all {
                let n = walked.iter().filter(|w| *w == k).count();
                if *k == boundary {
                    assert!((1..=2).contains(&n), "{ctx}: toggled row seen {n} times");
                } else {
                    assert_eq!(n, 1, "{ctx}: row {k} seen {n} times; walked {walked:?}");
                }
            }
        }
    }
}

/// An explicit `processInstanceKey` sort is immutable key order: its pages
/// keep issuing legacy 12-character key cursors (#4235).
#[tokio::test]
async fn key_sorted_pages_issue_legacy_key_cursors() {
    let server = seeded().await;
    for order in ["ASC", "DESC"] {
        let sort: Vec<models::ProcessInstanceSearchQuerySortRequest> = vec![
            serde_json::from_value(serde_json::json!({
                "field": "processInstanceKey", "order": order,
            }))
            .unwrap(),
        ];
        let r = instances(
            &server,
            models::ProcessInstanceSearchQuery {
                filter: None,
                sort: Some(sort),
                page: Some(cursor_page(None, None, 2)),
            },
        )
        .await;
        for c in [&r.page.start_cursor, &r.page.end_cursor] {
            let c = cursor_str(c).expect("cursor");
            assert_eq!(c.len(), 12, "{order}: {c}");
            assert!(nanobpmn_search::query::decode_cursor(&c).is_some());
        }
    }
}

/// #4182: `processDefinitionKey` with a `state` costs its matches, not the
/// version's other instances, on the predicates the REST request compiles to.
#[tokio::test]
async fn definition_and_state_searches_do_not_scale_with_other_states() {
    // Three instances in `state` of one version, among `others` of it in
    // `other` and `others` of another version in `state`.
    fn store(state: &str, other: &str, others: u64) -> ServerImpl {
        let server = ServerImpl::default();
        let mut events = Vec::new();
        for k in 1..=2 * others + 3 {
            events.push(Event::ProcessInstanceCreated {
                instance_key: k,
                process_id: "p".to_string(),
                variables: std::collections::BTreeMap::new(),
                created_at: k,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: if k > others && k <= 2 * others {
                    102
                } else {
                    101
                },
                version: 1,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            });
            let state = if k > others { state } else { other };
            match state {
                "COMPLETED" => events.push(Event::ProcessInstanceCompleted { instance_key: k }),
                "TERMINATED" => events.push(Event::ProcessInstanceTerminated {
                    instance_key: k,
                    terminated_at: 0,
                }),
                "SUSPENDED" => events.push(Event::ProcessInstanceSuspended {
                    instance_key: k,
                    at: 1,
                }),
                _ => {}
            }
        }
        let refs: Vec<&Event> = events.iter().collect();
        server.store.shards()[0].1.export(&refs).unwrap();
        server
    }
    let states = ["ACTIVE", "SUSPENDED", "COMPLETED", "TERMINATED"];
    let mut grows = Vec::new();
    for state in states {
        for other in states.into_iter().filter(|o| *o != state) {
            let small = store(state, other, 300);
            let large = store(state, other, 1_200);
            let q: models::ProcessInstanceSearchQuery = serde_json::from_value(serde_json::json!({
                "filter": {"processDefinitionKey": "101", "state": state},
                "page": {"limit": 50}
            }))
            .unwrap();
            let mut steps = Vec::new();
            for server in [&small, &large] {
                let recorder = super::super::hold::WaitRecorder::new("searchProcessInstances");
                let r = super::super::recorded(&recorder, instances(server, q.clone())).await;
                assert_eq!(r.items.len(), 3, "{state} among {other}");
                steps.push(recorder.stats().unwrap().vm_steps);
            }
            if steps[1] > steps[0] + steps[0] / 10 {
                grows.push(format!("{state} among {other}: {steps:?}"));
            }
        }
    }
    assert!(grows.is_empty(), "{grows:#?}");
}
