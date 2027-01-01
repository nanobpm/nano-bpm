//! Differential tests: `searchElementInstances` on the query layer returns
//! exactly what the in-memory fallback (the shared matcher, sorter and
//! paginator) returns, for every filter, sort and page walk.
#![allow(clippy::unwrap_used, clippy::expect_used, reason = "test code")]

use nanobpmn_engine_core::Event;

use super::*;
use crate::ServerImpl;

/// Three instances, nested scopes, completed and active rows.
fn server() -> ServerImpl {
    let created = |instance_key: u64, process_id: &str| Event::ProcessInstanceCreated {
        instance_key,
        process_id: process_id.to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let activated = |instance_key: u64, element_instance_key: u64, id: &str, scope: u64| {
        Event::ElementActivated {
            instance_key,
            element_instance_key,
            element_id: id.into(),
            scope,
        }
    };
    let completed =
        |instance_key: u64, element_instance_key: u64, id: &str| Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id: id.into(),
            ended_at: 0,
        };
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[
            &created(1, "p"),
            &activated(1, 11, "review", 0),
            &completed(1, 11, "review"),
            &activated(1, 12, "approve", 0),
            &activated(1, 13, "sub", 12),
            &created(2, "q"),
            &activated(2, 21, "review", 0),
            &activated(2, 22, "approve", 21),
            &created(3, "p"),
            &activated(3, 31, "review", 0),
            &completed(3, 31, "review"),
            &activated(3, 32, "end", 0),
        ])
        .unwrap();
    server
}

fn state(
    s: models::ElementInstanceStateEnum,
) -> Option<models::ElementInstanceStateFilterProperty> {
    Some(models::ElementInstanceStateFilterProperty::ElementInstanceStateEnum(s))
}

fn state_in(
    states: Vec<models::ElementInstanceStateEnum>,
) -> Option<models::ElementInstanceStateFilterProperty> {
    let mut any = models::AdvancedElementInstanceStateFilter::new();
    any.dollar_in = Some(states);
    Some(models::ElementInstanceStateFilterProperty::AdvancedElementInstanceStateFilter(any))
}

fn filters() -> Vec<Option<models::ElementInstanceFilter>> {
    use models::ElementInstanceStateEnum::{Active, Completed, Terminated};
    let base = models::ElementInstanceFilter::new;
    let s = |v: &str| models::StringFilterProperty::String(v.to_string());
    vec![
        None,
        Some(base()),
        Some(models::ElementInstanceFilter {
            process_instance_key: Some(models::ProcessInstanceKey("1".into())),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            process_instance_key: Some(models::ProcessInstanceKey("01".into())),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            element_instance_key: Some(models::ElementInstanceKey("22".into())),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            process_definition_id: Some("p".into()),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            tenant_id: Some("<default>".into()),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            tenant_id: Some("other".into()),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            has_incident: Some(false),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            element_id: Some(models::ElementIdFilterProperty::String("review".into())),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            element_name: Some(s("approve")),
            process_instance_key: Some(models::ProcessInstanceKey("2".into())),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state(Active),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state(Completed),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state(Terminated),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state_in(vec![Active, Terminated]),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state_in(vec![Active]),
            has_incident: Some(false),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state(Active),
            has_incident: Some(true),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state(Active),
            process_definition_id: Some("p".into()),
            tenant_id: Some("<default>".into()),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state(Completed),
            process_definition_id: Some("p".into()),
            ..base()
        }),
        Some(models::ElementInstanceFilter {
            state: state(Active),
            process_instance_key: Some(models::ProcessInstanceKey("1".into())),
            ..base()
        }),
    ]
}

fn sorts() -> Vec<Option<Vec<models::ElementInstanceSearchQuerySortRequest>>> {
    let mut out = vec![None];
    for field in LAYER_SORT_FIELDS {
        for order in [models::SortOrderEnum::Asc, models::SortOrderEnum::Desc] {
            out.push(Some(vec![models::ElementInstanceSearchQuerySortRequest {
                field: (*field).to_string(),
                order: Some(order),
            }]));
        }
    }
    out
}

type Resp = apis::element_instance::SearchElementInstancesResponse;

fn result_json(r: &Resp) -> serde_json::Value {
    match r {
        Resp::Status200_TheElementInstanceSearchResult(r) => serde_json::to_value(r).unwrap(),
        Resp::Status400_TheProvidedDataIsNotValid(_) => serde_json::json!("400"),
        _ => serde_json::json!("other"),
    }
}

fn cursor(r: &serde_json::Value, which: &str) -> Option<String> {
    r.pointer(&format!("/page/{which}"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

#[tokio::test]
async fn layer_matches_the_in_memory_reference_for_every_filter_sort_and_page() {
    let server = server();
    for filter in filters() {
        for sort in sorts() {
            // Walk forward two rows at a time, then back from the end.
            let mut after: Option<String> = None;
            for _ in 0..8 {
                let q = Some(models::ElementInstanceSearchQuery {
                    filter: filter.clone(),
                    sort: sort.clone(),
                    page: Some(models::SearchQueryPageRequest::CursorForwardPagination(
                        models::CursorForwardPagination {
                            after: after.clone(),
                            limit: Some(2),
                        },
                    )),
                });
                let layer = result_json(&server.search_element_instances_impl(&q).await.unwrap());
                let reference = result_json(
                    &server
                        .search_element_instances_fallback(&q, &ReadScope::All)
                        .unwrap(),
                );
                assert_eq!(
                    layer, reference,
                    "filter {filter:?} sort {sort:?} after {after:?}"
                );
                let before = cursor(&layer, "startCursor");
                let back = Some(models::ElementInstanceSearchQuery {
                    filter: filter.clone(),
                    sort: sort.clone(),
                    page: Some(models::SearchQueryPageRequest::CursorBackwardPagination(
                        models::CursorBackwardPagination {
                            before: before.clone(),
                            limit: Some(1),
                        },
                    )),
                });
                assert_eq!(
                    result_json(&server.search_element_instances_impl(&back).await.unwrap()),
                    result_json(
                        &server
                            .search_element_instances_fallback(&back, &ReadScope::All)
                            .unwrap()
                    ),
                    "filter {filter:?} sort {sort:?} before {before:?}"
                );
                after = cursor(&layer, "endCursor");
                if after.is_none() {
                    break;
                }
            }
        }
    }
}

#[tokio::test]
async fn unknown_cursor_is_rejected_like_the_reference() {
    let server = server();
    let q = Some(models::ElementInstanceSearchQuery {
        filter: None,
        sort: None,
        page: Some(models::SearchQueryPageRequest::CursorForwardPagination(
            models::CursorForwardPagination {
                after: Some(query::encode_cursor(999)),
                limit: Some(2),
            },
        )),
    });
    assert_eq!(
        result_json(&server.search_element_instances_impl(&q).await.unwrap()),
        serde_json::json!("400")
    );
    assert_eq!(
        result_json(
            &server
                .search_element_instances_fallback(&q, &ReadScope::All)
                .unwrap()
        ),
        serde_json::json!("400")
    );
}

#[tokio::test]
async fn instance_statistics_aggregate_in_sql_like_the_row_fold() {
    let server = server();
    for key in [1u64, 2, 3, 4] {
        let rows = server.store.element_instances_of_instance(key);
        let reference = serde_json::to_value(crate::element_statistics(&rows)).unwrap();
        let sql = serde_json::to_value(server.local_instance_statistics(key).unwrap()).unwrap();
        assert_eq!(sql, reference, "instance {key}");
    }
}

#[tokio::test]
async fn every_differential_case_is_served_by_the_layer_not_the_fallback() {
    let server = server();
    for filter in filters() {
        for sort in sorts() {
            let keys = query::sort_keys(
                sort.as_ref(),
                |r: &models::ElementInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
            );
            let plan = layer_plan(filter.as_ref(), &keys, None)
                .expect("the layer serves the request")
                .expect("no cursor to decode");
            let page = server.layer_page(filter.as_ref(), plan);
            assert!(
                matches!(page, Ok(Ok(_))),
                "filter {filter:?} sort {sort:?}: {:?}",
                page.err()
            );
        }
    }
}

/// Above the count cap, a residual filter (here `elementId`) that matches
/// nothing leaves the capped count a lower bound; but a first page that walked
/// every candidate saw every match, so the total is exact (`0`) and complete,
/// never `hasMoreTotalItems: true` with no further matches to find.
#[tokio::test]
async fn an_exhausted_first_page_reports_an_exact_total_above_the_count_cap() {
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    let n = u64::try_from(COUNT_SCAN_CAP).unwrap() + 1;
    let mut events = vec![Event::ProcessInstanceCreated {
        instance_key: 1,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }];
    for k in 0..n {
        events.push(Event::ElementActivated {
            instance_key: 1,
            element_instance_key: 100 + k,
            element_id: "task".into(),
            scope: 0,
        });
    }
    shard.export(&events.iter().collect::<Vec<_>>()).unwrap();
    let q = Some(models::ElementInstanceSearchQuery {
        filter: Some(models::ElementInstanceFilter {
            element_id: Some(models::ElementIdFilterProperty::String("nope".into())),
            ..models::ElementInstanceFilter::new()
        }),
        sort: None,
        page: None,
    });
    let r = result_json(&server.search_element_instances_impl(&q).await.unwrap());
    assert_eq!(
        r.pointer("/page/totalItems"),
        Some(&serde_json::json!(0)),
        "{r}"
    );
    assert_eq!(
        r.pointer("/page/hasMoreTotalItems"),
        Some(&serde_json::json!(false)),
        "{r}"
    );
}

/// #4485: a few active elements in a large completed history. Through the
/// handler, page and count together read about the active rows only, on the
/// layer and on the fallback, and the slow line reports that real cost.
#[tokio::test]
async fn an_active_search_reads_the_active_rows_and_reports_its_cost() {
    const HISTORY: u64 = 3_000;
    const ACTIVE: u64 = 5;
    let server = ServerImpl::default();
    let mut events = vec![Event::ProcessInstanceCreated {
        instance_key: 1,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }];
    for k in 0..HISTORY + ACTIVE {
        events.push(Event::ElementActivated {
            instance_key: 1,
            element_instance_key: 100 + k,
            element_id: "task".into(),
            scope: 0,
        });
        if k < HISTORY {
            events.push(Event::ElementCompleted {
                instance_key: 1,
                element_instance_key: 100 + k,
                element_id: "task".into(),
                ended_at: 0,
            });
        }
    }
    server.store.shards()[0]
        .1
        .export(&events.iter().collect::<Vec<_>>())
        .unwrap();

    let active = || models::ElementInstanceFilter {
        state: state(models::ElementInstanceStateEnum::Active),
        ..models::ElementInstanceFilter::new()
    };
    let filters = [
        active(),
        models::ElementInstanceFilter {
            has_incident: Some(false),
            ..active()
        },
        models::ElementInstanceFilter {
            process_definition_id: Some("p".into()),
            ..active()
        },
    ];
    for filter in filters {
        for fallback in [false, true] {
            let q = Some(models::ElementInstanceSearchQuery {
                filter: Some(filter.clone()),
                sort: None,
                page: Some(models::SearchQueryPageRequest::CursorForwardPagination(
                    models::CursorForwardPagination {
                        after: None,
                        limit: Some(1),
                    },
                )),
            });
            let recorder = hold::WaitRecorder::new("searchElementInstances");
            let response = super::super::recorded(&recorder, async {
                if fallback {
                    server.search_element_instances_fallback(&q, &ReadScope::All)
                } else {
                    server.search_element_instances_impl(&q).await
                }
            })
            .await
            .unwrap();
            assert_eq!(
                result_json(&response).pointer("/page/totalItems"),
                Some(&serde_json::json!(ACTIVE))
            );
            let case = format!("fallback {fallback}, filter {filter:?}");
            let stats = recorder.stats().expect("the search reports its cost");
            assert!(
                (ACTIVE..=ACTIVE * 3).contains(&stats.rows_scanned),
                "{case}: {stats:?}"
            );
            assert!((1..HISTORY).contains(&stats.vm_steps), "{case}: {stats:?}");
            let second = std::time::Duration::from_secs(1);
            let line = super::super::route_warning(
                "searchElementInstances",
                &recorder,
                recorder.waited() + second,
                second,
            )
            .unwrap();
            let want = format!(
                "rows_scanned={} vm_steps={} ",
                stats.rows_scanned, stats.vm_steps
            );
            assert!(line.contains(&want), "missing {want:?} in {line}");
        }
    }
}

/// An `ACTIVE` search filtered by `incidentKey` still narrows the fallback to
/// the state index: the fallback has no incident-key pushdown, so suppressing
/// the state there would read the whole completed history. A pinned instance
/// narrows it too (#4182): one instance can have a long history.
#[test]
fn fallback_pushes_state_with_an_incident_key() {
    let f: models::ElementInstanceFilter =
        serde_json::from_value(serde_json::json!({"state": "ACTIVE", "incidentKey": "7"})).unwrap();
    assert_eq!(
        fallback_pushdown(Some(&f)).element_states,
        Some(vec![nanobpmn_read_model::ElementInstanceState::Active])
    );
    let pinned: models::ElementInstanceFilter =
        serde_json::from_value(serde_json::json!({"state": "ACTIVE", "processInstanceKey": "7"}))
            .unwrap();
    assert_eq!(
        fallback_pushdown(Some(&pinned)).element_states,
        Some(vec![nanobpmn_read_model::ElementInstanceState::Active])
    );
}

/// One instance with `history` completed elements and one active one.
fn instance_with_history(history: u64) -> ServerImpl {
    let server = ServerImpl::default();
    let mut events = vec![Event::ProcessInstanceCreated {
        instance_key: 7,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }];
    for k in 0..=history {
        let element_id = if k == history { "last" } else { "loop" };
        events.push(Event::ElementActivated {
            instance_key: 7,
            element_instance_key: 100 + k,
            element_id: element_id.into(),
            scope: 0,
        });
        if k < history {
            events.push(Event::ElementCompleted {
                instance_key: 7,
                element_instance_key: 100 + k,
                element_id: element_id.into(),
                ended_at: 0,
            });
        }
    }
    server.store.shards()[0]
        .1
        .export(&events.iter().collect::<Vec<_>>())
        .unwrap();
    server
}

/// #4182: `processInstanceKey` with an `elementId` equality or a `state` costs
/// its matches, not the instance's history, on the predicates the REST request
/// itself compiles to, on the layer and on the in-memory fallback alike.
#[tokio::test]
async fn instance_pair_searches_do_not_scale_with_the_instance_history() {
    let cases = [
        (serde_json::json!({"elementId": "none"}), 0),
        (serde_json::json!({"elementId": {"$eq": "none"}}), 0),
        (serde_json::json!({"elementId": {"$eq": "last"}}), 1),
        (
            serde_json::json!({"elementId": {"$in": ["last", "none"]}}),
            1,
        ),
        (serde_json::json!({"elementId": {"$in": []}}), 0),
        // The part SQL does not take still filters.
        (
            serde_json::json!({"elementId": {"$eq": "last", "$like": "x*"}}),
            0,
        ),
        (
            serde_json::json!({"elementId": "last", "state": "COMPLETED"}),
            0,
        ),
        (serde_json::json!({"state": "ACTIVE"}), 1),
        (serde_json::json!({"state": "TERMINATED"}), 0),
        (
            serde_json::json!({"state": "ACTIVE", "hasIncident": false}),
            1,
        ),
        (
            serde_json::json!({"state": "ACTIVE", "elementId": "none"}),
            0,
        ),
        // The running element is no `loop`, whose history is long.
        (
            serde_json::json!({"state": "ACTIVE", "elementId": "loop"}),
            0,
        ),
    ];
    let small = instance_with_history(500);
    let large = instance_with_history(2_000);
    let mut grows = Vec::new();
    for (mut filter, matches) in cases {
        filter["processInstanceKey"] = "7".into();
        let q: Option<models::ElementInstanceSearchQuery> = Some(
            serde_json::from_value(serde_json::json!({
                "filter": filter, "page": {"limit": 50}
            }))
            .unwrap(),
        );
        for fallback in [false, true] {
            let mut steps = Vec::new();
            for server in [&small, &large] {
                let recorder = hold::WaitRecorder::new("searchElementInstances");
                let response = super::super::recorded(&recorder, async {
                    if fallback {
                        server.search_element_instances_fallback(&q, &ReadScope::All)
                    } else {
                        server.search_element_instances_impl(&q).await
                    }
                })
                .await
                .unwrap();
                assert_eq!(
                    result_json(&response).pointer("/page/totalItems"),
                    Some(&serde_json::json!(matches)),
                    "{filter}"
                );
                steps.push(recorder.stats().unwrap().vm_steps);
            }
            if steps[1] > steps[0] + steps[0] / 10 {
                grows.push(format!("fallback {fallback} {filter}: {steps:?}"));
            }
        }
    }
    assert!(grows.is_empty(), "{grows:#?}");
}

/// #4906: `startDate` and `endDate` on search and get, against the Camunda
/// response contract: the recorded instants as RFC 3339, `endDate` null while
/// the element runs and set once it completed or was terminated, and
/// `startDate` sortable both ways.
#[tokio::test]
async fn start_and_end_dates_are_the_recorded_instants() {
    let server = ServerImpl::default();
    let activating = |key: u64, id: &str, started_at| Event::ElementActivating {
        instance_key: 1,
        element_instance_key: key,
        element_id: id.into(),
        scope: 0,
        started_at,
        race: None,
    };
    server.store.shards()[0]
        .1
        .export(&[
            &Event::ProcessInstanceCreated {
                instance_key: 1,
                process_id: "p".to_string(),
                variables: std::collections::BTreeMap::new(),
                created_at: 1_000,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: 1,
                version: 1,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            },
            // Keys and start dates run in opposite directions.
            &activating(11, "open", 1_700_000_003_000),
            &activating(12, "completed", 1_700_000_002_000),
            &activating(13, "terminated", 1_700_000_001_000),
            &Event::ElementCompleted {
                instance_key: 1,
                element_instance_key: 12,
                element_id: "completed".into(),
                ended_at: 1_700_000_004_000,
            },
            &Event::ElementTerminated {
                instance_key: 1,
                element_instance_key: 13,
                element_id: "terminated".into(),
                ended_at: 1_700_000_005_500,
            },
        ])
        .unwrap();
    let want = serde_json::json!([
        [
            "terminated",
            "2023-11-14T22:13:21Z",
            "2023-11-14T22:13:25.500Z"
        ],
        ["completed", "2023-11-14T22:13:22Z", "2023-11-14T22:13:24Z"],
        ["open", "2023-11-14T22:13:23Z", null],
    ]);
    let summary = |item: &serde_json::Value| {
        serde_json::json!([item["elementId"], item["startDate"], item["endDate"]])
    };
    for order in ["ASC", "DESC"] {
        let q: Option<models::ElementInstanceSearchQuery> = Some(
            serde_json::from_value(
                serde_json::json!({"sort": [{"field": "startDate", "order": order}]}),
            )
            .unwrap(),
        );
        let body = result_json(&server.search_element_instances_impl(&q).await.unwrap());
        let violations =
            crate::response_contract::validate_operation("searchElementInstances", 200, &body);
        assert!(violations.is_empty(), "{violations:?}");
        let mut got: Vec<_> = body["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(summary)
            .collect();
        if order == "DESC" {
            got.reverse();
        }
        assert_eq!(serde_json::Value::Array(got), want, "{order}");
    }
    for (key, want) in [(13, &want[0]), (12, &want[1]), (11, &want[2])] {
        use apis::element_instance::GetElementInstanceResponse as Resp;
        let path = models::GetElementInstancePathParams {
            element_instance_key: key.to_string(),
        };
        let Resp::Status200_TheElementInstanceIsSuccessfullyReturned(found) =
            server.get_element_instance_impl(&path).await.unwrap()
        else {
            panic!("element instance {key} is found");
        };
        let body = serde_json::to_value(found).unwrap();
        let violations =
            crate::response_contract::validate_operation("getElementInstance", 200, &body);
        assert!(violations.is_empty(), "{violations:?}");
        assert_eq!(&summary(&body), want);
    }
}

/// A server whose shards are split stores (ADR 0075). `shards` has the number
/// of `task` elements of every completed instance, each in a file of its own.
fn split_server(dir: &std::path::Path, shards: &[&[u64]]) -> ServerImpl {
    use crate::search::remaining::split_total_tests::split_events;
    let shard = |partition: u64, instances: &[u64]| {
        let base = partition << nanobpmn_engine_core::LOCAL_BITS;
        let mut next = base + 1_000;
        let mut events = Vec::new();
        for (i, elements) in (1..).zip(instances) {
            let instance_key = base + i;
            events.push(Event::ProcessInstanceCreated {
                instance_key,
                process_id: "p".to_string(),
                variables: std::collections::BTreeMap::new(),
                created_at: 0,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: 0,
                version: 0,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            });
            for _ in 0..*elements {
                next += 1;
                events.push(Event::ElementActivated {
                    instance_key,
                    element_instance_key: next,
                    element_id: "task".into(),
                    scope: 0,
                });
            }
            events.push(Event::ProcessInstanceCompleted { instance_key });
        }
        std::sync::Arc::new(split_events(dir, partition, &events))
    };
    let shards = (0..)
        .zip(shards)
        .map(|(p, instances)| (p, shard(p, instances)))
        .collect();
    ServerImpl {
        store: std::sync::Arc::new(crate::readstore::ReadModel::from_shards(shards)),
        ..Default::default()
    }
}

/// Q4: a page whose candidates in the files exceed the allowance is refused.
/// The in-memory search has no allowance and would read the whole history.
#[tokio::test]
async fn a_split_page_over_its_allowance_is_refused_not_searched_in_memory() {
    const LIMIT: u16 = 10_000;
    let files = SEARCH_ROW_BUDGET / usize::from(LIMIT);
    let query = |limit| {
        serde_json::from_value(serde_json::json!({
            "sort": [{ "field": "elementId", "order": "ASC" }],
            "page": { "limit": limit },
        }))
        .unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let server = split_server(dir.path(), &[&vec![u64::from(LIMIT); files + 1]]);
    let small = server.search_element_instances_impl(&Some(query(2))).await;
    let small = result_json(&small.unwrap());
    assert_eq!(small["items"].as_array().map(Vec::len), Some(2), "{small}");
    let large = Some(query(LIMIT));
    match server.search_element_instances_impl(&large).await.unwrap() {
        Resp::Status400_TheProvidedDataIsNotValid(problem) => {
            let detail = format!("{problem:?}");
            assert!(detail.contains(&SEARCH_ROW_BUDGET.to_string()), "{detail}");
        }
        _ => panic!("the page was served past its allowance"),
    }
}

/// Q4: the total of a filter only the matcher decides is paid from the one
/// allowance the shards of a request share, and is a lower bound past it.
#[tokio::test]
async fn a_residual_total_of_split_shards_shares_one_allowance() {
    let query = Some(
        serde_json::from_value(serde_json::json!({
            "filter": { "elementId": "task" },
            "page": { "limit": 2 },
        }))
        .unwrap(),
    );
    let page = |elements: u64| {
        let query = query.clone();
        async move {
            let dir = tempfile::tempdir().unwrap();
            let server = split_server(dir.path(), &[&[elements], &[elements]]);
            let r = result_json(&server.search_element_instances_impl(&query).await.unwrap());
            assert_eq!(r["items"].as_array().map(Vec::len), Some(2), "{r}");
            let total = r["page"]["totalItems"].as_u64().unwrap();
            (total, r["page"]["hasMoreTotalItems"] == true)
        }
    };
    assert_eq!(page(20).await, (40, false));
    let (total, more) = page(8_000).await;
    let cap = u64::try_from(COUNT_SCAN_CAP).unwrap();
    assert!((3..=cap).contains(&total) && more, "{total} {more}");
}
