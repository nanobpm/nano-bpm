//! Regression coverage for the `tags` filter on
//! `POST /v2/process-instances/search` (#1551 review): the handler
//! previously parsed `filter.tags` off the wire and discarded it, returning
//! the full unfiltered set — the same silent-broadening failure mode the
//! batch matcher had. These drive the actual handler against a populated
//! read model so the predicate can't silently regress.
use nanobpmn_engine_core::Event;

use super::*;

fn created_with_tags(instance_key: u64, tags: &[&str]) -> Event {
    Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: tags.iter().map(|t| (*t).to_string()).collect(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }
}

async fn run(
    server: &ServerImpl,
    filter: models::ProcessInstanceFilter,
) -> models::ProcessInstanceSearchQueryResult {
    let body = Some(models::ProcessInstanceSearchQuery {
        page: None,
        sort: None,
        filter: Some(filter),
    });
    match server.search_process_instances_impl(&body).await {
            Ok(apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult(r)) => r,
            other => panic!("expected a 200 search result, got {other:?}"),
        }
}

fn tag_filter(tags: &[&str]) -> models::ProcessInstanceFilter {
    models::ProcessInstanceFilter {
        tags: Some(tags.iter().map(|t| models::Tag((*t).to_string())).collect()),
        ..models::ProcessInstanceFilter::new()
    }
}

fn keys(result: &models::ProcessInstanceSearchQueryResult) -> Vec<String> {
    let mut ks: Vec<String> = result
        .items
        .iter()
        .map(|i| i.process_instance_key.0.clone())
        .collect();
    ks.sort();
    ks
}

fn seed(server: &ServerImpl) {
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[
            &created_with_tags(1, &["canary"]),
            &created_with_tags(2, &["canary", "blue"]),
            &created_with_tags(3, &["beta"]),
            // Carries no tags at all.
            &created_with_tags(4, &[]),
        ])
        .unwrap();
}

#[tokio::test]
async fn tag_filter_isolates_matching_instances() {
    let server = ServerImpl::default();
    seed(&server);

    // Baseline: no filter returns every seeded instance.
    let all = run(&server, models::ProcessInstanceFilter::new()).await;
    assert_eq!(all.page.total_items, 4, "baseline should see all instances");

    // The tag filter narrows to exactly the instances carrying `canary` —
    // not the full set (the pre-fix bug returned all 4).
    let matched = run(&server, tag_filter(&["canary"])).await;
    assert_eq!(matched.page.total_items, 2);
    assert_eq!(keys(&matched), vec!["1".to_string(), "2".to_string()]);
}

#[tokio::test]
async fn multiple_tags_are_anded() {
    let server = ServerImpl::default();
    seed(&server);
    let matched = run(&server, tag_filter(&["canary", "blue"])).await;
    assert_eq!(matched.page.total_items, 1);
    assert_eq!(keys(&matched), vec!["2".to_string()]);
}

#[tokio::test]
async fn absent_tag_fails_honestly() {
    // A tag no instance carries must exclude everything rather than being
    // silently ignored.
    let server = ServerImpl::default();
    seed(&server);
    let matched = run(&server, tag_filter(&["ghost"])).await;
    assert_eq!(matched.page.total_items, 0);
}
