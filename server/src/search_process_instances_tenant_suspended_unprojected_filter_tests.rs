//! Regression coverage for the `tenantId` / `suspendedDate` /
//! `processDefinitionName` / `processDefinitionVersionTag` filters on
//! `POST /v2/process-instances/search` (#1551 review): the handler previously
//! parsed all four off the wire and discarded them, returning the full
//! unfiltered set — the same silent-broadening failure mode the batch matcher
//! had. These drive the actual handler against a populated read model so the
//! predicates can't silently regress.
use nanobpmn_engine_core::Event;

use super::*;

fn created(instance_key: u64) -> Event {
    Event::ProcessInstanceCreated {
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

fn string_filter(s: &str) -> models::StringFilterProperty {
    models::StringFilterProperty::String(s.to_string())
}

fn exists_string(exists: bool) -> models::StringFilterProperty {
    models::StringFilterProperty::AdvancedStringFilter(models::AdvancedStringFilter {
        dollar_exists: Some(exists),
        ..models::AdvancedStringFilter::new()
    })
}

fn exists_date(exists: bool) -> models::DateTimeFilterProperty {
    models::DateTimeFilterProperty::AdvancedDateTimeFilter(models::AdvancedDateTimeFilter {
        dollar_exists: Some(exists),
        ..models::AdvancedDateTimeFilter::new()
    })
}

#[tokio::test]
async fn tenant_id_is_honoured_against_the_default_tenant() {
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard.export(&[&created(1), &created(2)]).unwrap();

    // Nano is single-tenant: the `<default>` tenant matches every instance,
    // any other tenant matches none (not silently ignored).
    let default = run(
        &server,
        models::ProcessInstanceFilter {
            tenant_id: Some(string_filter("<default>")),
            ..models::ProcessInstanceFilter::new()
        },
    )
    .await;
    assert_eq!(default.page.total_items, 2, "the <default> tenant matches");

    let other = run(
        &server,
        models::ProcessInstanceFilter {
            tenant_id: Some(string_filter("acme")),
            ..models::ProcessInstanceFilter::new()
        },
    )
    .await;
    assert_eq!(
        other.page.total_items, 0,
        "a non-default tenantId excludes everything"
    );
}

#[tokio::test]
async fn suspended_date_filter_selects_only_suspended_instances() {
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard.export(&[&created(1), &created(2)]).unwrap();
    // Suspend instance 2.
    shard
        .export(&[&Event::ProcessInstanceSuspended {
            instance_key: 2,
            at: 1_700_000_500_000,
        }])
        .unwrap();

    // `$exists: true` selects exactly the suspended instance (its
    // `suspended_date_ms` is set); the ACTIVE instance is excluded.
    let suspended = run(
        &server,
        models::ProcessInstanceFilter {
            suspended_date: Some(exists_date(true)),
            ..models::ProcessInstanceFilter::new()
        },
    )
    .await;
    assert_eq!(suspended.page.total_items, 1);
    assert_eq!(suspended.items[0].process_instance_key.0, "2");

    // `$exists: false` selects the non-suspended instance.
    let active = run(
        &server,
        models::ProcessInstanceFilter {
            suspended_date: Some(exists_date(false)),
            ..models::ProcessInstanceFilter::new()
        },
    )
    .await;
    assert_eq!(active.page.total_items, 1);
    assert_eq!(active.items[0].process_instance_key.0, "1");
}

#[tokio::test]
async fn unprojected_name_and_version_tag_fail_honestly() {
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard.export(&[&created(1), &created(2)]).unwrap();

    // `processDefinitionName` / `processDefinitionVersionTag` are never
    // projected (always null), so an equality / `$exists: true` filter
    // excludes every row while `$exists: false` matches.
    for field_setter in [
        |f: &mut models::ProcessInstanceFilter, v: models::StringFilterProperty| {
            f.process_definition_name = Some(v)
        },
        |f: &mut models::ProcessInstanceFilter, v: models::StringFilterProperty| {
            f.process_definition_version_tag = Some(v)
        },
    ] {
        let mut eq = models::ProcessInstanceFilter::new();
        field_setter(&mut eq, string_filter("x"));
        assert_eq!(
            run(&server, eq).await.page.total_items,
            0,
            "equality on an unprojected field is not silently ignored"
        );

        let mut absent = models::ProcessInstanceFilter::new();
        field_setter(&mut absent, exists_string(false));
        assert_eq!(
            run(&server, absent).await.page.total_items,
            2,
            "$exists:false on an unprojected field matches"
        );
    }
}
