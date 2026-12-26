//! Camunda-parity coverage for `suspendedDate` (issue #1147): every
//! `/process-instances/search` result item ALWAYS carries a `suspendedDate`
//! key — a datetime while suspended, `null` otherwise (the SDK response-shape
//! validator fails if the key is absent) — and `state: SUSPENDED` filtering
//! selects exactly the currently-suspended instances.
use nanobpmn_engine_core::Event;

use super::*;

fn created(instance_key: u64) -> Event {
    Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 1_700_000_000_000,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }
}

async fn search_all(server: &ServerImpl) -> models::ProcessInstanceSearchQueryResult {
    let body = Some(models::ProcessInstanceSearchQuery {
        page: None,
        sort: None,
        filter: None,
    });
    match server.search_process_instances_impl(&body).await {
            Ok(apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult(r)) => r,
            other => panic!("expected a 200 search result, got {other:?}"),
        }
}

async fn search_state(
    server: &ServerImpl,
    state: models::ProcessInstanceStateEnum,
) -> models::ProcessInstanceSearchQueryResult {
    let body = Some(models::ProcessInstanceSearchQuery {
        page: None,
        sort: None,
        filter: Some(models::ProcessInstanceFilter {
            state: Some(
                models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum(state),
            ),
            ..models::ProcessInstanceFilter::new()
        }),
    });
    match server.search_process_instances_impl(&body).await {
            Ok(apis::process_instance::SearchProcessInstancesResponse::Status200_TheProcessInstanceSearchResult(r)) => r,
            other => panic!("expected a 200 search result, got {other:?}"),
        }
}

#[tokio::test]
async fn suspended_date_is_always_present_and_state_filter_selects_suspended() {
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[&created(1), &created(2), &created(3)])
        .unwrap();
    // Suspend instance 2 at a known instant.
    shard
        .export(&[&Event::ProcessInstanceSuspended {
            instance_key: 2,
            at: 1_700_000_500_000,
        }])
        .unwrap();

    let all = search_all(&server).await;
    assert_eq!(all.page.total_items, 3);

    // The `suspendedDate` key is ALWAYS present on the serialized item (a
    // required, nullable field): a string for the suspended instance, JSON
    // `null` for the rest. This is the exact shape the SDK validator asserts.
    for item in &all.items {
        let json = serde_json::to_value(item).unwrap();
        assert!(
            json.as_object().unwrap().contains_key("suspendedDate"),
            "every result item must carry the suspendedDate key"
        );
        let key = item.process_instance_key.0.clone();
        let sd = &json["suspendedDate"];
        if key == "2" {
            assert!(
                sd.is_string(),
                "the suspended instance carries an ISO datetime, got {sd:?}"
            );
            assert_eq!(
                item.state,
                models::ProcessInstanceStateEnum::Suspended,
                "instance 2 projects as SUSPENDED"
            );
        } else {
            assert!(
                sd.is_null(),
                "a non-suspended instance has null suspendedDate"
            );
            assert_eq!(item.state, models::ProcessInstanceStateEnum::Active);
        }
    }

    // `state: SUSPENDED` selects exactly the suspended instance.
    let suspended = search_state(&server, models::ProcessInstanceStateEnum::Suspended).await;
    assert_eq!(suspended.page.total_items, 1);
    assert_eq!(suspended.items[0].process_instance_key.0, "2");

    // `state: ACTIVE` excludes it and returns the other two.
    let active = search_state(&server, models::ProcessInstanceStateEnum::Active).await;
    assert_eq!(active.page.total_items, 2);
    let mut active_keys: Vec<String> = active
        .items
        .iter()
        .map(|i| i.process_instance_key.0.clone())
        .collect();
    active_keys.sort();
    assert_eq!(active_keys, vec!["1".to_string(), "3".to_string()]);

    // Resume instance 2: suspendedDate reverts to null and it re-enters the
    // ACTIVE set (single source of truth — same stored suspension record).
    shard
        .export(&[&Event::ProcessInstanceResumed { instance_key: 2 }])
        .unwrap();
    let after = search_all(&server).await;
    for item in &after.items {
        let json = serde_json::to_value(item).unwrap();
        assert!(
            json["suspendedDate"].is_null(),
            "after resume no instance is suspended"
        );
        assert_eq!(item.state, models::ProcessInstanceStateEnum::Active);
    }
    assert_eq!(
        search_state(&server, models::ProcessInstanceStateEnum::Suspended)
            .await
            .page
            .total_items,
        0
    );
}

#[tokio::test]
async fn syntactically_invalid_key_is_rejected_as_400_not_404() {
    // A `processInstanceKey` that is not a valid number is INVALID INPUT, and
    // both endpoints declare a 400 InvalidData response in the OpenAPI — so it
    // maps to 400, not the misleading "Process instance not found" 404.
    let server = ServerImpl::default();

    let suspend = models::SuspendProcessInstancePathParams {
        process_instance_key: "not-a-key".to_string(),
    };
    assert!(
            matches!(
                server.suspend_process_instance_impl(&suspend, &None).await.unwrap(),
                apis::process_instance::SuspendProcessInstanceResponse::Status400_TheProvidedDataIsNotValid(_)
            ),
            "an unparseable key is a 400 on suspension"
        );

    let resume = models::ResumeProcessInstancePathParams {
        process_instance_key: "not-a-key".to_string(),
    };
    assert!(
            matches!(
                server.resume_process_instance_impl(&resume, &None).await.unwrap(),
                apis::process_instance::ResumeProcessInstanceResponse::Status400_TheProvidedDataIsNotValid(_)
            ),
            "an unparseable key is a 400 on resumption"
        );
}
