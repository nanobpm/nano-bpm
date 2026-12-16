//! REST parity 8.10 (#3206): the operations that returned 501 are served.
use nanobpmn_engine_core::Event;

use super::*;

const XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="d" targetNamespace="t">
  <bpmn:process id="p" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:serviceTask id="t" />
    <bpmn:endEvent id="e" />
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
  </bpmn:process>
</bpmn:definitions>"#;

fn pair(s: &str, t: &str) -> (String, String) {
    (s.to_string(), t.to_string())
}

#[test]
fn sequence_flow_ids_resolve_taken_pairs_in_document_order() {
    assert_eq!(
        sequence_flow_ids(XML, &[pair("t", "e"), pair("s", "t")]),
        vec!["f1".to_string(), "f2".to_string()]
    );
    assert_eq!(sequence_flow_ids(XML, &[pair("s", "t")]), vec!["f1"]);
    assert!(sequence_flow_ids(XML, &[pair("s", "e")]).is_empty());
    assert!(sequence_flow_ids("<not xml", &[pair("s", "t")]).is_empty());
}

#[test]
fn wait_state_statistics_counts_per_element_sorted() {
    // Instance 4 has two wait sources (job + boundary timer): counts once.
    // Instances 1 and 2 are two multi-instance executions of `b`: both count.
    let items = wait_state_statistics([(1, "b"), (4, "a"), (2, "b"), (4, "a")].into_iter());
    assert_eq!(
        items,
        vec![
            models::ProcessInstanceWaitStateStatisticsResult::new("a".to_string(), 1),
            models::ProcessInstanceWaitStateStatisticsResult::new("b".to_string(), 2),
        ]
    );
}

#[test]
fn listable_secret_reference_enforces_the_reference_constraints() {
    assert_eq!(
        secrets::listable_secret_reference("API_key-1").as_deref(),
        Some("camunda.secrets.API_key-1")
    );
    for bad in ["", "db.password", "a b", "naïve", "x/y"] {
        assert_eq!(secrets::listable_secret_reference(bad), None, "{bad:?}");
    }
    let max = "a".repeat(secrets::MAX_SECRET_REFERENCE_LEN - "camunda.secrets.".len());
    assert!(secrets::listable_secret_reference(&max).is_some());
    assert_eq!(secrets::listable_secret_reference(&format!("{max}a")), None);
}

#[tokio::test]
async fn sequence_flows_endpoint_lists_taken_flows() {
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    let process = parse_bpmn(XML).unwrap().remove(0);
    shard
        .export(&[
            &Event::ProcessDeployed {
                deployment_key: 1,
                process_definition_key: 10,
                version: 1,
                process,
            },
            &Event::ProcessInstanceCreated {
                instance_key: 20,
                process_id: "p".to_string(),
                variables: std::collections::BTreeMap::new(),
                created_at: 1_700_000_000_000,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: 10,
                version: 1,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            },
            &Event::SequenceFlowTaken {
                instance_key: 20,
                from: "s".to_string(),
                to: "t".to_string(),
            },
        ])
        .unwrap();
    let params = models::GetProcessInstanceSequenceFlowsPathParams {
        process_instance_key: "20".to_string(),
    };
    let r = match server.get_process_instance_sequence_flows_impl(&params).await {
        Ok(apis::process_instance::GetProcessInstanceSequenceFlowsResponse::Status200_TheProcessInstanceSequenceFlowsResult(r)) => r,
        other => panic!("expected 200, got {other:?}"),
    };
    assert_eq!(r.items.len(), 1);
    assert_eq!(r.items[0].sequence_flow_id, "f1");
    assert_eq!(r.items[0].process_instance_key.0, "20");

    // An unknown instance has taken no flows.
    let params = models::GetProcessInstanceSequenceFlowsPathParams {
        process_instance_key: "99".to_string(),
    };
    match server.get_process_instance_sequence_flows_impl(&params).await {
        Ok(apis::process_instance::GetProcessInstanceSequenceFlowsResponse::Status200_TheProcessInstanceSequenceFlowsResult(r)) => assert!(r.items.is_empty()),
        other => panic!("expected 200, got {other:?}"),
    }
}

#[tokio::test]
async fn wait_state_statistics_endpoint_rejects_bad_key_and_serves_unknown_empty() {
    let server = ServerImpl::default();
    let bad = models::GetProcessInstanceWaitStateStatisticsPathParams {
        process_instance_key: "x".to_string(),
    };
    assert!(matches!(
        server.get_process_instance_wait_state_statistics_impl(&bad).await,
        Ok(apis::process_instance::GetProcessInstanceWaitStateStatisticsResponse::Status400_TheProvidedDataIsNotValid(_))
    ));
    let unknown = models::GetProcessInstanceWaitStateStatisticsPathParams {
        process_instance_key: "7".to_string(),
    };
    match server.get_process_instance_wait_state_statistics_impl(&unknown).await {
        Ok(apis::process_instance::GetProcessInstanceWaitStateStatisticsResponse::Status200_TheProcessInstanceWaitStateStatisticsResult(r)) => assert!(r.items.is_empty()),
        other => panic!("expected 200, got {other:?}"),
    }
}

#[tokio::test]
async fn list_secrets_returns_camunda_references() {
    let mut server = ServerImpl::default();
    let store: Arc<dyn secrets::SecretStore> = Arc::new(secrets::MapSecretStore(
        [
            ("b".to_string(), "2".to_string()),
            ("a".to_string(), "1".to_string()),
        ]
        .into_iter()
        .collect(),
    ));
    server.secret_store = Some(store);
    match server.list_secrets_impl().await {
        Ok(
            apis::secret::ListSecretsResponse::Status200_TheReferencesTheCallerIsAuthorizedToSee(r),
        ) => assert_eq!(
            r.references,
            vec![
                "camunda.secrets.a".to_string(),
                "camunda.secrets.b".to_string()
            ]
        ),
        other => panic!("expected 200, got {other:?}"),
    }
}

#[tokio::test]
async fn global_task_listener_crud_round_trips() {
    use apis::global_listener::*;
    use models::GlobalTaskListenerEventTypeEnum as Ev;
    let server = ServerImpl::default();
    let create = models::CreateGlobalTaskListenerRequest {
        r_type: Some("audit".to_string()),
        retries: None,
        after_non_global: None,
        priority: None,
        event_types: Some(vec![Ev::Creating]),
        id: "l1".to_string(),
    };
    match server.create_global_task_listener_impl(&create).await {
        Ok(CreateGlobalTaskListenerResponse::Status201_TheGlobalUserTaskListenerWasCreatedSuccessfully(r)) => {
            assert_eq!(r.id, "l1");
            assert_eq!(r.source, models::GlobalListenerSourceEnum::Api);
            assert_eq!(r.retries, Some(3));
        }
        other => panic!("expected 201, got {other:?}"),
    }
    assert!(matches!(
        server.create_global_task_listener_impl(&create).await,
        Ok(CreateGlobalTaskListenerResponse::Status409_AGlobalListenerWithThisIdAlreadyExists(_))
    ));
    let mut bad = create.clone();
    bad.id = "l2".to_string();
    bad.event_types = None;
    assert!(matches!(
        server.create_global_task_listener_impl(&bad).await,
        Ok(CreateGlobalTaskListenerResponse::Status400_TheProvidedDataIsNotValid(_))
    ));

    let update = models::UpdateGlobalTaskListenerRequest {
        r_type: "audit2".to_string(),
        retries: Some(5),
        after_non_global: Some(true),
        priority: None,
        event_types: vec![Ev::All],
    };
    let path = models::UpdateGlobalTaskListenerPathParams {
        id: "l1".to_string(),
    };
    match server
        .update_global_task_listener_impl(&path, &update)
        .await
    {
        Ok(
            UpdateGlobalTaskListenerResponse::Status200_TheGlobalListenerWasUpdatedSuccessfully(r),
        ) => {
            assert_eq!(r.r_type.as_deref(), Some("audit2"));
            assert_eq!(r.retries, Some(5));
        }
        other => panic!("expected 200, got {other:?}"),
    }
    let missing = models::UpdateGlobalTaskListenerPathParams {
        id: "nope".to_string(),
    };
    assert!(matches!(
        server
            .update_global_task_listener_impl(&missing, &update)
            .await,
        Ok(UpdateGlobalTaskListenerResponse::Status404_TheGlobalUserTaskListenerWasNotFound(_))
    ));

    let get = models::GetGlobalTaskListenerPathParams {
        id: "l1".to_string(),
    };
    assert!(matches!(
        server.get_global_task_listener_impl(&get).await,
        Ok(GetGlobalTaskListenerResponse::Status200_TheGlobalUserTaskListenerIsSuccessfullyReturned(_))
    ));
    let del = models::DeleteGlobalTaskListenerPathParams {
        id: "l1".to_string(),
    };
    assert!(matches!(
        server.delete_global_task_listener_impl(&del).await,
        Ok(DeleteGlobalTaskListenerResponse::Status204_TheGlobalListenerWasDeletedSuccessfully)
    ));
    assert!(matches!(
        server.get_global_task_listener_impl(&get).await,
        Ok(GetGlobalTaskListenerResponse::Status404_TheGlobalUserTaskListenerWithTheGivenIdWasNotFound(_))
    ));
}

#[tokio::test]
async fn exporting_pause_resume_and_clock_reset_are_served() {
    let server = ServerImpl::default();
    let q = models::PauseExportingQueryParams { soft: None };
    assert!(matches!(
        server.pause_exporting_impl(&q).await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    assert!(server.get_exporting_status_impl().await.is_ok());
    assert!(matches!(
        server.resume_exporting_impl().await,
        Ok(apis::exporting::ResumeExportingResponse::Status204_ExportingWasSuccessfullyResumed)
    ));
    assert!(matches!(
        server.reset_clock_impl().await,
        Ok(apis::clock::ResetClockResponse::Status204_TheClockWasSuccessfullyResetToTheSystemTime)
    ));
}

#[tokio::test]
async fn call_hierarchy_rejects_bad_and_unknown_keys() {
    use apis::process_instance::GetProcessInstanceCallHierarchyResponse as Resp;
    let server = ServerImpl::default();
    let bad = models::GetProcessInstanceCallHierarchyPathParams {
        process_instance_key: "x".to_string(),
    };
    assert!(matches!(
        server.get_process_instance_call_hierarchy_impl(&bad).await,
        Ok(Resp::Status400_TheProvidedDataIsNotValid(_))
    ));
    let unknown = models::GetProcessInstanceCallHierarchyPathParams {
        process_instance_key: "7".to_string(),
    };
    assert!(matches!(
        server
            .get_process_instance_call_hierarchy_impl(&unknown)
            .await,
        Ok(Resp::Status404_TheProcessInstanceIsNotFound(_))
    ));
}

/// Both suspend and resume batches share the validator, so the
/// batchOperationId + batchOperationKey combination is a 400 for both,
/// with or without a state predicate (#3206 review).
#[test]
fn batch_state_validator_rejects_both_batch_operation_identifiers() {
    use models::ProcessInstanceStateEnum as S;
    let f = models::ProcessInstanceFilter {
        batch_operation_id: Some(models::StringFilterProperty::String("a".to_string())),
        batch_operation_key: Some(models::StringFilterProperty::String("b".to_string())),
        ..models::ProcessInstanceFilter::new()
    };
    for required in [S::Active, S::Suspended] {
        assert!(
            batch_state_filter_rejection(&f, required)
                .is_some_and(|d| d.contains("batchOperationKey"))
        );
    }
    assert!(
        batch_state_filter_rejection(&models::ProcessInstanceFilter::new(), S::Active).is_none()
    );
}
