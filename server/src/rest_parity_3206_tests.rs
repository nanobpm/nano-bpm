//! REST parity 8.10 (#3206): the operations that returned 501 are served.
use nanobpmn_engine_core::Event;
use nanobpmn_engine_core::identity::read_scope::ReadScope;

use super::*;
use crate::rest::{
    CallHierarchyNode, batch_state_filter_rejection, call_hierarchy_node_from_owner,
    usage_metrics_response,
};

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
        sequence_flow_ids(XML, &[], &[pair("t", "e"), pair("s", "t")]),
        vec!["f1".to_string(), "f2".to_string()]
    );
    assert_eq!(sequence_flow_ids(XML, &[], &[pair("s", "t")]), vec!["f1"]);
    assert!(sequence_flow_ids(XML, &[], &[pair("s", "e")]).is_empty());
    assert!(sequence_flow_ids("<not xml", &[], &[pair("s", "t")]).is_empty());
}

/// #3241: recorded flow ids keep two flows with the same endpoints apart,
/// merge with legacy pairs in document order, and survive a definition that
/// no longer holds them (an instance migrated after taking the flow).
#[test]
fn sequence_flow_ids_prefer_recorded_ids() {
    const TWIN: &str = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <bpmn:process id="p">
    <bpmn:sequenceFlow id="up" sourceRef="g" targetRef="j" />
    <bpmn:sequenceFlow id="down" sourceRef="g" targetRef="j" />
    <bpmn:sequenceFlow id="out" sourceRef="j" targetRef="e" />
  </bpmn:process>
</bpmn:definitions>"#;
    let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(sequence_flow_ids(TWIN, &ids(&["down"]), &[]), vec!["down"]);
    assert_eq!(
        sequence_flow_ids(TWIN, &ids(&["down"]), &[pair("j", "e")]),
        vec!["down", "out"]
    );
    assert_eq!(
        sequence_flow_ids(TWIN, &ids(&["gone", "up"]), &[]),
        vec!["up", "gone"]
    );
    assert_eq!(
        sequence_flow_ids("<not xml", &ids(&["up"]), &[]),
        vec!["up"]
    );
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
                flow_id: None,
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

/// #3278: the usage-metrics response counts assignees distinctly across
/// tenants, counts only tenants with usage, and lists tenants only on request.
#[test]
fn usage_metrics_response_merges_tenants_and_lists_them_on_request() {
    use nanobpmn_engine_core::{UsageLedger, UsageRecord};
    assert!(response_contract::is_implemented("getUsageMetrics"));
    let mut ledger = UsageLedger::default();
    ledger.record(Some(1), "a", UsageRecord::ProcessInstance);
    ledger.record(Some(1), "a", UsageRecord::Assignee("ann".into()));
    ledger.record(Some(1), "b", UsageRecord::DecisionInstance);
    ledger.record(Some(1), "b", UsageRecord::Assignee("ann".into()));
    ledger.record(Some(1), "b", UsageRecord::Assignee("bob".into()));
    let totals = ledger.totals(0, 0);
    let r = usage_metrics_response(&totals, false);
    assert_eq!(
        (
            r.process_instances,
            r.decision_instances,
            r.assignees,
            r.active_tenants
        ),
        (1, 1, 2, 2)
    );
    assert!(r.tenants.is_empty(), "tenants only with withTenants");
    let r = usage_metrics_response(&totals, true);
    assert_eq!(r.tenants["a"].assignees, 1);
    assert_eq!(r.tenants["b"].assignees, 2);
    assert_eq!(r.tenants["b"].decision_instances, 1);
}

/// #3357 review: a window before the ledger's coverage is answered but
/// flagged `incomplete`, with the coverage start; a complete one keeps the
/// stock Camunda shape (both fields absent).
#[test]
fn usage_metrics_response_flags_windows_before_coverage() {
    use nanobpmn_engine_core::{COVERAGE_UNKNOWN, USAGE_BUCKET_MS, UsageLedger, UsageRecord};
    let mut ledger = UsageLedger::default();
    ledger.record(Some(1), "a", UsageRecord::ProcessInstance);
    let complete = usage_metrics_response(&ledger.totals(0, u64::MAX), false);
    assert_eq!(
        (complete.incomplete, complete.coverage_start_time),
        (None, None)
    );

    let mut restored = UsageLedger::unknown_coverage();
    let unknown = usage_metrics_response(&restored.totals(0, u64::MAX - 1), false);
    assert_eq!(
        (unknown.incomplete, unknown.coverage_start_time),
        (Some(true), None)
    );
    assert_eq!(restored.coverage_starts_at, COVERAGE_UNKNOWN);

    restored.record(Some(USAGE_BUCKET_MS + 3), "a", UsageRecord::ProcessInstance);
    let partial = usage_metrics_response(&restored.totals(0, u64::MAX - 1), false);
    assert_eq!(
        (partial.incomplete, partial.coverage_start_time),
        (Some(true), None),
        "rollback leaves the missing history unbounded (#3357 review)"
    );
    assert_eq!(
        partial.process_instances, 1,
        "covered usage is still counted"
    );
}

#[tokio::test]
async fn exporting_status_and_clock_reset_are_served() {
    let server = ServerImpl::default();
    match server.get_exporting_status_impl().await {
        Ok(apis::exporting::GetExportingStatusResponse::Status200_TheCurrentExportingStatusOfThePhysicalTenant(r)) => {
            assert_eq!(r.status, models::ExportingStatusCode::Exporting);
        }
        other => panic!("expected 200, got {other:?}"),
    }
    assert!(matches!(
        server.reset_clock_impl().await,
        Ok(apis::clock::ResetClockResponse::Status204_TheClockWasSuccessfullyResetToTheSystemTime)
    ));
}

/// #3276, #3430: hard pause, soft pause and resume are served through the replicated
/// exporting phase, and `GET /v2/exporting` reports the phase they set.
#[tokio::test]
async fn pause_and_resume_exporting_set_the_reported_phase() {
    use apis::exporting::GetExportingStatusResponse as Status;
    for op in ["pauseExporting", "resumeExporting"] {
        assert!(response_contract::is_implemented(op), "{op} must be served");
    }
    let server = ServerImpl::default();
    let status = || async {
        match server.get_exporting_status_impl().await {
            Ok(Status::Status200_TheCurrentExportingStatusOfThePhysicalTenant(r)) => r.status,
            other => panic!("expected 200, got {other:?}"),
        }
    };
    let pause = |soft| models::PauseExportingQueryParams { soft };
    assert!(matches!(
        server.pause_exporting_impl(&pause(None)).await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    assert_eq!(status().await, models::ExportingStatusCode::Paused);
    // #3430: soft pause is served (a hard pause turning soft keeps its hold).
    assert!(matches!(
        server.pause_exporting_impl(&pause(Some(true))).await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    assert_eq!(status().await, models::ExportingStatusCode::SoftPaused);
    assert!(matches!(
        server.pause_exporting_impl(&pause(Some(false))).await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    assert_eq!(status().await, models::ExportingStatusCode::Paused);
    assert!(matches!(
        server.resume_exporting_impl().await,
        Ok(apis::exporting::ResumeExportingResponse::Status204_ExportingWasSuccessfullyResumed)
    ));
    assert_eq!(status().await, models::ExportingStatusCode::Exporting);
}

/// #3276 review: with authorizations enforced, an authenticated caller
/// without `EXPORTER:PAUSE` cannot read the exporting status: the read is
/// refused as `FORBIDDEN` (answered `403` by `engine_forbidden`) and the body
/// carries no phase.
#[tokio::test]
async fn exporting_status_read_needs_exporter_pause() {
    use apis::exporting::GetExportingStatusResponse as Status;
    use nano_server_storage::caller_scope;
    use nanobpmn_engine_core::CallerClaims;
    use nanobpmn_engine_core::identity::IdentityCommand;
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    let server = ServerImpl::default();
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    let alice = Some(CallerClaims::user("alice"));
    let resp = caller_scope::scope(alice.clone(), server.get_exporting_status_impl())
        .await
        .expect("handler");
    let Status::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem) = &resp else {
        panic!("expected the FORBIDDEN problem, got {resp:?}");
    };
    let body = serde_json::to_vec(problem).expect("problem json");
    assert!(engine_forbidden::is_forbidden_problem(&body), "{resp:?}");
    for phase in ["EXPORTING", "PAUSED", "SOFT_PAUSED", "MIXED"] {
        assert!(
            !String::from_utf8_lossy(&body).contains(phase),
            "a refused read must not reveal the phase: {resp:?}"
        );
    }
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

fn created(instance_key: u64) -> Event {
    Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 1_700_000_000_000,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 10,
        version: 1,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }
}

fn activated(instance_key: u64, element_instance_key: u64) -> Event {
    Event::ElementActivated {
        instance_key,
        element_instance_key,
        element_id: "t".to_string(),
        scope: 0,
    }
}

/// #3206 review: process-definition element statistics count only running
/// instances — a completed instance's elements never stay in the totals.
#[tokio::test]
async fn definition_statistics_exclude_ended_instances() {
    use apis::process_definition::GetProcessDefinitionStatisticsResponse as Resp;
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
            &created(20),
            &activated(20, 201),
            &created(21),
            &activated(21, 211),
            &Event::ElementCompleted {
                instance_key: 21,
                element_instance_key: 211,
                element_id: "t".to_string(),
                ended_at: 0,
            },
            &Event::ProcessInstanceCompleted { instance_key: 21 },
        ])
        .unwrap();
    let path = models::GetProcessDefinitionStatisticsPathParams {
        process_definition_key: "10".to_string(),
    };
    let r = match server
        .get_process_definition_statistics_impl(&path, &None)
        .await
    {
        Ok(Resp::Status200_TheProcessDefinitionStatisticsResult(r)) => r,
        other => panic!("expected 200, got {other:?}"),
    };
    let t: Vec<_> = r.items.iter().filter(|i| i.element_id == "t").collect();
    assert_eq!(t.len(), 1, "{:?}", r.items);
    assert_eq!((t[0].active, t[0].completed), (1, 0), "{:?}", r.items);
}

/// #3206 review: a migrated instance keeps its ended source-definition
/// element rows under the source key, so the target definition's statistics
/// must not count them (element ids can be reused across definitions).
#[tokio::test]
async fn definition_statistics_exclude_migrated_source_rows() {
    use apis::process_definition::GetProcessDefinitionStatisticsResponse as Resp;
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    let process = parse_bpmn(XML).unwrap().remove(0);
    shard
        .export(&[
            &Event::ProcessDeployed {
                deployment_key: 1,
                process_definition_key: 10,
                version: 1,
                process: process.clone(),
            },
            &Event::ProcessDeployed {
                deployment_key: 2,
                process_definition_key: 11,
                version: 2,
                process,
            },
            &created(20),
            &activated(20, 201),
            &Event::ElementCompleted {
                instance_key: 20,
                element_instance_key: 201,
                element_id: "t".to_string(),
                ended_at: 0,
            },
            &Event::ProcessInstanceMigrated {
                instance_key: 20,
                target_process_id: "p".to_string(),
                target_process_definition_key: 11,
                element_mappings: Vec::new(),
                migrated_flow_scopes: Vec::new(),
                subscriptions: Vec::new(),
                child_instances: Vec::new(),
                join_scoped: false,
                compensation_subscriptions: Vec::new(),
                compensation_migrated: false,
            },
            &activated(20, 202),
        ])
        .unwrap();
    let path = models::GetProcessDefinitionStatisticsPathParams {
        process_definition_key: "11".to_string(),
    };
    let r = match server
        .get_process_definition_statistics_impl(&path, &None)
        .await
    {
        Ok(Resp::Status200_TheProcessDefinitionStatisticsResult(r)) => r,
        other => panic!("expected 200, got {other:?}"),
    };
    let t: Vec<_> = r.items.iter().filter(|i| i.element_id == "t").collect();
    assert_eq!(t.len(), 1, "{:?}", r.items);
    assert_eq!((t[0].active, t[0].completed), (1, 0), "{:?}", r.items);
}

/// #3206 review: the owner-side statistics read answers a known instance
/// and 404s an unknown one, so the gateway can tell "no such instance on
/// the owner" from a failed read.
#[tokio::test]
async fn owner_statistics_read_answers_known_and_404s_unknown() {
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard.export(&[&created(20), &activated(20, 201)]).unwrap();
    let kind = crate::falcon::ReadKind::ProcessInstanceElementStatistics;
    let (status, body) = server.read_by_key_local(kind, 20, &mut None);
    assert_eq!(status, 200);
    let r: models::ProcessInstanceElementStatisticsQueryResult =
        serde_json::from_value(body.unwrap()).unwrap();
    assert_eq!(r.items.len(), 1);
    assert_eq!(
        (r.items[0].element_id.as_str(), r.items[0].active),
        ("t", 1)
    );
    assert_eq!(server.read_by_key_local(kind, 99, &mut None).0, 404);
}

/// #3206 review: an owner's statistics answer maps to a result only on 200
/// (404 = empty, as for an unknown local key); every failure or malformed
/// body surfaces as an error, never as empty statistics.
#[test]
fn owner_statistics_answer_fails_closed() {
    let ok = serde_json::json!({"items": [
        {"elementId": "t", "active": 1, "canceled": 0, "incidents": 0, "completed": 2}
    ]});
    let r = instance_statistics_from_owner(2, 200, Some(ok), &ReadScope::All).unwrap();
    assert_eq!((r.items[0].active, r.items[0].completed), (1, 2));
    assert!(
        instance_statistics_from_owner(2, 404, None, &ReadScope::All)
            .unwrap()
            .items
            .is_empty()
    );
    for (status, body) in [
        (503, None),
        (500, Some(serde_json::json!("boom"))),
        (200, None),
        (200, Some(serde_json::json!({"items": 3}))),
    ] {
        assert!(
            instance_statistics_from_owner(2, status, body.clone(), &ReadScope::All).is_err(),
            "{status} {body:?}"
        );
    }
}

/// #3206 review: a call-hierarchy hop resolved on the owner keeps its
/// parent link (so the walk continues across partitions); 404 is an unknown
/// instance; any failure is an error, never a silently truncated chain.
#[tokio::test]
async fn call_hierarchy_owner_answer_keeps_the_parent_and_fails_closed() {
    // The owner's real `GetByKey { ProcessInstance }` answer for a child.
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    let mut child = created(30);
    if let Event::ProcessInstanceCreated {
        parent_process_instance_key,
        ..
    } = &mut child
    {
        *parent_process_instance_key = Some(7);
    }
    shard.export(&[&child]).unwrap();
    let (status, body) =
        server.read_by_key_local(crate::falcon::ReadKind::ProcessInstance, 30, &mut None);
    assert_eq!(status, 200);
    assert_eq!(
        call_hierarchy_node_from_owner(2, status, body).unwrap(),
        Some(CallHierarchyNode {
            key: 30,
            parent: Some(7),
            process_definition_key: "10".to_string(),
            process_definition_id: "p".to_string(),
        })
    );
    assert_eq!(call_hierarchy_node_from_owner(2, 404, None).unwrap(), None);
    for (status, body) in [
        (503, None),
        (200, None),
        (200, Some(serde_json::json!({"processInstanceKey": "x"}))),
    ] {
        assert!(call_hierarchy_node_from_owner(2, status, body).is_err());
    }
}

/// #3634: the wait-states search scope derived from its key filters is a
/// superset of every matching row's instance, and `None` (full read) when the
/// filter does not bound the instances.
#[test]
fn wait_state_scope_bounds_only_by_key_equalities() {
    let f = |v: serde_json::Value| -> models::ElementInstanceWaitStateFilter {
        serde_json::from_value(v).expect("valid filter")
    };
    // Element instance 10 + i lives in instance i.
    let of = |eik: u64| (10..20).contains(&eik).then(|| eik - 10);
    // Process instances 0..10; a process-level event sub-process wait uses
    // the process-instance key itself as its `elementInstanceKey`.
    let pi = |k: u64| k < 10;
    // No call-activity children in this fixture.
    let kids = |_: u64| Vec::new();
    let scope = |v: serde_json::Value| wait_state_scope(Some(&f(v)), of, pi, kids);
    assert_eq!(wait_state_scope(None, of, pi, kids), None);
    assert_eq!(
        scope(serde_json::json!({"elementInstanceKey": "7"})),
        Some(vec![7])
    );
    assert_eq!(
        scope(serde_json::json!({"elementInstanceKey": "7", "processInstanceKey": "7"})),
        Some(vec![7])
    );
    assert_eq!(scope(serde_json::json!({})), None);
    assert_eq!(scope(serde_json::json!({"waitStateType": "JOB"})), None);
    assert_eq!(
        scope(serde_json::json!({"processInstanceKey": {"$neq": "1"}})),
        None
    );
    assert_eq!(
        scope(serde_json::json!({"processInstanceKey": "3"})),
        Some(vec![3])
    );
    assert_eq!(
        scope(serde_json::json!({"processInstanceKey": {"$in": ["5", "3", "5", "x"]}})),
        Some(vec![3, 5])
    );
    assert_eq!(
        scope(serde_json::json!({"elementInstanceKey": "14"})),
        Some(vec![4])
    );
    assert_eq!(scope(serde_json::json!({"elementInstanceKey": "99"})), None);
    // Cross-node host (unresolvable locally): the process-instance bound stays.
    assert_eq!(
        scope(serde_json::json!({"elementInstanceKey": "99", "processInstanceKey": "3"})),
        Some(vec![3])
    );
    assert_eq!(
        scope(serde_json::json!({"elementInstanceKey": {"$in": ["14", "99"]}})),
        None
    );
    assert_eq!(
        scope(serde_json::json!({"elementInstanceKey": "14", "processInstanceKey": "4"})),
        Some(vec![4])
    );
    assert_eq!(
        scope(serde_json::json!({"elementInstanceKey": "14", "processInstanceKey": "3"})),
        Some(vec![])
    );
}

/// #3643: a `rootProcessInstanceKey` filter scopes the read to the root's
/// whole call-activity tree (root and every descendant), intersected with
/// the other key bounds; unbounded operators still read everything.
#[test]
fn wait_state_scope_walks_the_root_tree() {
    let f = |v: serde_json::Value| -> models::ElementInstanceWaitStateFilter {
        serde_json::from_value(v).expect("valid filter")
    };
    // Tree: 1 -> {2, 3}, 3 -> {4}; 5 is an unrelated root. 4 -> 1 is a
    // corrupt cycle the walk must survive (so walking from 3 reaches 1, 2).
    let kids = |k: u64| match k {
        1 => vec![2, 3],
        3 => vec![4],
        4 => vec![1],
        _ => Vec::new(),
    };
    let of = |_: u64| None;
    let pi = |k: u64| k <= 5;
    let scope = |v: serde_json::Value| wait_state_scope(Some(&f(v)), of, pi, kids);
    assert_eq!(
        scope(serde_json::json!({"rootProcessInstanceKey": "1"})),
        Some(vec![1, 2, 3, 4])
    );
    assert_eq!(
        scope(serde_json::json!({"rootProcessInstanceKey": "3"})),
        Some(vec![1, 2, 3, 4])
    );
    assert_eq!(
        scope(serde_json::json!({"rootProcessInstanceKey": {"$in": ["5", "1"]}})),
        Some(vec![1, 2, 3, 4, 5])
    );
    assert_eq!(
        scope(serde_json::json!({"rootProcessInstanceKey": "1", "processInstanceKey": "4"})),
        Some(vec![4])
    );
    assert_eq!(
        scope(serde_json::json!({"rootProcessInstanceKey": "1", "processInstanceKey": "5"})),
        Some(vec![5])
    );
    // An instance bound scopes the read alone: the root tree is never walked
    // (the post-collection predicate enforces the root filter).
    let walked = std::cell::Cell::new(0u32);
    let counting = |k: u64| {
        walked.set(walked.get() + 1);
        kids(k)
    };
    assert_eq!(
        wait_state_scope(
            Some(&f(
                serde_json::json!({"rootProcessInstanceKey": "1", "processInstanceKey": {"$in": ["4", "2"]}})
            )),
            of,
            pi,
            counting,
        ),
        Some(vec![2, 4])
    );
    assert_eq!(walked.get(), 0);
    assert_eq!(
        scope(serde_json::json!({"rootProcessInstanceKey": {"$neq": "1"}})),
        None
    );
}

fn ei_row(key: u64, pid: &str, element: &str, completed: bool) -> readstore::ElementInstanceRow {
    readstore::ElementInstanceRow {
        element_instance_key: key,
        instance_key: 20,
        process_definition_id: pid.to_string(),
        process_definition_key: "1".to_string(),
        element_id: element.to_string(),
        element_name: None,
        element_type: "SERVICE_TASK".to_string(),
        state: if completed {
            readstore::ElementInstanceState::Completed
        } else {
            readstore::ElementInstanceState::Active
        },
        start_date_ms: 0,
        end_date_ms: None,
        scope_key: 0,
        incident_key: None,
        has_incident: false,
        tenant_id: "<default>".to_string(),
    }
}

fn only(pid: &str) -> ReadScope {
    ReadScope::Only([pid.to_string()].into_iter().collect())
}

/// #2704 review: an instance migrated from process `a` to `b` keeps its
/// completed `a` element rows. Statistics count each row by its own
/// process, so a `b`-only reader never sees `a`'s elements and an
/// `a`-only reader never sees `b`'s — on the local path and on the owner
/// path, judged on the owner's snapshot rather than a separate preflight.
#[test]
fn instance_statistics_scope_each_row_by_its_own_process() {
    let rows = vec![
        ei_row(1, "a", "old", true),
        ei_row(2, "b", "new", false),
        ei_row(3, "b", "new", true),
    ];
    let ids = |s: &[models::ProcessElementStatisticsResult]| {
        s.iter().map(|i| i.element_id.clone()).collect::<Vec<_>>()
    };
    // Local path.
    assert_eq!(ids(&scoped_element_statistics(&rows, &only("b"))), ["new"]);
    assert_eq!(ids(&scoped_element_statistics(&rows, &only("a"))), ["old"]);
    assert!(scoped_element_statistics(&rows, &ReadScope::none()).is_empty());
    // Owner path: the owner's body carries the per-process split.
    let body = instance_statistics_body(&rows).unwrap();
    let b = instance_statistics_from_owner(2, 200, Some(body.clone()), &only("b")).unwrap();
    assert_eq!(ids(&b.items), ["new"]);
    assert_eq!((b.items[0].active, b.items[0].completed), (1, 1));
    let a = instance_statistics_from_owner(2, 200, Some(body.clone()), &only("a")).unwrap();
    assert_eq!(ids(&a.items), ["old"]);
    let all = instance_statistics_from_owner(2, 200, Some(body), &ReadScope::All).unwrap();
    assert_eq!(ids(&all.items), ["new", "old"]);
    // An owner without the split (older peer) cannot be scoped: fail closed.
    let legacy = serde_json::json!({"items": [
        {"elementId": "old", "active": 0, "canceled": 0, "incidents": 0, "completed": 1}
    ]});
    assert!(instance_statistics_from_owner(2, 200, Some(legacy), &only("b")).is_err());
}

fn taken<F>(flow: F, pid: &str) -> readstore::TakenFlow<F> {
    readstore::TakenFlow {
        flow,
        process_definition_id: pid.to_string(),
    }
}

/// #2704 review: each taken flow is visible by the process it was taken
/// under; one of unknown origin (a row from before the stamp) only to a
/// caller who may read every process.
#[test]
fn taken_flows_are_scoped_by_their_own_process() {
    let ids = || {
        vec![
            taken("fa".to_string(), "a"),
            taken("fb".to_string(), "b"),
            taken("f_unknown".to_string(), ""),
        ]
    };
    let pairs = || vec![taken(("s".to_string(), "t".to_string()), "a")];
    let (i, p) = visible_taken_flows(&only("b"), ids(), pairs());
    assert_eq!(
        (i.into_iter().map(|t| t.flow).collect::<Vec<_>>(), p.len()),
        (vec!["fb".to_string()], 0)
    );
    let (i, p) = visible_taken_flows(&only("a"), ids(), pairs());
    assert_eq!(
        (i.into_iter().map(|t| t.flow).collect::<Vec<_>>(), p.len()),
        (vec!["fa".to_string()], 1)
    );
    let (i, p) = visible_taken_flows(&ReadScope::All, ids(), pairs());
    assert_eq!((i.len(), p.len()), (3, 1));
    let (i, p) = visible_taken_flows(&ReadScope::none(), ids(), pairs());
    assert!(i.is_empty() && p.is_empty());
}
