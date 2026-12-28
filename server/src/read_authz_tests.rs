//! #2704: under engine authorization enforcement, searches and gets return
//! only what the caller may read (Camunda's authorized-ids filter): per
//! resource family, a wildcard grant sees everything, a grant on one
//! process sees only its rows (and totals count only those), and no grant
//! sees nothing. A get of an unreadable row is `403`.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
    ResourceMatcher,
};

use super::*;

fn alice() -> Option<CallerClaims> {
    Some(CallerClaims::user("alice"))
}

/// Service-task processes `pa`/`pb` (a job each, with named flows) and
/// user-task processes `ta`/`tb`.
fn service(id: &str) -> ProcessDefinition {
    ProcessBuilder::new(id)
        .start_event("s")
        .service_task("work", "w")
        .end_event("e")
        .connect("s", "work")
        .flow_id("f_work")
        .connect("work", "e")
        .flow_id("f_end")
        .build()
        .expect("valid model")
}

fn human(id: &str) -> ProcessDefinition {
    ProcessBuilder::new(id)
        .start_event("s")
        .user_task("ut")
        .end_event("e")
        .connect("s", "ut")
        .connect("ut", "e")
        .build()
        .expect("valid model")
}

struct Fixture {
    server: ServerImpl,
    /// Instance keys by process id.
    instances: std::collections::HashMap<String, u64>,
}

async fn grant(
    server: &ServerImpl,
    resource_type: AuthorizationResourceType,
    resource: ResourceMatcher,
    permission: PermissionType,
) {
    server
        .apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "alice".into(),
            resource_type,
            resource,
            permissions: [permission].into_iter().collect(),
        }))
        .await
        .expect("grant applies");
}

async fn pi_total(server: &ServerImpl) -> (i64, Vec<String>) {
    use apis::process_instance::SearchProcessInstancesResponse as Resp;
    match server.search_process_instances_impl(&None).await {
        Ok(Resp::Status200_TheProcessInstanceSearchResult(r)) => (
            r.page.total_items,
            r.items
                .into_iter()
                .map(|i| i.process_definition_id)
                .collect(),
        ),
        other => panic!("process-instance search: {other:?}"),
    }
}

async fn variable_total(server: &ServerImpl) -> i64 {
    use apis::variable::SearchVariablesResponse as Resp;
    let params = models::SearchVariablesQueryParams {
        truncate_values: None,
    };
    match server.search_variables_impl(&params, &None).await {
        Ok(Resp::Status200_TheVariableSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            r.page.total_items
        }
        other => panic!("variable search: {other:?}"),
    }
}

async fn job_total(server: &ServerImpl) -> i64 {
    use apis::job::SearchJobsResponse as Resp;
    match server.search_jobs_impl(&None).await {
        Ok(Resp::Status200_TheJobSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            r.page.total_items
        }
        other => panic!("job search: {other:?}"),
    }
}

async fn element_instance_total(server: &ServerImpl) -> i64 {
    use apis::element_instance::SearchElementInstancesResponse as Resp;
    match server.search_element_instances_impl(&None).await {
        Ok(Resp::Status200_TheElementInstanceSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            r.page.total_items
        }
        other => panic!("element-instance search: {other:?}"),
    }
}

async fn user_task_total(server: &ServerImpl) -> i64 {
    use apis::user_task::SearchUserTasksResponse as Resp;
    match server.search_user_tasks_impl(&None).await {
        Ok(Resp::Status200_TheUserTaskSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            r.page.total_items
        }
        other => panic!("user-task search: {other:?}"),
    }
}

async fn definition_total(server: &ServerImpl) -> i64 {
    use apis::process_definition::SearchProcessDefinitionsResponse as Resp;
    match server.search_process_definitions_impl(&None).await {
        Ok(Resp::Status200_TheProcessDefinitionSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            r.page.total_items
        }
        other => panic!("definition search: {other:?}"),
    }
}

/// Deploys the four processes, starts one instance of each (with one
/// variable), waits for the read model, then turns enforcement on.
async fn fixture() -> Fixture {
    let server = ServerImpl::default();
    let procs = vec![service("pa"), service("pb"), human("ta"), human("tb")];
    let mut names = std::collections::HashMap::new();
    for p in &procs {
        names.insert(p.id.clone(), format!("{}.bpmn", p.id));
    }
    server
        .deploy_resources_locally(
            procs,
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let mut instances = std::collections::HashMap::new();
    for id in ["pa", "pb", "ta", "tb"] {
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("x".to_string(), nanobpmn_engine_core::Value::Int(1));
        let (key, _) = server
            .create_for_stream(Some(id.into()), None, vars)
            .await
            .expect("instance starts");
        instances.insert(id.to_string(), key);
    }
    let mut projected = false;
    for _ in 0..300 {
        if pi_total(&server).await.0 == 4
            && variable_total(&server).await == 4
            && job_total(&server).await == 2
            && user_task_total(&server).await == 2
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(projected, "the read model projects the fixture");
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    Fixture { server, instances }
}

async fn as_alice<F: std::future::Future>(f: F) -> F::Output {
    caller_scope::scope(alice(), f).await
}

async fn get_instance_status(server: &ServerImpl, key: u64) -> u16 {
    use apis::process_instance::GetProcessInstanceResponse as Resp;
    let params = models::GetProcessInstancePathParams {
        process_instance_key: key.to_string(),
    };
    match server.get_process_instance_impl(&params).await {
        Ok(Resp::Status200_TheProcessInstanceIsSuccessfullyReturned(_)) => 200,
        Ok(Resp::Status403_Forbidden(p)) => {
            assert_eq!(
                p.detail,
                "Unauthorized to perform operation 'READ_PROCESS_INSTANCE' on resource \
                 'PROCESS_DEFINITION'",
                "Camunda's search-client unauthorized detail"
            );
            403
        }
        other => panic!("get process instance: {other:?}"),
    }
}

/// The variable key of instance `instance` (read as the system caller).
async fn variable_key_of(server: &ServerImpl, instance: u64) -> String {
    use apis::variable::SearchVariablesResponse as Resp;
    let params = models::SearchVariablesQueryParams {
        truncate_values: None,
    };
    match server.search_variables_impl(&params, &None).await {
        Ok(Resp::Status200_TheVariableSearchResult(r)) => r
            .items
            .into_iter()
            .find(|v| v.process_instance_key.0 == instance.to_string())
            .map(|v| v.variable_key.0)
            .expect("the instance's variable"),
        other => panic!("variable search: {other:?}"),
    }
}

async fn get_variable_status(server: &ServerImpl, key: String) -> u16 {
    use apis::variable::GetVariableResponse as Resp;
    let params = models::GetVariablePathParams { variable_key: key };
    match server.get_variable_impl(&params).await {
        Ok(Resp::Status200_TheVariableIsSuccessfullyReturned(_)) => 200,
        Ok(Resp::Status403_Forbidden(_)) => 403,
        other => panic!("get variable: {other:?}"),
    }
}

#[tokio::test]
async fn no_grant_sees_nothing_and_gets_are_forbidden() {
    let f = fixture().await;
    let s = &f.server;
    assert_eq!(as_alice(pi_total(s)).await, (0, Vec::new()));
    assert_eq!(as_alice(variable_total(s)).await, 0);
    assert_eq!(as_alice(job_total(s)).await, 0);
    assert_eq!(as_alice(element_instance_total(s)).await, 0);
    assert_eq!(as_alice(user_task_total(s)).await, 0);
    assert_eq!(as_alice(definition_total(s)).await, 0);
    assert_eq!(
        as_alice(get_instance_status(s, f.instances["pa"])).await,
        403
    );
    let var = variable_key_of(s, f.instances["pa"]).await;
    assert_eq!(as_alice(get_variable_status(s, var)).await, 403);
}

#[tokio::test]
async fn a_grant_on_one_process_sees_only_its_rows() {
    let f = fixture().await;
    let s = &f.server;
    grant(
        s,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(as_alice(pi_total(s)).await, (1, vec!["pa".to_string()]));
    assert_eq!(as_alice(variable_total(s)).await, 1);
    assert_eq!(as_alice(job_total(s)).await, 1);
    let all_elements = element_instance_total(s).await;
    let visible_elements = as_alice(element_instance_total(s)).await;
    assert!(visible_elements > 0 && visible_elements < all_elements);
    assert_eq!(
        as_alice(get_instance_status(s, f.instances["pa"])).await,
        200
    );
    assert_eq!(
        as_alice(get_instance_status(s, f.instances["pb"])).await,
        403
    );
    let var_a = variable_key_of(s, f.instances["pa"]).await;
    let var_b = variable_key_of(s, f.instances["pb"]).await;
    assert_eq!(as_alice(get_variable_status(s, var_a)).await, 200);
    assert_eq!(as_alice(get_variable_status(s, var_b)).await, 403);
    // READ_PROCESS_INSTANCE does not reveal user tasks or definitions.
    assert_eq!(as_alice(user_task_total(s)).await, 0);
    assert_eq!(as_alice(definition_total(s)).await, 0);

    grant(
        s,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("ta".into()),
        PermissionType::ReadUserTask,
    )
    .await;
    assert_eq!(as_alice(user_task_total(s)).await, 1);
    grant(
        s,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("pb".into()),
        PermissionType::ReadProcessDefinition,
    )
    .await;
    assert_eq!(as_alice(definition_total(s)).await, 1);
}

#[tokio::test]
async fn a_wildcard_grant_sees_everything() {
    let f = fixture().await;
    let s = &f.server;
    for permission in [
        PermissionType::ReadProcessInstance,
        PermissionType::ReadUserTask,
        PermissionType::ReadProcessDefinition,
    ] {
        grant(
            s,
            AuthorizationResourceType::ProcessDefinition,
            ResourceMatcher::Any,
            permission,
        )
        .await;
    }
    assert_eq!(as_alice(pi_total(s)).await.0, 4);
    assert_eq!(as_alice(variable_total(s)).await, 4);
    assert_eq!(as_alice(job_total(s)).await, 2);
    assert_eq!(
        as_alice(element_instance_total(s)).await,
        element_instance_total(s).await
    );
    assert_eq!(as_alice(user_task_total(s)).await, 2);
    assert_eq!(
        as_alice(definition_total(s)).await,
        definition_total(s).await
    );
    assert_eq!(
        as_alice(get_instance_status(s, f.instances["pb"])).await,
        200
    );
}

/// A direct `USER_TASK` `READ` grant on one task reveals that task only.
#[tokio::test]
async fn a_user_task_grant_reveals_that_task() {
    let f = fixture().await;
    let s = &f.server;
    use apis::user_task::SearchUserTasksResponse as Resp;
    let Ok(Resp::Status200_TheUserTaskSearchResult(r)) = s.search_user_tasks_impl(&None).await
    else {
        panic!("user-task search");
    };
    let task = r
        .items
        .into_iter()
        .find(|t| t.process_definition_id == "tb")
        .expect("tb's task");
    grant(
        s,
        AuthorizationResourceType::UserTask,
        ResourceMatcher::Id(task.user_task_key.0.clone()),
        PermissionType::Read,
    )
    .await;
    assert_eq!(as_alice(user_task_total(s)).await, 1);
    use apis::user_task::GetUserTaskResponse as G;
    let get = |key: String| async move {
        s.get_user_task_impl(&models::GetUserTaskPathParams { user_task_key: key })
            .await
    };
    assert!(matches!(
        as_alice(get(task.user_task_key.0.clone())).await,
        Ok(G::Status200_TheUserTaskIsSuccessfullyReturned(_))
    ));
}

// ---- Decisions (#2704 review): grant scoping and the separation between
// READ_DECISION_DEFINITION and READ_DECISION_INSTANCE. ----

const DECISIONS_DMN: &str = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="drg-authz" name="DRG">
  <decision id="da" name="A">
    <decisionTable hitPolicy="UNIQUE">
      <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
      <output id="o1" name="result" typeRef="string" />
      <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
        <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
    </decisionTable>
  </decision>
  <decision id="db" name="B">
    <decisionTable hitPolicy="UNIQUE">
      <input id="i2"><inputExpression id="e2" typeRef="string"><text>lang</text></inputExpression></input>
      <output id="o2" name="result" typeRef="string" />
      <rule id="r2"><inputEntry id="ie2"><text>"en"</text></inputEntry>
        <outputEntry id="oe2"><text>"hi"</text></outputEntry></rule>
    </decisionTable>
  </decision>
</definitions>"##;

/// Decision definition keys and decision instance ids by decision id.
struct Decisions {
    server: ServerImpl,
    def_keys: std::collections::HashMap<String, String>,
    instance_ids: std::collections::HashMap<String, String>,
}

async fn decision_defs(server: &ServerImpl) -> Vec<models::DecisionDefinitionResult> {
    use apis::decision_definition::SearchDecisionDefinitionsResponse as Resp;
    match server.search_decision_definitions_impl(&None).await {
        Ok(Resp::Status200_TheDecisionDefinitionSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            r.items
        }
        other => panic!("decision-definition search: {other:?}"),
    }
}

async fn decision_instances(server: &ServerImpl) -> Vec<models::DecisionInstanceResult> {
    use apis::decision_instance::SearchDecisionInstancesResponse as Resp;
    match server.search_decision_instances_impl(&None).await {
        Ok(Resp::Status200_TheDecisionInstanceSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            r.items
        }
        other => panic!("decision-instance search: {other:?}"),
    }
}

fn ids<T>(items: &[T], id: impl Fn(&T) -> &str) -> Vec<String> {
    let mut v: Vec<String> = items.iter().map(|i| id(i).to_string()).collect();
    v.sort();
    v
}

async fn decisions_fixture() -> Decisions {
    let server = ServerImpl::default();
    let drg = nanobpmn_engine_core::dmn::parse_dmn(DECISIONS_DMN).expect("valid DMN");
    let mut names = std::collections::HashMap::new();
    names.insert(drg.id.clone(), "authz.dmn".to_string());
    server
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![drg],
            &names,
            "<default>",
        )
        .await
        .expect("deploy");
    for id in ["da", "db"] {
        let body: models::DecisionEvaluationInstruction = serde_json::from_value(
            serde_json::json!({ "decisionDefinitionId": id, "variables": { "lang": "en" } }),
        )
        .expect("valid instruction");
        assert!(matches!(
            server.evaluate_decision_impl(&body).await,
            Ok(apis::decision_definition::EvaluateDecisionResponse::Status200_TheDecisionWasEvaluated(_))
        ));
    }
    for _ in 0..500 {
        let defs = decision_defs(&server).await;
        let insts = decision_instances(&server).await;
        if defs.len() == 2 && insts.len() == 2 {
            server
                .apply_identity_command(IdentityCommand::SetEnforcementPolicy(
                    AuthorizationPolicy {
                        authorizations_enabled: true,
                        multi_tenancy_checks_enabled: false,
                    },
                ))
                .await
                .expect("policy applies");
            return Decisions {
                def_keys: defs
                    .iter()
                    .map(|d| {
                        (
                            d.decision_definition_id.clone(),
                            d.decision_definition_key.0.clone(),
                        )
                    })
                    .collect(),
                instance_ids: insts
                    .iter()
                    .map(|i| {
                        (
                            i.decision_definition_id.clone(),
                            i.decision_evaluation_instance_key.clone(),
                        )
                    })
                    .collect(),
                server,
            };
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("decisions were not projected");
}

async fn get_decision_def_status(server: &ServerImpl, key: &str) -> u16 {
    use apis::decision_definition::GetDecisionDefinitionResponse as Resp;
    let params = models::GetDecisionDefinitionPathParams {
        decision_definition_key: key.to_string(),
    };
    match server.get_decision_definition_impl(&params).await {
        Ok(Resp::Status200_TheDecisionDefinitionIsSuccessfullyReturned(_)) => 200,
        Ok(Resp::Status403_Forbidden(p)) => {
            assert_eq!(
                p.detail,
                "Unauthorized to perform operation 'READ_DECISION_DEFINITION' on resource \
                 'DECISION_DEFINITION'"
            );
            403
        }
        other => panic!("get decision definition: {other:?}"),
    }
}

async fn get_decision_instance_status(server: &ServerImpl, id: &str) -> u16 {
    use apis::decision_instance::GetDecisionInstanceResponse as Resp;
    let params = models::GetDecisionInstancePathParams {
        decision_evaluation_instance_key: id.to_string(),
    };
    match server.get_decision_instance_impl(&params).await {
        Ok(Resp::Status200_TheDecisionInstanceIsSuccessfullyReturned(_)) => 200,
        Ok(Resp::Status403_Forbidden(p)) => {
            assert_eq!(
                p.detail,
                "Unauthorized to perform operation 'READ_DECISION_INSTANCE' on resource \
                 'DECISION_DEFINITION'"
            );
            403
        }
        other => panic!("get decision instance: {other:?}"),
    }
}

/// Every decision read as alice: (visible definitions, visible instances,
/// get status of each definition, get status of each instance), by `da`/`db`.
async fn decision_view(d: &Decisions) -> (Vec<String>, Vec<String>, [u16; 4]) {
    let s = &d.server;
    as_alice(async {
        (
            ids(&decision_defs(s).await, |r| {
                r.decision_definition_id.as_str()
            }),
            ids(&decision_instances(s).await, |r| {
                r.decision_definition_id.as_str()
            }),
            [
                get_decision_def_status(s, &d.def_keys["da"]).await,
                get_decision_def_status(s, &d.def_keys["db"]).await,
                get_decision_instance_status(s, &d.instance_ids["da"]).await,
                get_decision_instance_status(s, &d.instance_ids["db"]).await,
            ],
        )
    })
    .await
}

#[tokio::test]
async fn decisions_no_grant_sees_nothing() {
    let d = decisions_fixture().await;
    assert_eq!(
        decision_view(&d).await,
        (Vec::new(), Vec::new(), [403, 403, 403, 403])
    );
}

#[tokio::test]
async fn decision_definition_grant_on_one_decision_does_not_reveal_instances() {
    let d = decisions_fixture().await;
    grant(
        &d.server,
        AuthorizationResourceType::DecisionDefinition,
        ResourceMatcher::Id("da".into()),
        PermissionType::ReadDecisionDefinition,
    )
    .await;
    assert_eq!(
        decision_view(&d).await,
        (vec!["da".to_string()], Vec::new(), [200, 403, 403, 403])
    );
}

#[tokio::test]
async fn decision_instance_grant_on_one_decision_does_not_reveal_definitions() {
    let d = decisions_fixture().await;
    grant(
        &d.server,
        AuthorizationResourceType::DecisionDefinition,
        ResourceMatcher::Id("db".into()),
        PermissionType::ReadDecisionInstance,
    )
    .await;
    assert_eq!(
        decision_view(&d).await,
        (Vec::new(), vec!["db".to_string()], [403, 403, 403, 200])
    );
}

#[tokio::test]
async fn decision_wildcard_grants_see_everything() {
    let d = decisions_fixture().await;
    grant(
        &d.server,
        AuthorizationResourceType::DecisionDefinition,
        ResourceMatcher::Any,
        PermissionType::ReadDecisionDefinition,
    )
    .await;
    // The definition wildcard alone still hides every instance.
    assert_eq!(
        decision_view(&d).await,
        (
            vec!["da".to_string(), "db".to_string()],
            Vec::new(),
            [200, 200, 403, 403]
        )
    );
    grant(
        &d.server,
        AuthorizationResourceType::DecisionDefinition,
        ResourceMatcher::Any,
        PermissionType::ReadDecisionInstance,
    )
    .await;
    let both = vec!["da".to_string(), "db".to_string()];
    assert_eq!(
        decision_view(&d).await,
        (both.clone(), both, [200, 200, 200, 200])
    );
}

// ---- Incidents and the instance-keyed reads (#2704 review). ----

/// Raise one incident on each service-task instance (`pa`, `pb`) at its
/// service-task element instance; returns the element instance keys.
fn seed_fixture_incidents(f: &Fixture) -> std::collections::HashMap<String, u64> {
    let mut at = std::collections::HashMap::new();
    for (n, id) in ["pa", "pb"].into_iter().enumerate() {
        let instance = f.instances[id];
        let work = f
            .server
            .store
            .element_instances_of_instance(instance)
            .into_iter()
            .find(|e| e.element_id == "work")
            .expect("the service task's element instance");
        f.server.store.shards()[0]
            .1
            .export(&[&nanobpmn_engine_core::Event::IncidentRaised {
                incident_key: 9_000_000 + n as u64,
                instance_key: instance,
                element_instance_key: work.element_instance_key,
                element_id: "work".to_string(),
                kind: nanobpmn_engine_core::IncidentKind::JobNoRetries,
                reason: "failed".to_string(),
                job_key: None,
                created_at: 1_700_000_000_000,
                redrive: None,
            }])
            .expect("incident exports");
        at.insert(id.to_string(), work.element_instance_key);
    }
    at
}

async fn incident_ids(server: &ServerImpl) -> Vec<String> {
    use apis::incident::SearchIncidentsResponse as Resp;
    match server.search_incidents_impl(&None).await {
        Ok(Resp::Status200_TheIncidentSearchResult(r)) => {
            assert_eq!(r.items.len() as i64, r.page.total_items);
            ids(&r.items, |i| i.process_definition_id.as_str())
        }
        other => panic!("incident search: {other:?}"),
    }
}

async fn get_incident_status(server: &ServerImpl, key: u64) -> u16 {
    use apis::incident::GetIncidentResponse as Resp;
    let params = models::GetIncidentPathParams {
        incident_key: key.to_string(),
    };
    match server.get_incident_impl(&params).await {
        Ok(Resp::Status200_TheIncidentIsSuccessfullyReturned(_)) => 200,
        Ok(Resp::Status403_Forbidden(_)) => 403,
        other => panic!("get incident: {other:?}"),
    }
}

async fn element_incidents_status(server: &ServerImpl, element_instance: u64) -> u16 {
    use apis::element_instance::SearchElementInstanceIncidentsResponse as Resp;
    let params = models::SearchElementInstanceIncidentsPathParams {
        element_instance_key: element_instance.to_string(),
    };
    let body = models::IncidentSearchQuery {
        page: None,
        sort: None,
        filter: None,
    };
    match server
        .search_element_instance_incidents_impl(&params, &body)
        .await
    {
        Ok(Resp::Status200_TheElementInstanceIncidentSearchResult(r)) => {
            assert_eq!(r.page.total_items, 1);
            200
        }
        Ok(Resp::Status403_Forbidden(_)) => 403,
        other => panic!("element-instance incidents: {other:?}"),
    }
}

/// The status of every instance-keyed read of `instance`: sequence flows,
/// wait-state statistics, element statistics, call hierarchy.
async fn instance_read_statuses(server: &ServerImpl, instance: u64) -> [u16; 4] {
    use apis::process_instance::GetProcessInstanceCallHierarchyResponse as Ch;
    use apis::process_instance::GetProcessInstanceSequenceFlowsResponse as Sf;
    use apis::process_instance::GetProcessInstanceStatisticsResponse as St;
    use apis::process_instance::GetProcessInstanceWaitStateStatisticsResponse as Ws;
    let k = instance.to_string();
    let sf = match server
        .get_process_instance_sequence_flows_impl(
            &models::GetProcessInstanceSequenceFlowsPathParams {
                process_instance_key: k.clone(),
            },
        )
        .await
    {
        Ok(Sf::Status200_TheProcessInstanceSequenceFlowsResult(_)) => 200,
        Ok(Sf::Status403_Forbidden(_)) => 403,
        other => panic!("sequence flows: {other:?}"),
    };
    let ws = match server
        .get_process_instance_wait_state_statistics_impl(
            &models::GetProcessInstanceWaitStateStatisticsPathParams {
                process_instance_key: k.clone(),
            },
        )
        .await
    {
        Ok(Ws::Status200_TheProcessInstanceWaitStateStatisticsResult(_)) => 200,
        Ok(Ws::Status403_Forbidden(_)) => 403,
        other => panic!("wait-state statistics: {other:?}"),
    };
    let st = match server
        .get_process_instance_statistics_impl(&models::GetProcessInstanceStatisticsPathParams {
            process_instance_key: k.clone(),
        })
        .await
    {
        Ok(St::Status200_TheProcessInstanceStatisticsResult(_)) => 200,
        Ok(St::Status403_Forbidden(_)) => 403,
        other => panic!("element statistics: {other:?}"),
    };
    let ch = match server
        .get_process_instance_call_hierarchy_impl(
            &models::GetProcessInstanceCallHierarchyPathParams {
                process_instance_key: k,
            },
        )
        .await
    {
        Ok(Ch::Status200_TheCallHierarchyIsSuccessfullyReturned(_)) => 200,
        Ok(Ch::Status403_Forbidden(_)) => 403,
        other => panic!("call hierarchy: {other:?}"),
    };
    [sf, ws, st, ch]
}

async fn definition_statistics_status(server: &ServerImpl, process_id: &str) -> u16 {
    use apis::process_definition::GetProcessDefinitionStatisticsResponse as Resp;
    let key = server
        .store
        .process_definitions()
        .into_iter()
        .find(|d| d.process_id == process_id)
        .expect("deployed definition")
        .key;
    match server
        .get_process_definition_statistics_impl(
            &models::GetProcessDefinitionStatisticsPathParams {
                process_definition_key: key.to_string(),
            },
            &None,
        )
        .await
    {
        Ok(Resp::Status200_TheProcessDefinitionStatisticsResult(_)) => 200,
        Ok(Resp::Status403_Forbidden(_)) => 403,
        other => panic!("definition statistics: {other:?}"),
    }
}

/// Every incident and instance-keyed read of `pa` and `pb` as alice.
async fn instance_family_view(
    f: &Fixture,
    elements: &std::collections::HashMap<String, u64>,
) -> (Vec<String>, Vec<u16>) {
    let s = &f.server;
    as_alice(async {
        let mut statuses = Vec::new();
        for (n, id) in ["pa", "pb"].into_iter().enumerate() {
            statuses.push(get_incident_status(s, 9_000_000 + n as u64).await);
            statuses.push(element_incidents_status(s, elements[id]).await);
            statuses.extend(instance_read_statuses(s, f.instances[id]).await);
            statuses.push(definition_statistics_status(s, id).await);
        }
        (incident_ids(s).await, statuses)
    })
    .await
}

#[tokio::test]
async fn incidents_and_instance_reads_follow_the_instance_scope() {
    let f = fixture().await;
    let elements = seed_fixture_incidents(&f);
    let denied = vec![403; 7];
    // No grant: nothing.
    assert_eq!(
        instance_family_view(&f, &elements).await,
        (Vec::new(), [denied.clone(), denied.clone()].concat())
    );
    // A grant on `pa`: `pa`'s reads only.
    grant(
        &f.server,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(
        instance_family_view(&f, &elements).await,
        (vec!["pa".to_string()], [vec![200; 7], denied].concat())
    );
    // A wildcard: everything.
    grant(
        &f.server,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(
        instance_family_view(&f, &elements).await,
        (vec!["pa".to_string(), "pb".to_string()], vec![200; 14])
    );
}

/// A paged incident search as alice: (`totalItems`, rows on the page).
async fn incident_page(server: &ServerImpl) -> (i64, usize) {
    use apis::incident::SearchIncidentsResponse as Resp;
    let q: models::IncidentSearchQuery =
        serde_json::from_value(serde_json::json!({ "page": { "limit": 1 } })).expect("valid query");
    match as_alice(server.search_incidents_impl(&Some(q))).await {
        Ok(Resp::Status200_TheIncidentSearchResult(r)) => (r.page.total_items, r.items.len()),
        other => panic!("incident search: {other:?}"),
    }
}

/// Each grant on a fresh fixture, so no case leans on an earlier grant:
/// totals count only visible incidents even when the page is smaller.
#[tokio::test]
async fn incident_totals_count_only_visible_rows_per_grant() {
    let cases = [
        (None, (0, 0), [403, 403]),
        (Some(ResourceMatcher::Id("pb".into())), (1, 1), [403, 200]),
        (Some(ResourceMatcher::Any), (2, 1), [200, 200]),
    ];
    for (matcher, page, gets) in cases {
        let f = fixture().await;
        seed_fixture_incidents(&f);
        if let Some(m) = matcher.clone() {
            grant(
                &f.server,
                AuthorizationResourceType::ProcessDefinition,
                m,
                PermissionType::ReadProcessInstance,
            )
            .await;
        }
        let s = &f.server;
        assert_eq!(incident_page(s).await, page, "{matcher:?}");
        let got = as_alice(async {
            [
                get_incident_status(s, 9_000_000).await,
                get_incident_status(s, 9_000_001).await,
            ]
        })
        .await;
        assert_eq!(got, gets, "{matcher:?}");
        // The system caller (no claims) is unaffected.
        assert_eq!(incident_ids(s).await, ["pa", "pb"]);
    }
}

/// A decision-instance wildcard alone reveals every instance and no
/// definition (the two permissions are independent, as in Camunda).
#[tokio::test]
async fn decision_instance_wildcard_alone_reveals_only_instances() {
    let d = decisions_fixture().await;
    grant(
        &d.server,
        AuthorizationResourceType::DecisionDefinition,
        ResourceMatcher::Any,
        PermissionType::ReadDecisionInstance,
    )
    .await;
    assert_eq!(
        decision_view(&d).await,
        (
            Vec::new(),
            vec!["da".to_string(), "db".to_string()],
            [403, 403, 200, 200]
        )
    );
}

async fn user_task_form_status(server: &ServerImpl, key: &str) -> u16 {
    use apis::user_task::GetUserTaskFormResponse as Resp;
    match server
        .get_user_task_form_impl(&models::GetUserTaskFormPathParams {
            user_task_key: key.to_string(),
        })
        .await
    {
        Ok(
            Resp::Status200_TheFormIsSuccessfullyReturned(_) | Resp::Status204_TheUserTaskWasFound,
        ) => 200,
        Ok(Resp::Status403_Forbidden(p)) => {
            assert_eq!(
                p.detail,
                "Unauthorized to perform operation 'READ' on resource 'USER_TASK'"
            );
            403
        }
        other => panic!("user-task form: {other:?}"),
    }
}

#[tokio::test]
async fn user_task_form_follows_the_user_task_scope() {
    let f = fixture().await;
    let s = &f.server;
    use apis::user_task::SearchUserTasksResponse as Resp;
    let Ok(Resp::Status200_TheUserTaskSearchResult(r)) = s.search_user_tasks_impl(&None).await
    else {
        panic!("user-task search");
    };
    let key_of = |p: &str| {
        r.items
            .iter()
            .find(|t| t.process_definition_id == p)
            .map(|t| t.user_task_key.0.clone())
            .expect("task")
    };
    let (ta, tb) = (key_of("ta"), key_of("tb"));
    assert_eq!(as_alice(user_task_form_status(s, &ta)).await, 403);
    grant(
        s,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("ta".into()),
        PermissionType::ReadUserTask,
    )
    .await;
    assert_eq!(as_alice(user_task_form_status(s, &ta)).await, 200);
    assert_eq!(as_alice(user_task_form_status(s, &tb)).await, 403);
}

/// The sequence-flow ids `getProcessInstanceSequenceFlows` returns for
/// `instance`, or the refusal status.
async fn sequence_flow_ids(server: &ServerImpl, instance: u64) -> Result<Vec<String>, u16> {
    use apis::process_instance::GetProcessInstanceSequenceFlowsResponse as Sf;
    match server
        .get_process_instance_sequence_flows_impl(
            &models::GetProcessInstanceSequenceFlowsPathParams {
                process_instance_key: instance.to_string(),
            },
        )
        .await
    {
        Ok(Sf::Status200_TheProcessInstanceSequenceFlowsResult(r)) => {
            let mut ids: Vec<String> = r.items.into_iter().map(|i| i.sequence_flow_id).collect();
            ids.sort();
            Ok(ids)
        }
        Ok(Sf::Status403_Forbidden(_)) => Err(403),
        other => panic!("sequence flows: {other:?}"),
    }
}

/// The full `(flow id, definition key, definition id)` rows
/// `getProcessInstanceSequenceFlows` returns for `instance`, sorted.
async fn sequence_flow_rows(
    server: &ServerImpl,
    instance: u64,
) -> Vec<(String, Option<String>, Option<String>)> {
    use apis::process_instance::GetProcessInstanceSequenceFlowsResponse as Sf;
    let Ok(Sf::Status200_TheProcessInstanceSequenceFlowsResult(r)) = server
        .get_process_instance_sequence_flows_impl(
            &models::GetProcessInstanceSequenceFlowsPathParams {
                process_instance_key: instance.to_string(),
            },
        )
        .await
    else {
        panic!("sequence flows must be readable");
    };
    let mut rows: Vec<_> = r
        .items
        .into_iter()
        .map(|i| {
            let key = match i.process_definition_key {
                types::Nullable::Present(k) => Some(k.0),
                types::Nullable::Null => None,
            };
            let id = match i.process_definition_id {
                types::Nullable::Present(d) => Some(d),
                types::Nullable::Null => None,
            };
            (i.sequence_flow_id, key, id)
        })
        .collect();
    rows.sort();
    rows
}

/// #2704 review: Camunda authorizes each taken sequence flow by the process
/// it was taken under (the flow row's own `processDefinitionId`), not by the
/// instance's current process. An instance migrated from `pa` to `pb` keeps
/// the flow it took under `pa`: a `pb`-only reader may read the instance but
/// does not see that flow; a reader of both processes does.
#[tokio::test]
async fn migrated_instance_sequence_flows_follow_their_own_process() {
    let f = fixture().await;
    let instance = f.instances["pa"];
    let before = sequence_flow_ids(&f.server, instance)
        .await
        .expect("an internal caller reads every flow");
    assert_eq!(before, ["f_work"], "the instance took a flow under `pa`");
    let target = f
        .server
        .store
        .process_definitions()
        .into_iter()
        .find(|d| d.process_id == "pb")
        .expect("pb is deployed")
        .key;
    assert!(matches!(
        f.server
            .migrate_instance_core(instance, target, vec![("work".into(), "work".into())])
            .await,
        MigrateInstanceOutcome::Migrated
    ));
    let mut projected = false;
    for _ in 0..300 {
        if f.server
            .store
            .process_instance(instance)
            .is_some_and(|i| i.process_definition_id == "pb")
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(projected, "the read model projects the migration");
    // A `pb`-only reader: the instance is readable, the `pa` flow is not.
    grant(
        &f.server,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("pb".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(
        as_alice(sequence_flow_ids(&f.server, instance)).await,
        Ok(Vec::new())
    );
    // A reader of both sees it.
    grant(
        &f.server,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(
        as_alice(sequence_flow_ids(&f.server, instance)).await,
        Ok(before)
    );
    // #2704 review: the `pa` flow keeps its own process identity, never
    // relabelled with the target `pb`'s definition.
    assert_eq!(
        sequence_flow_rows(&f.server, instance).await,
        [("f_work".to_string(), None, Some("pa".to_string()))]
    );
}

/// #2704 (R9048, #4207): after `pa` -> `pb`, a `pa`-only reader still sees
/// the flows taken under `pa`: each flow is authorized by its own origin,
/// not gated on the instance's current process (no token waits at a join,
/// so no flow is re-stamped).
#[tokio::test]
async fn migrated_instance_source_only_reader_sees_source_flows() {
    let f = fixture().await;
    let instance = f.instances["pa"];
    let before = sequence_flow_ids(&f.server, instance)
        .await
        .expect("an internal caller reads every flow");
    let target = f
        .server
        .store
        .process_definitions()
        .into_iter()
        .find(|d| d.process_id == "pb")
        .expect("pb is deployed")
        .key;
    assert!(matches!(
        f.server
            .migrate_instance_core(instance, target, vec![("work".into(), "work".into())])
            .await,
        MigrateInstanceOutcome::Migrated
    ));
    let mut projected = false;
    for _ in 0..300 {
        if f.server
            .store
            .process_instance(instance)
            .is_some_and(|i| i.process_definition_id == "pb")
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(projected, "the read model projects the migration");
    // No grant: neither the instance nor any flow is readable.
    assert_eq!(
        as_alice(sequence_flow_ids(&f.server, instance)).await,
        Err(403)
    );
    grant(
        &f.server,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(
        as_alice(sequence_flow_ids(&f.server, instance)).await,
        Ok(before)
    );
}
