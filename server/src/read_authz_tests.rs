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
use crate::rest::MigrateInstanceOutcome;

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
    // Boxed, so a test holding many handler futures fits a test thread's stack.
    caller_scope::scope(alice(), Box::pin(f)).await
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

// ---- Aggregate statistics and the remaining searches and gets (#4136). ----

/// The JSON of a handler's `200`; panics on any other answer.
macro_rules! ok {
    ($call:expr, $ok:path) => {
        match $call.await {
            Ok($ok(r)) => serde_json::to_value(r).expect("serializes"),
            other => panic!("expected a 200: {other:?}"),
        }
    };
}

/// `totalItems` of a search response, checked against its page.
fn total(body: &serde_json::Value) -> usize {
    let items = body["items"].as_array().expect("items").len();
    assert_eq!(body["page"]["totalItems"], items, "{body}");
    items
}

/// The sorted, distinct `field` values of a response's items.
fn field_values(body: &serde_json::Value, field: &str) -> Vec<String> {
    let mut v: Vec<String> = body["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|i| i[field].as_str().unwrap_or("?").to_string())
        .collect();
    v.sort();
    v.dedup();
    v
}

fn export(server: &ServerImpl, events: &[nanobpmn_engine_core::Event]) {
    let refs: Vec<&nanobpmn_engine_core::Event> = events.iter().collect();
    server.store.shards()[0]
        .1
        .export(&refs)
        .expect("events export");
}

async fn process_grant(f: &Fixture, resource: ResourceMatcher, permission: PermissionType) {
    grant(
        &f.server,
        AuthorizationResourceType::ProcessDefinition,
        resource,
        permission,
    )
    .await;
}

const AGENTS: [(&str, u64); 2] = [("pa", 9_100_001), ("pb", 9_100_002)];

/// One agent, one open and one correlated message subscription on each of
/// `pa` and `pb`.
fn seed_agents_and_messages(f: &Fixture) {
    use nanobpmn_engine_core::Event;
    for (n, (id, agent)) in AGENTS.into_iter().enumerate() {
        let n = n as u64;
        let instance = f.instances[id];
        let row = f.server.store.process_instance(instance).expect("instance");
        let agent_instance = serde_json::from_value(serde_json::json!({
            "agent_instance_key": agent,
            "element_instance_key": instance + 1,
            "element_id": "work",
            "process_instance_key": instance,
            "root_process_instance_key": instance,
            "bpmn_process_id": id,
            "process_definition_key": row.process_definition_key.parse::<u64>().expect("key"),
            "tenant_id": "<default>",
            "agent_type": "AiAgentTask",
            "status": "Idle",
        }))
        .expect("an agent instance");
        let subscription = |subscription_key| Event::MessageSubscriptionCreated {
            subscription_key,
            instance_key: instance,
            element_instance_key: instance + 1,
            element_id: "work".to_string(),
            message_name: "m".to_string(),
            correlation_key: "k".to_string(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
            start_message_key: None,
            process_id: Some(id.to_string()),
        };
        export(
            &f.server,
            &[
                Event::AgentInstanceCreated {
                    instance_key: instance,
                    agent_instance,
                },
                subscription(9_200_001 + n),
                subscription(9_200_011 + n),
                Event::MessageCorrelated {
                    subscription_key: 9_200_011 + n,
                    message_key: 9_300_001 + n,
                    instance_key: instance,
                    element_instance_key: instance + 1,
                    element_id: "work".to_string(),
                    variables: Default::default(),
                    boundary_element_id: None,
                },
            ],
        );
    }
}

/// The process ids each process-scoped search and statistic reveals.
async fn process_scoped_views(s: &ServerImpl) -> Vec<(&'static str, Vec<String>)> {
    use apis::agent_instance::SearchAgentInstancesResponse as Agents;
    use apis::incident::GetProcessInstanceStatisticsByDefinitionResponse as ByDefinition;
    use apis::message_subscription::{
        SearchCorrelatedMessageSubscriptionsResponse as Correlated,
        SearchMessageSubscriptionsResponse as Subscriptions,
    };
    use apis::process_definition::{
        GetProcessDefinitionInstanceStatisticsResponse as Instances,
        GetProcessDefinitionMessageSubscriptionStatisticsResponse as Messages,
    };
    let agents = ok!(
        s.search_agent_instances_impl(&None),
        Agents::Status200_TheAgentInstanceSearchResult
    );
    let subscriptions = ok!(
        s.search_message_subscriptions_impl(&None),
        Subscriptions::Status200_TheMessageSubscriptionSearchResult
    );
    let correlated = ok!(
        s.search_correlated_message_subscriptions_impl(&None),
        Correlated::Status200_TheCorrelatedMessageSubscriptionsSearchResult
    );
    let instances = ok!(
        s.get_process_definition_instance_statistics_impl(&None),
        Instances::Status200_TheProcessDefinitionInstanceStatisticResult
    );
    let messages = ok!(
        s.get_process_definition_message_subscription_statistics_impl(&None),
        Messages::Status200_TheProcessDefinitionMessageSubscriptionStatisticsResult
    );
    let hash = incident_error_hash(s).await;
    let incidents = match hash {
        None => Vec::new(),
        Some(hash) => {
            let r = ok!(
                s.get_process_instance_statistics_by_definition_impl(
                    &models::IncidentProcessInstanceStatisticsByDefinitionQuery::new(
                        models::IncidentProcessInstanceStatisticsByDefinitionFilter::new(hash),
                    ),
                ),
                ByDefinition::Status200_TheProcessInstanceIncidentStatisticsGroupedByProcessDefinitionAreSuccessfullyReturned
            );
            total(&r);
            field_values(&r, "processDefinitionId")
        }
    };
    for r in [&agents, &subscriptions, &correlated, &instances] {
        total(r);
    }
    vec![
        ("agents", field_values(&agents, "processDefinitionId")),
        (
            "subscriptions",
            field_values(&subscriptions, "processDefinitionId"),
        ),
        (
            "correlated",
            field_values(&correlated, "processDefinitionId"),
        ),
        ("messages", field_values(&messages, "processDefinitionId")),
        ("incidents by definition", incidents),
        ("instances", field_values(&instances, "processDefinitionId")),
    ]
}

/// The process-instances-by-error response.
async fn by_error(s: &ServerImpl) -> serde_json::Value {
    use apis::incident::GetProcessInstanceStatisticsByErrorResponse as Resp;
    ok!(
        s.get_process_instance_statistics_by_error_impl(&None),
        Resp::Status200_TheStatisticsAboutProcessInstancesWithIncident
    )
}

async fn incident_error_hash(s: &ServerImpl) -> Option<i32> {
    by_error(s).await["items"][0]["errorHashCode"]
        .as_i64()
        .map(|h| i32::try_from(h).expect("a 32-bit hash"))
}

/// How many process instances the by-error statistics count.
async fn incident_instances(s: &ServerImpl) -> i64 {
    by_error(s).await["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|i| {
            i["activeInstancesWithErrorCount"]
                .as_i64()
                .expect("a count")
        })
        .sum()
}

async fn version_rows(s: &ServerImpl, process_id: &str) -> usize {
    use apis::process_definition::GetProcessDefinitionInstanceVersionStatisticsResponse as Resp;
    total(&ok!(
        s.get_process_definition_instance_version_statistics_impl(
            &models::ProcessDefinitionInstanceVersionStatisticsQuery::new(
                models::ProcessDefinitionInstanceVersionStatisticsFilter::new(process_id.into()),
            ),
        ),
        Resp::Status200_TheProcessDefinitionInstanceVersionStatisticResult
    ))
}

async fn wait_state_instances(s: &ServerImpl) -> Vec<String> {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let r = ok!(
        s.search_element_instance_wait_states_impl(&None),
        Resp::Status200_TheElementInstanceWaitStateSearchResult
    );
    total(&r);
    field_values(&r, "processInstanceKey")
}

/// The statuses of an agent's get and history search.
async fn agent_statuses(s: &ServerImpl, key: u64) -> [u16; 2] {
    use apis::agent_instance::{
        GetAgentInstanceResponse as Get, SearchAgentInstanceHistoryResponse as History,
    };
    let get = match s
        .get_agent_instance_impl(&models::GetAgentInstancePathParams {
            agent_instance_key: key.to_string(),
        })
        .await
    {
        Ok(Get::Status200_TheAgentInstanceIsSuccessfullyReturned(_)) => 200,
        Ok(Get::Status403_Forbidden(_)) => 403,
        other => panic!("get agent instance: {other:?}"),
    };
    let history = match s
        .search_agent_instance_history_impl(
            &models::SearchAgentInstanceHistoryPathParams {
                agent_instance_key: key.to_string(),
            },
            &None,
        )
        .await
    {
        Ok(History::Status200_TheAgentInstanceHistorySearchResult(_)) => 200,
        Ok(History::Status403_Forbidden(_)) => 403,
        other => panic!("agent history: {other:?}"),
    };
    [get, history]
}

#[tokio::test]
async fn process_scoped_statistics_and_searches_follow_the_instance_scope() {
    let f = fixture().await;
    let s = &f.server;
    seed_fixture_incidents(&f);
    seed_agents_and_messages(&f);

    // No grant: nothing, and the gets are refused.
    for (view, ids) in as_alice(process_scoped_views(s)).await {
        assert_eq!(ids, Vec::<String>::new(), "{view}");
    }
    assert_eq!(as_alice(incident_instances(s)).await, 0);
    assert_eq!(as_alice(version_rows(s, "pa")).await, 0);
    assert_eq!(
        as_alice(wait_state_instances(s)).await,
        Vec::<String>::new()
    );
    assert_eq!(as_alice(agent_statuses(s, AGENTS[0].1)).await, [403, 403]);

    // One process: only its rows, counted alone.
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    for (view, ids) in as_alice(process_scoped_views(s)).await {
        assert_eq!(ids, ["pa"], "{view}");
    }
    assert_eq!(as_alice(incident_instances(s)).await, 1);
    assert_eq!(as_alice(version_rows(s, "pa")).await, 1);
    assert_eq!(as_alice(version_rows(s, "pb")).await, 0);
    assert_eq!(
        as_alice(wait_state_instances(s)).await,
        [f.instances["pa"].to_string()]
    );
    assert_eq!(as_alice(agent_statuses(s, AGENTS[0].1)).await, [200, 200]);
    assert_eq!(as_alice(agent_statuses(s, AGENTS[1].1)).await, [403, 403]);

    // Wildcard: what an internal caller sees.
    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    let all = as_alice(process_scoped_views(s)).await;
    assert_eq!(all, process_scoped_views(s).await);
    for (view, ids) in all {
        let want: &[&str] = if view == "instances" {
            &["pa", "pb", "ta", "tb"]
        } else {
            &["pa", "pb"]
        };
        assert_eq!(ids, want, "{view}");
    }
    assert_eq!(as_alice(incident_instances(s)).await, 2);
    assert_eq!(as_alice(version_rows(s, "pb")).await, 1);
    let waits = as_alice(wait_state_instances(s)).await;
    assert_eq!(waits, wait_state_instances(s).await);
    assert!(waits.contains(&f.instances["pb"].to_string()));
    assert_eq!(as_alice(agent_statuses(s, AGENTS[1].1)).await, [200, 200]);
}

/// The numbers every `READ_JOB_METRIC` endpoint returns: created, completed
/// and failed globally, then the row counts by type, worker and time.
async fn job_metrics(s: &ServerImpl) -> [i64; 6] {
    let from = chrono::Utc::now() - chrono::Duration::hours(1);
    let to = chrono::Utc::now() + chrono::Duration::hours(1);
    let mut types = models::JobTypeStatisticsQuery::new();
    types.filter = Some(models::JobTypeStatisticsFilter::new(from, to));
    let global = ok!(
        s.get_global_job_statistics_impl(&models::GetGlobalJobStatisticsQueryParams {
            from,
            to,
            job_type: None
        }),
        apis::job::GetGlobalJobStatisticsResponse::Status200_GlobalJobMetrics
    );
    let types = ok!(
        s.get_job_type_statistics_impl(&types),
        apis::job::GetJobTypeStatisticsResponse::Status200_TheJobTypeStatisticsResult
    );
    let workers = ok!(
        s.get_job_worker_statistics_impl(&models::JobWorkerStatisticsQuery::new(
            models::JobWorkerStatisticsFilter::new(from, to, "w".into())
        )),
        apis::job::GetJobWorkerStatisticsResponse::Status200_TheJobWorkerStatisticsResult
    );
    let series = ok!(
        s.get_job_time_series_statistics_impl(&models::JobTimeSeriesStatisticsQuery::new(
            models::JobTimeSeriesStatisticsFilter::new(from, to, "w".into())
        )),
        apis::job::GetJobTimeSeriesStatisticsResponse::Status200_TheJobTime
    );
    let rows = |v: &serde_json::Value| v["items"].as_array().expect("items").len() as i64;
    let count = |k: &str| global[k]["count"].as_i64().expect("a count");
    [
        count("created"),
        count("completed"),
        count("failed"),
        rows(&types),
        rows(&workers),
        i64::from(rows(&series) > 0 && series.to_string().contains("\"count\":1")),
    ]
}

#[tokio::test]
async fn job_metrics_need_the_job_metric_grant() {
    let f = fixture().await;
    let s = &f.server;
    let now = now_millis();
    s.job_statistics
        .record_completed("w".into(), Some("worker".into()), now);
    s.job_statistics
        .record_failed("w".into(), Some("worker".into()), now);

    assert_eq!(as_alice(job_metrics(s)).await, [0; 6]);
    // A process grant does not reveal them, nor does another SYSTEM read.
    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    grant(
        s,
        AuthorizationResourceType::System,
        ResourceMatcher::Any,
        PermissionType::Read,
    )
    .await;
    assert_eq!(as_alice(job_metrics(s)).await, [0; 6]);
    grant(
        s,
        AuthorizationResourceType::System,
        ResourceMatcher::Any,
        PermissionType::ReadJobMetric,
    )
    .await;
    let all = as_alice(job_metrics(s)).await;
    assert_eq!(all, job_metrics(s).await);
    assert_eq!(all[..5], [2, 1, 1, 1, 1]);
    assert_eq!(all[5], 1);
}

/// The error codes the job error statistics list.
async fn job_error_codes(s: &ServerImpl) -> Vec<String> {
    use apis::job::GetJobErrorStatisticsResponse as Resp;
    let from = chrono::Utc::now() - chrono::Duration::hours(1);
    let to = chrono::Utc::now() + chrono::Duration::hours(1);
    field_values(
        &ok!(
            s.get_job_error_statistics_impl(&models::JobErrorStatisticsQuery::new(
                models::JobErrorStatisticsFilter::new(from, to, "w".into()),
            )),
            Resp::Status200_TheJobErrorStatisticsResult
        ),
        "errorCode",
    )
}

#[tokio::test]
async fn job_errors_follow_the_process_of_the_job() {
    let f = fixture().await;
    let s = &f.server;
    // Thrown through the REST handler, so the recorded process is the job's.
    let jobs = s.activate_for_stream("w", "worker", 10, 60_000, None).await;
    assert_eq!(jobs.len(), 2);
    for id in ["pa", "pb"] {
        let job = s
            .store
            .jobs()
            .into_iter()
            .find(|j| j.instance_key == f.instances[id])
            .expect("the instance's job");
        let thrown = s
            .throw_job_error_impl(
                &models::ThrowJobErrorPathParams {
                    job_key: job.key.to_string(),
                },
                &models::JobErrorRequest::new(format!("E-{id}")),
            )
            .await;
        assert!(
            matches!(
                thrown,
                Ok(apis::job::ThrowJobErrorResponse::Status204_AnErrorIsThrownForTheJob)
            ),
            "{thrown:?}"
        );
    }
    // An error whose process is unknown is shown only to a wildcard reader.
    s.job_statistics.record_error(
        JobErrorMeta {
            job_type: "w".into(),
            worker: None,
            process_id: None,
        },
        "E-unknown".into(),
        String::new(),
        now_millis(),
    );
    assert_eq!(as_alice(job_error_codes(s)).await, Vec::<String>::new());
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(as_alice(job_error_codes(s)).await, ["E-pa"]);
    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(
        as_alice(job_error_codes(s)).await,
        ["E-pa", "E-pb", "E-unknown"]
    );
}

async fn audit_page(
    s: &ServerImpl,
    body: Option<models::AuditLogSearchQueryRequest>,
) -> serde_json::Value {
    use apis::audit_log::SearchAuditLogsResponse as Resp;
    let r = ok!(
        s.search_audit_logs_impl(&body),
        Resp::Status200_TheAuditLogsSearchResult
    );
    total(&r);
    r
}

async fn audit_log_status(s: &ServerImpl, key: &str) -> u16 {
    use apis::audit_log::GetAuditLogResponse as Resp;
    match s
        .get_audit_log_impl(&models::GetAuditLogPathParams {
            audit_log_key: key.to_string(),
        })
        .await
    {
        Ok(Resp::Status200_TheAuditLogEntryIsSuccessfullyReturned(_)) => 200,
        Ok(Resp::Status403_Forbidden(_)) => 403,
        other => panic!("get audit log: {other:?}"),
    }
}

/// A user task's audit entries, or the status of the refusal.
async fn user_task_audit(s: &ServerImpl, task: u64) -> Result<usize, u16> {
    use apis::user_task::SearchUserTaskAuditLogsResponse as Resp;
    match s
        .search_user_task_audit_logs_impl(
            &models::SearchUserTaskAuditLogsPathParams {
                user_task_key: task.to_string(),
            },
            &None,
        )
        .await
    {
        Ok(Resp::Status200_TheUserTaskAuditLogSearchResult(r)) => Ok(r.items.len()),
        Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)) => Err(p.status),
        other => panic!("user-task audit logs: {other:?}"),
    }
}

#[tokio::test]
async fn audit_logs_follow_the_category_and_user_task_scopes() {
    use nanobpmn_engine_core::Command;
    let f = fixture().await;
    let s = &f.server;
    let task_of = |id: &str| {
        s.store
            .user_tasks()
            .into_iter()
            .find(|t| t.instance_key == f.instances[id])
            .expect("the user task")
            .key
    };
    let (ta, tb) = (task_of("ta"), task_of("tb"));
    let caller = CallerClaims::user("bob");
    for command in [
        Command::cancel_instance(f.instances["pa"]),
        Command::assign_user_task(ta, "x"),
        Command::assign_user_task(tb, "x"),
    ] {
        assert!(s.store.shards()[0].1.record_audit_rejection(
            &command,
            &caller,
            None,
            now_millis()
        ));
    }
    let key_of = |page: &serde_json::Value, category: &str| {
        page["items"]
            .as_array()
            .expect("items")
            .iter()
            .find(|i| i["category"] == category)
            .and_then(|i| i["auditLogKey"].as_str())
            .expect("an entry of the category")
            .to_string()
    };
    let every = audit_page(s, None).await;
    let resource_entry = key_of(&every, "DEPLOYED_RESOURCES");
    let task_entry = key_of(&every, "USER_TASKS");

    assert_eq!(total(&as_alice(audit_page(s, None)).await), 0);
    assert_eq!(as_alice(audit_log_status(s, &task_entry)).await, 403);
    assert_eq!(as_alice(user_task_audit(s, ta)).await, Err(403));

    grant(
        s,
        AuthorizationResourceType::AuditLog,
        ResourceMatcher::Id("USER_TASKS".into()),
        PermissionType::Read,
    )
    .await;
    let page = as_alice(audit_page(s, None)).await;
    assert_eq!(field_values(&page, "category"), ["USER_TASKS"]);
    assert_eq!(total(&page), 2);
    // The in-memory path (a sort the query layer does not serve) agrees.
    let mut sorted = models::AuditLogSearchQueryRequest::new();
    sorted.sort = Some(
        serde_json::from_value(serde_json::json!([{"field": "category", "order": "DESC"}]))
            .expect("a sort"),
    );
    assert_eq!(total(&as_alice(audit_page(s, Some(sorted))).await), 2);
    assert_eq!(as_alice(audit_log_status(s, &task_entry)).await, 200);
    assert_eq!(as_alice(audit_log_status(s, &resource_entry)).await, 403);
    // The per-task search takes the user-task scope, not AUDIT_LOG.
    assert_eq!(as_alice(user_task_audit(s, ta)).await, Err(403));
    process_grant(
        &f,
        ResourceMatcher::Id("ta".into()),
        PermissionType::ReadUserTask,
    )
    .await;
    assert_eq!(as_alice(user_task_audit(s, ta)).await, Ok(1));
    assert_eq!(as_alice(user_task_audit(s, tb)).await, Err(403));
    process_grant(&f, ResourceMatcher::Any, PermissionType::ReadUserTask).await;
    assert_eq!(as_alice(user_task_audit(s, tb)).await, Ok(1));

    grant(
        s,
        AuthorizationResourceType::AuditLog,
        ResourceMatcher::Any,
        PermissionType::Read,
    )
    .await;
    assert_eq!(
        as_alice(audit_page(s, None)).await,
        audit_page(s, None).await
    );
    assert_eq!(as_alice(audit_log_status(s, &resource_entry)).await, 200);
}

/// #4136 review: an assignee-only reader whose task is reassigned while the
/// audit search runs gets `403`, never the entries recorded after the
/// reassignment, on the query-layer and the in-memory path.
#[tokio::test]
async fn a_reassignment_during_a_task_audit_search_never_reveals_later_entries() {
    use apis::user_task::SearchUserTaskAuditLogsResponse as Resp;
    use nanobpmn_engine_core::{Command, Event};

    use crate::search::agent_wait::interleave::{self, Point};

    let in_memory = serde_json::json!({ "sort": [{ "field": "category", "order": "ASC" }] });
    for body in [None, Some(in_memory)] {
        let f = fixture().await;
        let s = &f.server;
        let instance = f.instances["ta"];
        let task = s
            .store
            .user_tasks()
            .into_iter()
            .find(|t| t.instance_key == instance)
            .expect("the user task")
            .key;
        let assigned = |assignee: &str| -> Event {
            serde_json::from_value(serde_json::json!({
                "UserTaskAssigned": {
                    "user_task_key": task,
                    "instance_key": instance,
                    "assignee": assignee,
                }
            }))
            .expect("an assignment event")
        };
        let store = Arc::clone(&s.store.shards()[0].1);
        let audit = {
            let store = Arc::clone(&store);
            move || {
                assert!(store.record_audit_rejection(
                    &Command::assign_user_task(task, "x"),
                    &CallerClaims::user("bob"),
                    None,
                    now_millis()
                ));
            }
        };
        store.export(&[&assigned("alice")]).expect("projects");
        audit();
        grant(
            s,
            AuthorizationResourceType::UserTask,
            ResourceMatcher::Property("assignee".into()),
            PermissionType::Read,
        )
        .await;
        let query = body
            .clone()
            .map(|b| serde_json::from_value(b).expect("a query"));
        let params = models::SearchUserTaskAuditLogsPathParams {
            user_task_key: task.to_string(),
        };
        // While she is the assignee, she reads the task's entries.
        let before = as_alice(s.search_user_task_audit_logs_impl(&params, &query)).await;
        assert!(
            matches!(
                &before,
                Ok(Resp::Status200_TheUserTaskAuditLogSearchResult(r)) if r.items.len() == 1
            ),
            "{body:?}: {before:?}"
        );

        let reassigned = assigned("bob");
        let reached = std::rc::Rc::new(std::cell::Cell::new(false));
        let seen = std::rc::Rc::clone(&reached);
        let hook = interleave::install(move |point| {
            if point == Point::UserTaskAuditAuthorized && !seen.replace(true) {
                store.export(&[&reassigned]).expect("projects");
                audit();
            }
        });
        let during = as_alice(s.search_user_task_audit_logs_impl(&params, &query)).await;
        drop(hook);
        assert!(reached.get(), "{body:?}: the reassignment was interleaved");
        assert!(
            matches!(
                &during,
                Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p))
                    if p.status == 403
            ),
            "{body:?}: {during:?}"
        );
    }
}

/// The batch operations and items the searches count, and the get statuses.
async fn batch_view(s: &ServerImpl, keys: [u64; 2]) -> (usize, usize, [u16; 2]) {
    use apis::batch_operation::{
        GetBatchOperationResponse as Get, SearchBatchOperationItemsResponse as Items,
        SearchBatchOperationsResponse as Search,
    };
    let operations = total(&ok!(
        s.search_batch_operations_impl(&None),
        Search::Status200_TheBatchOperationSearchResult
    ));
    let items = total(&ok!(
        s.search_batch_operation_items_impl(&None),
        Items::Status200_TheBatchOperationSearchResult
    ));
    let mut statuses = [0; 2];
    for (status, key) in statuses.iter_mut().zip(keys) {
        *status = match s
            .get_batch_operation_impl(&models::GetBatchOperationPathParams {
                batch_operation_key: key.to_string(),
            })
            .await
        {
            Ok(Get::Status200_TheBatchOperationWasFound(_)) => 200,
            Ok(Get::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)) => p.status,
            other => panic!("get batch operation: {other:?}"),
        };
    }
    (operations, items, statuses)
}

#[tokio::test]
async fn batch_operations_follow_the_batch_scope() {
    let f = fixture().await;
    let s = &f.server;
    let create = |id: &str| {
        s.batch_operations.create(
            models::BatchOperationTypeEnum::CancelProcessInstance,
            vec![BatchItem::process_instance(f.instances[id])],
        )
    };
    let keys = [create("pa"), create("pb")];
    assert_eq!(as_alice(batch_view(s, keys)).await, (0, 0, [403, 403]));
    grant(
        s,
        AuthorizationResourceType::Batch,
        ResourceMatcher::Id(keys[0].to_string()),
        PermissionType::Read,
    )
    .await;
    assert_eq!(as_alice(batch_view(s, keys)).await, (1, 1, [200, 403]));
    grant(
        s,
        AuthorizationResourceType::Batch,
        ResourceMatcher::Any,
        PermissionType::Read,
    )
    .await;
    assert_eq!(as_alice(batch_view(s, keys)).await, (2, 2, [200, 200]));
}

async fn form_status(s: &ServerImpl, key: u64) -> u16 {
    use apis::form::GetFormByKeyResponse as Resp;
    match s
        .get_form_by_key_impl(&models::GetFormByKeyPathParams {
            form_key: key.to_string(),
        })
        .await
    {
        Ok(Resp::Status200_TheFormIsSuccessfullyReturned(_)) => 200,
        Ok(Resp::Status403_Forbidden(_)) => 403,
        other => panic!("get form: {other:?}"),
    }
}

async fn start_form_status(s: &ServerImpl, process_id: &str) -> u16 {
    use apis::process_definition::GetStartProcessFormResponse as Resp;
    let key = s
        .store
        .process_definitions()
        .into_iter()
        .find(|d| d.process_id == process_id)
        .expect("the definition")
        .key;
    match s
        .get_start_process_form_impl(&models::GetStartProcessFormPathParams {
            process_definition_key: key.to_string(),
        })
        .await
    {
        Ok(Resp::Status204_TheProcessWasFound) => 204,
        Ok(Resp::Status403_Forbidden(_)) => 403,
        other => panic!("get start form: {other:?}"),
    }
}

#[tokio::test]
async fn forms_follow_the_resource_and_definition_scopes() {
    let f = fixture().await;
    let s = &f.server;
    let form = |id: &str| nanobpmn_engine_core::FormResource {
        id: id.to_string(),
        resource_name: format!("{id}.form"),
        schema: "{}".to_string(),
        version_tag: None,
    };
    s.deploy_resources_locally_with_forms(
        Vec::new(),
        &std::collections::HashMap::new(),
        Vec::new(),
        &std::collections::HashMap::new(),
        vec![form("fa"), form("fb")],
        Vec::new(),
        "<default>",
    )
    .await
    .expect("forms deploy");
    let mut keys = None;
    for _ in 0..300 {
        if let (Some(a), Some(b)) = (s.store.form_by_id("fa"), s.store.form_by_id("fb")) {
            keys = Some((a.form_key, b.form_key));
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let (fa, fb) = keys.expect("the read model projects the forms");

    assert_eq!(as_alice(form_status(s, fa)).await, 403);
    assert_eq!(as_alice(start_form_status(s, "pa")).await, 403);
    grant(
        s,
        AuthorizationResourceType::Resource,
        ResourceMatcher::Id("fa".into()),
        PermissionType::Read,
    )
    .await;
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessDefinition,
    )
    .await;
    assert_eq!(as_alice(form_status(s, fa)).await, 200);
    assert_eq!(as_alice(form_status(s, fb)).await, 403);
    assert_eq!(as_alice(start_form_status(s, "pa")).await, 204);
    assert_eq!(as_alice(start_form_status(s, "pb")).await, 403);
    grant(
        s,
        AuthorizationResourceType::Resource,
        ResourceMatcher::Any,
        PermissionType::Read,
    )
    .await;
    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessDefinition,
    )
    .await;
    assert_eq!(as_alice(form_status(s, fb)).await, 200);
    assert_eq!(as_alice(start_form_status(s, "pb")).await, 204);
}

/// The scope intersects the request's own filter, never widens it.
#[test]
fn a_scope_intersects_the_requested_ids() {
    use nanobpmn_engine_core::identity::read_scope::ReadScope;
    let scope = ReadScope::Only(["a".to_string(), "b".to_string()].into_iter().collect());
    let narrowed = |filter: serde_json::Value| {
        let mut f = serde_json::from_value(filter).expect("a filter");
        crate::read_authz::restrict_string_filter(&mut f, &scope);
        serde_json::to_value(f).expect("serializes")
    };
    use serde_json::json;
    assert_eq!(narrowed(json!(null)), json!({"$in": ["a", "b"]}));
    assert_eq!(narrowed(json!("a")), json!({"$in": ["a"]}));
    assert_eq!(narrowed(json!("c")), json!({"$in": []}));
    assert_eq!(narrowed(json!({"$in": ["b", "c"]})), json!({"$in": ["b"]}));
    assert_eq!(
        narrowed(json!({"$neq": "a"})),
        json!({"$neq": "a", "$in": ["a", "b"]})
    );
    let mut untouched = None;
    crate::read_authz::restrict_string_filter(&mut untouched, &ReadScope::All);
    assert_eq!(untouched, None);
}

/// #4136: a scope admitting no id is recognised before any row is read, so
/// hidden rows never count against a search's scan budget.
#[test]
fn a_scope_admitting_nothing_is_detected_before_the_read() {
    use nanobpmn_engine_core::identity::read_scope::ReadScope;

    use crate::read_authz::{
        category_filter_admits_nothing, restrict_category_filter, restrict_string_filter,
        string_filter_admits_nothing,
    };
    let only = |ids: &[&str]| ReadScope::Only(ids.iter().map(|s| s.to_string()).collect());

    let mut f = None;
    restrict_string_filter(&mut f, &ReadScope::none());
    assert!(string_filter_admits_nothing(&f));
    let mut f = Some(models::StringFilterProperty::String("pb".into()));
    restrict_string_filter(&mut f, &only(&["pa"]));
    assert!(
        string_filter_admits_nothing(&f),
        "disjoint eq admits nothing"
    );
    let mut f = None;
    restrict_string_filter(&mut f, &only(&["pa"]));
    assert!(!string_filter_admits_nothing(&f));
    assert!(!string_filter_admits_nothing(&None));

    let mut c = None;
    restrict_category_filter(&mut c, &ReadScope::none());
    assert!(category_filter_admits_nothing(&c));
    let mut c = None;
    restrict_category_filter(&mut c, &only(&["not-a-category"]));
    assert!(category_filter_admits_nothing(&c));
    assert!(!category_filter_admits_nothing(&None));
}

/// More rows than the message-subscription searches read per source and shard
/// (their candidate budget is 100 000).
const HIDDEN_ROWS: i64 = 100_050;

/// Inserts `rows` rows, numbered `n.i` from 1, by the `INSERT … SELECT`
/// `sql`, whose `?1` is `instance`. Their keys sort before every real row.
fn hide(f: &Fixture, rows: i64, sql: &str, instance: u64) {
    f.server.store.shards()[0]
        .1
        .with_read_conn(|c| {
            c.execute(
                &format!(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
                     WHERE i < {rows}) {sql}"
                ),
                [instance as i64],
            )?;
            Ok(())
        })
        .expect("hidden rows");
}

fn sorted_by(field: &str) -> serde_json::Value {
    serde_json::json!({ "sort": [{ "field": field }] })
}

/// #4136 review: rows a restricted caller may not read never fail its search,
/// however many precede the ones it may read, in the walked (key order) and
/// in the in-memory (any other sort) plans.
#[tokio::test]
async fn hidden_message_subscriptions_never_exhaust_a_restricted_search() {
    use apis::message_subscription::{
        SearchCorrelatedMessageSubscriptionsResponse as Correlated,
        SearchMessageSubscriptionsResponse as Subscriptions,
    };
    let f = fixture().await;
    let s = &f.server;
    seed_agents_and_messages(&f);
    hide(
        &f,
        HIDDEN_ROWS,
        "INSERT INTO message_subscriptions (subscription_key, instance_key, \
         element_instance_key, element_id, message_name, correlation_key, created_at_ms) \
         SELECT i, ?1, 1, 'work', 'm', 'k', 0 FROM n",
        f.instances["pb"],
    );
    hide(
        &f,
        HIDDEN_ROWS,
        "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
         instance_key, element_instance_key, element_id, message_name, correlation_key, \
         correlation_time_ms, partition_id) \
         SELECT i, i + 1000000, ?1, 1, 'work', 'm', 'k', 0, 1 FROM n",
        f.instances["pb"],
    );
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    // `messageName` lists up to the widest the first read accepts: the retry
    // binds more parameters than that read, and must accept the same filter.
    let wide = |n: usize, mut body: serde_json::Value| {
        let mut names: Vec<String> = (1..n).map(|i| format!("other-{i}")).collect();
        names.push("m".into());
        body["filter"] = serde_json::json!({ "messageName": { "$in": names } });
        body
    };
    for body in [
        serde_json::json!({}),
        sorted_by("messageName"),
        wide(997, serde_json::json!({})),
        wide(998, serde_json::json!({})),
        wide(998, sorted_by("messageName")),
    ] {
        let q = Some(serde_json::from_value(body.clone()).expect("a query"));
        let open = as_alice(async {
            ok!(
                s.search_message_subscriptions_impl(&q),
                Subscriptions::Status200_TheMessageSubscriptionSearchResult
            )
        })
        .await;
        assert_eq!(total(&open), 2, "{body}");
        assert_eq!(field_values(&open, "processDefinitionId"), ["pa"], "{body}");
        let q = Some(serde_json::from_value(body.clone()).expect("a query"));
        let correlated = as_alice(async {
            ok!(
                s.search_correlated_message_subscriptions_impl(&q),
                Correlated::Status200_TheCorrelatedMessageSubscriptionsSearchResult
            )
        })
        .await;
        assert_eq!(total(&correlated), 1, "{body}");
        assert_eq!(
            field_values(&correlated, "processDefinitionId"),
            ["pa"],
            "{body}"
        );
    }
}

/// The status and body of a correlated-subscription search, 200 or 400.
async fn correlated_outcome(s: &ServerImpl, body: serde_json::Value) -> (u16, serde_json::Value) {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Correlated;
    let q = Some(serde_json::from_value(body).expect("a query"));
    match s.search_correlated_message_subscriptions_impl(&q).await {
        Ok(Correlated::Status200_TheCorrelatedMessageSubscriptionsSearchResult(r)) => {
            (200, serde_json::to_value(r).expect("serializes"))
        }
        Ok(Correlated::Status400_TheProvidedDataIsNotValid(p)) => {
            (400, serde_json::to_value(p).expect("serializes"))
        }
        other => panic!("expected a 200 or a 400: {other:?}"),
    }
}

/// `rows` correlations of `instance`, message keys from `first`, inserted
/// straight into the history, each consumed under the instance's definition.
/// One that no store holds gets no snapshot.
fn seed_correlations_of(f: &Fixture, rows: i64, first: i64, instance: u64) {
    hide(
        f,
        rows,
        &format!(
            "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
             instance_key, element_instance_key, element_id, message_name, correlation_key, \
             correlation_time_ms, partition_id) \
             SELECT i + {first}, i + {first} + 5000000, ?1, 1, 'work', 'm', 'k', 0, 1 FROM n"
        ),
        instance,
    );
    hide(
        f,
        rows,
        &format!(
            "INSERT INTO message_correlation_definitions (message_key, subscription_key, \
             instance_key, process_definition_key, event_position) \
             SELECT i + {first}, i + {first} + 5000000, p.key, p.process_definition_key, 0 \
             FROM n CROSS JOIN process_instances p WHERE p.key = ?1"
        ),
        instance,
    );
}

/// #4692 review: a recovery can project a correlation without the process it
/// was consumed under. The instance's current one may be another, so a caller
/// limited to that one sees and counts the row in neither search.
#[tokio::test]
async fn a_correlation_of_unknown_process_is_hidden_from_restricted_searches() {
    use apis::message_subscription::SearchMessageSubscriptionsResponse as Subscriptions;
    let f = fixture().await;
    let s = &f.server;
    seed_agents_and_messages(&f);
    process_grant(
        &f,
        ResourceMatcher::Id("pb".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    let subscriptions = async |body: serde_json::Value| {
        let q = Some(serde_json::from_value(body).expect("a query"));
        ok!(
            s.search_message_subscriptions_impl(&q),
            Subscriptions::Status200_TheMessageSubscriptionSearchResult
        )
    };
    let bodies = [
        serde_json::json!({}),
        sorted_by("messageName"),
        sorted_by("processInstanceKey"),
        serde_json::json!({ "page": { "limit": 1 } }),
    ];
    for known in [true, false] {
        if !known {
            s.store.shards()[0]
                .1
                .with_read_conn(|c| {
                    c.execute("DELETE FROM message_correlation_definitions", [])?;
                    Ok(())
                })
                .expect("no definitions");
        }
        for body in bodies.clone() {
            let (status, page) = as_alice(correlated_outcome(s, body.clone())).await;
            assert_eq!(status, 200, "{body}: {page}");
            assert_eq!(total(&page), usize::from(known), "{body}");
            assert_eq!(page["page"]["totalItems"], i64::from(known), "{body}");
            // The open one, and the settled one if its process is known.
            let page = as_alice(subscriptions(body.clone())).await;
            assert_eq!(page["page"]["totalItems"], 1 + i64::from(known), "{body}");
            // A caller who may read every process sees both instances' rows.
            let (_, all) = correlated_outcome(s, body.clone()).await;
            assert_eq!(all["page"]["totalItems"], 2, "{body}");
            let all = subscriptions(body.clone()).await;
            assert_eq!(all["page"]["totalItems"], 4, "{body}");
        }
    }
}

/// R9309 (#4136): a restricted correlated search pushes the caller's
/// readable process ids into the SQL read, before equal-key grouping. A
/// hidden instance whose correlations alone exceed the candidate (and tie
/// group) budget never fails it, in every walk order and the in-memory plan.
#[tokio::test]
async fn hidden_oversized_correlation_group_never_fails_a_restricted_search() {
    let f = fixture().await;
    let s = &f.server;
    seed_agents_and_messages(&f);
    seed_correlations_of(&f, HIDDEN_ROWS, 0, f.instances["pb"]);
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    for body in [
        serde_json::json!({}),
        sorted_by("processInstanceKey"),
        sorted_by("messageKey"),
        sorted_by("messageName"),
    ] {
        let (status, page) = as_alice(correlated_outcome(s, body.clone())).await;
        assert_eq!(status, 200, "{body}: {page}");
        assert_eq!(total(&page), 1, "{body}");
        assert_eq!(field_values(&page, "processDefinitionId"), ["pa"], "{body}");
    }
    // The same hidden group fails the unrestricted caller's index-served
    // walk: it is over the group budget, and only the restriction skips it.
    let (status, _) = correlated_outcome(s, sorted_by("processInstanceKey")).await;
    assert_eq!(status, 400);
}

/// R9309 (#4136): a caller with no process grant reads no correlation and
/// gets an empty page, not a failure, however many rows exist.
#[tokio::test]
async fn ungranted_caller_gets_an_empty_correlated_page() {
    let f = fixture().await;
    let s = &f.server;
    seed_agents_and_messages(&f);
    seed_correlations_of(&f, HIDDEN_ROWS, 0, f.instances["pb"]);
    for body in [serde_json::json!({}), sorted_by("processInstanceKey")] {
        let (status, page) = as_alice(correlated_outcome(s, body.clone())).await;
        assert_eq!(status, 200, "{body}: {page}");
        assert_eq!(total(&page), 0, "{body}");
    }
}

/// R9309 (#4136): a visible tie group over the budget behaves for a
/// restricted caller exactly as for an unrestricted one (the same bounded
/// group budget, no unlimited retry).
#[tokio::test]
async fn visible_oversized_correlation_group_matches_the_unrestricted_result() {
    let f = fixture().await;
    let s = &f.server;
    seed_correlations_of(&f, HIDDEN_ROWS, 0, f.instances["pa"]);
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    let pa = f.instances["pa"].to_string();
    for sort in ["processInstanceKey", "messageKey", "messageName"] {
        let body = serde_json::json!({
            "filter": { "processInstanceKey": pa },
            "sort": [{ "field": sort }],
            "page": { "limit": 5 },
        });
        let restricted = as_alice(correlated_outcome(s, body.clone())).await;
        let unrestricted = correlated_outcome(s, body.clone()).await;
        assert_eq!(restricted, unrestricted, "{body}");
    }
    let (status, _) = as_alice(correlated_outcome(s, sorted_by("processInstanceKey"))).await;
    assert_eq!(status, 400, "the visible group alone is over the budget");
}

/// #4692: correlations a store kept after their instance was removed from
/// another partition are never answered, so they do not fail a restricted
/// search either, whichever path reads them.
#[tokio::test]
async fn correlations_of_removed_instances_never_exhaust_a_restricted_search() {
    let f = fixture().await;
    let s = &f.server;
    seed_correlations_of(&f, 3, 0, f.instances["pa"]);
    seed_correlations_of(&f, HIDDEN_ROWS, 1000, 4_000_000_000);
    // Attributed to the process the caller may read, before the removal.
    s.store.shards()[0]
        .1
        .with_read_conn(|c| {
            c.execute(
                "UPDATE correlated_message_subscriptions SET process_definition_id = 'pa', \
                 process_definition_key = 1, process_definition_version = 1 \
                 WHERE instance_key = 4000000000",
                [],
            )?;
            Ok(())
        })
        .expect("attributed rows");
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    let mut descending = sorted_by("processInstanceKey");
    descending["sort"][0]["order"] = serde_json::json!("DESC");
    for body in [
        serde_json::json!({}),
        sorted_by("messageName"),
        sorted_by("processInstanceKey"),
        descending,
    ] {
        let (status, page) = as_alice(correlated_outcome(s, body.clone())).await;
        assert_eq!(status, 200, "{body}: {page}");
        assert_eq!(total(&page), 3, "{body}");
        assert_eq!(field_values(&page, "processDefinitionId"), ["pa"], "{body}");
    }
    // A filter list that fills the statement: the second read also binds the
    // visible processes and a cursor.
    let mut names: Vec<String> = (0..996).map(|i| format!("other-{i}")).collect();
    names.push("m".into());
    let body = serde_json::json!({ "filter": { "messageName": { "$in": names } } });
    let (status, page) = as_alice(correlated_outcome(s, body)).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(total(&page), 3);
    // A page that is full before those rows still has the exact total.
    seed_correlations_of(&f, 1, 900_000, f.instances["pa"]);
    for limit in [1, 3] {
        let body = serde_json::json!({ "page": { "limit": limit } });
        let (status, page) = as_alice(correlated_outcome(s, body)).await;
        assert_eq!(status, 200, "{page}");
        assert_eq!(page["items"].as_array().map(Vec::len), Some(limit));
        assert_eq!(page["page"]["totalItems"], 4, "limit {limit}: {page}");
        assert_eq!(page["page"]["hasMoreTotalItems"], false, "{page}");
        // So does the page after it.
        let after = page["page"]["endCursor"].clone();
        let body = serde_json::json!({ "page": { "limit": 1, "after": after } });
        let (status, page) = as_alice(correlated_outcome(s, body)).await;
        assert_eq!(status, 200, "{page}");
        assert_eq!(page["page"]["totalItems"], 4, "after {limit}: {page}");
    }
}

/// #4692: as above when all the removed instances consumed one message, so
/// that their rows are one group of equal keys.
#[tokio::test]
async fn one_message_of_many_removed_instances_never_fails_a_restricted_search() {
    let f = fixture().await;
    let s = &f.server;
    seed_correlations_of(&f, 3, 0, f.instances["pa"]);
    hide(
        &f,
        HIDDEN_ROWS,
        "INSERT INTO correlated_message_subscriptions (message_key, subscription_key, \
         instance_key, element_instance_key, element_id, message_name, correlation_key, \
         correlation_time_ms, partition_id, process_definition_id, process_definition_key, \
         process_definition_version) \
         SELECT 1, i + 7000000, ?1 + i, 1, 'work', 'm', 'k', 0, 1, 'pa', 1, 1 FROM n",
        4_000_000_000,
    );
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    for body in [
        serde_json::json!({}),
        sorted_by("messageKey"),
        sorted_by("messageName"),
        sorted_by("processInstanceKey"),
    ] {
        let (status, page) = as_alice(correlated_outcome(s, body.clone())).await;
        assert_eq!(status, 200, "{body}: {page}");
        assert_eq!(total(&page), 3, "{body}");
    }
}

/// R9309 (#4136): a restricted walk pages across several SQL chunks with
/// hidden rows interleaved, page-for-page as the unrestricted caller pages
/// the visible rows alone.
#[tokio::test]
async fn restricted_correlated_pages_cross_chunk_boundaries() {
    let f = fixture().await;
    let s = &f.server;
    // Interleaved message keys: the hidden instance's rows fall between the
    // visible ones in message-key order.
    for i in 0..3 {
        seed_correlations_of(&f, 300, i * 2000, f.instances["pa"]);
        seed_correlations_of(&f, 300, i * 2000 + 1000, f.instances["pb"]);
    }
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    let pa = f.instances["pa"].to_string();
    for sort in ["messageKey", "processInstanceKey", "messageName"] {
        let mut keys = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let mut page = serde_json::json!({ "limit": 170 });
            if let Some(a) = &after {
                page["after"] = serde_json::json!(a);
            }
            let body = serde_json::json!({ "sort": [{ "field": sort }], "page": page });
            let (status, restricted) = as_alice(correlated_outcome(s, body.clone())).await;
            assert_eq!(status, 200, "{body}: {restricted}");
            let mut filtered = body.clone();
            filtered["filter"] = serde_json::json!({ "processInstanceKey": pa });
            let (_, unrestricted) = correlated_outcome(s, filtered).await;
            assert_eq!(restricted, unrestricted, "{body}");
            let items = restricted["items"].as_array().expect("items");
            if items.is_empty() {
                break;
            }
            keys.extend(items.iter().map(|i| i["messageKey"].clone()));
            after = restricted["page"]["endCursor"].as_str().map(str::to_owned);
        }
        assert_eq!(keys.len(), 900, "{sort}");
    }
}

/// #4136 review: as above, for open wait states.
#[tokio::test]
async fn hidden_wait_states_never_exhaust_a_restricted_search() {
    let f = fixture().await;
    let s = &f.server;
    hide(
        &f,
        nanobpmn_read_model::OPEN_WAITS_ROW_BUDGET as i64 + 50,
        "INSERT INTO event_waits (wait_key, wait_type, instance_key, \
         element_instance_key, element_id, detail) \
         SELECT i, 'TIMER', ?1, i, 'e', 'd' FROM n",
        f.instances["pb"],
    );
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(
        as_alice(wait_state_instances(s)).await,
        [f.instances["pa"].to_string()]
    );
}

/// #4136 review: a `pa` -> `pb` migration projected while a `pa`-only wait
/// search runs never reveals a `pb` wait, whichever of the search's reads it
/// falls between: each wait is judged by the process read in the snapshot
/// that yields its element and process ids, never by an earlier verdict.
#[tokio::test]
async fn a_migration_during_a_wait_search_never_reveals_the_target_process() {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    use nanobpmn_engine_core::identity::read_scope::ReadScope;

    use crate::search::agent_wait::interleave::{self, Point};

    let late = serde_json::json!({ "filter": { "elementId": "late" }, "page": { "limit": 1 } });
    let sorted = serde_json::json!({ "sort": [{ "field": "elementId" }] });
    // (body, the point the migration is projected at, the rows still seen).
    let cases = [
        // The first chunk approves the instance and matches nothing; the
        // migration then renames its element to the filtered `late`.
        (late, Point::NextChunk, 0),
        // Accepted under `pa` before the migration: still reported as `pa`.
        (serde_json::json!({}), Point::Projection, 4),
        (sorted, Point::Projection, 4),
    ];
    for (body, at, expected) in cases {
        let f = fixture().await;
        let instance = f.instances["pa"];
        let store = Arc::clone(&f.server.store.shards()[0].1);
        // Three timers on the parked element, next to its job.
        let host = store
            .active_element_instances(instance)
            .into_iter()
            .find(|e| e.element_id == "work")
            .expect("the parked element")
            .element_instance_key;
        store
            .with_read_conn(|c| {
                for k in 1..=3i64 {
                    c.execute(
                        "INSERT INTO event_waits (wait_key, wait_type, instance_key, \
                         element_instance_key, element_id, detail) \
                         VALUES (?1, 'TIMER', ?2, ?3, 'work', 'd')",
                        [k, instance as i64, host as i64],
                    )?;
                }
                Ok(())
            })
            .expect("timers");
        let target = f
            .server
            .store
            .process_definitions()
            .into_iter()
            .find(|d| d.process_id == "pb")
            .expect("pb is deployed")
            .key;
        // `pb` parks on `late`, not `work`.
        store
            .with_read_conn(|c| {
                c.execute(
                    "UPDATE definition_elements SET element_id = 'late' \
                     WHERE element_id = 'work' AND process_definition_key = ?1",
                    [target as i64],
                )?;
                Ok(())
            })
            .expect("target element");
        let migrated: nanobpmn_engine_core::Event = serde_json::from_value(serde_json::json!({
            "ProcessInstanceMigrated": {
                "instance_key": instance,
                "target_process_id": "pb",
                "target_process_definition_key": target,
                "element_mappings": [["work", "late"]],
            }
        }))
        .expect("a migration event");
        let reached = std::rc::Rc::new(std::cell::Cell::new(false));
        let seen = std::rc::Rc::clone(&reached);
        let hook_store = Arc::clone(&store);
        let query = Some(serde_json::from_value(body.clone()).expect("a query"));
        let visible = ReadScope::Only(std::iter::once("pa".to_string()).collect());
        let response = interleave::with(
            move |point| {
                if point == at && !seen.replace(true) {
                    hook_store.export(&[&migrated]).expect("migration projects");
                }
            },
            || {
                f.server.search_element_instance_wait_states_observed(
                    &query,
                    &visible,
                    &Default::default(),
                    true,
                )
            },
        );
        assert!(reached.get(), "{body}: the migration was interleaved");
        let Some(Ok(Resp::Status200_TheElementInstanceWaitStateSearchResult(r))) = response else {
            panic!("{body}: {response:?}");
        };
        let rows = serde_json::to_value(&r).expect("json");
        let items = rows["items"].as_array().expect("items");
        assert_eq!(items.len(), expected, "{body}: {rows}");
        for item in items {
            assert_eq!(item["bpmnProcessId"], "pa", "{body}: {item}");
            assert_eq!(item["elementId"], "work", "{body}: {item}");
        }
    }
}

/// #4136 review: a caller with no readable process gets the empty page for
/// the cursor an earlier page of the same search returned, and the `400` for
/// a malformed one.
#[tokio::test]
async fn an_empty_wait_state_scope_accepts_a_search_cursor() {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let f = fixture().await;
    let s = &f.server;
    let body = |page: serde_json::Value| {
        Some(serde_json::from_value(serde_json::json!({ "page": page })).expect("a query"))
    };
    let first = ok!(
        s.search_element_instance_wait_states_impl(&body(serde_json::json!({ "limit": 1 }))),
        Resp::Status200_TheElementInstanceWaitStateSearchResult
    );
    let cursor = first["page"]["endCursor"].as_str().expect("a cursor");
    let next = body(serde_json::json!({ "limit": 1, "after": cursor }));
    let empty = as_alice(async {
        ok!(
            s.search_element_instance_wait_states_impl(&next),
            Resp::Status200_TheElementInstanceWaitStateSearchResult
        )
    })
    .await;
    assert_eq!(total(&empty), 0);
    let malformed = body(serde_json::json!({ "limit": 1, "after": "AAAA" }));
    let refused = as_alice(s.search_element_instance_wait_states_impl(&malformed)).await;
    assert!(
        matches!(refused, Ok(Resp::Status400_TheProvidedDataIsNotValid(_))),
        "{refused:?}"
    );
}

/// #4136, #4718: a caller with no readable process also gets the empty page
/// for the cursor of a sorted search, which pins its sort values and so
/// resumes whether or not its row is still there to be read.
#[tokio::test]
async fn an_empty_scope_accepts_a_sorted_search_cursor() {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Waits;
    use apis::message_subscription::{
        SearchCorrelatedMessageSubscriptionsResponse as Correlated,
        SearchMessageSubscriptionsResponse as Subscriptions,
    };
    let f = fixture().await;
    let s = &f.server;
    seed_agents_and_messages(&f);
    macro_rules! check {
        ($search:ident, $field:literal, $ok:path) => {{
            let body = |page: serde_json::Value| {
                Some(
                    serde_json::from_value(serde_json::json!({
                        "sort": [{ "field": $field }], "page": page
                    }))
                    .expect("a query"),
                )
            };
            let first = ok!(s.$search(&body(serde_json::json!({ "limit": 1 }))), $ok);
            let cursor = first["page"]["endCursor"].as_str().expect("a cursor");
            for side in ["after", "before"] {
                let next = body(serde_json::json!({ "limit": 1, side: cursor }));
                let empty = as_alice(async { ok!(s.$search(&next), $ok) }).await;
                assert_eq!(total(&empty), 0, "{} {side}", stringify!($search));
            }
        }};
    }
    check!(
        search_element_instance_wait_states_impl,
        "elementId",
        Waits::Status200_TheElementInstanceWaitStateSearchResult
    );
    check!(
        search_message_subscriptions_impl,
        "messageName",
        Subscriptions::Status200_TheMessageSubscriptionSearchResult
    );
    check!(
        search_correlated_message_subscriptions_impl,
        "messageName",
        Correlated::Status200_TheCorrelatedMessageSubscriptionsSearchResult
    );
}

/// #4136 review: audit entries of ungranted categories never fail a
/// restricted search, whether the query layer or the bounded in-memory
/// fallback answers it. The fallback reads at most 200 000 rows of a shard.
#[tokio::test]
async fn hidden_audit_categories_never_exhaust_a_restricted_search() {
    let f = fixture().await;
    let s = &f.server;
    for (rows, base, category) in [(201_000, 0, "ADMIN"), (3, 1_000_000, "USER_TASKS")] {
        hide(
            &f,
            rows,
            &format!(
                "INSERT INTO audit_logs (key, operation_type, entity_type, category, result, \
                 actor_type, tenant_id, timestamp_ms, process_instance_key) \
                 SELECT i + {base}, 'COMPLETE', 'USER_TASK', '{category}', 'SUCCESS', 'USER', \
                 '<default>', i, ?1 FROM n"
            ),
            f.instances["pb"],
        );
    }
    grant(
        s,
        AuthorizationResourceType::AuditLog,
        ResourceMatcher::Id("USER_TASKS".into()),
        PermissionType::Read,
    )
    .await;
    for body in [
        serde_json::json!({}),
        sorted_by("timestamp"),
        sorted_by("category"),
        serde_json::json!({ "filter": { "result": "SUCCESS" } }),
    ] {
        let q = Some(serde_json::from_value(body.clone()).expect("a query"));
        let page = as_alice(audit_page(s, q)).await;
        assert_eq!(total(&page), 3, "{body}");
        assert_eq!(field_values(&page, "category"), ["USER_TASKS"], "{body}");
    }
}

/// The event migrating `instance` to `target`, mapping element `from` to
/// `to`.
fn migration_event(
    server: &ServerImpl,
    instance: u64,
    target: &str,
    (from, to): (&str, &str),
) -> nanobpmn_engine_core::Event {
    let key = server
        .store
        .process_definitions()
        .into_iter()
        .find(|d| d.process_id == target)
        .expect("the target is deployed")
        .key;
    serde_json::from_value(serde_json::json!({
        "ProcessInstanceMigrated": {
            "instance_key": instance,
            "target_process_id": target,
            "target_process_definition_key": key,
            "element_mappings": [[from, to]],
        }
    }))
    .expect("a migration event")
}

/// `(processDefinitionId, elementId)` of each open row of a search answer.
fn open_rows(response: &serde_json::Value) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = response["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter(|i| i["messageSubscriptionState"] == "CREATED")
        .map(|i| {
            let text = |k: &str| i[k].as_str().expect("a string").to_string();
            (text("processDefinitionId"), text("elementId"))
        })
        .collect();
    rows.sort();
    rows
}

async fn open_subscription_search(s: &ServerImpl, body: &serde_json::Value) -> serde_json::Value {
    use apis::message_subscription::SearchMessageSubscriptionsResponse as Resp;
    let q = Some(serde_json::from_value(body.clone()).expect("a query"));
    let r = ok!(
        s.search_message_subscriptions_impl(&q),
        Resp::Status200_TheMessageSubscriptionSearchResult
    );
    serde_json::to_value(r).expect("json")
}

/// #4136 review: a `pb` -> `pa` migration projected after a `pa`-only search
/// read an open subscription never shows the `pb` element id labelled `pa`:
/// each row is judged by the process its instance ran in the snapshot the row
/// was read in, on the walked and the in-memory path and in the statistics.
#[tokio::test]
async fn a_migration_during_a_subscription_search_never_reveals_the_source_element() {
    use apis::process_definition::GetProcessDefinitionMessageSubscriptionStatisticsResponse as Stats;

    use crate::search::agent_wait::interleave::{self, Point};

    let walked = serde_json::json!({});
    let in_memory = serde_json::json!({ "sort": [{ "field": "messageName" }] });
    for body in [Some(walked), Some(in_memory), None] {
        let f = fixture().await;
        let s = &f.server;
        seed_agents_and_messages(&f);
        process_grant(
            &f,
            ResourceMatcher::Id("pa".into()),
            PermissionType::ReadProcessInstance,
        )
        .await;
        let store = Arc::clone(&s.store.shards()[0].1);
        // `pa` also declares `late`, the element `pb`'s `work` maps to.
        store
            .with_read_conn(|c| {
                c.execute(
                    "INSERT INTO definition_elements \
                     SELECT key, 'late', 'SERVICE_TASK', NULL FROM process_definitions \
                     WHERE process_id = 'pa'",
                    [],
                )?;
                Ok(())
            })
            .expect("target element");
        let migrated = migration_event(s, f.instances["pb"], "pa", ("work", "late"));
        let reached = std::rc::Rc::new(std::cell::Cell::new(false));
        let seen = std::rc::Rc::clone(&reached);
        let hook = interleave::install(move |point| {
            if point == Point::OpenSubscriptionsRead && !seen.replace(true) {
                store.export(&[&migrated]).expect("migration projects");
            }
        });
        match &body {
            Some(body) => {
                let during = as_alice(open_subscription_search(s, body)).await;
                assert_eq!(
                    open_rows(&during),
                    [("pa".to_string(), "work".to_string())],
                    "{body}"
                );
            }
            None => {
                let r = as_alice(async {
                    ok!(
                        s.get_process_definition_message_subscription_statistics_impl(&None),
                        Stats::Status200_TheProcessDefinitionMessageSubscriptionStatisticsResult
                    )
                })
                .await;
                let r = serde_json::to_value(r).expect("json");
                assert_eq!(r["items"][0]["activeSubscriptions"], 1, "{r}");
            }
        }
        assert!(reached.get(), "{body:?}: the migration was interleaved");
        drop(hook);
        // The next search reads the migrated row whole.
        let after = as_alice(open_subscription_search(s, &serde_json::json!({}))).await;
        assert_eq!(
            open_rows(&after),
            [
                ("pa".to_string(), "late".to_string()),
                ("pa".to_string(), "work".to_string())
            ]
        );
    }
}

/// A multi-partition node with `models` deployed as `pa` and `pb`, and one
/// projected instance of each process in `started`.
async fn multi_partition_instances(
    models: Vec<nanobpmn_engine_core::ProcessDefinition>,
    started: &[&str],
) -> (ServerImpl, Vec<u64>) {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let names = ["pa", "pb"]
        .map(|id| (id.to_string(), format!("{id}.bpmn")))
        .into_iter()
        .collect();
    server
        .deploy_resources_locally(
            models,
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let mut instances = Vec::new();
    for id in started {
        let (key, _) = server
            .create_for_stream(Some((*id).into()), None, Default::default())
            .await
            .expect("instance starts");
        instances.push(key);
    }
    let mut projected = false;
    for _ in 0..500 {
        projected = instances.iter().all(|k| {
            server.store.process_instance(*k).is_some()
                && !server.store.element_instances_of_instance(*k).is_empty()
        });
        if projected {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(projected, "the read model projects the instances");
    (server, instances)
}

/// The shard holding `instance` and one that does not.
fn owner_and_message_shard(
    server: &ServerImpl,
    instance: u64,
) -> (
    Arc<crate::readstore::ReadStore>,
    Arc<crate::readstore::ReadStore>,
) {
    let owner = server.store.shard_for(instance).expect("an owner");
    let (_, other) = server
        .store
        .shards()
        .into_iter()
        .find(|(_, s)| !Arc::ptr_eq(s, &owner))
        .expect("another shard");
    (owner, other)
}

fn subscription_event(
    subscription_key: u64,
    instance: u64,
    host: u64,
    element: &str,
) -> nanobpmn_engine_core::Event {
    nanobpmn_engine_core::Event::MessageSubscriptionCreated {
        subscription_key,
        instance_key: instance,
        element_instance_key: host,
        element_id: element.to_string(),
        message_name: "m".to_string(),
        correlation_key: "k".to_string(),
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        start_message_key: None,
        process_id: None,
    }
}

/// `server` with authorizations enforced and `alice` limited to `pa`.
async fn limited_to_pa(server: ServerImpl) -> Fixture {
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    let f = Fixture {
        server,
        instances: Default::default(),
    };
    process_grant(
        &f,
        ResourceMatcher::Id("pa".into()),
        PermissionType::ReadProcessInstance,
    )
    .await;
    f
}

/// Makes `target` known to `instance`'s own shard: this in-memory cluster
/// projects a deployment on the deploying shard only, and a migration projects
/// against its own shard's copy.
fn project_target(s: &ServerImpl, instance: u64, target: &str) {
    let key = s
        .store
        .process_definitions()
        .into_iter()
        .find(|d| d.process_id == target)
        .expect("the target is deployed")
        .key as i64;
    s.store
        .shard_for(instance)
        .expect("an owner")
        .with_read_conn(|c| {
            c.execute(
                "INSERT OR IGNORE INTO process_definitions (process_id, key, version, xml) \
                 VALUES (?1, ?2, 1, '')",
                rusqlite::params![target, key],
            )?;
            c.execute(
                "INSERT OR IGNORE INTO definition_elements VALUES (?1, 'work', 'SERVICE_TASK', NULL)",
                [key],
            )?;
            Ok(())
        })
        .expect("target definition");
}

/// The active subscriptions the definition statistics count.
async fn active_subscriptions(s: &ServerImpl) -> i64 {
    use apis::process_definition::GetProcessDefinitionMessageSubscriptionStatisticsResponse as Stats;
    let r = ok!(
        s.get_process_definition_message_subscription_statistics_impl(&None),
        Stats::Status200_TheProcessDefinitionMessageSubscriptionStatisticsResult
    );
    let r = serde_json::to_value(r).expect("json");
    r["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|i| i["activeSubscriptions"].as_i64().expect("a count"))
        .sum()
}

/// The walked and the in-memory subscription search.
fn subscription_searches() -> [serde_json::Value; 2] {
    [
        serde_json::json!({}),
        serde_json::json!({ "sort": [{ "field": "messageName" }, { "field": "elementId" }] }),
    ]
}

/// #4136 review: a subscription on the message partition has its instance on
/// another shard, which no snapshot covers. A `pa`-only caller never sees it,
/// whenever a migration lands, but still sees the row its instance's own shard
/// holds; a caller who may read every process sees every row.
#[tokio::test]
async fn a_subscription_off_its_instances_partition_is_hidden_from_a_limited_caller() {
    use crate::search::agent_wait::interleave::{self, Point};

    let secret = ProcessBuilder::new("pb")
        .start_event("s")
        .service_task("secret", "w")
        .end_event("e")
        .connect("s", "secret")
        .connect("secret", "e")
        .build()
        .expect("valid model");
    let (server, instances) =
        multi_partition_instances(vec![service("pa"), secret], &["pa", "pb"]).await;
    for (n, (instance, element)) in instances.iter().zip(["work", "secret"]).enumerate() {
        let (_, message_shard) = owner_and_message_shard(&server, *instance);
        message_shard
            .export(&[&subscription_event(
                9_200_001 + n as u64,
                *instance,
                *instance + 1,
                element,
            )])
            .expect("subscription projects");
    }
    let (own, _) = owner_and_message_shard(&server, instances[0]);
    own.export(&[&subscription_event(
        9_200_003,
        instances[0],
        instances[0] + 2,
        "own",
    )])
    .expect("subscription projects");
    let f = limited_to_pa(server).await;
    let s = &f.server;
    let row = |p: &str, e: &str| (p.to_string(), e.to_string());

    // Migrated after the first read, then already migrated.
    let migrated = migration_event(s, instances[1], "pa", ("secret", "work"));
    project_target(s, instances[1], "pa");
    let owner = s.store.shard_for(instances[1]).expect("an owner");
    let reached = std::rc::Rc::new(std::cell::Cell::new(false));
    let seen = std::rc::Rc::clone(&reached);
    let hook = interleave::install(move |point| {
        if point == Point::OpenSubscriptionsRead && !seen.replace(true) {
            owner.export(&[&migrated]).expect("migration projects");
        }
    });
    for body in &subscription_searches() {
        let r = as_alice(open_subscription_search(s, body)).await;
        assert_eq!(open_rows(&r), [row("pa", "own")], "{body}");
        assert_eq!(r["page"]["totalItems"], 1, "{body}");
    }
    assert!(reached.get(), "the migration was interleaved");
    drop(hook);
    assert_eq!(as_alice(active_subscriptions(s)).await, 1);

    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    for body in &subscription_searches() {
        let r = as_alice(open_subscription_search(s, body)).await;
        assert_eq!(
            open_rows(&r),
            [row("pa", "own"), row("pa", "secret"), row("pa", "work")],
            "{body}"
        );
    }
    assert_eq!(as_alice(active_subscriptions(s)).await, 3);
}

/// R9358: an instance migrates from `pa` to `pb`, both declaring `work`, and
/// the message partition projects the subscription it opened under `pb` before
/// the instance's partition projects the migration. A `pa`-only caller sees
/// neither the row nor its count, open or once correlated, and no message wait
/// that only the declared element would tie to `pa`.
#[tokio::test]
async fn a_subscription_projected_before_its_migration_never_leaks_to_the_source_reader() {
    let (server, instances) =
        multi_partition_instances(vec![service("pa"), service("pb")], &["pa"]).await;
    let instance = instances[0];
    let (owner, message_shard) = owner_and_message_shard(&server, instance);
    let subscription = 9_400_001;
    // Hosted on the process scope, which has no element instance row.
    message_shard
        .export(&[&subscription_event(
            subscription,
            instance,
            instance,
            "work",
        )])
        .expect("subscription projects");
    let f = limited_to_pa(server).await;
    let s = &f.server;
    let row = |p: &str, e: &str| (p.to_string(), e.to_string());

    let hidden = || async {
        for body in &subscription_searches() {
            let r = as_alice(open_subscription_search(s, body)).await;
            assert_eq!(r["items"], serde_json::json!([]), "{body}");
            assert_eq!(r["page"]["totalItems"], 0, "{body}");
        }
        assert_eq!(as_alice(active_subscriptions(s)).await, 0);
        for sorted in [false, true] {
            assert_eq!(as_alice(message_waits(s, sorted)).await, []);
        }
    };
    assert_eq!(
        s.store
            .process_instance(instance)
            .expect("projected")
            .process_definition_id,
        "pa",
        "the instance's partition lags"
    );
    hidden().await;
    // Only the job's wait on the element instance is counted.
    assert_eq!(
        as_alice(wait_statistics(s, instance)).await,
        Ok(vec![("work".to_string(), 1)])
    );

    // Correlated while the instance's partition still lags.
    message_shard
        .export(&[&nanobpmn_engine_core::Event::MessageCorrelated {
            subscription_key: subscription,
            message_key: 9_400_002,
            instance_key: instance,
            element_instance_key: instance,
            element_id: "work".to_string(),
            variables: Default::default(),
            boundary_element_id: None,
        }])
        .expect("correlation projects");
    hidden().await;

    // The migration lands: the instance is `pb`'s, so nothing appears.
    let second = subscription_event(subscription + 2, instance, instance, "work");
    message_shard
        .export(&[&second])
        .expect("subscription projects");
    let migrated = migration_event(s, instance, "pb", ("work", "work"));
    project_target(s, instance, "pb");
    owner.export(&[&migrated]).expect("migration projects");
    hidden().await;

    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    for body in &subscription_searches() {
        let r = as_alice(open_subscription_search(s, body)).await;
        assert_eq!(open_rows(&r), [row("pb", "work")], "{body}");
        assert_eq!(r["page"]["totalItems"], 2, "open and correlated: {body}");
    }
}

/// #4692: correlations on the message partition of an instance that consumed
/// under `pa` and then migrated to `pb`, and of one that runs `pb`. Once
/// attributed, a `pa`-only caller sees and counts exactly the first, under
/// `pa`, in the correlated and the subscription search. A later correlation of
/// the same subscription that is not attributed yet hides the subscription
/// rather than showing the earlier one as its latest.
#[tokio::test]
async fn an_attributed_cross_partition_correlation_is_visible_to_its_process_reader() {
    use nanobpmn_engine_core::Event;

    let (server, instances) =
        multi_partition_instances(vec![service("pa"), service("pb")], &["pa", "pb"]).await;
    let (first, second) = (9_500_001, 9_500_002);
    let kind = nanobpmn_engine_core::MessageSubscriptionKind::NonInterruptingBoundary {
        boundary_element_id: "b".to_string(),
    };
    let remote = |subscription: u64, instance: u64, message: u64| Event::RemoteMessageCorrelation {
        subscription_key: subscription,
        message_key: message,
        instance_key: instance,
        element_instance_key: instance + 1,
        element_id: "work".to_string(),
        kind: kind.clone(),
        variables: Default::default(),
        delivery_key: 0,
        ack_partition: None,
    };
    let consumed = |subscription: u64, instance: u64, message: u64| Event::MessageCorrelated {
        subscription_key: subscription,
        message_key: message,
        instance_key: instance,
        element_instance_key: instance + 1,
        element_id: "work".to_string(),
        variables: Default::default(),
        boundary_element_id: Some("b".to_string()),
    };
    let subscriptions = [(first, instances[0]), (second, instances[1])];
    for (subscription, instance) in subscriptions {
        let (_, message_shard) = owner_and_message_shard(&server, instance);
        let mut created = subscription_event(subscription, instance, instance + 1, "work");
        if let Event::MessageSubscriptionCreated { kind: k, .. } = &mut created {
            *k = kind.clone();
        }
        message_shard
            .export(&[
                &created,
                &remote(subscription, instance, subscription + 100),
            ])
            .expect("correlation projects");
    }
    let f = limited_to_pa(server).await;
    let s = &f.server;

    // `(processDefinitionId, totalItems)` of the correlated search, walked and
    // in memory.
    let correlated = || async {
        use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
        let mut answers = Vec::new();
        for field in ["messageKey", "messageName"] {
            let q = serde_json::json!({ "sort": [{ "field": field }] });
            let q = Some(serde_json::from_value(q).expect("a query"));
            let r = ok!(
                s.search_correlated_message_subscriptions_impl(&q),
                Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult
            );
            let r = serde_json::to_value(r).expect("json");
            answers.push((
                field_values(&r, "processDefinitionId"),
                r["page"]["totalItems"].as_i64().expect("a total"),
            ));
        }
        assert_eq!(answers[0], answers[1], "both paths agree");
        answers.remove(0)
    };
    // The same of the subscription search.
    let settled = || async {
        let mut answers = Vec::new();
        for body in &subscription_searches() {
            let r = open_subscription_search(s, body).await;
            answers.push((
                field_values(&r, "processDefinitionId"),
                r["page"]["totalItems"].as_i64().expect("a total"),
            ));
        }
        assert_eq!(answers[0], answers[1], "both paths agree");
        answers.remove(0)
    };
    let attribute =
        || crate::readstore::CorrelationAttribution::default().pass(&[&s.store], 100, 8);
    let nothing = (Vec::<String>::new(), 0);
    let pa_only = (vec!["pa".to_string()], 1);

    // The instances' partitions have not projected the consumptions.
    attribute();
    assert_eq!(as_alice(correlated()).await, nothing);

    let migrated = migration_event(s, instances[0], "pb", ("work", "work"));
    project_target(s, instances[0], "pb");
    for (subscription, instance) in subscriptions {
        let (owner, message_shard) = owner_and_message_shard(s, instance);
        owner
            .export(&[&consumed(subscription, instance, subscription + 100)])
            .expect("consumption projects");
        message_shard
            .export(&[&Event::MessageSubscriptionCanceled {
                subscription_key: subscription,
                instance_key: instance,
                element_instance_key: instance + 1,
                element_id: "work".to_string(),
            }])
            .expect("cancellation projects");
    }
    let (owner, message_shard) = owner_and_message_shard(s, instances[0]);
    owner.export(&[&migrated]).expect("migration projects");
    attribute();
    assert_eq!(as_alice(correlated()).await, pa_only);
    assert_eq!(as_alice(settled()).await, pa_only);

    // A later correlation the instance's partition has not projected.
    let mut reopened = subscription_event(first, instances[0], instances[0] + 1, "work");
    if let Event::MessageSubscriptionCreated { kind: k, .. } = &mut reopened {
        *k = kind.clone();
    }
    message_shard
        .export(&[
            &reopened,
            &remote(first, instances[0], first + 200),
            &Event::MessageSubscriptionCanceled {
                subscription_key: first,
                instance_key: instances[0],
                element_instance_key: instances[0] + 1,
                element_id: "work".to_string(),
            },
        ])
        .expect("second correlation projects");
    attribute();
    assert_eq!(as_alice(correlated()).await, pa_only);
    assert_eq!(as_alice(settled()).await, nothing);

    // Consumed after the migration, so `pb`'s: only the history row is `pa`'s.
    owner
        .export(&[&consumed(first, instances[0], first + 200)])
        .expect("consumption projects");
    attribute();
    assert_eq!(as_alice(correlated()).await, pa_only);
    assert_eq!(as_alice(settled()).await, nothing);

    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    assert_eq!(as_alice(correlated()).await.1, 3);
    assert_eq!(as_alice(settled()).await.1, 2);
}

/// #4692: a routed search reads the voter's copy of the message partition,
/// not the owned store, so the background pass attributes that copy too.
#[tokio::test]
async fn a_routed_search_sees_an_attributed_correlation_of_a_voter_store() {
    use nanobpmn_engine_core::Event;

    let (mut server, instances) =
        multi_partition_instances(vec![service("pa"), service("pb")], &["pa"]).await;
    let instance = instances[0];
    let (owner, message_shard) = owner_and_message_shard(&server, instance);
    let (partition, _) = server
        .store
        .shards()
        .into_iter()
        .find(|(_, s)| Arc::ptr_eq(s, &message_shard))
        .expect("the message partition");
    let copy = Arc::new(crate::readstore::ReadStore::open(None).expect("opens"));
    let kind = nanobpmn_engine_core::MessageSubscriptionKind::NonInterruptingBoundary {
        boundary_element_id: "b".to_string(),
    };
    let mut created = subscription_event(9_600_001, instance, instance + 1, "work");
    if let Event::MessageSubscriptionCreated { kind: k, .. } = &mut created {
        *k = kind.clone();
    }
    let correlated = Event::RemoteMessageCorrelation {
        subscription_key: 9_600_001,
        message_key: 9_600_101,
        instance_key: instance,
        element_instance_key: instance + 1,
        element_id: "work".to_string(),
        kind,
        variables: Default::default(),
        delivery_key: 0,
        ack_partition: None,
    };
    copy.export(&[&created, &correlated])
        .expect("correlation projects");
    owner
        .export(&[&Event::MessageCorrelated {
            subscription_key: 9_600_001,
            message_key: 9_600_101,
            instance_key: instance,
            element_instance_key: instance + 1,
            element_id: "work".to_string(),
            variables: Default::default(),
            boundary_element_id: Some("b".to_string()),
        }])
        .expect("consumption projects");
    let voter = crate::voter_read::VoterReads::new(&server.store, None);
    voter
        .view()
        .replace_shard(partition, copy)
        .expect("the view held the partition");
    server.voter_reads = Some(Arc::clone(&voter));
    let f = limited_to_pa(server).await;
    let routed = crate::voter_route::ReadRouted::new(f.server.clone());
    let search = || {
        as_alice(crate::voter_route::from_voter_stores(async {
            correlated_outcome(routed.as_ref(), serde_json::json!({})).await
        }))
    };
    assert_eq!(total(&search().await.1), 0, "not attributed yet");

    crate::read_model_maintenance::spawn_correlation_attribution(
        Arc::downgrade(&f.server.store),
        Some(Arc::downgrade(voter.view())),
        std::time::Duration::from_millis(5),
        f.server.maintenance.pause(),
    );
    for _ in 0..2000 {
        let (status, page) = search().await;
        assert_eq!(status, 200, "{page}");
        if total(&page) == 1 {
            assert_eq!(field_values(&page, "processDefinitionId"), ["pa"]);
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("the routed search shows the attributed correlation");
}

/// `(bpmnProcessId, elementId, elementType)` of each MESSAGE wait a
/// search with `sort` answers, checked against its `totalItems`.
async fn message_waits(s: &ServerImpl, sorted: bool) -> Vec<(String, String, String)> {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let mut body = serde_json::json!({ "filter": { "waitStateType": "MESSAGE" } });
    if sorted {
        body["sort"] = serde_json::json!([{ "field": "elementInstanceKey" }]);
    }
    let q = Some(serde_json::from_value(body).expect("a query"));
    let r = ok!(
        s.search_element_instance_wait_states_impl(&q),
        Resp::Status200_TheElementInstanceWaitStateSearchResult
    );
    let r = serde_json::to_value(r).expect("json");
    let mut rows: Vec<_> = r["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|i| {
            let text = |k: &str| i[k].as_str().unwrap_or_default().to_string();
            (
                text("bpmnProcessId"),
                text("elementId"),
                text("elementType"),
            )
        })
        .collect();
    rows.sort();
    assert_eq!(r["page"]["totalItems"], rows.len(), "sorted: {sorted}");
    rows
}

/// The wait-state statistics of `instance` as `(elementId, count)` rows, or
/// the refusal's status.
async fn wait_statistics(s: &ServerImpl, instance: u64) -> Result<Vec<(String, i64)>, u16> {
    use apis::process_instance::GetProcessInstanceWaitStateStatisticsResponse as Resp;
    let path = models::GetProcessInstanceWaitStateStatisticsPathParams {
        process_instance_key: instance.to_string(),
    };
    match s
        .get_process_instance_wait_state_statistics_impl(&path)
        .await
        .expect("a response")
    {
        Resp::Status200_TheProcessInstanceWaitStateStatisticsResult(r) => {
            let r = serde_json::to_value(r).expect("json");
            Ok(r["items"]
                .as_array()
                .expect("items")
                .iter()
                .map(|i| {
                    let count = i
                        .as_object()
                        .expect("an object")
                        .values()
                        .find_map(serde_json::Value::as_i64)
                        .expect("a count");
                    (i["elementId"].as_str().expect("an id").to_string(), count)
                })
                .collect())
        }
        Resp::Status403_Forbidden(_) => Err(403),
        _ => Err(0),
    }
}

/// #4136 review: a MESSAGE wait on the message partition takes its process
/// and element from its instance's shard, in the paged and the sorted search
/// and in the statistics. Only a caller who may read every process sees a wait
/// on an element that shard does not hold.
#[tokio::test]
async fn cross_partition_message_waits_follow_their_instance() {
    let (server, instances) =
        multi_partition_instances(vec![service("pa"), service("pb")], &["pa", "pb"]).await;
    let work_of = |instance: u64| {
        server
            .store
            .element_instances_of_instance(instance)
            .into_iter()
            .find(|e| e.element_id == "work")
    };
    let mut work = Vec::new();
    for _ in 0..500 {
        work = instances.iter().filter_map(|k| work_of(*k)).collect();
        if work.len() == instances.len() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(work.len(), 2, "the read model projects the elements");
    let seed = |subscription_key: u64, instance: u64, host: u64, element: &str| {
        let (_, message_shard) = owner_and_message_shard(&server, instance);
        message_shard
            .export(&[&subscription_event(
                subscription_key,
                instance,
                host,
                element,
            )])
            .expect("subscription projects");
    };
    // The subscription keeps the id its element had before a migration.
    seed(9_300_001, instances[0], work[0].element_instance_key, "old");
    seed(
        9_300_002,
        instances[1],
        work[1].element_instance_key,
        "work",
    );
    // Hosted on the process scope, which has no element instance row.
    seed(9_300_003, instances[0], instances[0], "s");
    seed(9_300_004, instances[0], instances[0], "undeclared");
    // This in-memory cluster projects a deployment on the deploying shard only,
    // so the other shards cannot type their elements themselves.
    let work_type = "SERVICE_TASK".to_string();
    for instance in &instances {
        server
            .store
            .shard_for(*instance)
            .expect("an owner")
            .with_read_conn(|c| {
                c.execute(
                    "UPDATE element_instances SET element_type = 'SERVICE_TASK' \
                     WHERE element_id = 'work'",
                    [],
                )?;
                Ok(())
            })
            .expect("element types");
    }
    let f = limited_to_pa(server).await;
    let s = &f.server;
    let elements = |rows: &[(String, String, String)]| -> Vec<(String, String)> {
        rows.iter().map(|r| (r.0.clone(), r.1.clone())).collect()
    };
    let row = |p: &str, e: &str| (p.to_string(), e.to_string());
    let count = |e: &str, n: i64| (e.to_string(), n);

    for sorted in [false, true] {
        let rows = as_alice(message_waits(s, sorted)).await;
        assert_eq!(elements(&rows), [row("pa", "work")]);
        assert_eq!(rows[0].2, work_type);
    }
    // The job and the message wait park on the one element instance.
    assert_eq!(
        as_alice(wait_statistics(s, instances[0])).await,
        Ok(vec![count("work", 1)])
    );
    assert_eq!(as_alice(wait_statistics(s, instances[1])).await, Err(403));

    process_grant(
        &f,
        ResourceMatcher::Any,
        PermissionType::ReadProcessInstance,
    )
    .await;
    for sorted in [false, true] {
        let rows = as_alice(message_waits(s, sorted)).await;
        assert_eq!(
            elements(&rows),
            [
                row("pa", "s"),
                row("pa", "undeclared"),
                row("pa", "work"),
                row("pb", "work"),
            ]
        );
        assert_eq!((&rows[2].2, &rows[3].2), (&work_type, &work_type));
    }
    let all = as_alice(wait_statistics(s, instances[0]))
        .await
        .expect("readable");
    assert!(all.contains(&count("work", 1)), "{all:?}");
}

#[path = "correlation_peers_tests.rs"]
mod correlation_peers;
