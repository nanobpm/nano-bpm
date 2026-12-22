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

/// Service-task processes `pa`/`pb` (a job each) and user-task processes
/// `ta`/`tb`.
fn service(id: &str) -> ProcessDefinition {
    ProcessBuilder::new(id)
        .start_event("s")
        .service_task("work", "w")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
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
